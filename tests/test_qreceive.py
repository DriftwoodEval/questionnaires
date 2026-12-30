from datetime import UTC, date, datetime
from typing import cast
from unittest.mock import MagicMock

import pytest
from driftwood_common.timezone import now_business

from qreceive import (
    _deserialize_email_info,
    _drop_stale_clients,
    _merge_email_infos,
    _serialize_email_info,
    build_failure_message,
    mark_questionnaires_reminded,
    reconcile_reminders_from_history,
    report_deliveries,
    send_failure_reminders,
    sent_reminder_recently,
    should_send_reminder,
    sync_punch_list,
    texts_to_send,
)
from utils.custom_types import AdminEmailInfo, FailedClientFromDB, Questionnaire


@pytest.mark.parametrize(
    ("now", "force_send", "dry_run", "expected"),
    [
        (datetime(2026, 12, 24, 13), False, False, (True, False)),
        (datetime(2026, 12, 24, 10), False, False, (False, True)),
        (datetime(2026, 12, 24, 9), False, False, (False, False)),
        (datetime(2026, 12, 24, 9), True, False, (True, True)),
        (datetime(2026, 12, 24, 13), True, True, (False, False)),
        (datetime(2026, 12, 25, 13), False, False, (False, False)),
        (datetime(2026, 12, 25, 13), True, False, (False, False)),
        (datetime(2026, 11, 26, 10), False, False, (False, False)),
        (datetime(2027, 3, 28, 13), False, False, (False, False)),
    ],
)
def test_texts_to_send(now, force_send, dry_run, expected):
    assert texts_to_send(now, force_send=force_send, dry_run=dry_run) == expected


def make_empty_email_info() -> AdminEmailInfo:
    return {
        "ignoring": [],
        "replies": {},
        "completed": [],
        "call": [],
        "failed": [],
        "errors": [],
    }


def make_failed_client(client_id: int, reason: str = "portal not opened"):
    return FailedClientFromDB.model_validate(
        {
            "id": client_id,
            "hash": "testhash",
            "dob": date(2015, 1, 1),
            "firstName": "Test",
            "lastName": "Client",
            "fullName": "Test Client",
            "status": True,
            "autismStop": False,
            "pause": False,
            "babyNetERNeeded": False,
            "babyNetERDownloaded": False,
            "language": "English",
            "failure": [
                {
                    "failedDate": date(2024, 1, 1),
                    "reason": reason,
                    "daEval": "EVAL",
                    "reminded": 0,
                    "lastReminded": None,
                }
            ],
        }
    )


class TestShouldSendReminder:
    @pytest.mark.parametrize(
        ("reminded_count", "distance", "expected"),
        [
            (0, 0, True),
            (0, 5, True),
            (1, 13, False),
            (1, 14, True),
            (1, 20, True),
            (2, 6, False),
            (2, 7, True),
            (3, 100, False),
        ],
    )
    def test_should_send_reminder(self, reminded_count, distance, expected):
        settings = {
            "stage2OffsetDays": 14,
            "stage3OffsetDays": 7,
            "escalationSilenceDays": 3,
        }
        assert should_send_reminder(reminded_count, distance, settings) == expected


class TestBuildFailureMessage:
    @pytest.mark.parametrize(
        ("reason", "expected_substring"),
        [
            ("portal not opened", "patient portal"),
            ("docs not signed", "Forms"),
            ("too young for asd", None),
        ],
    )
    def test_build_failure_message(self, config_factory, reason, expected_substring):
        message = build_failure_message(config_factory(), reason)
        if expected_substring is None:
            assert message is None
        else:
            assert message is not None
            assert expected_substring in message


class TestDropStaleIgnoring:
    @pytest.mark.parametrize(
        ("current_status", "kept"),
        [
            ("RESPONDED", True),
            ("IGNORING", True),
            ("PENDING", False),  # moved back to pending after being queued
            (None, False),  # inactive, so absent from the current active clients
        ],
    )
    def test_uses_current_status(
        self, client_factory, questionnaire_factory, current_status, kept
    ):
        queued = client_factory(
            client_id=1,
            questionnaires=[questionnaire_factory(status="RESPONDED")],
        )
        current = {}
        if current_status:
            current[1] = client_factory(
                client_id=1,
                questionnaires=[questionnaire_factory(status=current_status)],
            )
        info: AdminEmailInfo = {**make_empty_email_info(), "ignoring": [queued]}
        _drop_stale_clients(info, current, [])
        assert (info["ignoring"] == [queued]) is kept

    @pytest.mark.parametrize("key", ["call", "failed"])
    def test_call_and_failed_drop_inactive_only(self, client_factory, key):
        active = client_factory(client_id=1)
        inactive = client_factory(client_id=2)
        entries = {
            "call": [active, inactive],
            "failed": [(active, "No phone number"), (inactive, "No phone number")],
        }
        info = cast(AdminEmailInfo, {**make_empty_email_info(), key: entries[key]})
        _drop_stale_clients(info, {1: active}, [])
        assert info[key] == entries[key][:1]

    @pytest.mark.parametrize(
        ("unresolved", "kept"),
        [([1], True), ([], False)],  # resolved failure drops off
    )
    def test_db_failure_must_still_be_unresolved(
        self, client_factory, unresolved, kept
    ):
        failed = make_failed_client(1)
        info: AdminEmailInfo = {
            **make_empty_email_info(),
            "failed": [(failed, "portal not opened")],
        }
        _drop_stale_clients(info, {1: client_factory(client_id=1)}, unresolved)
        assert bool(info["failed"]) is kept


class TestMergeEmailInfos:
    def test_dedupes_by_client_id_across_runs(self, client_factory):
        client = client_factory(client_id=1)
        info_a: AdminEmailInfo = {**make_empty_email_info(), "completed": [client]}
        info_b: AdminEmailInfo = {**make_empty_email_info(), "completed": [client]}
        merged = _merge_email_infos([info_a, info_b])
        assert len(merged["completed"]) == 1

    def test_completed_client_removed_from_call(self, client_factory):
        client = client_factory(client_id=1)
        info: AdminEmailInfo = {
            **make_empty_email_info(),
            "call": [client],
            "completed": [client],
        }
        merged = _merge_email_infos([info])
        assert merged["completed"] == [client]
        assert merged["call"] == []

    def test_errors_deduped(self):
        info_a: AdminEmailInfo = {**make_empty_email_info(), "errors": ["boom"]}
        info_b: AdminEmailInfo = {
            **make_empty_email_info(),
            "errors": ["boom", "other"],
        }
        merged = _merge_email_infos([info_a, info_b])
        assert merged["errors"] == ["boom", "other"]

    def test_empty_infos_list(self):
        assert _merge_email_infos([]) == make_empty_email_info()


class TestEmailInfoSerializationRoundTrip:
    def test_round_trips_completed_and_ignoring(self, client_factory):
        info: AdminEmailInfo = {
            **make_empty_email_info(),
            "ignoring": [client_factory(client_id=1)],
            "completed": [client_factory(client_id=2)],
        }
        round_tripped = _deserialize_email_info(_serialize_email_info(info))
        assert round_tripped["ignoring"][0].id == 1
        assert round_tripped["completed"][0].id == 2

    def test_round_trips_and_merges_reply_texts(self, client_factory):
        first: AdminEmailInfo = {
            **make_empty_email_info(),
            "ignoring": [client_factory(client_id=1)],
            "replies": {"1": ["yes done"]},
        }
        later: AdminEmailInfo = {
            **make_empty_email_info(),
            "ignoring": [client_factory(client_id=1)],
        }
        restored = [
            _deserialize_email_info(_serialize_email_info(i)) for i in (first, later)
        ]
        assert _merge_email_infos(restored)["replies"] == {"1": ["yes done"]}

    def test_round_trips_call_and_failed_with_mixed_client_types(self, client_factory):
        failed_client = make_failed_client(3)
        info: AdminEmailInfo = {
            **make_empty_email_info(),
            "call": [client_factory(client_id=1), failed_client],
            "failed": [(failed_client, "portal not opened")],
            "errors": ["some error"],
        }
        round_tripped = _deserialize_email_info(_serialize_email_info(info))
        assert [c.id for c in round_tripped["call"]] == [1, 3]
        assert isinstance(round_tripped["call"][1], FailedClientFromDB)
        assert round_tripped["failed"] == [(failed_client, "portal not opened")]
        assert round_tripped["errors"] == ["some error"]


class TestMarkQuestionnairesReminded:
    def test_only_pending_questionnaires_are_counted(self):
        client = MagicMock()
        client.questionnaires = [
            {"status": "PENDING", "reminded": 1, "lastReminded": None},
            {"status": "COMPLETED", "reminded": 1, "lastReminded": None},
        ]
        mark_questionnaires_reminded(client)
        assert client.questionnaires[0]["reminded"] == 2
        assert client.questionnaires[0]["lastReminded"] == now_business().date()
        assert client.questionnaires[1]["reminded"] == 1
        assert client.questionnaires[1]["lastReminded"] is None


class TestReconcileRemindersFromHistory:
    @staticmethod
    def _setup(reminded, last_reminded, sent_texts):
        client = MagicMock()
        client.id = 7
        client.phoneNumber = "8435550100"
        q = cast(
            "Questionnaire",
            {
                "status": "PENDING",
                "sent": date(2026, 1, 1),
                "reminded": reminded,
                "lastReminded": last_reminded,
            },
        )
        client.questionnaires = [q]
        quo = MagicMock()
        quo.get_sent_texts.return_value = sent_texts
        config = MagicMock(business_timezone="America/New_York")
        return config, quo, client, q

    @staticmethod
    def _stage_one_text():
        return (
            "Hello, this is Dr A with Driftwood Evaluation Center. We are waiting "
            "for you to complete the questionnaire sent to you on 01/01 (5 days "
            "ago). We are unable to schedule your appointment until it is "
            "completed in its entirety. You can find it in the messages tab in "
            "our patient portal: https://portal.therapyappointment.com Please "
            "reply to this text with any questions. Thank you for your help."
        )

    def test_raises_count_from_template_not_text_count(self, monkeypatch):
        monkeypatch.setattr("qreceive.update_questionnaires_in_db", MagicMock())
        text = self._stage_one_text()
        sent = datetime(2026, 1, 6, 15, tzinfo=UTC)
        # The same stage-2 reminder went out three times: the count is still 2.
        config, quo, client, q = self._setup(1, date(2026, 1, 1), [(text, sent)] * 3)
        assert reconcile_reminders_from_history(
            config, quo, client, q, templates={}, overrides={}, dry_run=False
        )
        assert q["reminded"] == 2
        assert q["lastReminded"] == date(2026, 1, 6)

    def test_never_lowers_a_higher_stored_count(self, monkeypatch):
        update = MagicMock()
        monkeypatch.setattr("qreceive.update_questionnaires_in_db", update)
        sent = datetime(2026, 1, 6, 15, tzinfo=UTC)
        config, quo, client, q = self._setup(
            2, date(2026, 1, 8), [(self._stage_one_text(), sent)]
        )
        assert not reconcile_reminders_from_history(
            config, quo, client, q, templates={}, overrides={}, dry_run=False
        )
        assert q["reminded"] == 2
        assert q["lastReminded"] == date(2026, 1, 8)
        update.assert_not_called()

    def test_unrelated_texts_change_nothing(self):
        sent = datetime(2026, 1, 6, 15, tzinfo=UTC)
        config, quo, client, q = self._setup(0, None, [("See you Tuesday!", sent)])
        assert not reconcile_reminders_from_history(
            config, quo, client, q, templates={}, overrides={}, dry_run=False
        )
        assert q["reminded"] == 0

    def test_skips_quo_lookup_when_count_already_maxed(self):
        config, quo, client, q = self._setup(3, date(2026, 1, 8), [])
        assert not reconcile_reminders_from_history(
            config, quo, client, q, templates={}, overrides={}, dry_run=False
        )
        quo.get_sent_texts.assert_not_called()


class TestSentReminderRecently:
    @staticmethod
    def _call(texts, message, distance=5):
        client = MagicMock()
        client.phoneNumber = "8435550100"
        quo = MagicMock()
        sent = datetime(2026, 1, 6, 15, tzinfo=UTC)
        quo.get_sent_texts.return_value = [(t, sent) for t in texts]
        return quo, client, distance, message

    def test_matches_text_rendered_for_an_earlier_day(self, monkeypatch):
        quo, client, distance, message = self._call(
            ["yesterday text"], "today text", distance=5
        )

        def fake_render(*_args, days_ago, **_kwargs):
            return "yesterday text" if days_ago == 1 else f"text {days_ago}"

        monkeypatch.setattr("qreceive.render_reminder_message", fake_render)
        assert sent_reminder_recently(
            quo,
            MagicMock(),
            client,
            cast("Questionnaire", {}),
            message,
            templates={},
            settings={},
            override=None,
            distance=distance,
            today=date(2026, 1, 6),
        )

    def test_no_match_when_nothing_sent_matches(self, monkeypatch):
        quo, client, distance, message = self._call(["unrelated"], "today text")
        monkeypatch.setattr(
            "qreceive.render_reminder_message",
            lambda *_a, days_ago, **_k: str(days_ago),
        )
        assert not sent_reminder_recently(
            quo,
            MagicMock(),
            client,
            cast("Questionnaire", {}),
            message,
            templates={},
            settings={},
            override=None,
            distance=distance,
            today=date(2026, 1, 6),
        )

    def test_does_not_look_back_before_the_batch_was_sent(self, monkeypatch):
        quo, client, distance, message = self._call(["old"], "today text", distance=0)
        render = MagicMock(return_value="old")
        monkeypatch.setattr("qreceive.render_reminder_message", render)
        assert not sent_reminder_recently(
            quo,
            MagicMock(),
            client,
            cast("Questionnaire", {}),
            message,
            templates={},
            settings={},
            override=None,
            distance=distance,
            today=date(2026, 1, 6),
        )
        render.assert_not_called()


class TestBuildFailureMessageClientCount:
    @pytest.mark.parametrize("reason", ["portal not opened", "docs not signed"])
    @pytest.mark.parametrize(
        ("client_count", "expected"),
        [(1, False), (2, True), (3, True)],
    )
    def test_mentions_count_only_for_multiple_clients(
        self, config_factory, reason, client_count, expected
    ):
        message = build_failure_message(config_factory(), reason, client_count)
        assert message is not None
        phrase = f"for the {client_count} clients you're responsible for"
        assert (phrase in message) == expected


class TestSendFailureReminders:
    PHONE = "+15551234567"
    TWO_CLIENTS = "for the 2 clients you're responsible for"

    @pytest.fixture
    def quo(self):
        quo = MagicMock()
        quo.has_sent_message.return_value = False
        quo.send_text.return_value = {"id": "msg-1"}
        return quo

    @pytest.fixture
    def mocks(self, monkeypatch):
        resend = MagicMock()
        update = MagicMock()
        log_msg = MagicMock()
        monkeypatch.setattr("qreceive.resend_portal_invite", resend)
        monkeypatch.setattr("qreceive.update_failure_in_db", update)
        monkeypatch.setattr("qreceive.log_questionnaire_msg", log_msg)
        return resend, update, log_msg

    def run(self, config_factory, quo, group, *, reason="portal not opened", **kw):
        state = {
            "numbers_sent": kw.pop("numbers_sent", []),
            "messages_sent": [],
            "email_info": make_empty_email_info(),
        }
        send_failure_reminders(
            config_factory(),
            MagicMock(),
            quo,
            driver=MagicMock(),
            pending_failures={(self.PHONE, reason): group},
            send_texts=kw.pop("send_texts", True),
            dry_run=kw.pop("dry_run", False),
            today_business=date(2026, 1, 6),
            **state,
        )
        return state

    @staticmethod
    def two_clients():
        return [(make_failed_client(1), 0), (make_failed_client(2), 1)]

    def test_siblings_get_one_merged_text(self, config_factory, quo, mocks):
        _, update, log_msg = mocks
        state = self.run(config_factory, quo, self.two_clients())

        quo.send_text.assert_called_once()
        assert self.TWO_CLIENTS in quo.send_text.call_args.args[0]
        assert [c.id for c, _, _ in state["messages_sent"]] == [1, 2]
        assert log_msg.call_count == 2
        assert state["numbers_sent"] == [self.PHONE]
        # Reminder counts are written at send time, each from its own count.
        assert [
            (call.args[1], call.kwargs["reminded"]) for call in update.call_args_list
        ] == [(1, 1), (2, 2)]

    def test_failed_invite_drops_client_and_rebuilds_text(
        self, config_factory, quo, mocks
    ):
        resend, _, _ = mocks
        resend.side_effect = [RuntimeError("boom"), None]
        state = self.run(config_factory, quo, self.two_clients())

        assert "clients you're responsible for" not in quo.send_text.call_args.args[0]
        assert [c.id for c, _, _ in state["messages_sent"]] == [2]
        assert [c.id for c, _ in state["email_info"]["failed"]] == [1]

    def test_no_text_when_every_invite_fails(self, config_factory, quo, mocks):
        resend, _, _ = mocks
        resend.side_effect = RuntimeError("boom")
        state = self.run(config_factory, quo, self.two_clients())

        quo.send_text.assert_not_called()
        assert len(state["email_info"]["failed"]) == 2
        assert state["numbers_sent"] == []

    def test_docs_not_signed_does_not_resend_invite(self, config_factory, quo, mocks):
        resend, _, _ = mocks
        self.run(config_factory, quo, self.two_clients(), reason="docs not signed")

        resend.assert_not_called()
        quo.send_text.assert_called_once()

    @pytest.mark.usefixtures("mocks")
    def test_quo_history_check_uses_count_aware_text(self, config_factory, quo):
        self.run(config_factory, quo, self.two_clients())

        sent_message = quo.has_sent_message.call_args.args[1]
        assert self.TWO_CLIENTS in sent_message

    def test_quo_history_match_records_without_resending(
        self, config_factory, quo, mocks
    ):
        resend, update, _ = mocks
        quo.has_sent_message.return_value = True
        state = self.run(config_factory, quo, self.two_clients())

        quo.send_text.assert_not_called()
        resend.assert_not_called()
        assert state["numbers_sent"] == [self.PHONE]
        # Each client is bumped from its own reminded count.
        assert [
            (call.args[1], call.kwargs["reminded"]) for call in update.call_args_list
        ] == [
            (1, 1),
            (2, 2),
        ]

    def test_dry_run_sends_and_records_nothing(self, config_factory, quo, mocks):
        resend, update, log_msg = mocks
        state = self.run(
            config_factory, quo, self.two_clients(), send_texts=False, dry_run=True
        )

        quo.send_text.assert_not_called()
        resend.assert_not_called()
        update.assert_not_called()
        log_msg.assert_not_called()
        assert state["messages_sent"] == []

    @pytest.mark.usefixtures("mocks")
    def test_number_already_texted_today_is_skipped(self, config_factory, quo):
        self.run(config_factory, quo, self.two_clients(), numbers_sent=[self.PHONE])

        quo.send_text.assert_not_called()

    @pytest.mark.usefixtures("mocks")
    def test_send_request_failure_reports_every_client(self, config_factory, quo):
        quo.send_text.return_value = None
        state = self.run(config_factory, quo, self.two_clients())

        assert [c.id for c, _ in state["email_info"]["failed"]] == [1, 2]
        assert state["messages_sent"] == []
        assert state["numbers_sent"] == []


class TestReportDeliveries:
    def test_shared_text_is_polled_once_and_fails_every_sibling(self, config_factory):
        quo = MagicMock()
        quo.check_text_delivered.side_effect = lambda message_id: message_id != "shared"
        email_info = make_empty_email_info()
        siblings = [make_failed_client(1), make_failed_client(2)]
        other = make_failed_client(3)

        report_deliveries(
            config_factory(),
            quo,
            [
                (siblings[0], "shared", "reminder"),
                (siblings[1], "shared", "reminder"),
                (other, "solo", "reminder"),
            ],
            email_info,
        )

        assert sorted(c.args[0] for c in quo.check_text_delivered.call_args_list) == [
            "shared",
            "solo",
        ]
        assert [c.id for c, _ in email_info["failed"]] == [1, 2]


class TestSyncPunchList:
    @pytest.mark.parametrize(
        ("sheet_error", "expected_errors"),
        [
            (None, []),
            (
                TimeoutError("sheets down"),
                [
                    "Failed to sync the punch list, the next run will retry: TimeoutError: sheets down"
                ],
            ),
        ],
    )
    def test_reports_a_failed_sync(
        self, monkeypatch, config_factory, sheet_error, expected_errors
    ):
        update = MagicMock(side_effect=sheet_error)
        monkeypatch.setattr("qreceive.batch_update_punch_list", update)
        email_info = make_empty_email_info()
        config = config_factory()
        updates = [("1", "DA Qs Sent", "TRUE")]
        sync_punch_list(config, updates, email_info)
        update.assert_called_once_with(config, updates)
        assert email_info["errors"] == expected_errors
