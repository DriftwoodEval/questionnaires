from datetime import date

import pytest

from utils.messages import (
    DEFAULT_REMINDER_TEMPLATES,
    format_ta_message,
    format_ta_subject,
    render_reminder_message,
)

DEFAULT_SETTINGS = {
    "stage2OffsetDays": 14,
    "stage3OffsetDays": 7,
    "escalationSilenceDays": 3,
}


class TestFormatTaMessage:
    def test_intro_and_links_with_success_screen(self):
        questionnaires = [
            {"type": "ASRS", "link": "https://assessments.mhs.com/a"},
            {"type": "BASC", "link": "https://qglobal.pearsonassessments.com/b"},
        ]
        message = format_ta_message(questionnaires)
        assert (
            '1) https://assessments.mhs.com/a\n   Success screen says: "Thank you for completing"\n'
            in message
        )
        assert (
            '2) https://qglobal.pearsonassessments.com/b\n   Success screen says: "Test Completed!"\n'
            in message
        )

    @pytest.mark.parametrize(
        ("count", "subject"),
        [
            (1, "Here is 1 questionnaire - please be sure to answer every question"),
            (3, "Here are 3 questionnaires - please be sure to answer every question"),
        ],
    )
    def test_subject(self, count, subject):
        assert format_ta_subject(count) == subject

    def test_unknown_host_has_no_success_line(self):
        message = format_ta_message([{"type": "ASRS", "link": "https://a.example.com"}])
        assert "1) https://a.example.com\n" in message
        assert "Success screen" not in message

    def test_marks_self_report_questionnaires(self):
        questionnaires = [{"type": "ASRS Self", "link": "https://a.example.com"}]
        message = format_ta_message(questionnaires)
        assert "1) https://a.example.com - For client being tested\n" in message

    def test_empty_list_is_empty_string(self):
        assert format_ta_message([]) == ""


class TestRenderReminderMessage:
    def test_no_sent_date_returns_none(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        client = client_factory()
        q = questionnaire_factory(sent=None)
        assert (
            render_reminder_message(
                DEFAULT_REMINDER_TEMPLATES,
                DEFAULT_SETTINGS,
                config,
                client,
                most_recent_q=q,
                distance=0,
            )
            is None
        )

    def test_first_reminder_mentions_today(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory(name="Jane")
        q = questionnaire_factory(sent=date.today(), reminded=0)
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=0,
        )
        assert message is not None
        assert "Jane" in message
        assert "complete your questionnaire" in message

    @pytest.mark.parametrize(
        ("reminded", "distance", "expected_substring"),
        [
            (1, 1, "(yesterday)"),
            (1, 5, "5 days ago"),
            (2, 5, "close out your referral"),
        ],
    )
    def test_reminder_wording_by_count_and_distance(
        self,
        *,
        config_factory,
        client_factory,
        questionnaire_factory,
        reminded,
        distance,
        expected_substring,
    ):
        config = config_factory()
        q = questionnaire_factory(sent=date(2024, 1, 1), reminded=reminded)
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=distance,
        )
        assert message is not None
        assert expected_substring in message

    def test_unknown_reminded_count_returns_none(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q = questionnaire_factory(sent=date(2024, 1, 1), reminded=99)
        client = client_factory(questionnaires=[q])
        assert (
            render_reminder_message(
                DEFAULT_REMINDER_TEMPLATES,
                DEFAULT_SETTINGS,
                config,
                client,
                most_recent_q=q,
                distance=5,
            )
            is None
        )

    def test_multiple_pending_questionnaires_use_plural(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q1 = questionnaire_factory(sent=date.today(), reminded=0, q_type="ASRS")
        q2 = questionnaire_factory(sent=date.today(), reminded=0, q_type="BASC")
        client = client_factory(questionnaires=[q1, q2])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q1,
            distance=0,
        )
        assert message is not None
        assert "complete your questionnaires" in message

    def test_postda_pending_alone_changes_wording(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q = questionnaire_factory(
            sent=date.today(), reminded=0, status="POSTDA_PENDING"
        )
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=0,
        )
        assert message is not None
        assert "finalize our review" in message

    def test_postda_and_posteval_pending_changes_wording(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q1 = questionnaire_factory(
            sent=date.today(), reminded=0, status="POSTDA_PENDING", q_type="ASRS"
        )
        q2 = questionnaire_factory(
            sent=date.today(), reminded=0, status="POSTEVAL_PENDING", q_type="BASC"
        )
        client = client_factory(questionnaires=[q1, q2])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q1,
            distance=0,
        )
        assert message is not None
        assert "finalize our review" in message

    def test_posteval_pending_without_postda_changes_wording(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q = questionnaire_factory(
            sent=date.today(), reminded=0, status="POSTEVAL_PENDING"
        )
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=0,
        )
        assert message is not None
        assert "comprehensive report" in message

    def test_client_fname_placeholder(
        self, config_factory, client_factory, questionnaire_factory
    ):
        templates = {(0, "DEFAULT"): "Hi $CLIENT_FNAME, please complete it."}
        config = config_factory()
        q = questionnaire_factory(sent=date.today(), reminded=0)
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            templates, DEFAULT_SETTINGS, config, client, most_recent_q=q, distance=0
        )
        assert message == "Hi Test, please complete it."

    def test_override_is_used_instead_of_default_template(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q = questionnaire_factory(sent=date.today(), reminded=0)
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            DEFAULT_REMINDER_TEMPLATES,
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=0,
            override="This is a one-off message for $CLIENT_FNAME.",
        )
        assert message == "This is a one-off message for Test."

    def test_completed_and_remaining_count_placeholders(
        self, config_factory, client_factory, questionnaire_factory
    ):
        templates = {
            (0, "DEFAULT"): "Completed: $COMPLETED_COUNT, remaining: $REMAINING_COUNT."
        }
        config = config_factory()
        q1 = questionnaire_factory(
            sent=date.today(), reminded=0, status="PENDING", q_type="ASRS"
        )
        q2 = questionnaire_factory(
            sent=date.today(), reminded=0, status="COMPLETED", q_type="BASC"
        )
        q3 = questionnaire_factory(
            sent=date.today(), reminded=0, status="COMPLETED", q_type="Vineland"
        )
        client = client_factory(questionnaires=[q1, q2, q3])
        message = render_reminder_message(
            templates, DEFAULT_SETTINGS, config, client, most_recent_q=q1, distance=0
        )
        assert message == "Completed: 2, remaining: 1."

    def test_falls_back_to_hardcoded_default_when_db_template_missing(
        self, config_factory, client_factory, questionnaire_factory
    ):
        """If the emr_questionnaire_reminder_template table is missing a row
        (e.g. the seed script was never run), still send the hardcoded
        default instead of silently sending nothing."""
        config = config_factory(name="Jane")
        q = questionnaire_factory(sent=date.today(), reminded=0)
        client = client_factory(questionnaires=[q])
        message = render_reminder_message(
            {},
            DEFAULT_SETTINGS,
            config,
            client,
            most_recent_q=q,
            distance=0,
        )
        assert message is not None
        assert "Jane" in message
        assert "complete your questionnaire" in message

    def test_unknown_stage_with_empty_templates_returns_none(
        self, config_factory, client_factory, questionnaire_factory
    ):
        config = config_factory()
        q = questionnaire_factory(sent=date.today(), reminded=99)
        client = client_factory(questionnaires=[q])
        assert (
            render_reminder_message(
                {}, DEFAULT_SETTINGS, config, client, most_recent_q=q, distance=0
            )
            is None
        )
