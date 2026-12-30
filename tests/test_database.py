from datetime import date
from typing import cast
from unittest.mock import MagicMock

import pymysql
import pytest
from pymysql.constants import CR, ER

from utils.custom_types import ClientWithQuestionnaires, Config, FailedClientFromDB
from utils.database import (
    DB_CONNECT_ATTEMPTS,
    get_db,
    get_most_recent_failure,
    get_self_report_writers,
    get_unpaid_archived_reports,
    update_failure_in_db,
    update_questionnaires_in_db,
    update_tracking_writers,
)


def make_failed_client(failures: list[dict]) -> FailedClientFromDB:
    return FailedClientFromDB.model_validate(
        {
            "id": 1,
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
            "failure": failures,
        }
    )


def make_client_with_questionnaires(
    questionnaires: list[dict],
) -> ClientWithQuestionnaires:
    return ClientWithQuestionnaires.model_validate(
        {
            "id": 1,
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
            "questionnaires": questionnaires,
        }
    )


def make_questionnaire(
    questionnaire_type: str = "CAT-Q",
    sent: date | None = date(2024, 1, 1),
    status: str = "PENDING",
    reminded: int = 0,
    last_reminded: date | None = None,
) -> dict:
    return {
        "clientId": 1,
        "questionnaireType": questionnaire_type,
        "link": "https://example.com",
        "sent": sent,
        "status": status,
        "reminded": reminded,
        "lastReminded": last_reminded,
    }


def make_failure(
    failed_date: date | None,
    reason: str = "portal not opened",
    reminded: int = 0,
) -> dict:
    return {
        "failedDate": failed_date,
        "reason": reason,
        "daEval": "EVAL",
        "reminded": reminded,
        "lastReminded": None,
    }


class TestGetMostRecentFailure:
    @pytest.mark.parametrize(
        ("failures", "expected_reason"),
        [
            ([make_failure(date(2024, 1, 1))], "portal not opened"),
            (
                [
                    make_failure(date(2024, 1, 1), reason="a"),
                    make_failure(date(2024, 6, 1), reason="b"),
                    make_failure(date(2024, 3, 1), reason="c"),
                ],
                "b",
            ),
            (
                [
                    make_failure(date(2024, 1, 1), reason="old", reminded=100),
                    make_failure(date(2023, 1, 1), reason="older", reminded=0),
                ],
                "older",
            ),
            ([make_failure(date(2024, 1, 1), reminded=100)], None),
        ],
    )
    def test_get_most_recent_failure(self, failures, expected_reason):
        result = get_most_recent_failure(make_failed_client(failures))
        if expected_reason is None:
            assert result is None
        else:
            assert result is not None
            assert result["reason"] == expected_reason

    def test_get_most_recent_failure_filters_by_reasons(self):
        client = make_failed_client(
            [
                make_failure(date(2024, 1, 1), reason="portal not opened"),
                make_failure(date(2024, 6, 1), reason="too young for asd"),
            ]
        )
        result = get_most_recent_failure(client, ["portal not opened"])
        assert result is not None
        assert result["reason"] == "portal not opened"
        assert get_most_recent_failure(client, ["docs not signed"]) is None


class TestUpdateFailureInDb:
    def _connection(self, previous_row: dict | None = None):
        cursor = MagicMock()
        cursor.fetchone.return_value = previous_row
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        conn.cursor.return_value.__exit__.return_value = False
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False
        return conn, cursor

    def test_touches_updated_at_without_audit_log_when_nothing_changed(
        self, monkeypatch
    ):
        conn, cursor = self._connection()
        audit_calls = []
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda *args, **kwargs: audit_calls.append((args, kwargs)),
        )

        update_failure_in_db(
            config=cast("Config", None), client_id=1, reason="portal not opened"
        )

        sql = cursor.execute.call_args[0][0]
        assert "updatedAt = NOW()" in sql
        assert audit_calls == []
        conn.commit.assert_called_once()

    def test_writes_audit_log_when_something_actually_changed(self, monkeypatch):
        conn, cursor = self._connection(
            previous_row={
                "daEval": "EVAL",
                "reminded": 0,
                "failedDate": date(2024, 1, 1),
                "lastReminded": None,
            }
        )
        audit_calls = []
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda *args, **kwargs: audit_calls.append((args, kwargs)),
        )

        update_failure_in_db(
            config=cast("Config", None),
            client_id=1,
            reason="portal not opened",
            resolved=True,
        )

        sql = cursor.execute.call_args[0][0]
        assert "updatedAt = NOW()" not in sql
        assert len(audit_calls) == 1
        args, kwargs = audit_calls[0]
        assert args[1] == "internal.failure.update"
        assert kwargs["detail"] == {
            "reason": "portal not opened",
            "reminded": {"from": 0, "to": 100},
        }
        conn.commit.assert_called_once()

    def test_no_audit_log_when_resubmitted_value_is_unchanged(self, monkeypatch):
        conn, _cursor = self._connection(
            previous_row={
                "daEval": "EVAL",
                "reminded": 0,
                "failedDate": date(2024, 1, 1),
                "lastReminded": None,
            }
        )
        audit_calls = []
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda *args, **kwargs: audit_calls.append((args, kwargs)),
        )

        update_failure_in_db(
            config=cast("Config", None),
            client_id=1,
            reason="portal not opened",
            da_eval="EVAL",
        )

        assert audit_calls == []
        conn.commit.assert_called_once()


def stored_questionnaire(
    row_id: int,
    questionnaire_type: str = "CAT-Q",
    status: str = "PENDING",
    reminded: int = 0,
    last_reminded: date | None = None,
) -> dict:
    return {
        "id": row_id,
        "questionnaireType": questionnaire_type,
        "sent": date(2024, 1, 1),
        "status": status,
        "reminded": reminded,
        "lastReminded": last_reminded,
    }


class TestUpdateQuestionnairesInDb:
    def _connection(self, stored_rows: list[dict]):
        cursor = MagicMock()
        cursor.fetchall.return_value = stored_rows
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        conn.cursor.return_value.__exit__.return_value = False
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False
        return conn, cursor

    def test_unchanged_rows_only_get_updated_at_bumped(self, monkeypatch):
        conn, cursor = self._connection(stored_rows=[stored_questionnaire(7)])
        audit_calls = []
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda *args, **kwargs: audit_calls.append((args, kwargs)),
        )

        client = make_client_with_questionnaires([make_questionnaire()])
        update_questionnaires_in_db(cast("Config", None), [client])

        # One SELECT, then one updatedAt-only UPDATE: no full row rewrite.
        assert cursor.execute.call_count == 2
        sql, params = cursor.execute.call_args[0]
        assert "SET updatedAt = NOW() WHERE id IN" in sql
        assert params == [7]
        assert audit_calls == []
        conn.commit.assert_called_once()

    def test_audit_log_only_includes_the_changed_questionnaire_and_fields(
        self, monkeypatch
    ):
        conn, cursor = self._connection(
            stored_rows=[
                stored_questionnaire(1, "CAT-Q"),
                stored_questionnaire(
                    2,
                    "ASRS",
                    status="COMPLETED",
                    reminded=2,
                    last_reminded=date(2024, 1, 5),
                ),
            ]
        )
        audit_calls = []
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda *args, **kwargs: audit_calls.append((args, kwargs)),
        )

        client = make_client_with_questionnaires(
            [
                make_questionnaire(
                    questionnaire_type="CAT-Q", status="COMPLETED", reminded=0
                ),
                make_questionnaire(
                    questionnaire_type="ASRS",
                    status="COMPLETED",
                    reminded=2,
                    last_reminded=date(2024, 1, 5),
                ),
            ]
        )
        update_questionnaires_in_db(cast("Config", None), [client])

        full_updates = [
            call.args[1]
            for call in cursor.execute.call_args_list
            if "SET status=%s" in call.args[0]
        ]
        assert full_updates == [("COMPLETED", 0, None, 1)]
        assert len(audit_calls) == 1
        args, kwargs = audit_calls[0]
        assert args[1] == "internal.questionnaire.bulkUpdate"
        questionnaires = kwargs["detail"]["questionnaires"]
        assert len(questionnaires) == 1
        assert questionnaires[0]["questionnaireType"] == "CAT-Q"
        assert questionnaires[0]["status"] == {"from": "PENDING", "to": "COMPLETED"}
        assert "reminded" not in questionnaires[0]
        assert "lastReminded" not in questionnaires[0]
        conn.commit.assert_called_once()


class TestGetSelfReportWriters:
    def test_latest_appointment_per_client_wins(self, monkeypatch):
        cursor = MagicMock()
        # Rows come back oldest first, as the query orders them.
        cursor.fetchall.return_value = [
            {"clientId": 1, "providerName": "Dr. Old"},
            {"clientId": 2, "providerName": "Dr. B"},
            {"clientId": 1, "providerName": "Dr. New"},
        ]
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        conn.cursor.return_value.__exit__.return_value = False
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)

        result = get_self_report_writers(cast("Config", None), [1, 2, 3])

        assert result == {1: "Dr. New", 2: "Dr. B"}
        sql, params = cursor.execute.call_args[0]
        assert "ORDER BY a.startTime ASC" in sql
        assert params == (1, 2, 3, "%96136%")

    def test_no_clients_skips_the_query(self, monkeypatch):
        get_db = MagicMock()
        monkeypatch.setattr("utils.database.get_db", get_db)
        assert get_self_report_writers(cast("Config", None), []) == {}
        get_db.assert_not_called()


class TestGetUnpaidArchivedReports:
    def test_formats_names_and_filters_in_sql(self, monkeypatch):
        cursor = MagicMock()
        cursor.fetchall.return_value = [{"fullName": "Jane Doe", "clientId": 7}]
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        conn.cursor.return_value.__exit__.return_value = False
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)

        assert get_unpaid_archived_reports(cast("Config", None)) == ["Jane Doe (7)"]
        sql, params = cursor.execute.call_args[0]
        assert "r.firstReviewDone = 0" in sql
        assert "t.clientId IS NULL" in sql
        assert params == (90,)


class TestUpdateTrackingWriters:
    def test_sets_each_writer_in_one_transaction(self, monkeypatch):
        cursor = MagicMock()
        # The second client has no tracking row, so its UPDATE matches nothing.
        rowcounts = iter([1, 0])
        cursor.execute.side_effect = lambda *_args: setattr(
            cursor, "rowcount", next(rowcounts)
        )
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        conn.cursor.return_value.__exit__.return_value = False
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False
        audits = []
        logger = MagicMock()
        monkeypatch.setattr("utils.database.get_db", lambda _config: conn)
        monkeypatch.setattr("utils.database.logger", logger)
        monkeypatch.setattr(
            "utils.database.record_audit_log",
            lambda _conn, action, client_id, detail: audits.append(
                (action, client_id, detail)
            ),
        )

        update_tracking_writers(
            cast("Config", None), {1: "a@example.com", 2: "b@example.com"}
        )

        assert [c.args[1] for c in cursor.execute.call_args_list] == [
            ("a@example.com", 1),
            ("b@example.com", 2),
        ]
        assert audits == [
            ("internal.piecework.setWriter", 1, {"writerEmail": "a@example.com"}),
            ("internal.piecework.setWriter", 2, {"writerEmail": "b@example.com"}),
        ]
        conn.commit.assert_called_once()
        logger.warning.assert_called_once()
        assert "clientId 2" in logger.warning.call_args.args[0]

    def test_no_writers_skips_the_db(self, monkeypatch):
        get_db = MagicMock()
        monkeypatch.setattr("utils.database.get_db", get_db)
        update_tracking_writers(cast("Config", None), {})
        get_db.assert_not_called()


class TestGetDb:
    @pytest.fixture
    def connect(self, monkeypatch):
        connect = MagicMock()
        monkeypatch.setattr("utils.database.pymysql.connect", connect)
        monkeypatch.setattr("utils.database.time.sleep", lambda _s: None)
        return connect

    @pytest.fixture
    def config(self):
        return cast(
            Config, MagicMock(database_url="mysql://user:pass@db.example:3306/test")
        )

    @pytest.mark.parametrize(
        "code", [CR.CR_CONN_HOST_ERROR, CR.CR_SERVER_LOST, ER.CON_COUNT_ERROR]
    )
    def test_retries_until_connected(self, connect, config, code):
        conn = MagicMock()
        connect.side_effect = [pymysql.err.OperationalError(code, "blip"), conn]
        assert get_db(config) is conn

    @pytest.mark.parametrize(
        ("code", "expected_attempts"),
        [
            (CR.CR_CONN_HOST_ERROR, DB_CONNECT_ATTEMPTS),
            (ER.ACCESS_DENIED_ERROR, 1),
        ],
    )
    def test_raises_when_it_cannot_connect(
        self, connect, config, code, expected_attempts
    ):
        connect.side_effect = pymysql.err.OperationalError(code, "no")
        with pytest.raises(pymysql.err.OperationalError):
            get_db(config)
        assert connect.call_count == expected_attempts
