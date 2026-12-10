import io
from unittest.mock import MagicMock

import pytest

from utils import google
from utils.custom_types import AdminEmailInfo
from utils.google import SCOPES, col_index_to_a1, google_authenticate


class TestColIndexToA1:
    @pytest.mark.parametrize(
        ("col_index", "expected"),
        [
            (0, "A"),
            (25, "Z"),
            (26, "AA"),
            (51, "AZ"),
            (52, "BA"),
        ],
    )
    def test_col_index_to_a1(self, col_index, expected):
        assert col_index_to_a1(col_index) == expected


@pytest.fixture
def _clear_auth_cache():
    google_authenticate.cache_clear()
    yield
    google_authenticate.cache_clear()


@pytest.mark.usefixtures("_clear_auth_cache")
def test_google_authenticate_uses_this_projects_scopes_and_files(monkeypatch):
    creds = object()
    shared = MagicMock(return_value=creds)
    monkeypatch.setattr(google, "authenticate", shared)

    assert google_authenticate() is creds
    assert google_authenticate() is creds

    shared.assert_called_once_with(
        SCOPES,
        "./config/credentials.json",
        "config/token.json",
        require_exact_scopes=True,
    )


class TestGmailWrappers:
    def test_gmail_service_uses_the_bounded_builder_with_the_shared_credentials(
        self, monkeypatch
    ):
        creds = object()
        built = []
        monkeypatch.setattr(google, "google_authenticate", lambda: creds)
        monkeypatch.setattr(
            google,
            "build_google_service",
            lambda api, version, c: built.append((api, version, c)) or "service",
        )

        assert google._gmail_service() == "service"  # noqa: SLF001
        assert built == [("gmail", "v1", creds)]

    def test_send_gmail_passes_stream_attachments_as_named_bytes(self, monkeypatch):
        sent = {}

        def fake_send(service, *args, **kwargs):
            sent.update(service=service, args=args, kwargs=kwargs)
            return {"id": "m1"}

        monkeypatch.setattr(google, "_gmail_service", lambda: "service")
        monkeypatch.setattr(google.gmail, "send_email", fake_send)

        result = google.send_gmail(
            "Body",
            "Subject",
            "to@example.com",
            "from@example.com",
            cc_addr="cc@example.com",
            attachments=[
                {"stream": io.BytesIO(b"%PDF"), "filename": "report.pdf"},
                {"stream": None, "filename": "skipped.pdf"},
                {"stream": io.BytesIO(b"x"), "filename": ""},
            ],
        )

        assert result == {"id": "m1"}
        assert sent["service"] == "service"
        assert sent["args"] == ("Body", "Subject", "to@example.com", "from@example.com")
        assert sent["kwargs"]["cc_addr"] == "cc@example.com"
        assert sent["kwargs"]["attachments"] == [(b"%PDF", "report.pdf")]

    def test_send_gmail_returns_none_when_sending_fails(self, monkeypatch):
        monkeypatch.setattr(google, "_gmail_service", lambda: "service")
        monkeypatch.setattr(
            google.gmail, "send_email", MagicMock(side_effect=RuntimeError("quota"))
        )

        assert (
            google.send_gmail("Body", "Subject", "to@example.com", "from@example.com")
            is None
        )

    def test_listing_lets_api_errors_raise(self, monkeypatch):
        monkeypatch.setattr(google, "_gmail_service", lambda: "service")
        monkeypatch.setattr(
            google.gmail,
            "list_message_stubs",
            MagicMock(side_effect=RuntimeError("quota")),
        )

        with pytest.raises(RuntimeError, match="quota"):
            google.list_gmail_messages("is:unread")


class TestBuildAdminEmailReplies:
    @staticmethod
    def _info(client_factory, questionnaire_factory, status, replies) -> AdminEmailInfo:
        client = client_factory(
            client_id=1,
            questionnaires=[questionnaire_factory(status=status)],
        )
        return {
            "ignoring": [client],
            "replies": replies,
            "completed": [],
            "call": [],
            "failed": [],
            "errors": [],
        }

    def test_responded_entry_quotes_the_reply_and_escapes_html(
        self, client_factory, questionnaire_factory
    ):
        info = self._info(
            client_factory, questionnaire_factory, "RESPONDED", {"1": ["on it <b>"]}
        )
        text, html_body = google.build_admin_email(info)
        assert "Responded:" in text
        assert "Check on ignoring" not in text
        assert 'replied: "on it <b>"' in text
        assert "<em>&quot;on it &lt;b&gt;&quot;</em>" in html_body

    def test_ignoring_entry_has_its_own_section_without_a_quote(
        self, client_factory, questionnaire_factory
    ):
        info = self._info(client_factory, questionnaire_factory, "IGNORING", {})
        text, _ = google.build_admin_email(info)
        assert "Check on ignoring:" in text
        assert "Responded" not in text
        assert "replied" not in text


class TestFriendlyError:
    @pytest.mark.parametrize(
        "raw",
        [
            "HTTPConnectionPool(host='localhost', port=38365): Read timed out. (read timeout=120)",
            "HTTPSConnectionPool(host='example.com', port=443): Read timed out.",
        ],
    )
    def test_read_timeout_is_replaced(self, raw):
        assert google.friendly_error(raw) == "site failed to respond in time"

    def test_prefix_kept_and_other_text_untouched(self):
        raw = "Run failed: HTTPConnectionPool(host='localhost', port=1): Read timed out. (read timeout=120)"
        assert (
            google.friendly_error(raw) == "Run failed: site failed to respond in time"
        )
        assert google.friendly_error("portal not opened") == "portal not opened"

    def test_email_uses_friendly_text(self, client_factory):
        raw = "HTTPConnectionPool(host='localhost', port=38365): Read timed out. (read timeout=120)"
        info: AdminEmailInfo = {
            "ignoring": [],
            "replies": {},
            "completed": [],
            "call": [],
            "failed": [(client_factory(client_id=1), raw)],
            "errors": [raw],
        }
        text, html_body = google.build_admin_email(info)
        assert "HTTPConnectionPool" not in text + html_body
        assert text.count("site failed to respond in time") == 2


class TestBatchUpdatePunchList:
    def _run(self, monkeypatch, sheet_rows, updates):
        sheet = MagicMock()
        sheet.values.return_value.get.return_value.execute.return_value = {
            "values": sheet_rows
        }
        service = MagicMock()
        service.spreadsheets.return_value = sheet
        monkeypatch.setattr(google, "google_authenticate", object)
        monkeypatch.setattr(google, "build", MagicMock(return_value=service))
        config = MagicMock(punch_list_id="id", punch_list_range="Sheet1!A:Z")
        google.batch_update_punch_list(config, updates)
        return sheet.values.return_value.batchUpdate

    def test_skips_cells_that_already_match(self, monkeypatch):
        rows = [
            ["Name", "Client ID", "DA Qs Done"],
            ["A", "1", "TRUE"],
            ["B", "2", "FALSE"],
        ]
        batch = self._run(
            monkeypatch,
            rows,
            [("1", "DA Qs Done", "TRUE"), ("2", "DA Qs Done", "TRUE")],
        )
        data = batch.call_args.kwargs["body"]["data"]
        assert [d["range"] for d in data] == ["Sheet1!C3"]

    def test_makes_no_call_when_nothing_differs(self, monkeypatch):
        rows = [["Name", "Client ID", "DA Qs Done"], ["A", "1", "TRUE"]]
        batch = self._run(monkeypatch, rows, [("1", "DA Qs Done", "TRUE")])
        batch.assert_not_called()

    def test_blank_cell_is_written(self, monkeypatch):
        rows = [["Name", "Client ID", "DA Qs Done"], ["A", "1"]]
        batch = self._run(monkeypatch, rows, [("1", "DA Qs Done", "FALSE")])
        batch.assert_called_once()


def test_find_or_create_drive_folder_escapes_the_name_in_the_query():
    service = MagicMock()
    service.files().list().execute.return_value = {
        "files": [{"id": "f1", "webViewLink": "link"}]
    }

    result = google.find_or_create_drive_folder(service, "parent", "O'Brien \\ Co")

    query = service.files().list.call_args.kwargs["q"]
    assert query.startswith("name='O\\'Brien \\\\ Co' and 'parent' in parents")
    assert result == ("f1", "link")
