import html
import mimetypes
import re
import time
from collections.abc import Sequence
from datetime import date
from functools import cache
from pathlib import Path
from typing import Any

import pandas as pd
from driftwood_common import gmail
from driftwood_common.google_auth import authenticate
from driftwood_common.google_service import build_google_service
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
from loguru import logger

from utils.custom_types import (
    AdminEmailInfo,
    ClientWithQuestionnaires,
    Config,
)
from utils.database import get_most_recent_failure
from utils.questionnaires import get_most_recent_not_done

SCOPES = [
    "https://www.googleapis.com/auth/gmail.modify",
    "https://www.googleapis.com/auth/calendar.readonly",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


@cache
def google_authenticate():
    """Authenticate with Google using the credentials in ./config/credentials.json (obtained from Google Cloud Console) and ./config/token.json (user-specific).

    If the credentials are not valid, the user is prompted to log in. A
    headless host (the qreceive container) raises instead, to be retried once a
    human has refreshed config/token.json. The credentials are then saved to
    ./config/token.json for the next run. Returns the authenticated credentials.
    """
    return authenticate(
        SCOPES,
        "./config/credentials.json",
        "config/token.json",
        require_exact_scopes=True,
    )


def _gmail_service():
    """A Gmail service with a request timeout, using the authenticated credentials."""
    return build_google_service("gmail", "v1", google_authenticate())


def send_gmail(
    message_text: str,
    subject: str,
    to_addr: str,
    from_addr: str,
    *,
    cc_addr: str | None = None,
    html: str | None = None,
    attachments: list[dict[str, Any]] | None = None,
):
    """Send an email using the Gmail API.

    Parameters:
        message_text (str): The text of the message
        subject (str): The subject of the message
        to_addr (str): The recipient's email address, can be a comma-separated list
        from_addr (str): The sender's email address
        cc_addr (Optional[str]): The CC recipient's email address, can be a comma-separated list (optional)
        html (Optional[str]): The HTML version of the message (optional)
        attachments (Optional[list[dict]]): A list of attachments, where each attachment is a dict with "stream" and "filename" keys (optional)

    Returns Gmail's response, or None if sending failed.
    """
    shared_attachments = [
        (attachment["stream"].getvalue(), attachment["filename"])
        for attachment in attachments or []
        if attachment.get("stream") and attachment.get("filename")
    ]

    try:
        return gmail.send_email(
            _gmail_service(),
            message_text,
            subject,
            to_addr,
            from_addr,
            cc_addr=cc_addr,
            html=html,
            attachments=shared_attachments,
        )
    except Exception:
        logger.exception("Failed to send email")
        return None


def list_gmail_messages(
    query: str | None = None,
    label_ids: Sequence[str] | None = None,
    max_results: int = 50,
) -> list[dict]:
    """List Gmail message id stubs matching a Gmail search query.

    Paginates until max_results is reached. Returns the raw {"id", "threadId"}
    stubs; use get_gmail_message() to fetch full content.
    """
    return gmail.list_message_stubs(_gmail_service(), query, label_ids, max_results)


def get_gmail_message(message_id: str) -> dict:
    """Fetch and parse a single Gmail message by id.

    Returns a dict with subject, from, to, date, snippet, body_text, body_html.
    """
    return gmail.get_message(_gmail_service(), message_id)


def mark_gmail_message_read(message_id: str) -> None:
    """Remove the UNREAD label from a Gmail message."""
    gmail.mark_read(_gmail_service(), message_id)


PEARSON_VERIFICATION_QUERY = (
    'to:ratingscales@driftwoodeval.com subject:"Pearson Verification Code Requested"'
)
MHS_VERIFICATION_QUERY = 'from:customerservice@mhs.com subject:"is your code"'


def _parse_verification_code(message: dict, label_pattern: str) -> str | None:
    """Pull the numeric code from an email.

    Prefers the number after label_pattern (e.g. "verification code is"), then
    falls back to the first standalone 6-digit number.
    """
    text = message["body_text"] or message["snippet"] or ""
    match = re.search(rf"{label_pattern}:?\s*(\d+)", text, re.IGNORECASE)
    if not match:
        match = re.search(r"\b\d{6}\b", text)
    if not match:
        return None
    return match.group(1) if match.re.groups else match.group(0)


def _get_verification_code(
    service: str,
    query: str,
    label_pattern: str,
    *,
    after_epoch: int | None,
    max_wait: int,
    poll_interval: int,
) -> str | None:
    """Find the newest message matching query, mark it read, and return its code.

    The code arrives a few seconds after the login form asks for it, so when
    after_epoch is given this polls (up to max_wait seconds) for a message newer
    than that timestamp instead of returning a stale code.
    """
    if after_epoch is not None:
        query = f"{query} after:{after_epoch}"

    deadline = time.monotonic() + max_wait
    while True:
        messages = list_gmail_messages(query=query, max_results=1)
        if messages:
            message = get_gmail_message(messages[0]["id"])
            mark_gmail_message_read(message["id"])
            code = _parse_verification_code(message, label_pattern)
            if code:
                logger.info(f"{service} verification code: {code}")
                return code
            logger.error(f"Could not parse verification code from {service} email.")
            return None
        if after_epoch is None or time.monotonic() >= deadline:
            logger.error(f"No {service} verification code email found.")
            return None
        time.sleep(poll_interval)


def get_pearson_verification_code(
    after_epoch: int | None = None,
    max_wait: int = 90,
    poll_interval: int = 5,
) -> str | None:
    """Fetch the Pearson (QGlobal) 2FA verification code from Gmail.

    Mirrors the logic in ../winnonah.
    """
    return _get_verification_code(
        "Pearson",
        PEARSON_VERIFICATION_QUERY,
        "verification code is",
        after_epoch=after_epoch,
        max_wait=max_wait,
        poll_interval=poll_interval,
    )


def get_mhs_verification_code(
    after_epoch: int | None = None,
    max_wait: int = 90,
    poll_interval: int = 5,
) -> str | None:
    """Fetch the MHS 2FA verification code from Gmail."""
    return _get_verification_code(
        "MHS",
        MHS_VERIFICATION_QUERY,
        "verification code",
        after_epoch=after_epoch,
        max_wait=max_wait,
        poll_interval=poll_interval,
    )


def build_admin_email(email_info: AdminEmailInfo) -> tuple[str, str]:
    """Builds an email to admin based on the grouped clients.

    Parameters:
        email_info (AdminEmailInfo): The grouped clients

    Returns:
        tuple[str, str]: A tuple of the text and HTML versions of the email message
    """
    email_text = ""
    email_html = ""

    if email_info["errors"]:
        email_text += (
            "Errors:\n"
            + "\n".join([f"- {error}" for error in email_info["errors"]])
            + "\n\n"
        )
        email_html += (
            "<h2>Errors</h2><ul><li>"
            + "</li><li>".join(error for error in email_info["errors"])
            + "</li></ul>"
        )

    if email_info["completed"]:
        email_text += (
            "Download:\n"
            + "\n".join([f"- {client.fullName}" for client in email_info["completed"]])
            + "\n\n"
        )
        email_html += (
            "<h2>Download</h2><ul><li>"
            + "</li><li>".join(client.fullName for client in email_info["completed"])
            + "</li></ul>"
        )
    # `ignoring` holds both IGNORING and RESPONDED clients; show them separately.
    responded = [
        c
        for c in email_info["ignoring"]
        if any(q["status"] == "RESPONDED" for q in c.questionnaires)
    ]
    responded_ids = {c.id for c in responded}
    ignoring = [c for c in email_info["ignoring"] if c.id not in responded_ids]

    def reply_quote(client: ClientWithQuestionnaires) -> str:
        texts = email_info["replies"].get(str(client.id), [])
        return " | ".join(f'"{text}"' for text in texts)

    for title, group in (("Check on ignoring", ignoring), ("Responded", responded)):
        if not group:
            continue
        email_text += (
            f"{title}:\n"
            + "\n".join(
                f"- {c.fullName}"
                + (f" replied: {reply_quote(c)}" if reply_quote(c) else "")
                for c in group
            )
            + "\n\n"
        )
        email_html += (
            f"<h2>{title}</h2><ul><li>"
            + "</li><li>".join(
                html.escape(c.fullName)
                + (
                    f" replied: <em>{html.escape(reply_quote(c))}</em>"
                    if reply_quote(c)
                    else ""
                )
                for c in group
            )
            + "</li></ul>"
        )
    if email_info["failed"]:
        email_text += (
            "Failed to message:\n"
            + "\n".join(
                [f"- {item[0].fullName} ({item[1]})" for item in email_info["failed"]]
            )
            + "\n\n"
        )
        email_html += (
            "<h2>Failed to message</h2><ul><li>"
            + "</li><li>".join(
                f"{item[0].fullName} ({item[1]})" for item in email_info["failed"]
            )
            + "</li></ul>"
        )
    if email_info["call"]:
        call_clients_data = []
        for client in email_info["call"]:
            most_recent = (
                get_most_recent_not_done(client)
                if isinstance(client, ClientWithQuestionnaires)
                else get_most_recent_failure(client)
            )
            if most_recent:
                call_clients_data.append((client, most_recent))

        def _post_eval_note(client: Any, most_recent: Any) -> str:
            if (
                isinstance(client, ClientWithQuestionnaires)
                and most_recent["status"] == "POSTEVAL_PENDING"
            ):
                return ", post-eval"
            return ""

        email_text += (
            "Call:\n"
            + "\n".join(
                [
                    f"- {client.fullName} (sent on {(most_recent['sent'] and most_recent['sent'].strftime('%m/%d')) or 'unknown date'}, reminded {str(most_recent['reminded']) + ' times' if most_recent else 'unknown number of times'}{_post_eval_note(client, most_recent)})"
                    if isinstance(client, ClientWithQuestionnaires)
                    else f"- {client.fullName} ({most_recent['reason'].capitalize()} on {most_recent['failedDate'].strftime('%m/%d')}, reminded {str(most_recent['reminded']) + ' times'})"
                    for client, most_recent in call_clients_data
                ]
            )
            + "\n\n"
        )
        email_html += (
            "<h2>Call</h2><ul><li>"
            + "</li><li>".join(
                f"{client.fullName} (sent on {(most_recent['sent'] and most_recent['sent'].strftime('%m/%d')) or 'unknown date'}, reminded {str(most_recent['reminded']) + ' times' if most_recent else 'unknown number of times'}{_post_eval_note(client, most_recent)})"
                if isinstance(client, ClientWithQuestionnaires)
                else f"{client.fullName} ({most_recent['reason'].capitalize()} on {most_recent['failedDate'].strftime('%m/%d')}, reminded {str(most_recent['reminded']) + ' times'})"
                for client, most_recent in call_clients_data
            )
            + "</li></ul>"
        )
    return email_text.rstrip("\n") + "\n", email_html


def get_punch_list(config: Config):
    """Downloads the punch list and returns it as a pandas DataFrame.

    Returns:
        pandas.DataFrame: A DataFrame containing the punch list data.
    """
    creds = google_authenticate()

    try:
        service = build("sheets", "v4", credentials=creds)

        sheet = service.spreadsheets()
        result = (
            sheet.values()
            .get(
                spreadsheetId=config.punch_list_id,
                range=config.punch_list_range,
            )
            .execute()
        )
        values = result.get("values", [])

        if values:
            df = pd.DataFrame(values[1:], columns=values[0])

            # Rename the first column to "Client Name"
            df = df.rename(columns={df.columns[0]: "Client Name"})

            # Select only the columns we need
            df = df[
                [
                    "Client Name",
                    "Client ID",
                    "For",
                    "Language",
                    "DA Qs Needed",
                    "DA Qs Sent",
                    "EVAL Qs Needed",
                    "EVAL Qs Sent",
                    "Evaluator",
                    "Assigned to OR added to report writing folder",
                    "Billed?",
                    "AJP Review Done/Hold for payroll",
                    "MCS Review Needed",
                ]
            ]

            # Drop any rows where the "Client ID" column is empty
            df = df[df["Client ID"].notna() & df["Client ID"].str.len().astype(bool)]

            # The may have IDs as "C" + zero-padded 9 digits (e.g. C000012345);
            # strip that down to the bare numeric ID used everywhere else in the codebase.
            df["Client ID"] = df["Client ID"].apply(
                lambda client_id: re.sub(r"^C?0*", "", client_id)
            )

            # Rebuild the "Human Friendly ID" — this is how TherapyAppointment displays
            # client IDs, and other platforms (qglobal, mhs, wps) are searched using it.
            df["Human Friendly ID"] = df["Client ID"].apply(
                lambda client_id: f"C{client_id.zfill(9)}"
            )

            return df
    except Exception:
        logger.exception("Failed to download punch list")


def col_index_to_a1(col_index):
    """Converts a zero-based column index to A1 notation."""
    column_letter = ""
    while col_index >= 0:
        remainder = col_index % 26
        column_letter = chr(ord("A") + remainder) + column_letter

        # Spreadsheet columns are base-26 with no zero digit (A, B, ... Z, AA, ...),
        # so the extra -1 corrects for the standard divmod carry assuming a zero digit.
        col_index = (col_index // 26) - 1

    return column_letter


def update_punch_list(
    config: Config, id_for_search: str, update_header: str, new_value: str
):
    """Updates the Punch List sheet with the given value.

    Args:
        config: The application configuration.
        id_for_search: The ID to search for in the Punch List.
        update_header: The header of the column to update.
        new_value: The new value to write to the cell.

    Raises:
        Exception: If anything goes wrong.
    """
    creds = google_authenticate()

    try:
        service = build("sheets", "v4", credentials=creds)
        sheet = service.spreadsheets()
        result = (
            sheet.values()
            .get(
                spreadsheetId=config.punch_list_id,
                range=config.punch_list_range,
            )
            .execute()
        )
        values = result.get("values", [])

        row_number = None
        for i, row in enumerate(values):
            if row and row[1] == id_for_search:
                row_number = i + 1  # Spreadsheets are 1-indexed
                break

        update_column = None
        for i, header in enumerate(values[0]):
            if header == update_header:
                update_column = col_index_to_a1(i)
                break

        if row_number is not None and update_column is not None:
            sheet_name = config.punch_list_range.split("!")[0]
            update_range = f"{sheet_name}!{update_column}{row_number}"
            body = {"values": [[new_value]]}
            result = (
                sheet.values()
                .update(
                    spreadsheetId=config.punch_list_id,
                    range=update_range,
                    valueInputOption="USER_ENTERED",
                    body=body,
                )
                .execute()
            )
            logger.success(f"Updated {update_column} for {id_for_search} in Punch List")
        else:
            logger.error(f"{id_for_search} not found in Punch List")
    except Exception:
        logger.exception("Failed to update Punch List")


def _cell_text(
    values: list[list[str]], row_index: int, headers: list[str], header: str
) -> str:
    """Returns the cell's current text, uppercased and trimmed ("" when blank)."""
    row = values[row_index]
    col = headers.index(header)
    return row[col].strip().upper() if col < len(row) else ""


def batch_update_punch_list(
    config: Config,
    updates: list[tuple[str, str, str]],
):
    """Update multiple cells in the Punch List in a single API call.

    Cells that already hold the new value are skipped.

    Args:
        config: App config.
        updates: List of (id_for_search, column_header, new_value) tuples.
    """
    if not updates:
        return

    creds = google_authenticate()
    service = build("sheets", "v4", credentials=creds)
    sheet = service.spreadsheets()

    result = (
        sheet.values()
        .get(spreadsheetId=config.punch_list_id, range=config.punch_list_range)
        .execute()
    )
    values = result.get("values", [])
    if not values:
        return

    headers = values[0]
    sheet_name = config.punch_list_range.split("!")[0]

    row_map = {row[1]: i + 1 for i, row in enumerate(values) if len(row) > 1}
    col_map = {header: col_index_to_a1(i) for i, header in enumerate(headers)}

    data = []
    for id_for_search, header, new_value in updates:
        row_number = row_map.get(id_for_search)
        col_letter = col_map.get(header)
        if row_number is not None and col_letter is not None:
            if _cell_text(values, row_number - 1, headers, header) == new_value.upper():
                continue
            data.append(
                {
                    "range": f"{sheet_name}!{col_letter}{row_number}",
                    "values": [[new_value]],
                }
            )
        else:
            logger.debug(
                f"batch_update_punch_list: {id_for_search!r} / {header!r} not found, skipping"
            )

    if data:
        (
            sheet.values()
            .batchUpdate(
                spreadsheetId=config.punch_list_id,
                body={"valueInputOption": "USER_ENTERED", "data": data},
            )
            .execute()
        )
        logger.success(f"Batch updated {len(data)} cells in Punch List")


def add_to_failure_sheet(
    config: Config,
    client_id: int,
    error: str,
    failed_date: date,
    full_name: str,
    *,
    asd_adhd: str | None = None,
    daeval: str | None = None,
    questionnaires_needed: list[str] | None = None,
    questionnaires_generated: list[dict[str, str]] | None = None,
):
    """Adds the given failed client to the failure sheet."""
    creds = google_authenticate()

    try:
        service = build("sheets", "v4", credentials=creds)
        sheet = service.spreadsheets()
        body = {
            "values": [
                [
                    client_id,
                    asd_adhd,
                    daeval,
                    error,
                    str(failed_date),
                    full_name,
                    ", ".join(questionnaires_needed or []),
                ]
            ]
        }

        if questionnaires_generated:
            for q in questionnaires_generated:
                body["values"][0].extend([str(q.get("type")), str(q.get("link"))])

        sheet.values().append(
            spreadsheetId=config.failed_sheet_id,
            range="failures!A1:Z",
            body=body,
            valueInputOption="USER_ENTERED",
        ).execute()

    except Exception:
        logger.exception("Failed to add to failure sheet")


def find_or_create_drive_folder(service, parent_folder_id: str, folder_name: str):
    """Finds an existing folder or creates a new one inside the parent folder and returns its ID and webViewLink."""
    try:
        query = f"name='{folder_name}' and '{parent_folder_id}' in parents and mimeType='application/vnd.google-apps.folder' and trashed=false"
        response = (
            service.files()
            .list(q=query, spaces="drive", fields="files(id, webViewLink)")
            .execute()
        )
        files = response.get("files", [])

        if files:
            return files[0]["id"], files[0].get("webViewLink")

        file_metadata = {
            "name": folder_name,
            "mimeType": "application/vnd.google-apps.folder",
            "parents": [parent_folder_id],
        }
        folder = (
            service.files()
            .create(body=file_metadata, fields="id, webViewLink")
            .execute()
        )
        logger.success(f"Created new Drive folder '{folder_name}'.")
        return folder.get("id"), folder.get("webViewLink")

    except Exception:
        logger.exception("An unexpected error occurred in Drive folder search/creation")
        return None, None


def upload_file_to_drive(
    file_path: Path, base_folder_id: str, subfolder: str | None = None
) -> tuple[str | None, str | None]:
    """Uploads a file to Google Drive in the specified folder, returning the file's and folder's web view links."""

    def _get_filetype(filepath: Path) -> str:
        try:
            mimetype, _ = mimetypes.guess_type(filepath)
            return mimetype or "application/octet-stream"
        except FileNotFoundError:
            return "File not found"
        except Exception as e:
            return f"Error: {e}"

    creds = google_authenticate()

    try:
        service = build("drive", "v3", credentials=creds)
    except Exception:
        logger.exception("Skipping Drive upload: Could not build Drive service")
        return None, None

    target_folder_id = base_folder_id
    folder_link = None
    if subfolder:
        subfolder_id, subfolder_link = find_or_create_drive_folder(
            service, base_folder_id, subfolder
        )
        if subfolder_id:
            target_folder_id = subfolder_id
            folder_link = subfolder_link
        else:
            logger.warning(
                f"Failed to create/find Drive subfolder for '{subfolder}'. Uploading to base folder."
            )

    file_metadata = {"name": file_path.name, "parents": [target_folder_id]}
    media = MediaFileUpload(file_path, mimetype=_get_filetype(file_path))

    try:
        file = (
            service.files()
            .create(body=file_metadata, media_body=media, fields="id,webViewLink")
            .execute()
        )
        file_link = file.get("webViewLink")
        logger.success(f"File uploaded successfully to Drive: {file_link}")
        return file_link, folder_link
    except Exception:
        logger.exception("An unexpected error occurred during Drive upload.")
        return None, None


def move_file_in_drive(service, file_id: str, dest_folder_id: str):
    """Move a file from one folder to another in Google Drive."""
    file = service.files().get(fileId=file_id, fields="parents").execute()
    previous_parents = ",".join(file.get("parents"))

    file = (
        service.files()
        .update(
            fileId=file_id,
            addParents=dest_folder_id,
            removeParents=previous_parents,
            fields="id, parents",
        )
        .execute()
    )
