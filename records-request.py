import contextlib
import io
import re
from base64 import b64decode
from collections import Counter, defaultdict
from datetime import date

import pymupdf
import typer
from driftwood_common.log_format import json_log_format
from driftwood_common.timezone import now_business
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload
from loguru import logger
from selenium.common.exceptions import TimeoutException
from selenium.webdriver.common.by import By
from selenium.webdriver.common.print_page_options import PrintOptions
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.support import expected_conditions as ec
from selenium.webdriver.support.ui import WebDriverWait

from utils.custom_types import ClientFromDB, Config, RecordsContact
from utils.database import (
    diagnose_records_readiness,
    get_charter_school_names,
    get_clients_needing_records,
    log_charter_school_forms_assigned,
    update_external_record_in_db,
    update_failure_in_db,
)
from utils.google import (
    drive_query_string,
    google_authenticate,
    move_file_in_drive,
    send_gmail,
)
from utils.misc import (
    add_failure,
    add_run_log_sink,
    load_config,
    set_log_client,
)
from utils.platforms.therapyappointment import (
    CHARTER_RECEIVING,
    CHARTER_SENDING,
    STANDARD_RECEIVING,
    STANDARD_SENDING,
    assign_online_forms,
    check_and_login_ta,
    check_if_docs_signed,
    check_if_opened_portal,
    find_form_link_for_session,
    form_link_present,
    form_link_xpath,
    form_row_present,
    go_to_client,
    open_docs_and_forms,
    show_all_docs_rows,
)
from utils.progress_bar import PinnedProgressBar
from utils.records import normalize_district, resolve_school_contact
from utils.selenium import (
    initialize_selenium,
    quit_selenium,
)
from utils.task_tracker import track_task

logger.remove()
# Log through the pinned bar's sink so lines print above the bar instead of tearing it.
logger.add(
    PinnedProgressBar.log_sink,
    colorize=True,
    format="[<dim>{time:YY-MM-DD HH:mm:ss}</dim>] <level>{level: <8}</level> | <level>{message}</level>",
)

logger.add("logs/records-request.log", format=json_log_format, rotation="500 MB")

WAIT_TIMEOUT = 15  # seconds

# Charter-school consent forms are auto-assigned only for clients whose current
# session started on or after this date. Older charter-school clients were
# handled manually and their forms (if any) are the generic consent forms, so
# leave them alone. Set to the deploy date.
CHARTER_SCHOOL_FORMS_START = date(2026, 9, 3)

app = typer.Typer()


def ensure_charter_school_forms_assigned(
    driver: WebDriver, client: ClientFromDB, config: Config, *, dry_run: bool = False
) -> None:
    """Assign the charter-school consent forms to a charter-school client.

    No-op for clients whose session predates CHARTER_SCHOOL_FORMS_START (handled
    manually, left alone) or who already have the forms. Assumes the client's
    page is open in TA.
    """
    session_start = client.sessionStartedAt
    # lazy: a plain .date() on the UTC instant is close enough for a coarse
    # deploy-date gate; not worth a business-timezone conversion here.
    started_on = session_start.date() if session_start else client.addedDate
    if started_on is None or started_on < CHARTER_SCHOOL_FORMS_START:
        logger.info(
            f"{client.fullName} predates charter-school form automation "
            f"(session started {started_on}); not assigning forms."
        )
        return

    open_docs_and_forms(driver)
    missing = [
        name
        for name in (CHARTER_RECEIVING, CHARTER_SENDING)
        if not form_row_present(driver, name)
    ]
    if not missing:
        return

    if dry_run:
        logger.info(f"[DRY RUN] Would assign {missing} to {client.fullName}")
        return

    try:
        assign_online_forms(driver, missing)
    except Exception as e:
        raise RecordsRequestError(
            f"Could not assign charter-school consent forms: {e}"
        ) from e
    # qreceive.py texts the client about these forms on a later day.
    log_charter_school_forms_assigned(config, client.id, missing)


def is_blank_school(value: str) -> bool:
    """Whether an extracted school value means the form field was left empty."""
    value = value.lower().strip()
    # "Your relationship to client" is the next line on the standard form;
    # "not found" is what the charter-form extractor returns when the anchor
    # text has no value after it.
    return value in ("", "not found") or "your relationship to client" in value


class RecordsRequestError(Exception):
    """An expected consent-form/validation problem whose message is safe to surface.

    Lets the failure handler fall back to "Unhandled error" only for genuinely
    unexpected crashes, not for known human-readable failures.
    """


def download_consent_forms(
    driver: WebDriver,
    client: ClientFromDB,
    school_contacts: dict[str, RecordsContact],
    charter_school_names: set[str],
    config: Config,
    *,
    dry_run: bool = False,
) -> bool:
    """Navigates to Docs & Forms and saves consent forms as PDFs."""
    creds = google_authenticate()

    service = build("drive", "v3", credentials=creds)

    logger.debug("Checking if files already exist...")
    check_filename = f"{client.firstName} {client.lastName} {client.dob.strftime('%m%d%Y')} Receiving.pdf"
    prev_receive = file_exists(service, check_filename, config.records_folder_id)
    check_filename = f"{client.firstName} {client.lastName} {client.dob.strftime('%m%d%Y')} Sending.pdf"
    prev_send = file_exists(service, check_filename, config.records_folder_id)

    if prev_receive or prev_send:
        logger.warning(
            f"Files already exist for {client.firstName} {client.lastName}, skipping download."
        )
        return True

    logger.info("Navigating to Docs & Forms...")

    # Charter-school clients sign the "Charter School ..." consent forms; the
    # standard forms only ever name a public district. Never request records
    # for a charter-school client until those forms are available.
    use_charter_forms = client.charterSchool
    if use_charter_forms and not form_link_present(driver, CHARTER_RECEIVING):
        if form_row_present(driver, CHARTER_RECEIVING) or form_row_present(
            driver, CHARTER_SENDING
        ):
            # Assigned but not yet completed: retry on a later run like any
            # other unsigned document, instead of surfacing a hard failure.
            raise Exception("docs not signed")
        # Stored as the failure reason and shown as a badge, so keep it short.
        # Older charter-school clients are not assigned these forms automatically.
        raise RecordsRequestError(
            "Charter school release forms not assigned in TherapyAppointment"
        )
    receiving_link = CHARTER_RECEIVING if use_charter_forms else STANDARD_RECEIVING
    sending_link = CHARTER_SENDING if use_charter_forms else STANDARD_SENDING

    receiving_stream, receiving_filename, receiving_school, receiving_drive_file = (
        save_document_as_pdf(
            driver,
            service,
            receiving_link,
            client,
            config,
            is_charter=use_charter_forms,
            dry_run=dry_run,
        )
    )
    sending_stream, sending_filename, sending_school, sending_drive_file = (
        save_document_as_pdf(
            driver,
            service,
            sending_link,
            client,
            config,
            is_charter=use_charter_forms,
            dry_run=dry_run,
        )
    )

    sending_school = sending_school.lower().strip()
    receiving_school = receiving_school.lower().strip()

    if is_blank_school(sending_school):
        raise RecordsRequestError("No school found on consent to send")

    if is_blank_school(receiving_school):
        raise RecordsRequestError("No school found on consent to receive")

    if sending_school != receiving_school:
        logger.warning(
            f"School on Sending, {sending_school}, is not the same as school on Receiving, {receiving_school}"
        )
        raise RecordsRequestError("District on receive does not match district on send")

    canonical_sending, school_contact = resolve_school_contact(
        sending_school, school_contacts
    )

    if not school_contact:
        raise RecordsRequestError(
            f"School found, {sending_school}, has no email address assigned."
        )

    form_is_charter = normalize_district(canonical_sending) in charter_school_names

    if client.charterSchool:
        # Signed the Charter School consent forms. The school they entered must
        # be a known charter school; a public district here means the referral
        # flag and the form disagree, so leave it for manual review.
        if not form_is_charter:
            raise RecordsRequestError(
                f"Client is marked charter school but the consent form school "
                f"({sending_school}) is not a known charter school. Request "
                f"records manually."
            )
        logger.info(
            f"Consent form names charter school {canonical_sending!r}; "
            "skipping public-district match."
        )
    else:
        # Standard forms only name public districts; check against the DB.
        if client.schoolDistrict is None:
            raise RecordsRequestError(
                "Client has no school district in DB, cannot verify if they are the same."
            )
        db_district = normalize_district(client.schoolDistrict)
        if normalize_district(canonical_sending) != db_district:
            raise RecordsRequestError(
                f"School district on consent form does not match client's school district in DB, form is {sending_school}, DB is {db_district}."
            )

    default_request_line = "Please send the most recent IEP, any Evaluation Reports, and any Reevaluation Review information.\n\nIf the child is currently undergoing evaluation, please provide the date of the Consent for Evaluation."
    request_line = client.pendingRequestMessage or default_request_line
    message_text = f"Re: Student: {client.firstName} {client.lastName}\nDate of Birth: {client.dob.strftime('%m/%d/%Y')}\n\nPlease find Consent to Release of Information attached for the above referenced student. {request_line}\n\nPlease reply to this email or fax us at 843-594-0110.\n\nThank you for your time!"

    attachments = [
        {"stream": receiving_stream, "filename": receiving_filename},
        {"stream": sending_stream, "filename": sending_filename},
    ]

    if school_contact.fax:
        logger.info("Fax number found, creating and prepending cover sheet...")
        fax_cover_stream, fax_cover_filename = create_fax_cover_sheet(
            client, request_line
        )
        if fax_cover_stream and fax_cover_filename:
            attachments.insert(
                0,
                {"stream": fax_cover_stream, "filename": fax_cover_filename},
            )

    if dry_run:
        logger.info(
            f"[DRY RUN] Would email {school_contact.email}: {message_text}\n"
            f"Attachments: {[a['filename'] for a in attachments]}"
        )
        logger.info(
            "[DRY RUN] Would move uploaded files to sent folder and mark record as requested."
        )
        return False

    send_gmail(
        message_text=message_text,
        subject=f"Re: Student: {client.firstName} {client.lastName}",
        to_addr=school_contact.email,
        from_addr="records@driftwoodeval.com",
        attachments=attachments,
    )

    try:
        move_file_in_drive(
            service,
            receiving_drive_file["id"],
            config.sent_records_folder_id,
        )
        move_file_in_drive(
            service,
            sending_drive_file["id"],
            config.sent_records_folder_id,
        )
    except Exception:
        logger.exception("Error moving files to sent folder")
        return False

    update_external_record_in_db(
        config, client.id, now_business(config.business_timezone).date()
    )

    return False


def upload_pdf_from_driver(
    driver: WebDriver,
    service,
    filename: str,
    folder_id: str,
    *,
    is_charter: bool = False,
    dry_run: bool = False,
) -> tuple[io.BytesIO, str, str, dict]:
    """Prints page as PDF (in memory) and uploads to Drive."""
    pdf_options = PrintOptions()
    pdf_options.orientation = "portrait"

    pdf_base64 = driver.print_page(pdf_options)

    pdf_bytes = b64decode(pdf_base64)
    pdf_stream = io.BytesIO(pdf_bytes)

    school = extract_school_name(pdf_stream, is_charter)

    if dry_run:
        logger.info(f"[DRY RUN] Would upload {filename} to Drive folder {folder_id}")
        return pdf_stream, filename, school, {}

    file_metadata = {
        "name": filename,
        "parents": [folder_id],
    }
    media = MediaIoBaseUpload(pdf_stream, mimetype="application/pdf")

    uploaded_file = (
        service.files()
        .create(body=file_metadata, media_body=media, fields="id, webViewLink")
        .execute()
    )

    return pdf_stream, filename, school, uploaded_file


def extract_school_name(pdf_stream: io.BytesIO, is_charter: bool = False) -> str:
    """Extract the school name a client entered on a consent form.

    Standard forms label the field "School District"; the charter-school forms
    put it after "To be provided to:". Returns the normalized name, or
    "Not Found" if the anchor text has nothing usable after it.
    """
    pdf_stream.seek(0)

    doc = pymupdf.open(stream=pdf_stream, filetype="pdf")

    full_text = ""
    for page in doc:
        text = page.get_text()
        if isinstance(text, str):
            full_text += text

    doc.close()

    # Reset stream position to 0 so it can be uploaded to Drive later
    pdf_stream.seek(0)

    if is_charter:
        # lazy: assumes the charter-school forms render "To be provided to:"
        # immediately above (or beside) the entered school name. Widen the
        # anchor if a real form prints it differently.
        m = re.search(r"To be provided to:?\s*\r?\n?(.+)", full_text)
        candidate = m.group(1).strip() if m else ""
        return normalize_district(candidate) if candidate else "Not Found"

    match = None
    if "School District" in full_text:
        after_match = re.search(r"School District\r?\n(.+)", full_text)
        before_match = re.search(r"(.+)\r?\nSchool District", full_text)

        cand_after = after_match.group(1).strip() if after_match else None
        cand_before = before_match.group(1).strip() if before_match else None

        if cand_after and "self" not in cand_after.lower():
            match = cand_after
        elif cand_before:
            match = cand_before
        elif cand_after:
            match = cand_after

    if match:
        return normalize_district(match)
    return "Not Found"


def save_document_as_pdf(
    driver: WebDriver,
    service,
    link_text: str,
    client: ClientFromDB,
    config: Config,
    *,
    is_charter: bool = False,
    dry_run: bool = False,
) -> tuple[io.BytesIO, str, str, dict]:
    """Helper function to find, print, and save a single document."""
    logger.info(f"Opening {link_text}...")
    wait = WebDriverWait(driver, WAIT_TIMEOUT)

    stream = io.BytesIO()
    stream_name = ""
    school = "Not Found"
    drive_file = {}

    try:
        # check_if_docs_signed already navigated into Docs & Forms (and, for
        # the second document in a pair, driver.back() below lands us back on
        # the same table), so no need to click into it again here.
        wait.until(
            ec.presence_of_element_located((By.XPATH, form_link_xpath(link_text)))
        )
        document_link = find_form_link_for_session(
            driver, link_text, client.sessionStartedAt
        )
        document_link.click()

        wait.until(
            ec.visibility_of_element_located(
                (By.XPATH, "//*[contains(text(), 'authorize')]")
            )
        )

        doc_type = "Receiving" if "Receiving" in link_text else "Sending"

        filename = f"{client.firstName} {client.lastName} {client.dob.strftime('%m%d%Y')} {doc_type}.pdf"

        logger.info(f"Saving {filename}...")
        stream, stream_name, school, drive_file = upload_pdf_from_driver(
            driver,
            service,
            filename,
            config.records_folder_id,
            is_charter=is_charter,
            dry_run=dry_run,
        )

    except Exception as e:
        logger.error(
            f"Could not find or load document: {link_text} "
            f"({type(e).__name__}: {e}) at {driver.current_url}"
        )
        raise Exception("docs not signed") from e
    finally:
        # Go back to the Docs & Forms list, which may come back collapsed
        driver.back()
        with contextlib.suppress(TimeoutException):
            show_all_docs_rows(driver)

    return stream, stream_name, school, drive_file


def file_exists(service, filename, folder_id):
    """Helper function to check if a file exists in Drive."""
    query = f"name = '{drive_query_string(filename)}' and '{folder_id}' in parents and trashed = false"
    results = (
        service.files()
        .list(q=query, spaces="drive", fields="files(id, name)", pageSize=1)
        .execute()
    )

    files = results.get("files", [])
    if files:
        return files[0]["id"]  # return the ID of the first matching file
    return None


def create_fax_cover_sheet(
    client: ClientFromDB,
    request_line: str,
) -> tuple[io.BytesIO, str] | tuple[None, None]:
    """Create a fax cover sheet from a template, appending text to labels."""
    try:
        doc = pymupdf.open("templates/Fax Records.pdf")
        page = doc[0]

        def append_text(search_term, text_to_append):
            text_instances = page.search_for(search_term)
            for inst in text_instances:
                page.insert_text(
                    (inst.x1, inst.y0 + 10),
                    f" {text_to_append}",
                    fontsize=11,
                    fontname="helv",
                )

        append_text("Student-", client.fullName)

        append_text("Date of Birth-", client.dob.strftime("%m/%d/%Y"))

        # Replace the baked-in request text with the dynamic request_line
        redact_rect = pymupdf.Rect(61.0, 252.0, 532.0, 321.0)
        page.add_redact_annot(redact_rect)
        page.apply_redactions()

        text_rect = pymupdf.Rect(61.0, 252.0, 532.0, 359.0)
        page.insert_textbox(text_rect, request_line, fontsize=11, fontname="helv")

        pdf_stream = io.BytesIO(doc.tobytes())
        doc.close()
        pdf_stream.seek(0)

        filename = f"Fax Cover for {client.fullName}.pdf"
        return pdf_stream, filename

    except Exception as e:
        logger.error(f"Error creating fax cover sheet: {e}")
        return None, None


@app.command()
def main(
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Go through matching and downloading without sending emails or saving to Drive.",
    ),
    client_filter: str = typer.Option(
        None, "--client", help="Process only this client, by ID or full name"
    ),
    debug_client: str = typer.Option(
        None,
        "--debug-client",
        help="Report why a client is not ready for records (by ID or name), then exit",
    ),
):
    """Main function to run the automation script."""
    services, config = load_config()

    if debug_client:
        checks = diagnose_records_readiness(config, debug_client)
        blocked = any(status == "FAIL" for status, _ in checks)
        for status, message in checks:
            log = logger.error if status == "FAIL" else logger.info
            log(f"{status:<4} {message}")
        logger.info(
            "Result: NOT ready for records (see FAIL lines above)"
            if blocked
            else "Result: ready (client would be picked up by a records-request run)"
        )
        return

    school_contacts = config.records_emails
    school_contacts = {k.lower(): v for k, v in school_contacts.items()}

    charter_school_names = get_charter_school_names(config)

    clients_to_process = get_clients_needing_records(config)

    if client_filter:
        if client_filter.isdigit():
            clients_to_process = [
                c for c in clients_to_process if str(c.id) == client_filter
            ]
        else:
            clients_to_process = [
                c
                for c in clients_to_process
                if c.fullName.lower() == client_filter.lower()
            ]
        if not clients_to_process:
            logger.critical(f"No client matching '{client_filter}' needs records.")
            return

    if not clients_to_process:
        logger.critical("No clients found.")
        return

    logger.info(f"Found {len(clients_to_process)} new clients to process.")

    with (
        track_task(
            config, "records_request", "Processing records requests", exclusive=False
        ) as task,
        PinnedProgressBar(len(clients_to_process), success_label="requested") as bar,
    ):
        if task is None:
            logger.info(
                "Skipping run: a previous records request run is still in progress."
            )
            return

        today = now_business(config.business_timezone).date()
        new_success_count = 0
        new_failure_count = 0
        failure_reason_counts: Counter[str] = Counter()
        failure_reason_clients: defaultdict[str, list[dict]] = defaultdict(list)
        total_clients = len(clients_to_process)

        driver = initialize_selenium()
        driver.maximize_window()

        try:
            check_and_login_ta(driver, services, first_time=True)
            for i, client in enumerate(clients_to_process, start=1):
                set_log_client(client.id)
                task.progress(i, total_clients)
                bar.advance_to(i)
                asd_adhd = client.asdAdhd or "Unknown"
                client_name = client.fullName

                if go_to_client(driver, services, str(client.id)):
                    update_failure_in_db(
                        config=config,
                        client_id=client.id,
                        reason="unable to find client",
                        da_eval="Records",
                        resolved=True,
                    )
                    try:
                        if not check_if_opened_portal(driver):
                            raise Exception("portal not opened")

                        if client.charterSchool:
                            ensure_charter_school_forms_assigned(
                                driver, client, config, dry_run=dry_run
                            )

                        if not check_if_docs_signed(driver):
                            raise Exception("docs not signed")

                        skipped = download_consent_forms(
                            driver,
                            client,
                            school_contacts,
                            charter_school_names,
                            config,
                            dry_run=dry_run,
                        )
                        if skipped:
                            bar.mark_notice()
                        else:
                            new_success_count += 1
                            bar.mark_sent()

                    except Exception as e:
                        logger.error(
                            f"An error occurred while processing {client_name}: {e}"
                        )
                        reason = str(e)
                        add_to_sheet = True

                        if reason in ["portal not opened", "docs not signed"]:
                            add_to_sheet = False
                            error = reason
                        elif isinstance(e, RecordsRequestError):
                            error = reason
                        else:
                            error = f"Unhandled error for {client_name}"

                        add_failure(
                            config=config,
                            client_id=client.id,
                            error=error,
                            failed_date=today,
                            add_to_sheet=add_to_sheet,
                            full_name=client_name,
                            asd_adhd=asd_adhd,
                            daeval="Records",
                        )
                        new_failure_count += 1
                        bar.mark_failed()
                        failure_reason_counts[error] += 1
                        failure_reason_clients[error].append(
                            {"hash": client.hash, "name": client_name}
                        )

                else:
                    add_failure(
                        config=config,
                        client_id=client.id,
                        error="unable to find client",
                        failed_date=today,
                        full_name=client_name,
                        asd_adhd=asd_adhd,
                        daeval="Records",
                    )
                    new_failure_count += 1
                    bar.mark_failed()
                    failure_reason_counts["unable to find client"] += 1
                    failure_reason_clients["unable to find client"].append(
                        {"hash": client.hash, "name": client_name}
                    )
            set_log_client(None)
        finally:
            logger.debug("Closing WebDriver.")
            quit_selenium(driver)

        email_verb = "would be sent (dry run)" if dry_run else "sent"
        logger.info(
            f"Downloads complete. Success: {new_success_count}, Failed: {new_failure_count}\n\n{new_success_count} email(s) {email_verb}."
        )
        task.set_summary(
            {
                "requested": new_success_count,
                "failed": new_failure_count,
                "errors": {
                    reason: {
                        "count": count,
                        "clients": failure_reason_clients.get(reason, []),
                    }
                    for reason, count in failure_reason_counts.items()
                },
            }
        )


if __name__ == "__main__":
    add_run_log_sink("records-request")
    app()
