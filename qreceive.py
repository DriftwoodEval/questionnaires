import json
import sys
import traceback
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

import typer
from dateutil.relativedelta import relativedelta
from driftwood_common.holidays import no_text_holiday
from driftwood_common.log_format import json_log_format
from driftwood_common.quo import InvalidPhoneNumberError
from driftwood_common.quo_client import NotEnoughCreditsError
from driftwood_common.timezone import now_business, utc_to_business
from loguru import logger
from selenium.webdriver.remote.webdriver import WebDriver

from utils.custom_types import (
    AdminEmailInfo,
    ClientFromDB,
    ClientWithQuestionnaires,
    Config,
    FailedClientFromDB,
    Questionnaire,
    Services,
    validate_questionnaires,
)
from utils.database import (
    get_clients_to_text_about_charter_school_forms,
    get_most_recent_eval_appointment_dates,
    get_most_recent_failure,
    get_previous_clients,
    get_questionnaire_rules,
    get_recent_referral_phone_numbers,
    get_reminder_overrides,
    get_reminder_settings,
    get_reminder_templates,
    get_saved_response_texts,
    get_sent_referral_client_ids,
    has_requested_records_date,
    log_charter_school_forms_texted,
    log_questionnaire_msg,
    log_referral_msg,
    log_referral_msg_not_sent,
    save_response_text,
    update_failure_in_db,
    update_questionnaires_in_db,
)
from utils.google import (
    batch_update_punch_list,
    build_admin_email,
    send_gmail,
)
from utils.messages import (
    CHARTER_SCHOOL_FORMS_MESSAGE,
    REFERRAL_MESSAGE,
    REMINDER_STAGES,
    infer_reminder_progress,
    render_reminder_message,
    resolve_reminder_variant,
)
from utils.misc import add_run_log_sink, check_distance, load_config, set_log_client
from utils.platforms.therapyappointment import (
    check_if_docs_signed,
    check_if_opened_portal,
    go_to_client,
    resend_portal_invite,
)
from utils.questionnaires import (
    PENDING_STATUSES,
    all_questionnaires_done,
    check_batteries,
    check_if_ignoring,
    check_questionnaires,
    filter_inactive_and_not_pending,
    get_most_recent_not_done,
)
from utils.quo import Quo, phone_key
from utils.selenium import (
    initialize_selenium,
)
from utils.slack import send_slack_alert
from utils.task_tracker import track_task

logger.remove()
logger.add(
    sys.stdout,
    format="[<dim>{time:YY-MM-DD HH:mm:ss}</dim>] <level>{level: <8}</level> | <level>{message}</level>",
)

logger.add("logs/qreceive.log", format=json_log_format, rotation="500 MB")

# In-memory capture of this run's warnings and errors, so the failure-alert email
# (see the finally block in run) can carry the relevant log lines inline.
_captured_logs: list[str] = []
logger.add(
    _captured_logs.append,
    level="WARNING",
    format="[{time:YY-MM-DD HH:mm:ss}] {level: <8} | {message}",
)

app = typer.Typer()

PENDING_EMAIL_PATH = Path("logs/pending_email.json")
# A phone number that got the referral message within this many days is not
# texted again for another client. Matches the referral lookback window.
REFERRAL_PHONE_LOOKBACK_DAYS = 10


def _serialize_email_info(email_info: AdminEmailInfo) -> dict:
    """Turn an AdminEmailInfo (holding live pydantic client objects) into plain JSON.

    Used to persist a run's results to PENDING_EMAIL_PATH between cron invocations,
    since qreceive runs multiple times a day but only emails admins once (see
    _save_pending_email). Each client is tagged with "_type" so
    _deserialize_email_info knows which pydantic model to rebuild it as.
    """

    def serialize_client(
        client: ClientWithQuestionnaires | FailedClientFromDB | ClientFromDB,
    ) -> dict:
        if isinstance(client, FailedClientFromDB):
            return {"_type": "failed", **client.model_dump(mode="json")}
        if isinstance(client, ClientWithQuestionnaires):
            return {"_type": "with_q", **client.model_dump(mode="json")}
        return {"_type": "client", **client.model_dump(mode="json")}

    return {
        "ignoring": [c.model_dump(mode="json") for c in email_info["ignoring"]],
        "replies": email_info["replies"],
        "completed": [c.model_dump(mode="json") for c in email_info["completed"]],
        "call": [serialize_client(c) for c in email_info["call"]],
        "failed": [
            {"client": serialize_client(item[0]), "reason": item[1]}
            for item in email_info["failed"]
        ],
        "errors": email_info["errors"],
    }


def _deserialize_email_info(data: dict) -> AdminEmailInfo:
    """Inverse of _serialize_email_info: rebuilds pydantic clients from the "_type" tag."""

    def deserialize_call_client(
        d: dict,
    ) -> ClientWithQuestionnaires | FailedClientFromDB:
        d = dict(d)
        t = d.pop("_type")
        if t == "failed":
            return FailedClientFromDB.model_validate(d)
        return ClientWithQuestionnaires.model_validate(d)

    def deserialize_failed_client(
        d: dict,
    ) -> ClientWithQuestionnaires | FailedClientFromDB | ClientFromDB:
        d = dict(d)
        t = d.pop("_type")
        if t == "failed":
            return FailedClientFromDB.model_validate(d)
        if t == "client":
            return ClientFromDB.model_validate(d)
        return ClientWithQuestionnaires.model_validate(d)

    return {
        "ignoring": [
            ClientWithQuestionnaires.model_validate(c) for c in data["ignoring"]
        ],
        "replies": data.get("replies", {}),
        "completed": [
            ClientWithQuestionnaires.model_validate(c) for c in data["completed"]
        ],
        "call": [deserialize_call_client(c) for c in data["call"]],
        "failed": [
            (deserialize_failed_client(item["client"]), item["reason"])
            for item in data["failed"]
        ],
        "errors": data["errors"],
    }


def _drop_stale_clients(
    info: AdminEmailInfo,
    current: Mapping[int, ClientWithQuestionnaires],
    unresolved_failures: Collection[int],
) -> None:
    """Remove clients from the email lists who no longer belong there.

    Queued runs hold a snapshot from when they ran. By send time a client may have
    gone inactive, been moved back to PENDING, or had a failure resolved, so check
    the current DB state. `current` only contains active clients. "ignoring" also
    needs a current IGNORING/RESPONDED status, and "call" only drops inactive
    clients. A "failed" entry backed by a DB failure (FailedClientFromDB) must still
    have an unresolved failure; other entries (no phone number, undelivered text)
    only drop inactive clients.
    """
    info["ignoring"] = [
        c
        for c in info["ignoring"]
        if c.id in current and check_if_ignoring(current[c.id])
    ]
    info["call"] = [c for c in info["call"] if c.id in current]
    info["failed"] = [
        (c, reason)
        for c, reason in info["failed"]
        if c.id in current
        and (not isinstance(c, FailedClientFromDB) or c.id in unresolved_failures)
    ]


def _merge_email_infos(infos: list[AdminEmailInfo]) -> AdminEmailInfo:
    """Combine the accumulated non-1pm runs' results with the 1pm run's before emailing.

    De-dupes by client ID (a client could show up in multiple runs' results) and drops
    anyone who ended up "completed" from the "call" list, since a later run may have
    resolved what an earlier run flagged.
    """
    merged: AdminEmailInfo = {
        "ignoring": [],
        "replies": {},
        "completed": [],
        "call": [],
        "failed": [],
        "errors": [],
    }
    seen_ignoring: set[int] = set()
    seen_completed: set[int] = set()
    seen_call: set[int] = set()
    seen_failed: set[int] = set()
    seen_errors: set[str] = set()

    for info in infos:
        for client in info["ignoring"]:
            if client.id not in seen_ignoring:
                seen_ignoring.add(client.id)
                merged["ignoring"].append(client)
        for client_id, texts in info["replies"].items():
            merged["replies"].setdefault(client_id, texts)
        for client in info["completed"]:
            if client.id not in seen_completed:
                seen_completed.add(client.id)
                merged["completed"].append(client)
        for client in info["call"]:
            if client.id not in seen_call:
                seen_call.add(client.id)
                merged["call"].append(client)
        for item in info["failed"]:
            if item[0].id not in seen_failed:
                seen_failed.add(item[0].id)
                merged["failed"].append(item)
        for error in info["errors"]:
            if error not in seen_errors:
                seen_errors.add(error)
                merged["errors"].append(error)

    # A client in "completed" has finished their objectives; remove them from "call"
    merged["call"] = [c for c in merged["call"] if c.id not in seen_completed]

    return merged


def _save_pending_email(email_info: AdminEmailInfo) -> None:
    """Append this run's results to the on-disk queue, to be emailed at the next 1pm run."""
    existing = _load_pending_email()
    runs = [*existing, email_info]
    PENDING_EMAIL_PATH.write_text(
        json.dumps({"runs": [_serialize_email_info(r) for r in runs]}, indent=2)
    )
    logger.info(f"Queued email content for 1pm send ({len(runs)} run(s) accumulated)")


def _load_pending_email() -> list[AdminEmailInfo]:
    """Load the queued results from prior non-1pm runs since the last successful email."""
    if not PENDING_EMAIL_PATH.exists():
        return []
    try:
        data = json.loads(PENDING_EMAIL_PATH.read_text())
        return [_deserialize_email_info(r) for r in data.get("runs", [])]
    except Exception as e:
        logger.warning(f"Failed to load pending email queue: {e}")
        return []


# Failure reasons the client can act on, so the only ones worth texting about.
REMINDABLE_FAILURE_REASONS = ("portal not opened", "docs not signed")

# Once Quo says it's out of credits, no later send this run is attempted.
QUO_CREDITS_ERROR = "Quo API needs more credits to send messages."

# Each worker polls one message at a time, at most about once a second, which
# keeps delivery checks under Quo's 10 calls per second.
DELIVERY_CHECK_WORKERS = 4

# Per kind of text: (name used in logs, reason shown to staff when undelivered).
DELIVERY_LABELS = {
    "reminder": ("message", "Did not deliver within timeout"),
    "referral": ("referral msg", "New referral: did not deliver within timeout"),
    "forms": (
        "charter-school forms msg",
        "Charter-school forms: did not deliver within timeout",
    ),
}


def out_of_credits(email_info: AdminEmailInfo) -> bool:
    return QUO_CREDITS_ERROR in email_info["errors"]


def text_clients(
    quo: Quo,
    email_info: AdminEmailInfo,
    numbers_sent: list[str],
    clients: Sequence[ClientFromDB | ClientWithQuestionnaires],
    message: str,
    *,
    phone_number: str,
    what: str = "message",
    label: str = "",
    user_blame: str | None = None,
) -> str | None:
    """Sends one text covering `clients` and returns its Quo message id.

    On failure, records why against every client and returns None. `label`
    prefixes the failure reasons shown to staff (e.g. "New referral").
    """

    def fail(reason: str) -> None:
        text = f"{label}: {reason}" if label else reason[:1].upper() + reason[1:]
        email_info["failed"].extend((c, text) for c in clients)

    try:
        sent = quo.send_text(
            message, phone_number, user_blame=user_blame, mark_done=True
        )
    except InvalidPhoneNumberError as e:
        for c in clients:
            logger.error(f"Invalid phone number for {c.fullName}: {e}")
        fail(f"invalid phone number: {phone_number}")
        return None
    except NotEnoughCreditsError:
        logger.critical(
            "Aborting all further message sends due to insufficient credits."
        )
        if not out_of_credits(email_info):
            email_info["errors"].append(QUO_CREDITS_ERROR)
        return None

    if not sent or "id" not in sent:
        for c in clients:
            logger.error(f"Failed to send {what} to {c.fullName}")
        fail("failed to send text request")
        return None

    numbers_sent.append(phone_number)
    return sent["id"]


def report_deliveries(
    config: Config,
    quo: Quo,
    deliveries: list[tuple[ClientFromDB | ClientWithQuestionnaires, str, str]],
    email_info: AdminEmailInfo,
) -> None:
    """Waits for each (client, message id, kind) text to deliver and records the ones that didn't.

    Clients who shared one text share its message id, so each id is polled
    once and its result applies to all of them.
    """
    message_ids = list(dict.fromkeys(message_id for _, message_id, _ in deliveries))
    logger.info(f"Starting status check for {len(message_ids)} message(s).")
    with ThreadPoolExecutor(max_workers=DELIVERY_CHECK_WORKERS) as executor:
        delivered = dict(
            zip(
                message_ids,
                executor.map(quo.check_text_delivered, message_ids),
                strict=True,
            )
        )

    for client, message_id, kind in deliveries:
        set_log_client(client.id)
        what, undelivered_reason = DELIVERY_LABELS[kind]
        if not delivered[message_id]:
            logger.error(
                f"Failed to deliver {what} to {client.fullName} ({message_id})"
            )
            email_info["failed"].append((client, undelivered_reason))
            continue
        logger.success(f"Delivered {what} to {client.fullName} ({message_id})")
        if kind == "forms":
            try:
                log_charter_school_forms_texted(config, client.id, message_id)
            except Exception as e:
                logger.error(
                    f"Failed to log charter-school forms msg for {client.fullName}: {e}"
                )
    set_log_client(None)


def sync_punch_list(
    config: Config,
    updates: list[tuple[str, str, str]],
    email_info: AdminEmailInfo,
) -> None:
    """Write the battery columns to the punch list, reporting a failure without raising.

    The columns are worked out again from the DB on every run, so a failed sync
    only leaves the sheet out of date until the next one.
    """
    try:
        batch_update_punch_list(config, updates)
    except Exception as e:
        logger.exception("Failed to sync the punch list, the next run will retry")
        email_info["errors"].append(
            f"Failed to sync the punch list, the next run will retry: {type(e).__name__}: {e}"
        )


def battery_updates(
    clients: Iterable[ClientWithQuestionnaires],
    rules: list[dict],
    eval_dates: dict[int, date],
    *,
    verbose: bool = False,
) -> list[tuple[str, str, str]]:
    """Punch list (client id, column, value) cells for the DA/EVAL Qs Done/Sent
    columns. A battery with no applicable rule is left out."""
    updates: list[tuple[str, str, str]] = []
    for client in clients:
        (da_sent, eval_sent), (da_done, eval_done) = check_batteries(
            client, rules, verbose, eval_dates.get(client.id)
        )
        for column, value in (
            ("DA Qs Done", da_done),
            ("EVAL Qs Done", eval_done),
            ("DA Qs Sent", da_sent),
            ("EVAL Qs Sent", eval_sent),
        ):
            if value is not None:
                updates.append((str(client.id), column, str(value).upper()))
    return updates


def build_failure_message(
    config: Config, reason: str, client_count: int = 1
) -> str | None:
    """Builds a message to be sent to the client for the given failure reason.

    `client_count` is how many clients this one text covers (siblings sharing a
    phone number); more than one adds a count in place of names.
    """
    who = (
        ""
        if client_count == 1
        else f" for the {client_count} clients you're responsible for"
    )
    if reason == "portal not opened":
        return f"Hi, this is {config.name} from Driftwood Evaluation Center. We noticed you haven't accessed the patient portal, TherapyAppointment{who} as of yet. I resent the invite through email. We won't be able to move ahead with scheduling the appointment until this is done. Please let us know if you have any questions or need assistance. Thank you."
    if reason == "docs not signed":
        return f'This is {config.name} from Driftwood Evaluation Center. We see that you signed into your portal at portal.therapyappointment.com but you didn\'t complete the Forms under the "Forms" section{who}. Please sign back in, navigate to the Forms section, and complete the forms not marked as "Completed" to move forward with the evaluation process. Thank you!'

    return None


def reconcile_reminders_from_history(
    config: Config,
    quo: Quo,
    client: ClientWithQuestionnaires,
    most_recent_q: Questionnaire,
    *,
    templates: dict[tuple[int, str], str],
    overrides: dict[tuple[int, date, int], str],
    dry_run: bool,
) -> bool:
    """Catches the stored reminder count up with the reminders Quo shows we already sent.

    The stage is read from which reminder template each text fits, not from how
    many texts went out, and the stored count and last-reminded date are only
    ever raised, never lowered. Returns True when the stored state changed.
    """
    if most_recent_q["reminded"] >= len(REMINDER_STAGES) or not client.phoneNumber:
        return False

    sent_texts = quo.get_sent_texts(client.phoneNumber, since=most_recent_q["sent"])
    stage_overrides = {
        stage: message
        for (client_id, batch_sent, stage), message in overrides.items()
        if client_id == client.id and batch_sent == most_recent_q["sent"]
    }
    progress = infer_reminder_progress(sent_texts, templates, stage_overrides)
    if progress is None or progress[0] <= most_recent_q["reminded"]:
        return False

    reminded, last_sent = progress
    last_reminded = utc_to_business(last_sent, config.business_timezone).date()
    logger.warning(
        f"Quo history shows {client.fullName} already got reminder stage {reminded} on {last_reminded}, "
        f"but the stored count is {most_recent_q['reminded']}. Raising it."
    )
    for q in client.questionnaires:
        if q["status"] not in PENDING_STATUSES:
            continue
        q["reminded"] = max(q["reminded"], reminded)
        if q["lastReminded"] is None or q["lastReminded"] < last_reminded:
            q["lastReminded"] = last_reminded
    if not dry_run:
        update_questionnaires_in_db(config, [client])
    return True


RECENT_REMINDER_DAYS = 3


def sent_reminder_recently(
    quo: Quo,
    config: Config,
    client: ClientWithQuestionnaires,
    most_recent_q: Questionnaire,
    message: str,
    *,
    templates: dict[tuple[int, str], str],
    settings: dict,
    override: str | None,
    distance: int,
    today: date,
    also_for: Sequence[ClientWithQuestionnaires] = (),
) -> bool:
    """Whether Quo shows we already sent this reminder within the last few days.

    The text changes from day to day ("sent on 01/01 (5 days ago)", the
    deadline date), so it is re-rendered as it would have read on each of
    the last few days and each version is compared with what we actually sent.
    """
    if not client.phoneNumber:
        return False
    recent_texts = {
        " ".join(text.split())
        for text, _ in quo.get_sent_texts(
            client.phoneNumber, since=today - timedelta(days=RECENT_REMINDER_DAYS)
        )
    }
    for days_ago in range(RECENT_REMINDER_DAYS + 1):
        # Before the questionnaires were sent there was nothing to remind about.
        if days_ago > distance:
            break
        rendered = (
            message
            if days_ago == 0
            else render_reminder_message(
                templates,
                settings,
                config,
                client,
                most_recent_q=most_recent_q,
                distance=distance - days_ago,
                override=override,
                days_ago=days_ago,
                also_for=also_for,
            )
        )
        if rendered and " ".join(rendered.split()) in recent_texts:
            return True
    return False


def mark_questionnaires_reminded(client: ClientWithQuestionnaires) -> None:
    """Counts one more reminder sent today against the client's pending questionnaires."""
    for q in client.questionnaires:
        if q["status"] in PENDING_STATUSES:
            q["reminded"] += 1
            q["lastReminded"] = now_business().date()


def should_send_reminder(
    reminded_count: int, last_reminded_distance: int, settings: dict
) -> bool:
    """Checks if a reminder should be sent to the client, based on the last reminder distance."""
    reminder_schedule = {
        0: 0,  # Initial message (same day)
        1: settings["stage2OffsetDays"],
        2: settings["stage3OffsetDays"],
    }

    expected_day = reminder_schedule.get(reminded_count)
    if expected_day is not None and last_reminded_distance >= expected_day:
        logger.debug(
            f"Reminder should be sent because client has been reminded {reminded_count} times, and it has been {last_reminded_distance} days since the last reminder"
        )
        return True
    return False


def check_failures(
    config: Config,
    services: Services,
    driver: WebDriver,
    failed_clients: dict[int, FailedClientFromDB],
    progress_callback: Callable[[int, int], None] | None = None,
):
    """Checks the failures of clients and updates them in the database."""
    logger.debug("Checking on failures for clients")
    # Matches the "too young for asd"/"too young for adhd" failure reasons below:
    # ASD questionnaires require the client to be at least 2, ADHD at least 5.
    two_years_ago = now_business().date() - relativedelta(years=2)
    five_years_ago = now_business().date() - relativedelta(years=5)

    total = len(failed_clients)
    for done, (client_id, client) in enumerate(failed_clients.items(), start=1):
        set_log_client(client_id)
        # Both portal checks read the same client page, so open it once.
        if any(f["reason"] in REMINDABLE_FAILURE_REASONS for f in client.failure):
            go_to_client(driver, services, str(client_id))
        for failure_data in client.failure:
            reason = failure_data["reason"]
            is_resolved = False

            if reason == "portal not opened":
                is_resolved = check_if_opened_portal(driver)

            elif reason == "docs not signed":
                age = (
                    relativedelta(now_business().date(), client.dob).years
                    if client.dob is not None
                    else None
                )
                is_resolved = check_if_docs_signed(driver, age=age)

            elif reason == "too young for asd" and client.dob is not None:
                is_resolved = client.dob < two_years_ago

            elif reason == "too young for adhd" and client.dob is not None:
                is_resolved = client.dob < five_years_ago

            elif reason == "District on receive does not match district on send":
                is_resolved = has_requested_records_date(
                    config, client_id, client.sessionStartedAt
                )

            if is_resolved:
                update_failure_in_db(config, client_id, reason, resolved=True)
                logger.info(f"Resolved failure for {client.fullName}")
            else:
                update_failure_in_db(config, client_id, reason)

        if progress_callback:
            progress_callback(done, total)
    set_log_client(None)


def send_failure_reminders(
    config: Config,
    services: Services,
    quo: Quo,
    *,
    driver: WebDriver | None,
    pending_failures: dict[tuple[str, str], list[tuple[FailedClientFromDB, int]]],
    numbers_sent: list[str],
    messages_sent: list,
    email_info: AdminEmailInfo,
    send_texts: bool,
    dry_run: bool,
    today_business: date,
) -> None:
    """Sends one failure reminder text per (phone number, reason) group of due clients."""
    for (phone_number, reason), due in pending_failures.items():
        if out_of_credits(email_info):
            break
        group = due
        names = " and ".join(c.fullName for c, _ in group)
        if phone_number in numbers_sent:
            logger.warning(f"Already messaged {names} at {phone_number} today")
            continue

        message = build_failure_message(config, reason, len(group))
        # Redundant failsafe to super ensure we don't text people a message that just says "None"
        if not message:
            logger.error(f"Failed to build message for {names}")
            continue

        # Quo already has this exact text from today: an earlier run
        # sent it but never recorded it. Record it now instead of
        # texting again.
        if (send_texts or dry_run) and quo.has_sent_message(
            phone_number, message, since=today_business
        ):
            logger.warning(
                f"Quo history shows {names} already got this failure reminder today, recording it instead of resending"
            )
            numbers_sent.append(phone_number)
            if send_texts:
                for c, reminded_count in group:
                    update_failure_in_db(
                        config,
                        c.id,
                        reason,
                        reminded=reminded_count + 1,
                        last_reminded=now_business().date(),
                    )
            continue

        if reason == "portal not opened":
            resent = []
            for c, reminded_count in group:
                set_log_client(c.id)
                if not send_texts:
                    logger.info(
                        f"[DRY RUN] Would resend portal invite for {c.fullName}"
                    )
                    resent.append((c, reminded_count))
                    continue
                try:
                    assert driver is not None
                    resend_portal_invite(driver, services, str(c.id))
                    resent.append((c, reminded_count))
                except Exception as e:
                    logger.error(f"Failed to resend invite for {c.fullName}: {e}")
                    email_info["failed"].append(
                        (
                            c,
                            "Failed to resend invite (possibly never initially invited?)",
                        )
                    )
            set_log_client(None)
            if not resent:
                continue
            if len(resent) != len(group):
                # Say how many clients the text covers now.
                group = resent
                names = " and ".join(c.fullName for c, _ in group)
                rebuilt = build_failure_message(config, reason, len(group))
                if not rebuilt:
                    continue
                message = rebuilt

        if not send_texts:
            logger.info(f"[DRY RUN] Would text {names} ({phone_number}):\n{message}")
            continue

        message_id = text_clients(
            quo,
            email_info,
            numbers_sent,
            [c for c, _ in group],
            message,
            phone_number=phone_number,
        )
        if message_id is None:
            continue

        for c, reminded_count in group:
            set_log_client(c.id)
            messages_sent.append((c, message_id, "reminder"))
            # Quo accepted the text, so it counts as sent whether or not
            # delivery is confirmed. Undelivered texts are reported to staff.
            update_failure_in_db(
                config,
                c.id,
                reason,
                reminded=reminded_count + 1,
                last_reminded=now_business().date(),
            )
            try:
                log_questionnaire_msg(
                    config,
                    c.id,
                    message_id,
                    is_failure_reminder=True,
                    failure_reason=reason,
                )
            except Exception as log_err:
                logger.error(f"Failed to log automated message: {log_err}")
        set_log_client(None)


def is_reminder_hour(now: datetime) -> bool:
    return now.hour == 13


def is_referral_hour(now: datetime) -> bool:
    return now.weekday() in (0, 1, 2, 3) and now.hour == 10


def texts_to_send(
    now: datetime, *, force_send: bool, dry_run: bool
) -> tuple[bool, bool]:
    """Whether a run at business-local `now` sends (reminders, referral texts).

    Nothing is sent on a no-text holiday, even with force_send.
    """
    if dry_run or no_text_holiday(now):
        return False, False
    return is_reminder_hour(now) or force_send, is_referral_hour(now) or force_send


@app.command()
def main(
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Run without sending texts, updating the punch list, or writing reminder state to the DB.",
    ),
    skip_failures: bool = typer.Option(
        False,
        "--skip-failures",
        help="Skip checking on and sending reminders for failures; only process questionnaire completion.",
    ),
    force_send: bool = typer.Option(
        False,
        "--force-send",
        help="Send texts regardless of the current time (bypasses the 1pm-only window).",
    ),
    debug_batteries: bool = typer.Option(
        False,
        "--debug-batteries",
        help="Show detailed battery sent/done analysis for every client and exit. No changes made.",
    ),
    sync_batteries: bool = typer.Option(
        False,
        "--sync-batteries",
        help="Only update the DA/EVAL Qs Sent/Done columns on the punch list. No texts or questionnaire checks.",
    ),
):
    """Main function for qreceive.py."""
    if sync_batteries or debug_batteries:
        services, config = load_config()
        rules = get_questionnaire_rules(config)
        eval_dates = get_most_recent_eval_appointment_dates(config)
        clients_raw, _ = get_previous_clients(config, failed=False)
        clients_with_qs = validate_questionnaires(clients_raw)
        if sync_batteries:
            logger.info(f"Syncing battery columns for {len(clients_with_qs)} clients")
            sync_updates = battery_updates(clients_with_qs.values(), rules, eval_dates)
            batch_update_punch_list(config, sync_updates)
            logger.info(f"Updated {len(sync_updates)} cell(s) on the punch list")
            return
        logger.info(
            f"Analyzing battery state for {len(clients_with_qs)} clients (verbose)"
        )
        sync_preview = battery_updates(
            clients_with_qs.values(), rules, eval_dates, verbose=True
        )
        logger.info(
            f"Punch list sync preview: {len(sync_preview)} cell(s) would change:"
        )
        for cid, col, val in sync_preview:
            logger.info(f"  client {cid}: {col} = {val}")
        return

    services, config = load_config()

    # qreceive is cron-run multiple times a day, but texts/admin emails should
    # only go out once daily; the 1pm business-local run is the designated
    # send window. Referral messages instead go out Monday-Thursday at 10am
    # business-local. Other runs still check/update status, just without
    # notifying anyone.
    now = now_business(config.business_timezone)
    start_hour = now.hour
    is_send_time = is_reminder_hour(now)
    is_referral_send_time = is_referral_hour(now)
    holiday = no_text_holiday(now)
    send_texts, send_referral_texts = texts_to_send(
        now, force_send=force_send, dry_run=dry_run
    )

    if dry_run:
        logger.warning(
            "DRY RUN - no texts, punch list updates, or reminder DB writes will occur."
        )
    if holiday:
        logger.warning(
            f"Automated texts are not sent on {holiday}, even with --force-send. They go out on the next send day."
        )
    if not is_send_time and not force_send and not dry_run:
        logger.info(
            f"Current hour is {start_hour}; texts will not be sent outside the 1pm window. Use --force-send to override."
        )
    if not is_referral_send_time and not force_send and not dry_run:
        logger.info(
            "Not a Monday-Thursday 10am run; referral messages will not be sent. Use --force-send to override."
        )
    if force_send and not holiday:
        logger.warning("--force-send active: sending texts regardless of time.")
    if skip_failures:
        logger.warning("SKIP FAILURES - failure checks and reminders will be skipped.")

    task_label = (
        "Questionnaire reminders"
        if is_send_time or force_send
        else "Checking questionnaires"
    )
    with track_task(config, "questionnaire_reminders", task_label) as task:
        if task is None:
            logger.info(
                "Skipping run: a previous questionnaire reminders run is still in progress."
            )
            return

        quo = Quo(config, services)
        rules = get_questionnaire_rules(config)
        eval_dates = get_most_recent_eval_appointment_dates(config)
        reminder_settings = get_reminder_settings(config)
        reminder_templates = get_reminder_templates(config)
        reminder_overrides = get_reminder_overrides(config)
        email_info: AdminEmailInfo = {
            "ignoring": [],
            "replies": {},
            "failed": [],
            "call": [],
            "completed": [],
            "errors": [],
        }

        try:
            clients, failed_clients = get_previous_clients(config, True)
            if clients is None:
                logger.critical("Failed to get previous clients")
                raise RuntimeError("Failed to get previous clients")

            clients = validate_questionnaires(clients)
            all_clients_with_qs = dict(clients)  # unfiltered, used for end-of-run sync
            clients = filter_inactive_and_not_pending(clients)

            email_info["completed"], email_info["errors"] = check_questionnaires(
                config,
                clients,
                services,
                dry_run=dry_run,
                progress_callback=task.progress,
            )

            driver = None
            if not skip_failures:
                driver = initialize_selenium()
                check_failures(
                    config,
                    services,
                    driver,
                    failed_clients,
                    progress_callback=task.progress,
                )

            clients, failed_clients = get_previous_clients(config, failed=True)
            all_clients_raw = dict(clients)

            # (client, Quo message id, kind) per text sent, checked for delivery
            # at the end of the run. Kind is a DELIVERY_LABELS key.
            messages_sent: list[
                tuple[ClientFromDB | ClientWithQuestionnaires, str, str]
            ] = []
            numbers_sent: list[str] = []
            # Failure reminders due this run, by (phone number, reason), so clients
            # sharing a number get one text that says how many clients it covers.
            pending_failures: dict[
                tuple[str, str], list[tuple[FailedClientFromDB, int]]
            ] = {}
            pending_reminders: dict[
                str, list[tuple[ClientWithQuestionnaires, Questionnaire, str | None]]
            ] = {}
            today_business = now_business(config.business_timezone).date()

            completed_ids = {c.id for c in email_info["completed"]}
            if failed_clients and not skip_failures:
                for client in failed_clients.values():
                    set_log_client(client.id)
                    if any(
                        failure["reason"] in REMINDABLE_FAILURE_REASONS
                        for failure in client.failure
                    ):
                        if client.language != "English":
                            logger.info(
                                f"{client.fullName} doesn't speak English, skipping"
                            )
                            continue
                        if client.note and "app.pandadoc.com" in str(client.note):
                            logger.info(
                                f"{client.fullName} likely doesn't speak English, skipping"
                            )
                            continue

                        most_recent_failure = get_most_recent_failure(
                            client, REMINDABLE_FAILURE_REASONS
                        )
                        if not most_recent_failure:
                            logger.warning(
                                f"{client.fullName} has no unresolved failures, skipping"
                            )
                            continue

                        if client.autismStop:
                            logger.warning(
                                f"{client.fullName} has autism stop, skipping"
                            )
                            continue

                        if client.pause:
                            logger.warning(
                                f"{client.fullName} has been paused, skipping"
                            )
                            continue

                        reason = most_recent_failure["reason"]
                        reminded_count = most_recent_failure["reminded"]
                        last_reminded = most_recent_failure["lastReminded"]

                        if last_reminded is not None:
                            last_reminded_distance = check_distance(last_reminded)
                        else:
                            last_reminded_distance = 0

                        logger.info(
                            f"{client.fullName} has failure {reason}, checking if they should be reminded"
                        )

                        if not client.phoneNumber:
                            logger.warning(f"{client.fullName} has no phone number")
                            email_info["failed"].append((client, "No phone number"))
                            continue

                        # 3 reminders sent and 3+ days of silence since the last one: hand
                        # off to a human to call instead of texting a 4th time.
                        if (
                            reminded_count == 3
                            and last_reminded_distance >= 3
                            and client.id not in completed_ids
                        ):
                            email_info["call"].append(client)
                            update_failure_in_db(
                                config,
                                client.id,
                                reason,
                                reminded=reminded_count + 1,
                                last_reminded=now_business().date(),
                            )

                        elif reminded_count < 3 and should_send_reminder(
                            reminded_count,
                            last_reminded_distance,
                            reminder_settings,
                        ):
                            pending_failures.setdefault(
                                (client.phoneNumber, reason), []
                            ).append((client, reminded_count))
                set_log_client(None)

                send_failure_reminders(
                    config,
                    services,
                    quo,
                    driver=driver,
                    pending_failures=pending_failures,
                    numbers_sent=numbers_sent,
                    messages_sent=messages_sent,
                    email_info=email_info,
                    send_texts=send_texts,
                    dry_run=dry_run,
                    today_business=today_business,
                )

            if clients:
                clients = validate_questionnaires(clients)
                for client in clients.values():
                    set_log_client(client.id)
                    done = all_questionnaires_done(client)

                    if check_if_ignoring(client):
                        logger.warning(f"{client.fullName} is being ignored.")
                        email_info["ignoring"].append(client)
                        continue

                    if any(client.fullName in error for error in email_info["errors"]):
                        logger.warning(f"{client.fullName} has an error, skipping")
                        continue

                    if client.autismStop:
                        logger.warning(f"{client.fullName} has autism stop, skipping")
                        continue

                    if client.pause:
                        logger.warning(f"{client.fullName} has been paused, skipping")
                        continue

                    if not done:
                        most_recent_q = get_most_recent_not_done(client)
                        if not most_recent_q or not most_recent_q["sent"]:
                            logger.warning(
                                f"{client.fullName} has no pending questionnaires with dates, skipping"
                            )
                            continue
                        distance = check_distance(most_recent_q["sent"])
                        last_reminded = most_recent_q.get("lastReminded")
                        if last_reminded is not None:
                            last_reminded_distance = check_distance(last_reminded)
                        else:
                            last_reminded_distance = 0

                        logger.info(
                            f"{client.fullName} had questionnaire sent on {most_recent_q['sent']} and isn't done"
                        )

                        if not client.phoneNumber:
                            logger.warning(f"{client.fullName} has no phone number")
                            email_info["failed"].append((client, "No phone number"))
                            continue

                        if (send_texts or dry_run) and reconcile_reminders_from_history(
                            config,
                            quo,
                            client,
                            most_recent_q,
                            templates=reminder_templates,
                            overrides=reminder_overrides,
                            dry_run=dry_run,
                        ):
                            reconciled_last_reminded = most_recent_q["lastReminded"]
                            if reconciled_last_reminded is not None:
                                last_reminded_distance = check_distance(
                                    reconciled_last_reminded
                                )

                        already_messaged = client.phoneNumber in numbers_sent

                        if already_messaged:
                            logger.warning(
                                f"Already messaged {client.fullName} at {client.phoneNumber} today"
                            )

                        if (
                            most_recent_q["reminded"] == 3
                            and last_reminded_distance
                            >= reminder_settings["escalationSilenceDays"]
                        ):
                            email_info["call"].append(client)

                        elif (
                            most_recent_q["reminded"] < 3
                            and not already_messaged
                            and client.phoneNumber
                            and client.language == "English"
                            and should_send_reminder(
                                most_recent_q["reminded"],
                                last_reminded_distance,
                                reminder_settings,
                            )
                        ):
                            # Only a reply to our latest text counts, not one
                            # we already followed up on with an earlier reminder.
                            last_text_date = (
                                most_recent_q.get("lastReminded")
                                or most_recent_q["sent"]
                            )
                            if most_recent_q["reminded"] == 2 and last_text_date:
                                replies = quo.get_replies_to_last_text(
                                    client.phoneNumber, since=last_text_date
                                )
                                # A saved reply was already seen; staff may have
                                # reset the client to Pending, so don't flip again.
                                if replies and replies[0] in get_saved_response_texts(
                                    config, client.id
                                ):
                                    logger.info(
                                        f"{client.fullName}'s reply was already seen by staff; sending final reminder"
                                    )
                                elif replies:
                                    logger.info(
                                        f"{client.fullName} has replied since our last reminder; skipping final reminder, setting questionnaires to RESPONDED"
                                    )
                                    for q in client.questionnaires:
                                        if q["status"] in PENDING_STATUSES:
                                            q["status"] = "RESPONDED"
                                    if not dry_run:
                                        update_questionnaires_in_db(config, [client])
                                        save_response_text(
                                            config, client.id, replies[0]
                                        )
                                    else:
                                        logger.info(
                                            f"[DRY RUN] Would set {client.fullName}'s questionnaires to RESPONDED"
                                        )
                                    email_info["ignoring"].append(client)
                                    email_info["replies"][str(client.id)] = replies
                                    continue

                            logger.info(f"Sending reminder TO {client.fullName}")
                            override_message = reminder_overrides.get(
                                (
                                    client.id,
                                    most_recent_q["sent"],
                                    most_recent_q["reminded"],
                                )
                            )
                            if override_message:
                                logger.info(
                                    f"Using reminder override for {client.fullName} "
                                    f"(batch sent {most_recent_q['sent']}, stage {most_recent_q['reminded']})"
                                )
                            # Texted after the loop, so clients sharing a number and
                            # reminder stage get one merged message.
                            pending_reminders.setdefault(client.phoneNumber, []).append(
                                (client, most_recent_q, override_message)
                            )
                    elif client in email_info["completed"]:
                        logger.info(
                            f"{client.fullName} completed all questionnaires; punchlist will be synced at end of run"
                        )
                set_log_client(None)

            for phone_number, entries in pending_reminders.items():
                # Clients share a text only when they would get the same template
                # and the same "sent on" date.
                groups: dict[tuple, list] = {}
                for entry in entries:
                    client, most_recent_q, override_message = entry
                    key = (
                        most_recent_q["reminded"],
                        resolve_reminder_variant(client),
                        override_message,
                        most_recent_q["sent"],
                    )
                    groups.setdefault(key, []).append(entry)

                for group in groups.values():
                    if out_of_credits(email_info):
                        break
                    client, most_recent_q, override_message = group[0]
                    others = [c for c, _, _ in group[1:]]
                    names = " and ".join(c.fullName for c, _, _ in group)
                    distance = check_distance(most_recent_q["sent"])
                    message = render_reminder_message(
                        reminder_templates,
                        reminder_settings,
                        config,
                        client,
                        most_recent_q=most_recent_q,
                        distance=distance,
                        override=override_message,
                        also_for=others,
                    )
                    # Redundant failsafe to super ensure we don't text people a message that just says "None"
                    if not message:
                        logger.error(f"Failed to build message for {names}")
                        continue

                    if (send_texts or dry_run) and sent_reminder_recently(
                        quo,
                        config,
                        client,
                        most_recent_q,
                        message,
                        templates=reminder_templates,
                        settings=reminder_settings,
                        override=override_message,
                        distance=distance,
                        today=today_business,
                        also_for=others,
                    ):
                        logger.warning(
                            f"Not texting {names}: this reminder was already sent in the last {RECENT_REMINDER_DAYS} days"
                        )
                        continue

                    if not send_texts:
                        logger.info(
                            f"[DRY RUN] Would text {names} ({phone_number}):\n{message}"
                        )
                        continue
                    message_id = text_clients(
                        quo,
                        email_info,
                        numbers_sent,
                        [c for c, _, _ in group],
                        message,
                        phone_number=phone_number,
                    )
                    if message_id is None:
                        continue

                    for c, q, override in group:
                        set_log_client(c.id)
                        messages_sent.append((c, message_id, "reminder"))
                        try:
                            # Logged before marking reminded: it records the
                            # stage this text was sent for.
                            log_questionnaire_msg(
                                config,
                                c.id,
                                message_id,
                                is_failure_reminder=False,
                                reminder_index=q["reminded"],
                                variant=resolve_reminder_variant(c),
                                used_override=override is not None,
                            )
                        except Exception as log_err:
                            logger.error(f"Failed to log automated message: {log_err}")
                        # Quo accepted the text, so it counts as sent whether or
                        # not delivery is confirmed. Recording it only on
                        # confirmed delivery re-sends the same reminder every run
                        # for a number whose delivery status never settles.
                        mark_questionnaires_reminded(c)
                        update_questionnaires_in_db(config, [c])
            set_log_client(None)

            if send_referral_texts or dry_run:
                # Look back far enough to cover weekends and any missed runs.
                # emr_referral_msg_log dedupes (see sent_referral_ids below), so a
                # wider window only catches clients a narrower one would have
                # dropped permanently, it never re-sends.
                cutoff_date = now_business(config.business_timezone).date() - timedelta(
                    days=10
                )
                sent_referral_ids = get_sent_referral_client_ids(config)
                recent_referral_phones = get_recent_referral_phone_numbers(
                    config, REFERRAL_PHONE_LOOKBACK_DAYS
                )
                new_clients = [
                    c
                    for c in all_clients_raw.values()
                    if c.addedDate is not None
                    and c.addedDate >= cutoff_date
                    and c.id not in sent_referral_ids
                    and not c.autismStop
                    and not c.pause
                    and len(str(c.id)) != 5  # excludes shell clients (5-digit IDs)
                ]
                logger.info(
                    f"Found {len(new_clients)} new client(s) to send referral message"
                )
                no_referral_phones = (
                    quo.get_no_referral_phones() if new_clients else set()
                )
                for client in new_clients:
                    if out_of_credits(email_info):
                        break
                    set_log_client(client.id)
                    if not client.phoneNumber:
                        logger.warning(
                            f"{client.fullName} is a new client but has no phone number"
                        )
                        email_info["failed"].append(
                            (client, "New referral: no phone number")
                        )
                        continue
                    if phone_key(client.phoneNumber) in no_referral_phones:
                        # "Don't Send Referral" is checked on the Quo contact.
                        # Log the client so they are not picked up again tomorrow.
                        logger.info(
                            f"{client.fullName} is marked Don't Send Referral in Quo, not texting"
                        )
                        if send_referral_texts:
                            log_referral_msg_not_sent(config, client.id)
                        continue
                    if client.phoneNumber in recent_referral_phones:
                        # A sibling or parent's other child already got the
                        # referral message on this number. Log this client so
                        # they are not picked up again tomorrow.
                        logger.info(
                            f"Phone number for {client.fullName} already got a referral msg, not texting again"
                        )
                        if send_referral_texts:
                            log_referral_msg_not_sent(config, client.id)
                        continue
                    if client.phoneNumber in numbers_sent:
                        logger.warning(
                            f"Already messaged {client.fullName} today, skipping referral msg"
                        )
                        continue
                    logger.info(
                        f"Sending referral message to new client {client.fullName} (id {client.id}, added {client.addedDate})"
                    )
                    if send_referral_texts:
                        message_id = text_clients(
                            quo,
                            email_info,
                            numbers_sent,
                            [client],
                            REFERRAL_MESSAGE,
                            phone_number=client.phoneNumber,
                            what="referral msg",
                            label="New referral",
                            user_blame=quo.referral_user,
                        )
                        if message_id is not None:
                            # Log at send time, not after the delivery check, so
                            # a slow or failed check can't cause the same client
                            # to be texted again tomorrow.
                            try:
                                log_referral_msg(
                                    config,
                                    client.id,
                                    message_id,
                                )
                            except Exception as log_err:
                                logger.error(
                                    f"Failed to log referral msg for {client.fullName}: {log_err}"
                                )
                            messages_sent.append((client, message_id, "referral"))
                    elif dry_run:
                        logger.info(
                            f"[DRY RUN] Would send referral msg to {client.fullName} ({client.phoneNumber}):\n{REFERRAL_MESSAGE}"
                        )
                set_log_client(None)

            if send_referral_texts or dry_run:
                for client in get_clients_to_text_about_charter_school_forms(config):
                    if out_of_credits(email_info):
                        break
                    set_log_client(client.id)
                    if not client.phoneNumber:
                        logger.warning(
                            f"{client.fullName} was assigned charter-school forms but has no phone number"
                        )
                        email_info["failed"].append(
                            (client, "Charter-school forms: no phone number")
                        )
                        continue
                    if client.phoneNumber in numbers_sent:
                        logger.warning(
                            f"Already messaged {client.fullName} today, skipping charter-school forms msg"
                        )
                        continue
                    if not send_referral_texts:
                        logger.info(
                            f"[DRY RUN] Would send charter-school forms msg to {client.fullName} ({client.phoneNumber}):\n{CHARTER_SCHOOL_FORMS_MESSAGE}"
                        )
                        continue
                    message_id = text_clients(
                        quo,
                        email_info,
                        numbers_sent,
                        [client],
                        CHARTER_SCHOOL_FORMS_MESSAGE,
                        phone_number=client.phoneNumber,
                        what="charter-school forms msg",
                        label="Charter-school forms",
                        user_blame=quo.referral_user,
                    )
                    if message_id is not None:
                        messages_sent.append((client, message_id, "forms"))
                set_log_client(None)

            report_deliveries(config, quo, messages_sent, email_info)

            logger.info("Syncing punchlist Qs Done and Qs Sent columns with DB state")
            sync_updates = battery_updates(
                all_clients_with_qs.values(), rules, eval_dates, verbose=dry_run
            )

            if not dry_run:
                sync_punch_list(config, sync_updates, email_info)
            else:
                for client_id_str, col, val in sync_updates:
                    logger.info(
                        f"[DRY RUN] Would set {col}={val} for client {client_id_str}"
                    )

        except Exception as e:
            # str(e) is empty for message-less exceptions (bare TimeoutError, assert),
            # so always include the type and the raising location.
            tb = traceback.extract_tb(e.__traceback__)[-1]
            error_message = (
                f"An unhandled exception occurred during the run: "
                f"{type(e).__name__}: {e} (at {tb.filename.split('/')[-1]}:{tb.lineno} in {tb.name})"
            )
            logger.exception("Unhandled exception occurred during the run")
            email_info["errors"].append(error_message)
            raise
        finally:
            if is_send_time or force_send:
                earlier_runs = _load_pending_email()
                all_infos = [*earlier_runs, email_info]
                merged_info = (
                    _merge_email_infos(all_infos) if earlier_runs else email_info
                )
                if (
                    merged_info["ignoring"]
                    or merged_info["call"]
                    or merged_info["failed"]
                ):
                    try:
                        current_clients, current_failures = get_previous_clients(
                            config, failed=True
                        )
                        _drop_stale_clients(
                            merged_info,
                            validate_questionnaires(current_clients),
                            current_failures.keys(),
                        )
                    except Exception:
                        logger.exception(
                            "Could not refresh client statuses; emailing queued list as is"
                        )
                admin_email_text, admin_email_html = build_admin_email(merged_info)
                if admin_email_text != "":
                    if not dry_run:
                        subject = f"Receive Run for {datetime.today().strftime('%a, %b')} {datetime.today().day}"
                        sent = send_gmail(
                            message_text=admin_email_text,
                            subject=subject,
                            to_addr=",".join(config.qreceive_emails),
                            from_addr=config.automated_email,
                            html=admin_email_html,
                        )
                        if sent is None:
                            logger.error(
                                "Admin email failed to send; keeping queued content for retry"
                            )
                            # The email alert below uses the same Google login
                            # that may have just failed.
                            send_slack_alert(
                                f"qreceive admin email ({subject}) failed to send. It is queued for the next 1pm run. Check Run Logs for the cause."
                            )
                            recent_logs = "".join(_captured_logs[-40:]).strip()
                            alert_to = config.tech_email or ",".join(
                                config.qreceive_emails
                            )
                            send_gmail(
                                message_text=(
                                    f"The qreceive admin email ({subject}) failed to send "
                                    f"to {', '.join(config.qreceive_emails)}. Its content is "
                                    "queued and will be retried on the next 1pm run.\n\n"
                                    "Recent warnings/errors from this run:\n\n"
                                    f"{recent_logs or '(none captured)'}"
                                ),
                                subject=f"[ALERT] qreceive admin email failed - {subject}",
                                to_addr=alert_to,
                                from_addr=config.automated_email,
                            )
                            _save_pending_email(email_info)
                        else:
                            PENDING_EMAIL_PATH.unlink(missing_ok=True)
                    else:
                        logger.info(
                            f"[DRY RUN] Would send admin email:\n{admin_email_text}"
                        )
            else:
                admin_email_text, admin_email_html = build_admin_email(email_info)
                if not dry_run and admin_email_text != "":
                    _save_pending_email(email_info)


if __name__ == "__main__":
    add_run_log_sink("qreceive")
    app()
