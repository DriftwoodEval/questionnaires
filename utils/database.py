import hashlib
import json
import time
from collections import defaultdict
from collections.abc import Collection
from datetime import date, datetime
from typing import Literal, cast
from urllib.parse import urlparse

import pymysql.cursors
from dateutil.relativedelta import relativedelta
from driftwood_common.timezone import business_date_to_utc, now_business
from loguru import logger
from pymysql.constants import CLIENT, CR, ER

from utils.constants import SCHOOL_RECORDS_ADULT_AGE, TEST_NAMES_LOWER
from utils.custom_types import (
    Appointment,
    ClientFromDB,
    ClientWithQuestionnaires,
    Config,
    FailedClientFromDB,
    Failure,
    QuestionnaireStatus,
)
from utils.records import normalize_district

# Sentinel actor for audit rows written by this script's direct DB writes,
# distinct from the internal-api sentinel used by winnonah's own HTTP
# endpoints (this path uses the script's own DB credentials, not the
# API_KEY-authed internal API).
AUDIT_LOG_ACTOR_ID = "system:questionnaires-db"
AUDIT_LOG_ACTOR_EMAIL = "Questionnaires app (DB write)"


def record_audit_log(
    db_connection,
    action: str,
    client_id: int | None,
    *,
    success: bool = True,
    error_message: str | None = None,
    detail: dict | None = None,
) -> None:
    """Write a row to emr_audit_log for a direct DB write made by this script.

    Called on the same connection as the write it's recording, before that
    write's commit, so the two land in the same transaction. Best-effort:
    a failure here must never take down the caller's actual write, so
    errors are logged and swallowed rather than raised.
    """
    try:
        with db_connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO emr_audit_log
                    (userId, userEmail, action, clientId, detail, success, errorMessage)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    AUDIT_LOG_ACTOR_ID,
                    AUDIT_LOG_ACTOR_EMAIL,
                    action,
                    client_id,
                    json.dumps(detail, default=str) if detail is not None else None,
                    success,
                    error_message,
                ),
            )
    except Exception:
        logger.exception(f"Failed to write audit log for action={action}")


def _diff_fields(before: dict, after: dict) -> dict:
    """Compares two flat dicts and returns only the keys whose values differ in
    `after`, as {field: {"from": ..., "to": ...}}. Used so a bulk update logs
    only what actually changed for each row, not its entire current state.
    """
    return {
        key: {"from": before.get(key), "to": value}
        for key, value in after.items()
        if before.get(key) != value
    }


DB_CONNECT_ATTEMPTS = 3
# Connection failures that usually clear up by themselves. Anything else, such as
# a rejected password, is raised right away.
TRANSIENT_CONNECT_ERRORS = {
    CR.CR_CONN_HOST_ERROR,
    CR.CR_SERVER_GONE_ERROR,
    CR.CR_SERVER_LOST,
    ER.CON_COUNT_ERROR,
}


def get_db(config: Config):
    """Connect to the database, retrying a few times if it can't be reached."""
    for attempt in range(1, DB_CONNECT_ATTEMPTS):
        try:
            return _connect(config)
        except pymysql.err.OperationalError as e:
            if e.args[0] not in TRANSIENT_CONNECT_ERRORS:
                raise
            wait = 2 ** (attempt - 1)
            logger.warning(
                f"Database connection attempt {attempt} of {DB_CONNECT_ATTEMPTS} failed, retrying in {wait}s: {e}"
            )
            time.sleep(wait)
    return _connect(config)


def _connect(config: Config):
    """Open one database connection."""
    db_url = urlparse(config.database_url)
    return pymysql.connect(
        host=db_url.hostname,
        port=db_url.port or 3306,
        user=db_url.username,
        password=db_url.password or "",
        database=db_url.path[1:],
        cursorclass=pymysql.cursors.DictCursor,
        init_command="SET time_zone = '+00:00'",
        # Without this, MySQL reports UPDATE rowcount as rows actually
        # changed, not rows matched by WHERE -- a no-op UPDATE (new value
        # equals the current value) reports 0, which looks identical to "no
        # matching row" if calling code checks rowcount for existence.
        client_flag=CLIENT.FOUND_ROWS,
    )


def get_previous_clients(
    config: Config, failed: bool = False
) -> tuple[dict[int, ClientFromDB], dict[int, FailedClientFromDB]]:
    """Load previous clients from the database, excluding inactive clients."""
    logger.info(
        f"Loading previous clients from DB{' and failed clients' if failed else ''}"
    )
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute("SELECT * FROM emr_client WHERE status IS NOT FALSE")
        clients = cursor.fetchall()

        cursor.execute(
            """
            SELECT q.* FROM emr_questionnaire q
            JOIN emr_client c ON c.id = q.clientId
            WHERE c.status IS NOT FALSE
            """
        )
        questionnaires_by_client: dict[int, list[dict]] = defaultdict(list)
        for questionnaire in cursor.fetchall():
            questionnaires_by_client[questionnaire["clientId"]].append(questionnaire)

        failed_prev_clients = get_failures_from_db(cursor, clients) if failed else {}

    # Create a dictionary of clients with their IDs as keys
    prev_clients = {}
    for client_data in clients:
        try:
            pydantic_client = ClientFromDB(
                **client_data,
                questionnaires=questionnaires_by_client[client_data["id"]],
            )
            if pydantic_client.fullName.lower() in TEST_NAMES_LOWER:
                logger.debug(f"Skipping test client {pydantic_client.fullName}")
                continue
            prev_clients[pydantic_client.id] = pydantic_client
        except Exception:
            logger.exception(
                f"Failed to create ClientFromDB for ID {client_data.get('id', 'Unknown')}"
            )

    return prev_clients, failed_prev_clients


def get_failures_from_db(
    cursor, clients: Collection[dict]
) -> dict[int, FailedClientFromDB]:
    """Build failed clients from unresolved failures for the given active client rows."""
    client_failures: dict[int, list[dict]] = defaultdict(list)
    cursor.execute("SELECT * FROM emr_failure WHERE reminded < 100")
    for failure in cursor.fetchall():
        client_failures[failure["clientId"]].append(failure)

    cursor.execute("SELECT * FROM emr_note")
    client_notes = {note["clientId"]: note for note in cursor.fetchall()}

    failed_clients: dict[int, FailedClientFromDB] = {}
    for client_data in clients:
        client_id = client_data["id"]
        if client_id not in client_failures:
            continue
        try:
            failed_clients[client_id] = FailedClientFromDB.model_validate(
                {
                    **client_data,
                    "failure": client_failures[client_id],
                    "note": client_notes.get(client_id),
                }
            )
        except Exception:
            logger.exception(f"Failed to create FailedClientFromDB for ID {client_id}")

    return failed_clients


def get_clients_needing_records(config: Config) -> list[ClientFromDB]:
    """Fetch clients who need records requested from the database."""
    logger.info("Fetching clients needing record requests from DB")
    db_connection = get_db(config)
    clients_needing_records = []
    with db_connection, db_connection.cursor() as cursor:
        sql = f"""
            SELECT c.*, err.customMessage AS pendingRequestMessage
            FROM emr_client c
            INNER JOIN emr_external_record_request err ON c.id = err.clientId
            WHERE c.recordsNeeded = "Needed"
            AND err.requestedDate IS NULL
            AND (err.holdUntil IS NULL OR err.holdUntil <= CURDATE())
            AND c.status IS NOT FALSE
            AND c.pause IS NOT TRUE
            AND c.language = "English"
            AND LENGTH(c.id) != 5  -- 5-digit IDs are shell clients, not real records
            AND (c.sessionStartedAt IS NULL OR err.createdAt >= c.sessionStartedAt)
            -- Clients this age or older don't need records requested from
            -- their school.
            AND TIMESTAMPDIFF(YEAR, c.dob, CURDATE()) < {SCHOOL_RECORDS_ADULT_AGE}
            -- Intake saying "charter school" is not trusted on its own: those
            -- clients wait until someone confirms it in winnonah, which sets
            -- referralData.charterSchoolConfirmed.
            AND (
                c.referralData->>'$.charterSchool' IS NULL
                OR c.referralData->>'$.charterSchool' != 'yes'
                OR c.referralData->>'$.charterSchoolConfirmed' = 'true'
            )
        """
        cursor.execute(sql)
        results = cursor.fetchall()

        for client_data in results:
            try:
                client_data["questionnaires"] = None
                pydantic_client = ClientFromDB(**client_data)
                clients_needing_records.append(pydantic_client)
            except Exception:
                logger.exception(
                    f"Failed to create ClientFromDB for ID {client_data.get('id', 'Unknown')}"
                )

    return clients_needing_records


def get_charter_school_names(config: Config) -> set[str]:
    """Normalized names of every school flagged isCharter in emr_school_district.

    records-request.py compares the school resolved off a consent form against
    this set to tell a charter-school request from a public-district one.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute("SELECT fullName FROM emr_school_district WHERE isCharter = 1")
        return {normalize_district(row["fullName"]) for row in cursor.fetchall()}


def get_client_id_to_hash_map(config: Config) -> dict[int, str]:
    """Fetch a dictionary mapping client ID (int) to their hash (str)."""
    logger.info("Fetching client ID to hash map from DB")
    db_connection = get_db(config)

    with db_connection, db_connection.cursor() as cursor:
        cursor.execute("SELECT id, hash FROM emr_client")
        results = cursor.fetchall()

    return {row["id"]: row["hash"] for row in results if row["hash"]}


def get_record_ready_client_ids(config: Config) -> dict[str, str]:
    """Fetch client IDs and their record statuses.

    A status starting with "Ready" means the client is clear to send questionnaires;
    anything else blocks an automated qsend run. ADHD-only clients (no autism) are
    never blocked by outstanding records, but their status still says so. Charter
    school clients follow the same records gate as everyone else.
    """
    logger.info("Fetching record statuses from DB")
    db_connection = get_db(config)

    statuses = {}

    with db_connection, db_connection.cursor() as cursor:
        sql = """
            SELECT
                c.id,
                c.recordsNeeded,
                c.asdAdhd,
                er.content,
                COUNT(CASE WHEN err.requestedDate IS NOT NULL
                    AND (c.sessionStartedAt IS NULL OR err.createdAt >= c.sessionStartedAt)
                    THEN 1 END) AS sentCount,
                MAX(CASE WHEN c.sessionStartedAt IS NULL OR err.createdAt >= c.sessionStartedAt
                    THEN err.requestedDate END) AS lastSentDate
            FROM emr_client c
            LEFT JOIN emr_external_record er ON c.id = er.clientId
            LEFT JOIN emr_external_record_request err ON c.id = err.clientId
            GROUP BY c.id, c.recordsNeeded, c.asdAdhd, er.content
        """
        cursor.execute(sql)
        results = cursor.fetchall()

        for row in results:
            client_id = str(row["id"])
            records_needed = row["recordsNeeded"]
            asd_adhd = row["asdAdhd"] or ""
            content = row["content"]
            sent_count = row["sentCount"]
            last_sent_date = row["lastSentDate"]

            # ADHD without autism: records are still pursued, but an outstanding
            # request never blocks questionnaire sends. Autism always blocks.
            is_adhd_only = "ADHD" in asd_adhd and "ASD" not in asd_adhd

            if records_needed == "Not Needed" or content is not None:
                statuses[client_id] = "Ready"
            elif is_adhd_only:
                statuses[client_id] = "Ready - records outstanding (ADHD, not blocking)"
            elif sent_count >= 2:
                statuses[client_id] = (
                    f"Records needed, requested again on {last_sent_date}, but not yet received"
                )
            elif sent_count == 1:
                statuses[client_id] = (
                    f"Records needed, requested on {last_sent_date}, but not yet received"
                )
            else:
                statuses[client_id] = "Records needed but not yet requested"

    return statuses


def diagnose_records_readiness(
    config: Config, client_filter: str
) -> list[tuple[str, str]]:
    """Evaluate every gate get_clients_needing_records() applies, for one client.

    Returns a list of (status, message) pairs where status is PASS, FAIL, WARN,
    or INFO. FAIL marks a condition that currently excludes the client from a
    records-request run. Accepts a numeric client ID or a full name.
    """
    today = now_business(config.business_timezone).date()
    checks: list[tuple[str, str]] = []
    db_connection = get_db(config)

    with db_connection, db_connection.cursor() as cursor:
        if client_filter.isdigit():
            cursor.execute("SELECT * FROM emr_client WHERE id = %s", (client_filter,))
        else:
            cursor.execute(
                "SELECT * FROM emr_client "
                "WHERE LOWER(CONCAT(firstName, ' ', lastName)) = %s",
                (client_filter.lower(),),
            )
        client = cursor.fetchone()

        if not client:
            return [("FAIL", f"No client in emr_client matching '{client_filter}'")]

        client_id = client["id"]
        checks.append(("INFO", f"Client {client_id}"))

        records_needed = client["recordsNeeded"]
        if records_needed == "Needed":
            checks.append(("PASS", "recordsNeeded = 'Needed'"))
        else:
            checks.append(
                ("FAIL", f"recordsNeeded = {records_needed!r} (need 'Needed')")
            )

        if client["status"] is not False:
            checks.append(("PASS", f"status = {client['status']!r} (not discharged)"))
        else:
            checks.append(("FAIL", "status is FALSE (client discharged)"))

        if not client["pause"]:
            checks.append(("PASS", "pause not set"))
        else:
            checks.append(("FAIL", "pause is set (client is paused)"))

        if client["language"] == "English":
            checks.append(("PASS", "language = 'English'"))
        else:
            checks.append(
                (
                    "FAIL",
                    f"language = {client['language']!r} (records flow is English-only)",
                )
            )

        if len(str(client_id)) != 5:
            checks.append(("PASS", "client ID is not a 5-digit shell ID"))
        else:
            checks.append(
                ("FAIL", "client ID is 5 digits (shell client, not real records)")
            )

        dob = client["dob"]
        if dob is None:
            checks.append(("WARN", "dob is not set: cannot check the age cutoff"))
        else:
            age = relativedelta(today, dob).years
            if age < SCHOOL_RECORDS_ADULT_AGE:
                checks.append(("PASS", f"age {age} (under {SCHOOL_RECORDS_ADULT_AGE})"))
            else:
                checks.append(
                    (
                        "FAIL",
                        f"age {age}: clients {SCHOOL_RECORDS_ADULT_AGE}+ don't need "
                        "school records requested",
                    )
                )

        asd_adhd = client["asdAdhd"] or ""
        if "ADHD" in asd_adhd and "ASD" not in asd_adhd:
            checks.append(
                (
                    "INFO",
                    "asdAdhd is ADHD-only: records are still requested, but an "
                    "outstanding request never blocks a qsend run",
                )
            )

        referral_data = client.get("referralData")
        if isinstance(referral_data, str):
            referral_data = json.loads(referral_data) if referral_data else None
        referral_data = referral_data or {}
        if referral_data.get("charterSchool") == "yes":
            if referral_data.get("charterSchoolConfirmed") is True:
                checks.append(
                    (
                        "INFO",
                        "charter school confirmed: records-request.py auto-assigns "
                        "the 'Charter School Receiving/Sending Release of "
                        "Information' consent forms (sessions on/after the cutoff "
                        "only) and needs an isCharter school contact",
                    )
                )
            else:
                checks.append(
                    (
                        "FAIL",
                        "charter school on intake but not confirmed in winnonah: "
                        "records-request.py skips this client until someone "
                        "confirms it",
                    )
                )

        cursor.execute(
            "SELECT 1 FROM emr_external_record WHERE clientId = %s AND content IS NOT NULL LIMIT 1",
            (client_id,),
        )
        if cursor.fetchone():
            checks.append(
                (
                    "WARN",
                    "an emr_external_record with content already exists: status is Ready",
                )
            )

        session_started_at = client["sessionStartedAt"]
        cursor.execute(
            "SELECT id, requestedDate, holdUntil, createdAt, customMessage "
            "FROM emr_external_record_request WHERE clientId = %s ORDER BY createdAt",
            (client_id,),
        )
        requests = cursor.fetchall()

        if not requests:
            checks.append(
                (
                    "FAIL",
                    "no emr_external_record_request row (nothing tells the script to request)",
                )
            )
            return checks

        current = [
            r
            for r in requests
            if session_started_at is None or r["createdAt"] >= session_started_at
        ]
        if not current:
            checks.append(
                (
                    "FAIL",
                    f"all {len(requests)} request row(s) predate sessionStartedAt "
                    f"({session_started_at}); a new request row is needed for this session",
                )
            )
            return checks

        pending = [r for r in current if r["requestedDate"] is None]
        if not pending:
            dates = ", ".join(str(r["requestedDate"]) for r in current)
            checks.append(
                (
                    "FAIL",
                    f"every current request already has requestedDate set ({dates})",
                )
            )
            return checks

        held = [
            r for r in pending if r["holdUntil"] is not None and r["holdUntil"] > today
        ]
        if held and len(held) == len(pending):
            until = ", ".join(str(r["holdUntil"]) for r in held)
            checks.append(("FAIL", f"pending request(s) on hold until {until}"))
        elif pending:
            checks.append(
                ("PASS", f"{len(pending)} pending request row(s) ready to send")
            )

        checks.extend(
            ("INFO", f"request {r['id']} customMessage: {r['customMessage']}")
            for r in pending
            if r["customMessage"]
        )

    return checks


def has_requested_records_date(
    config: Config, client_id: int, session_started_at: datetime | None
) -> bool:
    """Check whether this client's current session has a record request with a requestedDate set."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        sql = """
            SELECT 1
            FROM emr_external_record_request
            WHERE clientId=%s AND requestedDate IS NOT NULL
            AND (%s IS NULL OR createdAt >= %s)
            LIMIT 1
        """
        cursor.execute(sql, (client_id, session_started_at, session_started_at))
        return cursor.fetchone() is not None


def update_external_record_in_db(
    config: Config,
    client_id: int,
    requested_date: date,
):
    """Set the requestedDate on the oldest pending request row for this client."""
    db_connection = get_db(config)
    with db_connection:
        with db_connection.cursor() as cursor:
            sql = """
                UPDATE emr_external_record_request
                SET requestedDate=%s
                WHERE clientId=%s AND requestedDate IS NULL
                ORDER BY id ASC
                LIMIT 1
            """
            cursor.execute(sql, (requested_date, client_id))
        record_audit_log(
            db_connection,
            "internal.recordsRequest.update",
            client_id,
            detail={"requestedDate": requested_date},
        )
        db_connection.commit()


def get_all_evaluators_info(config: Config) -> dict[int, dict]:
    """Gets a map of NPI (int) to a dictionary containing all evaluator info."""
    evaluators_info = {}
    db_connection = get_db(config)

    try:
        with db_connection, db_connection.cursor() as cursor:
            cursor.execute("SELECT * FROM emr_evaluator")
            results = cursor.fetchall()

            for row in results:
                npi = row.get("npi")
                if npi is not None:
                    evaluators_info[npi] = row

    except Exception:
        logger.exception("Failed to get all evaluators info")

    return evaluators_info


def load_tracked_reports(config: Config) -> dict[str, str]:
    """Load piecework report tracking entries from the database."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT clientId, trackedDate FROM emr_piecework_report_tracking"
        )
        rows = cursor.fetchall()
    return {str(row["clientId"]): str(row["trackedDate"]) for row in rows}


def save_new_tracked_reports(
    config: Config, client_ids: list[int], tracked_date: str
) -> None:
    """Insert new piecework report tracking entries, ignoring duplicates."""
    if not client_ids:
        return
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.executemany(
            "INSERT IGNORE INTO emr_piecework_report_tracking (clientId, trackedDate) VALUES (%s, %s)",
            [(cid, tracked_date) for cid in client_ids],
        )
        affected = cursor.rowcount
        for client_id in client_ids:
            record_audit_log(
                db_connection,
                "internal.piecework.trackReport",
                client_id,
                detail={"trackedDate": tracked_date},
            )
        db_connection.commit()
    if affected < len(client_ids):
        logger.warning(
            f"Attempted {len(client_ids)} piecework tracking inserts, but only "
            f"{affected} were actually saved. MySQL silently ignores rows on "
            "INSERT IGNORE (e.g. a clientId not present in emr_clients), so the "
            "rest never landed."
        )
    logger.info(f"Saved {affected} new piecework tracking entries to DB")


def update_tracking_writers(config: Config, writer_emails: dict[int, str]) -> None:
    """Set the writer email on each client's piecework report tracking entry.

    All in one transaction. A rerun on the same day re-selects these clients
    (their tracked date is today) and sets the same emails again.
    """
    if not writer_emails:
        return
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        for client_id, writer_email in writer_emails.items():
            cursor.execute(
                "UPDATE emr_piecework_report_tracking SET writerEmail = %s WHERE clientId = %s",
                (writer_email, client_id),
            )
            # Per-row execute (not executemany) so a missing row is named.
            if cursor.rowcount == 0:
                logger.warning(
                    f"No piecework tracking row found for clientId {client_id}; "
                    "writer email was not set (the tracking row was likely never "
                    "inserted)"
                )
            record_audit_log(
                db_connection,
                "internal.piecework.setWriter",
                client_id,
                detail={"writerEmail": writer_email},
            )
        db_connection.commit()


def get_appointments(
    config: Config, start_date: date, end_date: date
) -> list[Appointment] | None:
    """Fetch appointments within the given date range and associated client names."""
    try:
        connection = get_db(config)
        with connection, connection.cursor() as cursor:
            sql = """
                    SELECT
                        a.*,
                        c.fullName as clientName
                    FROM
                        emr_appointment a
                    LEFT JOIN emr_client c ON a.clientId = c.id
                    WHERE
                        a.startTime >= %s AND a.endTime <= %s + INTERVAL 1 DAY
                        AND a.billingOnly = 0
                """
            cursor.execute(sql, (start_date, end_date))
            results = cursor.fetchall()

            appointments = []
            for row in results:
                appointment = Appointment(**row)
                appointments.append(appointment)

            return appointments
    except Exception:
        logger.exception("Failed to fetch appointments and associated client names.")
        return None


def get_appointment_history(
    config: Config, evaluator_npis: list[int]
) -> list[Appointment]:
    """Fetch every non-billing-only appointment on record for the given
    evaluators, with client names, oldest first."""
    if not evaluator_npis:
        return []
    placeholders = ", ".join(["%s"] * len(evaluator_npis))
    connection = get_db(config)
    with connection, connection.cursor() as cursor:
        sql = f"""
            SELECT
                a.*,
                c.fullName as clientName
            FROM
                emr_appointment a
            LEFT JOIN emr_client c ON a.clientId = c.id
            WHERE
                a.evaluatorNpi IN ({placeholders})
                AND a.billingOnly = 0
            ORDER BY a.startTime ASC
        """
        cursor.execute(sql, tuple(evaluator_npis))
        return [Appointment(**row) for row in cursor.fetchall()]


def get_report_history(config: Config) -> list[dict]:
    """Fetch every piecework report tracking entry with its client name.

    Each row has clientId, clientName, trackedDate (the payroll run that paid
    the report) and writerEmail, which is empty for entries tracked before
    writers were recorded.
    """
    connection = get_db(config)
    with connection, connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT t.clientId, c.fullName AS clientName, t.trackedDate, t.writerEmail
            FROM emr_piecework_report_tracking t
            LEFT JOIN emr_client c ON t.clientId = c.id
            ORDER BY t.trackedDate ASC
            """
        )
        return list(cursor.fetchall())


def insert_basic_client(
    config: Config,
    client_id: str,
    dob,
    first_name: str,
    last_name: str,
    *,
    asd_adhd: str,
    gender: str,
    phone_number,
):
    """Insert a client into the database, using only the data from sending a questionnaire."""
    db_connection = get_db(config)
    with db_connection:
        with db_connection.cursor() as cursor:
            sql = """
                INSERT INTO `emr_client` (id, hash, dob, firstName, lastName, fullName, asdAdhd, gender, phoneNumber)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                -- Client may already exist from a prior run; only asdAdhd is refreshed
                -- on conflict, everything else here is left as previously stored.
                ON DUPLICATE KEY UPDATE id=id, asdAdhd=VALUES(asdAdhd)
            """

            values = (
                int(client_id),
                hashlib.sha256(str(client_id).encode("utf-8")).hexdigest(),
                dob,
                first_name,
                last_name,
                f"{first_name} {last_name}",
                asd_adhd,
                gender,
                phone_number,
            )

            cursor.execute(sql, values)

        record_audit_log(db_connection, "internal.client.create", int(client_id))
        db_connection.commit()


def put_questionnaire_in_db(
    config: Config,
    client_id: str,
    link: str,
    *,
    qtype: str,
    sent_date: str,
    status: QuestionnaireStatus,
    reason: str | None = None,
):
    """Insert a questionnaire into the database.

    `reason` is why qsend picked this client up on this run (see
    `determine_send_reason`), logged alongside the write so winnonah's
    questionnaire/referral history views can show it instead of a bare
    "Added (automated)".
    """
    db_connection = get_db(config)

    with db_connection:
        with db_connection.cursor() as cursor:
            sql = """
                INSERT INTO emr_questionnaire (
                    clientId, link, questionnaireType, sent, status
                ) VALUES (%s, %s, %s, %s, %s)
            """

            values = (int(client_id), link, qtype, sent_date, status)

            cursor.execute(sql, values)
        detail = {"questionnaireType": qtype, "sent": sent_date, "status": status}
        if reason:
            detail["reason"] = reason
        record_audit_log(
            db_connection,
            "internal.questionnaire.create",
            int(client_id),
            detail=detail,
        )
        db_connection.commit()


def update_questionnaire_in_db(
    config: Config,
    client_id: str,
    qtype: str,
    sent_date: str,
    status: QuestionnaireStatus,
    *,
    reason: str | None = None,
):
    """Update a questionnaire in the database.

    `reason` explains an automated status change (e.g. a recent matching
    appointment moving it straight to POSTEVAL_PENDING/POSTDA_PENDING), for
    winnonah's questionnaire history view.
    """
    db_connection = get_db(config)

    with db_connection:
        with db_connection.cursor() as cursor:
            sql = """
                UPDATE `emr_questionnaire`
                SET status=%s, updatedAt = NOW()
                WHERE clientId=%s AND sent <=> %s AND questionnaireType=%s
            """

            values = (status, int(client_id), sent_date, qtype)
            cursor.execute(sql, values)
        detail = {"questionnaireType": qtype, "sent": sent_date, "status": status}
        if reason:
            detail["reason"] = reason
        record_audit_log(
            db_connection,
            "internal.questionnaire.update",
            int(client_id),
            detail=detail,
        )
        db_connection.commit()


def update_questionnaires_in_db(
    config: Config, clients: list[ClientWithQuestionnaires]
):
    """Update questionnaires in the database, setting status, reminded count, and last reminded date.

    Loads each client's stored rows in one query and only rewrites the ones
    that changed; the rest just get updatedAt bumped so it still shows when
    they were last checked. Only logs an audit entry for changed
    questionnaires, and only the fields that changed. Commits per client.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        for client in clients:
            cursor.execute(
                """
                SELECT id, questionnaireType, sent, status, reminded, lastReminded
                FROM `emr_questionnaire` WHERE clientId=%s
                """,
                (client.id,),
            )
            stored_rows: dict[tuple, list[dict]] = defaultdict(list)
            for row in cursor.fetchall():
                stored_rows[(row["questionnaireType"], row["sent"])].append(row)

            unchanged_ids = []
            changed_questionnaires = []
            for questionnaire in client.questionnaires:
                new_values = {
                    "status": questionnaire["status"],
                    "reminded": questionnaire["reminded"],
                    "lastReminded": questionnaire["lastReminded"],
                }
                key = (questionnaire["questionnaireType"], questionnaire["sent"])
                for row in stored_rows.get(key, []):
                    diff = _diff_fields(row, new_values)
                    if not diff:
                        unchanged_ids.append(row["id"])
                        continue
                    cursor.execute(
                        """
                        UPDATE `emr_questionnaire`
                        SET status=%s, reminded=%s, lastReminded=%s, updatedAt = NOW()
                        WHERE id=%s
                        """,
                        (*new_values.values(), row["id"]),
                    )
                    changed_questionnaires.append(
                        {
                            "questionnaireType": questionnaire["questionnaireType"],
                            "sent": questionnaire["sent"],
                            **diff,
                        }
                    )

            if unchanged_ids:
                placeholders = ", ".join(["%s"] * len(unchanged_ids))
                cursor.execute(
                    f"UPDATE `emr_questionnaire` SET updatedAt = NOW() WHERE id IN ({placeholders})",
                    unchanged_ids,
                )
            if changed_questionnaires:
                record_audit_log(
                    db_connection,
                    "internal.questionnaire.bulkUpdate",
                    client.id,
                    detail={"questionnaires": changed_questionnaires},
                )
            db_connection.commit()


def save_response_text(config: Config, client_id: int, reply: str):
    """Store the client's first reply on their RESPONDED questionnaires that
    don't have one yet, so a later reply never overwrites it."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE `emr_questionnaire`
            SET responseText=%s
            WHERE clientId=%s AND status='RESPONDED' AND responseText IS NULL
            """,
            (reply, client_id),
        )
        if cursor.rowcount:
            record_audit_log(
                db_connection,
                "internal.questionnaire.saveResponseText",
                client_id,
                detail={"questionnairesUpdated": cursor.rowcount},
            )
        db_connection.commit()


def get_saved_response_texts(config: Config, client_id: int) -> set[str]:
    """Replies we already stored for the client. Staff resetting a questionnaire
    to Pending keeps the text, so it marks a reply staff have already seen."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT responseText FROM `emr_questionnaire` "
            "WHERE clientId=%s AND responseText IS NOT NULL",
            (client_id,),
        )
        return {row["responseText"] for row in cursor.fetchall()}


def add_failure_to_db(
    config: Config,
    client_id: int,
    error: str,
    failed_date: date,
    da_eval: Literal["DA", "EVAL", "DAEVAL", "Records"] | None = None,
):
    """Adds the information given to the DB."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        sql = """INSERT INTO emr_failure (clientId, daEval, reason, failedDate)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
            daEval=VALUES(daEval),
            updatedAt = NOW();
            """
        values = (client_id, da_eval, error, failed_date)
        cursor.execute(sql, values)
        record_audit_log(
            db_connection,
            "internal.failure.create",
            client_id,
            detail={"daEval": da_eval, "reason": error, "failedDate": failed_date},
        )
        db_connection.commit()


def update_failure_in_db(
    config: Config,
    client_id: int,
    reason: str,
    *,
    da_eval: Literal["DA", "EVAL", "DAEVAL", "Records"] | None = None,
    resolved: bool | None = None,
    failed_date: date | None = None,
    reminded: int | None = None,
    last_reminded: date | None = None,
):
    """Updates the failure in the DB.

    Always bumps updatedAt, even when none of the optional fields are given,
    so it reflects when this failure was last checked. Only writes an audit
    log entry when at least one field's value actually changed from what was
    already stored, and only includes the fields that changed, so a routine
    check-in that resubmits the same value doesn't spam the audit log.
    """
    values = ()

    updates = []
    if da_eval is not None:
        updates.append("daEval=%s")
        values += (da_eval,)

    if failed_date is not None:
        updates.append("failedDate=%s")
        values += (failed_date,)

    if resolved is True:
        # +100 marks a failure as resolved while preserving its reminder count.
        # Readers filter on `reminded < 100` to find unresolved failures.
        updates.append("reminded=reminded + 100")
    elif reminded is not None:
        updates.append("reminded=%s")
        values += (reminded,)

    if last_reminded is not None:
        updates.append("lastReminded=%s")
        values += (last_reminded,)

    meaningful_change = bool(updates)
    if not updates:
        updates.append("updatedAt = NOW()")

    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        previous = {}
        if meaningful_change:
            cursor.execute(
                """
                SELECT daEval, reminded, failedDate, lastReminded
                FROM emr_failure WHERE clientId=%s AND reason=%s
                """,
                (client_id, reason),
            )
            previous = cursor.fetchone() or {}

        sql = "UPDATE emr_failure SET " + ", ".join(updates)
        sql += " WHERE clientId=%s AND reason=%s"
        values += (client_id, reason)

        cursor.execute(sql, values)

        if meaningful_change:
            after = dict(previous)
            if da_eval is not None:
                after["daEval"] = da_eval
            if failed_date is not None:
                after["failedDate"] = failed_date
            if resolved is True:
                after["reminded"] = (previous.get("reminded") or 0) + 100
            elif reminded is not None:
                after["reminded"] = reminded
            if last_reminded is not None:
                after["lastReminded"] = last_reminded

            diff = _diff_fields(previous, after)
            if diff:
                record_audit_log(
                    db_connection,
                    "internal.failure.update",
                    client_id,
                    detail={"reason": reason, **diff},
                )
        db_connection.commit()


def get_sent_referral_client_ids(config: Config) -> set[int]:
    """Return the set of client IDs that have already been sent a referral message."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute("SELECT clientId FROM emr_referral_msg_log")
        rows = cursor.fetchall()
    return {row["clientId"] for row in rows}


def get_recent_referral_phone_numbers(config: Config, days: int) -> set[str]:
    """Phone numbers that were sent a referral message within the last `days` days.

    Several clients can share one phone number (siblings, a parent with more
    than one child referred). Each number gets the referral message once.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT c.phoneNumber FROM emr_referral_msg_log l "
            "JOIN emr_client c ON c.id = l.clientId "
            "WHERE l.sentAt >= NOW() - INTERVAL %s DAY AND c.phoneNumber IS NOT NULL",
            (days,),
        )
        rows = cursor.fetchall()
    return {row["phoneNumber"] for row in rows}


def log_referral_msg_not_sent(config: Config, client_id: int) -> None:
    """Mark a client as handled without a text, so they are not picked up again.

    Used when the client's phone number was already sent the referral message
    for another client.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "INSERT IGNORE INTO emr_referral_msg_log (clientId, sentAt) "
            "VALUES (%s, NOW())",
            (client_id,),
        )
        db_connection.commit()


def log_referral_msg(
    config: Config,
    client_id: int,
    openphone_message_id: str,
) -> None:
    """Log that a referral message was delivered to a client."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "INSERT IGNORE INTO emr_referral_msg_log "
            "(clientId, openphoneMessageId, sentAt) "
            "VALUES (%s, %s, NOW())",
            (client_id, openphone_message_id),
        )
        if cursor.rowcount == 0:
            # INSERT IGNORE hides errors, so a client with no log row would be
            # texted again tomorrow with nothing in the logs to explain why.
            logger.error(
                f"Referral msg log row not stored for client {client_id} "
                "(already present or insert ignored)"
            )
        record_audit_log(
            db_connection,
            "internal.referral.messageSent",
            client_id,
            detail={
                "openphoneMessageId": openphone_message_id,
            },
        )
        db_connection.commit()


# Audit actions that track the charter-school consent forms text. records-request.py
# writes "assigned" when it assigns the forms; qreceive.py texts the client on a
# later business day and then writes "texted" so it only ever texts once.
CHARTER_SCHOOL_FORMS_ASSIGNED_ACTION = "internal.records.charterSchoolFormsAssigned"
CHARTER_SCHOOL_FORMS_TEXTED_ACTION = "internal.records.charterSchoolFormsTexted"


def log_charter_school_forms_assigned(
    config: Config, client_id: int, forms: list[str]
) -> None:
    """Record that charter-school consent forms were assigned to a client in TA."""
    db_connection = get_db(config)
    with db_connection:
        record_audit_log(
            db_connection,
            CHARTER_SCHOOL_FORMS_ASSIGNED_ACTION,
            client_id,
            detail={"forms": forms},
        )
        db_connection.commit()


def log_charter_school_forms_texted(
    config: Config, client_id: int, openphone_message_id: str
) -> None:
    """Record that a client was texted about their charter-school consent forms."""
    db_connection = get_db(config)
    with db_connection:
        record_audit_log(
            db_connection,
            CHARTER_SCHOOL_FORMS_TEXTED_ACTION,
            client_id,
            detail={"openphoneMessageId": openphone_message_id},
        )
        db_connection.commit()


def get_clients_to_text_about_charter_school_forms(
    config: Config,
) -> list[ClientFromDB]:
    """Clients whose charter-school forms were assigned before today and not yet texted.

    "Before today" is in business time, so forms assigned this afternoon are
    texted tomorrow. A client assigned again after being texted (a later
    "assigned" row than the "texted" row) is texted again.
    """
    today = now_business(config.business_timezone).date()
    start_of_today = business_date_to_utc(today, config.business_timezone)
    db_connection = get_db(config)
    clients = []
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT c.*
            FROM emr_client c
            WHERE c.status IS NOT FALSE
            AND c.pause IS NOT TRUE
            AND c.autismStop IS NOT TRUE
            AND LENGTH(c.id) != 5
            AND EXISTS (
                SELECT 1 FROM emr_audit_log a
                WHERE a.clientId = c.id
                AND a.action = %s
                AND a.createdAt < %s
                AND NOT EXISTS (
                    SELECT 1 FROM emr_audit_log t
                    WHERE t.clientId = c.id
                    AND t.action = %s
                    AND t.createdAt >= a.createdAt
                )
            )
            """,
            (
                CHARTER_SCHOOL_FORMS_ASSIGNED_ACTION,
                start_of_today.replace(tzinfo=None),
                CHARTER_SCHOOL_FORMS_TEXTED_ACTION,
            ),
        )
        for client_data in cursor.fetchall():
            try:
                client_data["questionnaires"] = None
                clients.append(ClientFromDB(**client_data))
            except Exception:
                logger.exception(
                    f"Failed to create ClientFromDB for ID {client_data.get('id', 'Unknown')}"
                )
    return clients


def log_questionnaire_msg(
    config: Config,
    client_id: int,
    openphone_message_id: str,
    *,
    is_failure_reminder: bool = False,
    failure_reason: str | None = None,
    reminder_index: int | None = None,
    variant: str | None = None,
    used_override: bool = False,
) -> None:
    """Logs an automated questionnaire or failure reminder message to the DB.

    `reminder_index`/`variant` identify which `emr_questionnaire_reminder_template`
    row (see `render_reminder_message`) was used for a non-failure reminder, so
    the app's per-client history can show which template went out.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "INSERT IGNORE INTO emr_questionnaire_msg_logs (clientId, openphoneMessageId, isFailureReminder, failureReason, sentAt) VALUES (%s, %s, %s, %s, NOW())",
            (client_id, openphone_message_id, int(is_failure_reminder), failure_reason),
        )
        record_audit_log(
            db_connection,
            "internal.questionnaire.messageSent",
            client_id,
            detail={
                "openphoneMessageId": openphone_message_id,
                "isFailureReminder": is_failure_reminder,
                "failureReason": failure_reason,
                "reminderIndex": reminder_index,
                "variant": variant,
                "usedOverride": used_override,
            },
        )
        db_connection.commit()


def get_questionnaire_rules(config: Config) -> list[dict]:
    """Load questionnaire assignment rules from the database.

    Returns a list of dicts with keys: daeval, diagnosis, minAge, maxAge, questionnaires (list[str]).
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT daeval, diagnosis, minAge, maxAge, questionnaires FROM emr_questionnaire_rule"
        )
        rows = cursor.fetchall()

    rules = []
    for row in rows:
        qs = row["questionnaires"]
        if isinstance(qs, str):
            qs = json.loads(qs)
        rules.append(
            {
                "daeval": row["daeval"],
                "diagnosis": row["diagnosis"],
                "minAge": row["minAge"],
                "maxAge": row["maxAge"],
                "questionnaires": qs,
            }
        )
    return rules


def get_assessment_types(config: Config) -> list[dict]:
    """Load assessment type definitions from the database.

    This is the canonical per-instrument age range (questionnaire_rule's
    minAge/maxAge are a business rule for a daeval/diagnosis combo, and can
    be narrower than what the instrument itself supports).

    Returns a list of dicts with keys: name, site, minAge, maxAge, minutes, inPerson.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT name, site, minAge, maxAge, minutes, inPerson FROM emr_assessment_type"
        )
        rows = cursor.fetchall()

    return [
        {
            "name": row["name"],
            "site": row["site"],
            "minAge": row["minAge"],
            "maxAge": row["maxAge"],
            "minutes": row["minutes"],
            "inPerson": bool(row["inPerson"]),
        }
        for row in rows
    ]


def _get_most_recent_appointment_dates(
    config: Config, daeval_types: tuple[str, ...]
) -> dict[int, date]:
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        placeholders = ", ".join(["%s"] * len(daeval_types))
        sql = f"""
            SELECT clientId, MAX(startTime) AS mostRecent
            FROM emr_appointment
            WHERE daEval IN ({placeholders})
              AND cancelled = 0
              AND billingOnly = 0
              AND placeholder = 0
            GROUP BY clientId
        """
        cursor.execute(sql, daeval_types)
        rows = cursor.fetchall()

    return {
        row["clientId"]: row["mostRecent"].date()
        for row in rows
        if row["mostRecent"] is not None
    }


def get_most_recent_eval_appointment_dates(config: Config) -> dict[int, date]:
    """Return a map of clientId to the start date of their most recent eval appointment.

    Used to determine the age a client should be treated as for questionnaire
    eligibility: their age at their most recent eval appointment if they have
    one, otherwise their current age.
    """
    return _get_most_recent_appointment_dates(config, ("EVAL", "DAEVAL"))


def get_most_recent_da_appointment_dates(config: Config) -> dict[int, date]:
    """Return a map of clientId to the start date of their most recent DA appointment."""
    return _get_most_recent_appointment_dates(config, ("DA", "DAEVAL"))


def get_most_recent_daeval_appointment_dates(config: Config) -> dict[int, date]:
    """Return a map of clientId to the start date of their most recent DAEVAL appointment."""
    return _get_most_recent_appointment_dates(config, ("DAEVAL",))


def get_unpaid_archived_reports(config: Config, days: int = 90) -> list[str]:
    """Names of clients whose report left the punch list (was archived) within
    `days` days while billed, "AJP Review Done" unmarked, and never paid by a
    piecework run. Piecework only reads the punch list, so these are invisible to it."""
    db_connection = get_db(config)
    try:
        with db_connection, db_connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT c.fullName, r.clientId
                FROM emr_report r
                JOIN emr_client c ON c.id = r.clientId
                LEFT JOIN emr_piecework_report_tracking t ON t.clientId = r.clientId
                WHERE r.archivedAt >= NOW() - INTERVAL %s DAY
                  AND r.billed = 1
                  AND r.firstReviewDone = 0
                  AND t.clientId IS NULL
                ORDER BY r.archivedAt
                """,
                (days,),
            )
            return [
                f"{row['fullName']} ({row['clientId']})" for row in cursor.fetchall()
            ]
    except Exception:
        logger.exception("Failed to look up unpaid archived reports")
    return []


def get_self_report_writers(config: Config, client_ids: list[int]) -> dict[int, str]:
    """Map each client id to the providerName of the evaluator on their most recent
    non-billing-only 96136 appointment among evaluators with writesOwnReports=True.
    Clients with no such appointment are left out."""
    if not client_ids:
        return {}
    placeholders = ", ".join(["%s"] * len(client_ids))
    db_connection = get_db(config)
    try:
        with db_connection, db_connection.cursor() as cursor:
            sql = f"""
                SELECT a.clientId, e.providerName
                FROM emr_appointment a
                JOIN emr_evaluator e ON a.evaluatorNpi = e.npi
                WHERE a.clientId IN ({placeholders})
                  AND a.billingOnly = 0
                  AND a.cancelled = 0
                  AND a.cpt LIKE %s
                  AND e.writesOwnReports = 1
                ORDER BY a.startTime ASC
            """
            cursor.execute(sql, (*client_ids, "%96136%"))
            # Ascending order, so the latest appointment per client wins.
            return {
                row["clientId"]: str(row["providerName"]) for row in cursor.fetchall()
            }
    except Exception:
        logger.exception("Failed to look up self-report writers")
    return {}


def get_most_recent_failure(
    client: FailedClientFromDB,
    reasons: Collection[str] | None = None,
) -> Failure | None:
    """Get the most recent failure that is still not resolved from the given client by taking max of failure["failedDate"].

    If `reasons` is given, only failures with one of those reasons are considered.
    """
    unresolved_failures = (
        f
        for f in client.failure
        if (f["reminded"] < 100)
        and f["failedDate"] is not None
        and (reasons is None or f["reason"] in reasons)
    )

    return max(
        unresolved_failures, key=lambda f: cast(date, f["failedDate"]), default=None
    )


def get_reminder_settings(config: Config) -> dict:
    """Load the questionnaire reminder cadence settings.

    Returns a dict with stage2OffsetDays, stage3OffsetDays, escalationSilenceDays.
    Falls back to the defaults baked into the schema if no row exists yet.
    """
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT stage2OffsetDays, stage3OffsetDays, escalationSilenceDays "
            "FROM emr_questionnaire_reminder_settings LIMIT 1"
        )
        row = cursor.fetchone()
    if row is None:
        return {
            "stage2OffsetDays": 14,
            "stage3OffsetDays": 7,
            "escalationSilenceDays": 3,
        }
    return row


def get_reminder_templates(config: Config) -> dict[tuple[int, str], str]:
    """Load the global default reminder message per (reminderIndex, variant)."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT reminderIndex, variant, message FROM emr_questionnaire_reminder_template"
        )
        rows = cursor.fetchall()
    return {(row["reminderIndex"], row["variant"]): row["message"] for row in rows}


def get_reminder_overrides(config: Config) -> dict[tuple[int, date, int], str]:
    """Load per-client, per-batch, per-stage reminder message overrides."""
    db_connection = get_db(config)
    with db_connection, db_connection.cursor() as cursor:
        cursor.execute(
            "SELECT clientId, sent, reminderIndex, message FROM emr_questionnaire_reminder_override"
        )
        rows = cursor.fetchall()
    return {
        (row["clientId"], row["sent"], row["reminderIndex"]): row["message"]
        for row in rows
    }
