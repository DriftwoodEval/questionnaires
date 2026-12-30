import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime
from pathlib import Path
from typing import NamedTuple, cast
from urllib.parse import urlparse

import pandas as pd
from dateutil.relativedelta import relativedelta
from driftwood_common.constants import BUSINESS_TIMEZONE
from driftwood_common.timezone import business_date_to_utc, now_business
from loguru import logger
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.support import expected_conditions as ec
from selenium.webdriver.support.ui import WebDriverWait

from utils.custom_types import (
    ClientFromDB,
    ClientWithQuestionnaires,
    Config,
    FailedClientFromDB,
    Questionnaire,
    Services,
)
from utils.database import update_questionnaires_in_db
from utils.platforms.mhs import check_mhs_completed
from utils.platforms.novopsych import check_novopsych_completed
from utils.selenium import (
    initialize_selenium,
    quit_selenium,
    save_screenshot_to_path,
    wait_for_page_load,
    wait_for_url_stability,
)

MAX_WORKERS = 5

# Sent and still waiting on the client.
PENDING_STATUSES = ("PENDING", "POSTDA_PENDING", "POSTEVAL_PENDING")


def _in_current_session(client: ClientWithQuestionnaires, q: Questionnaire) -> bool:
    """Whether a questionnaire dict belongs to the client's current session.

    Clients can go inactive and later reactivate under the same id; on
    reactivation `sessionStartedAt` is stamped and prior questionnaires should
    stop counting toward completion/battery checks. `None` means the client
    has never been reset, so all history counts.
    """
    if not client.sessionStartedAt:
        return True
    q_date = q.get("sent") or q.get("updatedAt")
    if not q_date:
        return True
    if isinstance(q_date, date) and not isinstance(q_date, datetime):
        # sent is a business-local calendar date (no time component);
        # sessionStartedAt is a true UTC instant, so convert to compare.
        q_date = business_date_to_utc(q_date, BUSINESS_TIMEZONE).replace(tzinfo=None)
    return q_date >= client.sessionStartedAt


def all_questionnaires_done(client: ClientWithQuestionnaires) -> bool:
    """Check if all questionnaires for a given client are completed."""
    done_statuses = {"COMPLETED", "EXTERNAL"}
    return all(
        q["status"] in done_statuses
        for q in client.questionnaires
        if isinstance(q, dict)
        and q.get("status") != "ARCHIVED"
        and _in_current_session(client, q)
    )


def filter_inactive_and_not_pending(
    clients: dict[int, ClientWithQuestionnaires],
) -> dict[int, ClientWithQuestionnaires]:
    """Filter out clients that are inactive and don't have pending or ignoring questionnaires."""
    return {
        client.id: client
        for client in clients.values()
        if client.status is True
        and any(
            q.get("status") in (*PENDING_STATUSES, "SPANISH", "IGNORING", "RESPONDED")
            for q in client.questionnaires
            if isinstance(q, dict) and _in_current_session(client, q)
        )
    }


def check_if_ignoring(client: ClientWithQuestionnaires) -> bool:
    """Check if any questionnaire for the given client is being ignored or has a reply."""
    return any(
        q["status"] in ("IGNORING", "RESPONDED")
        for q in client.questionnaires
        if isinstance(q, dict)
    )


def generate_screenshot_filename(status: str, q_type: str, url: str) -> str:
    """Creates a filename for a screenshot based on information about the questionnaire."""
    parsed = urlparse(url)

    # Clean the host (e.g., 'qosa.pearsonassessments.com' -> 'pearsonassessments')
    host_parts = parsed.netloc.split(".")
    domain = host_parts[-2] if len(host_parts) > 1 else host_parts[0]

    path_clean = re.sub(r"[^\w\-]+", "_", parsed.path.strip("/"))
    query_clean = re.sub(r"[^\w\-]+", "_", parsed.query.strip())

    url_identity = "_".join(filter(None, [path_clean, query_clean]))
    if not url_identity:
        url_identity = "unknown"

    safe_type = re.sub(r"[^\w\-]+", "_", q_type)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    return f"{status.upper()}_{safe_type}_{domain}_{url_identity}_{timestamp}.png"


def save_screenshot_deduped(
    driver: WebDriver, screenshots_dir: Path, filename: str
) -> None:
    """Save a screenshot, replacing any prior screenshot with the same status/type/questionnaire identity."""
    # Filename format: {STATUS}_{type}_{domain}_{url_identity}_{YYYYMMDD}_{HHMMSS}.png
    # Strip the trailing _YYYYMMDD_HHMMSS (16 chars) + .png (4 chars) to get the identity prefix.
    stem = filename[:-4]  # strip .png
    prefix = stem[:-16]  # strip _YYYYMMDD_HHMMSS
    for old in screenshots_dir.glob(f"{prefix}_*.png"):
        old.unlink()
        logger.debug(f"Removed old screenshot: {old.name}")
    save_screenshot_to_path(driver, screenshots_dir / filename)


# Text on each platform's success screen, by link host. The first entry is the English
# text, which qsend also quotes to clients in the TA message.
COMPLETION_TEXTS = {
    "mhs.com": [
        "Thank you for completing",
        "Gracias por contestar",
        "This link has already been used",
        "We have received your answers",
        "Hemos recibido sus respuestas",
    ],
    "pearsonassessments.com": [
        "Test Completed!",
        "¡Prueba completada!",
    ],
    "wpspublish.com": [
        "This assessment is not available at this time",
        "Esta evaluación no está disponible en este momento",
    ],
}


def check_q_done(driver: WebDriver, q_link: str, q_type: str) -> bool:
    """Checks questionnaire completion status and captures evidence."""
    url_patterns = {
        "ASRS (2-5 Years)": "/asrs_web/",
        "ASRS (6-18 Years)": "/asrs_web/",
        "Conners EC": "/CEC/",
        "Conners 4": "/conners4",
        "DP-4": ["respondent.wpspublish.com", "hub-respondent.wpspublish.com"],
    }

    completion_xpaths = {
        host: " | ".join(f"//*[contains(text(), '{text}')]" for text in texts)
        for host, texts in COMPLETION_TEXTS.items()
    }

    wait = WebDriverWait(driver, 15)

    final_url = ""
    parsed_url = urlparse(q_link)
    link_host = parsed_url.netloc

    def capture_outcome(status: str):
        filename = generate_screenshot_filename(status, q_type, q_link)
        save_screenshot_deduped(driver, Path("logs/screenshots"), filename)

    try:
        driver.get(q_link)
        final_url = wait_for_url_stability(driver)

        if not wait_for_page_load(driver):
            return False

        if q_type in url_patterns:
            expected = url_patterns[q_type]
            patterns = [expected] if isinstance(expected, str) else expected

            if not any(pattern in final_url for pattern in patterns):
                logger.warning(
                    f"URL mismatch: Expected one of {patterns} in URL for type '{q_type}', but got '{final_url}'"
                )

        for host_key, xpath in completion_xpaths.items():
            if host_key in link_host:
                logger.info(f"Checking {host_key} completion for {q_link}")
                wait.until(ec.presence_of_element_located((By.XPATH, xpath)))
                logger.info(f"Completion found for {q_link}: {xpath}")
                capture_outcome("COMPLETED")
                return True

        logger.warning(f"Unknown or unsupported questionnaire host in link: {q_link}")
        capture_outcome("UNKNOWN_HOST")
        return False

    except (TimeoutException, NoSuchElementException):
        logger.info(
            f"Questionnaire at {q_link} is likely not completed (Timeout waiting for completion message)."
        )
        capture_outcome("INCOMPLETE")
        return False

    except WebDriverException as e:
        if "Read timed out" in str(e):
            raise
        logger.exception(f"WebDriver error checking questionnaire at {q_link}")
        capture_outcome("WEBDRIVER_ERROR")
        return False

    except Exception:
        logger.exception(f"{q_link}")
        capture_outcome("UNKNOWN_ERROR")
        raise


def check_questionnaires(
    config: Config,
    clients: dict[int, ClientWithQuestionnaires],
    services: Services,
    dry_run: bool = False,
    progress_callback: Callable[[int, int], None] | None = None,
) -> tuple[
    list[ClientWithQuestionnaires],
    list[str],
]:
    """Check if all questionnaires for the given clients are completed using parallel execution."""
    if not clients:
        return [], []

    # Get the initially completed clients to track progress
    initially_completed_ids = {
        client_id
        for client_id, client in clients.items()
        if all_questionnaires_done(client)
    }

    tasks = []
    for client in clients.values():
        if client.id in initially_completed_ids:
            logger.info(f"{client.fullName} has already completed their questionnaires")
            continue

        for questionnaire in client.questionnaires:
            if questionnaire["status"] == "COMPLETED":
                logger.info(
                    f"{client.fullName}'s {questionnaire['questionnaireType']} is already done"
                )
                continue
            if questionnaire["status"] == "ARCHIVED":
                logger.info(
                    f"{client.fullName}'s {questionnaire['questionnaireType']} is archived"
                )
                continue
            if not questionnaire["link"]:
                logger.warning(
                    f"No link found for {client.fullName}'s {questionnaire['questionnaireType']}"
                )
                continue
            tasks.append((client, questionnaire))

    if not tasks:
        return [], []

    updated_clients_set = set()
    error_clients: list[str] = []

    def _check_single_q(task):
        client, questionnaire = task
        logger.info(
            f"Checking {client.fullName}'s {questionnaire['questionnaireType']}"
        )
        for attempt in range(3):
            try:
                q_driver = initialize_selenium()
                try:
                    if questionnaire["questionnaireType"] == "CAT-Q":
                        is_done = check_novopsych_completed(
                            q_driver,
                            services,
                            client.firstName,
                            client.lastName,
                        )
                        if is_done:
                            filename = generate_screenshot_filename(
                                "COMPLETED_NOVOPSYCH",
                                questionnaire["questionnaireType"],
                                questionnaire["link"],
                            )
                            save_screenshot_deduped(
                                q_driver, Path("logs/screenshots"), filename
                            )
                    else:
                        is_done = check_q_done(
                            q_driver,
                            questionnaire["link"],
                            questionnaire["questionnaireType"],
                        )

                        if (
                            not is_done
                            and questionnaire["link"]
                            and "mhs.com" in questionnaire["link"]
                        ):
                            is_done = check_mhs_completed(
                                q_driver,
                                services,
                                client.id,
                                questionnaire["questionnaireType"],
                                questionnaire["sent"],
                            )
                            if is_done:
                                filename = generate_screenshot_filename(
                                    "COMPLETED_MHS_PORTAL",
                                    questionnaire["questionnaireType"],
                                    questionnaire["link"],
                                )
                                save_screenshot_deduped(
                                    q_driver, Path("logs/screenshots"), filename
                                )

                    if is_done:
                        questionnaire["status"] = "COMPLETED"
                        logger.info(
                            f"{client.fullName}'s {questionnaire['questionnaireType']} is COMPLETED"
                        )
                        return client.id, True
                    logger.warning(
                        f"{client.fullName}'s {questionnaire['questionnaireType']} is {questionnaire['status']}"
                    )
                    return client.id, False
                finally:
                    quit_selenium(q_driver)
            except WebDriverException as e:
                if "Read timed out" in str(e) and attempt < 2:
                    logger.warning(
                        f"Timeout checking {client.fullName}'s {questionnaire['questionnaireType']}, retrying (attempt {attempt + 2}/3)"
                    )
                    continue
                logger.error(
                    f"Error checking questionnaires for {client.fullName}: {e}"
                )
                return client.id, e
            except Exception as e:
                logger.error(
                    f"Error checking questionnaires for {client.fullName}: {e}"
                )
                return client.id, e
        raise RuntimeError("unreachable")

    workers = 1 if dry_run else MAX_WORKERS
    total = len(tasks)
    results = []
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(_check_single_q, task) for task in tasks]
        for done, future in enumerate(as_completed(futures), start=1):
            results.append(future.result())
            if progress_callback:
                progress_callback(done, total)

    for client_id, result in results:
        if isinstance(result, bool):
            if result:
                updated_clients_set.add(client_id)
        else:
            error_clients.append(f"{clients[client_id].fullName}: {result}")

    updated_clients = [clients[cid] for cid in updated_clients_set]
    if updated_clients:
        update_questionnaires_in_db(config, updated_clients)

    # Return clients that became completed in this run
    completed_clients = []
    for client in updated_clients:
        if all_questionnaires_done(client):
            logger.success(f"{client.fullName} has completed all questionnaires")
            completed_clients.append(client)

    return completed_clients, error_clients


def get_most_recent_not_done(
    client: ClientWithQuestionnaires,
) -> Questionnaire | None:
    """Get the most recent questionnaire that is still PENDING, POSTDA_PENDING, or POSTEVAL_PENDING from the given client by taking max of q["sent"]."""
    pending_and_sent = (
        q
        for q in client.questionnaires
        if q["status"] in PENDING_STATUSES
        and q["sent"] is not None
        and _in_current_session(client, q)
    )

    return max(pending_and_sent, key=lambda q: cast(date, q["sent"]), default=None)


def normalize_q_name(name: str) -> str:
    """Strip the " Self" suffix some questionnaire types use to mark the self-report variant."""
    return name.removesuffix(" Self")


def check_client_failed(
    prev_failed_clients: dict[int, FailedClientFromDB], client_info: pd.Series
) -> tuple[bool, str | None]:
    """Checks if the client has a previous, unresolved failure that prevents scheduling.

    Args:
        prev_failed_clients (dict): Dictionary of previously failed clients (ID -> FailedClientFromDB object).
        client_info (pd.Series): Pandas Series containing the client to be checked's data.

    Returns:
        tuple[bool, Union[str, None]]: (True, error_reason) if a match is found, otherwise (False, None).
    """
    if not prev_failed_clients:
        return (False, None)

    client_id_raw = client_info.get("Client ID")
    if not client_id_raw:
        return (False, None)

    try:
        client_id = int(client_id_raw)
    except ValueError:
        logger.warning(f"Client ID '{client_id_raw}' is not a valid integer.")
        return (False, None)

    if client_id not in prev_failed_clients:
        return (False, None)

    prev_failed_client = prev_failed_clients[client_id]

    current_daeval = client_info.get("daeval")

    for failure in prev_failed_client.failure:
        if failure.get("reminded", 0) >= 100:
            continue

        prev_daeval = failure.get("daEval", None)
        reason = failure.get("reason", None)

        # Don't count records failures for QSend
        if prev_daeval == "Records":
            continue

        error = str(reason).lower() if reason else None

        if current_daeval == "DA":
            return (True, error)

        if current_daeval == "EVAL":
            if prev_daeval == "DA":
                continue
            return (True, error)

        if current_daeval == "DAEVAL":
            return (True, error)

    return (False, None)


def check_client_previous(
    prev_clients: dict[int, ClientFromDB], client_info: pd.Series
):
    """Check if a client has any questionnaires from a previous run.

    Returns:
        list | None: A list of questionnaires for the client, if the client was found in the previous clients dictionary and had questionnaires. Otherwise, None.
    """
    if not prev_clients:
        return None

    client_id = int(client_info["Client ID"])

    if client_id in prev_clients:
        return prev_clients[client_id].questionnaires

    return None


# Human-readable labels for the "Previous Error" values that `check_client_failed`
# carries through to the retry attempt that resolves them (see the exempt list in
# qsend.py's main loop). Anything else falls back to the raw reason string.
_RESOLVED_REASON_LABELS: dict[str, str] = {
    "too young": "client is now old enough",
    "portal not opened": "client opened the TA portal",
    "docs not signed": "client signed required documents",
    "not in db": "client was found in the system",
    "no dob": "client's date of birth was added",
    "unable to find client": "client was found on the platform",
    "unknown questionnaire needs": "questionnaire needs were resolved",
}


def determine_send_reason(
    client_info: pd.Series,
    client_from_db: ClientFromDB,
    previous_questionnaires: list | None,
    prev_failed_clients: dict[int, FailedClientFromDB],
) -> str:
    """Determines why a client is being sent a questionnaire on this run, for display
    in winnonah's referral/questionnaire history (see `internal.questionnaire.create`).

    Checked in priority order: an ASD/ADHD reclassification (which can newly include
    a client in the EVAL-needed filter in `get_clients_to_send`) is the most specific
    and surprising reason when it applies, ahead of a previously-failing gate (portal,
    docs, age, etc.) that this run found resolved, ahead of this being the client's
    first-ever questionnaire. Falls back to "Automated send" when none of those apply,
    which mainly covers a client freshly pushed to the punch list.
    """
    current_asd_adhd = client_info.get("For")
    if (
        client_from_db.asdAdhd
        and current_asd_adhd
        and (client_from_db.asdAdhd != current_asd_adhd)
    ):
        return (
            f"ASD/ADHD status changed ({client_from_db.asdAdhd} to {current_asd_adhd})"
        )

    previous_error = client_info.get("Previous Error")
    # A real "Previous Error" is only ever set by `check_client_failed` as a
    # string; a missing/unset value can come back as None or (if the Series
    # was built with a None in that column) NaN, which `pd.Series.get`
    # otherwise returns as a truthy float.
    if isinstance(previous_error, str) and previous_error:
        label = _RESOLVED_REASON_LABELS.get(previous_error)
        return f"Resolved: {label or previous_error}"

    client_id = int(client_info["Client ID"])
    if not previous_questionnaires and client_id not in prev_failed_clients:
        return "New on list"

    return "Automated send"


def _resolve_wanted_diagnoses(asd_adhd: str | None) -> set[str]:
    """Convert a client's asdAdhd field to a set of diagnosis strings for rule matching."""
    if not asd_adhd:
        return {"ASD", "ADHD", "LD"}
    normalized = "ASD+ADHD" if asd_adhd == "Both" else asd_adhd
    diagnoses: set[str] = set()
    if "ASD" in normalized:
        diagnoses.add("ASD")
    if "ADHD" in normalized:
        diagnoses.add("ADHD")
    if "LD" in normalized:
        diagnoses.add("LD")
    return diagnoses or {"ASD", "ADHD", "LD"}


def _resolve_applicable_rules(
    client: ClientWithQuestionnaires,
    rules: list[dict],
    most_recent_eval_date: date | None = None,
) -> tuple[list[dict], int | None]:
    """Pick the questionnaire rules applicable to a client, grouped by
    (daeval, diagnosis).

    Within each group, a rule is considered applicable if every
    questionnaire type it requires has already been sent to the client
    (status not JUST_ADDED or ARCHIVED) and the rule's band is not older
    than the client's current age (younger or accurate bands only, since
    an older band's questionnaires shouldn't be treated as satisfied
    before the client has grown into them); when multiple such rules in a
    group fully match because their questionnaire types overlap (e.g.
    shared across age bands), the rule requiring the most types is
    preferred as the closest match to what was actually sent. If no rule
    in a group fully matches yet, that group falls back to filtering by
    the client's age at their most recent eval appointment.

    Returns (applicable_rules, age_in_years).
    """
    wanted_diagnoses = _resolve_wanted_diagnoses(client.asdAdhd)

    diagnosis_filtered = [
        r
        for r in rules
        if r.get("diagnosis") is None or r.get("diagnosis") in wanted_diagnoses
    ]

    unsent_statuses = {"JUST_ADDED", "ARCHIVED"}
    active_sent_types = {
        q["questionnaireType"]
        for q in client.questionnaires
        if q.get("status") not in unsent_statuses and _in_current_session(client, q)
    }

    groups: dict[tuple[str, str | None], list[dict]] = {}
    for rule in diagnosis_filtered:
        key = (rule["daeval"], rule.get("diagnosis"))
        groups.setdefault(key, []).append(rule)

    age_in_years = relativedelta(
        most_recent_eval_date or now_business().date(), client.dob
    ).years
    applicable: list[dict] = []

    for group_rules in groups.values():
        fully_matched = [
            r
            for r in group_rules
            if r.get("questionnaires")
            and set(r["questionnaires"]).issubset(active_sent_types)
            and r["minAge"] <= age_in_years
        ]

        if fully_matched:
            best = max(fully_matched, key=lambda r: len(r["questionnaires"]))
            applicable.append(best)
            continue

        applicable.extend(
            r for r in group_rules if r["minAge"] <= age_in_years <= r["maxAge"]
        )

    return applicable, age_in_years


class _BatteryRules(NamedTuple):
    """A client's applicable rules, with their questionnaire types split by battery."""

    applicable: list[dict]
    age_in_years: int | None
    da_only: set[str]
    eval_only: set[str]
    daeval: set[str]


def _resolve_battery_rules(
    client: ClientWithQuestionnaires,
    rules: list[dict],
    most_recent_eval_date: date | None = None,
) -> _BatteryRules:
    """Resolve a client's applicable rules once and bucket their types by battery."""
    applicable, age_in_years = _resolve_applicable_rules(
        client, rules, most_recent_eval_date
    )
    battery = _BatteryRules(applicable, age_in_years, set(), set(), set())
    buckets = {
        "DA": battery.da_only,
        "EVAL": battery.eval_only,
        "DAEVAL": battery.daeval,
    }
    for rule in applicable:
        if rule["daeval"] in buckets:
            buckets[rule["daeval"]].update(rule.get("questionnaires") or [])
    return battery


def _resolve_da_eval(
    battery: _BatteryRules, have: set[str]
) -> tuple[bool | None, bool | None, tuple[bool, bool, bool]]:
    """Whether the DA and EVAL batteries are covered by the `have` types.

    Each of DA and EVAL is satisfied by its own rules alone, or by the DAEVAL
    rules alone; None means there's no rule for it. Also returns the raw
    (da_ok, eval_ok, daeval_ok) flags for debug logging.
    """
    da_ok = bool(battery.da_only) and battery.da_only.issubset(have)
    eval_ok = bool(battery.eval_only) and battery.eval_only.issubset(have)
    daeval_ok = bool(battery.daeval) and battery.daeval.issubset(have)

    da: bool | None = None
    if da_ok or daeval_ok:
        da = True
    elif battery.da_only:
        da = False

    eval_: bool | None = None
    if eval_ok or daeval_ok:
        eval_ = True
    elif battery.eval_only:
        eval_ = False

    return da, eval_, (da_ok, eval_ok, daeval_ok)


def _battery_sent(
    client: ClientWithQuestionnaires, battery: _BatteryRules, verbose: bool
) -> tuple[bool | None, bool | None]:
    unsent_statuses = {"JUST_ADDED", "ARCHIVED"}
    active_sent_types = {
        q["questionnaireType"]
        for q in client.questionnaires
        if q.get("status") not in unsent_statuses and _in_current_session(client, q)
    }
    da_sent, eval_sent, (da_ok, eval_ok, daeval_ok) = _resolve_da_eval(
        battery, active_sent_types
    )

    if verbose:
        all_q_statuses = {
            q["questionnaireType"]: q["status"] for q in client.questionnaires
        }
        logger.debug(
            f"[battery-sent] {client.fullName} (ID:{client.id}) "
            f"asdAdhd={client.asdAdhd!r} age={battery.age_in_years}"
        )
        logger.debug(
            f"  applicable rules ({len(battery.applicable)}): "
            + ", ".join(
                f"[{r['daeval']}:{r['diagnosis']}]={r['questionnaires']}"
                for r in battery.applicable
            )
        )
        logger.debug(
            f"  da_only={battery.da_only} eval_only={battery.eval_only} daeval={battery.daeval}"
        )
        logger.debug(
            f"  da_ok={da_ok} eval_ok={eval_ok} daeval_ok={daeval_ok} | active={active_sent_types}"
        )
        logger.debug(f"  all_statuses={all_q_statuses}")
        if da_sent is False:
            logger.warning(f"  MISSING from DA: {battery.da_only - active_sent_types}")
        if eval_sent is False:
            logger.warning(
                f"  MISSING from EVAL: {battery.eval_only - active_sent_types}"
            )
        logger.info(f"  => da_sent={da_sent}  eval_sent={eval_sent}")

    return da_sent, eval_sent


def _battery_done(
    client: ClientWithQuestionnaires, battery: _BatteryRules, verbose: bool
) -> tuple[bool | None, bool | None]:
    done_statuses = {"COMPLETED", "EXTERNAL"}
    completed_types = {
        q["questionnaireType"]
        for q in client.questionnaires
        if q.get("status") in done_statuses and _in_current_session(client, q)
    }
    da_done, eval_done, (da_ok, eval_ok, daeval_ok) = _resolve_da_eval(
        battery, completed_types
    )

    if verbose:
        logger.debug(
            f"[battery-done] {client.fullName} (ID:{client.id}) "
            f"asdAdhd={client.asdAdhd!r} age={battery.age_in_years}"
        )
        logger.debug(
            f"  da_only={battery.da_only} eval_only={battery.eval_only} daeval={battery.daeval}"
        )
        logger.debug(
            f"  da_ok={da_ok} eval_ok={eval_ok} daeval_ok={daeval_ok} | completed={completed_types}"
        )
        if da_done is False:
            logger.warning(f"  NOT DONE in DA: {battery.da_only - completed_types}")
        if eval_done is False:
            logger.warning(f"  NOT DONE in EVAL: {battery.eval_only - completed_types}")
        logger.info(f"  => da_done={da_done}  eval_done={eval_done}")

    return da_done, eval_done


def check_battery_sent(
    client: ClientWithQuestionnaires,
    rules: list[dict],
    verbose: bool = False,
    most_recent_eval_date: date | None = None,
) -> tuple[bool | None, bool | None]:
    """Check if DA and EVAL questionnaire batteries have been sent for a client.

    Returns (da_sent, eval_sent) where each is:
      True: all required types exist and all have status != JUST_ADDED and != ARCHIVED
      False: any required type is missing, JUST_ADDED, or ARCHIVED
      None: no applicable rules for this battery (don't update the column)

    Rule selection prefers matching against questionnaires already sent to
    the client (see `_resolve_applicable_rules`); `most_recent_eval_date`,
    if given, is only used as an age fallback when nothing's been sent yet.
    """
    battery = _resolve_battery_rules(client, rules, most_recent_eval_date)
    return _battery_sent(client, battery, verbose)


def check_battery_completeness(
    client: ClientWithQuestionnaires,
    rules: list[dict],
    verbose: bool = False,
    most_recent_eval_date: date | None = None,
) -> tuple[bool | None, bool | None]:
    """Check if DA and EVAL questionnaire batteries are complete for a client.

    Returns (da_done, eval_done) where each is:
      True: all required types for this battery are COMPLETED or EXTERNAL
      False: at least one required type is not done
      None: no applicable rules for this battery (don't update the column)

    Rule selection is the same as `check_battery_sent`.
    """
    battery = _resolve_battery_rules(client, rules, most_recent_eval_date)
    return _battery_done(client, battery, verbose)


def check_batteries(
    client: ClientWithQuestionnaires,
    rules: list[dict],
    verbose: bool = False,
    most_recent_eval_date: date | None = None,
) -> tuple[tuple[bool | None, bool | None], tuple[bool | None, bool | None]]:
    """Both `check_battery_sent` and `check_battery_completeness`, resolving
    the client's rules once. Returns ((da_sent, eval_sent), (da_done, eval_done)).
    """
    battery = _resolve_battery_rules(client, rules, most_recent_eval_date)
    # Done first, matching the old log order of the two checks.
    done = _battery_done(client, battery, verbose)
    return _battery_sent(client, battery, verbose), done
