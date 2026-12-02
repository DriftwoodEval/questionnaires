import atexit
import queue
import re
import sys
import threading
import traceback
import uuid
from datetime import date
from functools import cache
from pathlib import Path
from typing import Literal

import loguru
import requests
import yaml
from driftwood_common.timezone import now_business
from loguru import logger

from utils.custom_types import (
    Config,
    FullConfig,
    LocalSettings,
    Services,
)
from utils.database import add_failure_to_db
from utils.google import add_to_failure_sheet


@cache
def load_local_settings() -> LocalSettings:
    """Load local settings from local_config.yml."""
    local_config_path = Path("config/local_config.yml")

    if not Path.exists(local_config_path):
        logger.error(
            f"Local config file not found at {local_config_path}. Cannot determine API URL."
        )
        sys.exit(1)

    with Path.open(local_config_path) as f:
        local_data = yaml.safe_load(f)

    try:
        local_settings = LocalSettings.model_validate(local_data)
        logger.debug(f"Local settings loaded. API URL: {local_settings.api_url}")
        return local_settings
    except Exception:
        logger.exception("Invalid local config file")
        sys.exit(1)


def load_config() -> tuple[Services, Config]:
    """Load config from API and apply local overrides."""
    local_settings = load_local_settings()

    secret = local_settings.api_secret

    if not secret:
        logger.error("Missing API token in local settings.")

    endpoint = f"{local_settings.api_url.rstrip('/')}/api/internal/py-config"
    headers = {
        "Authorization": f"Bearer {secret}",
        "Content-Type": "application/json",
    }

    logger.debug(f"Fetching config from {endpoint}")
    try:
        response = requests.get(endpoint, headers=headers, timeout=10)

        if response.status_code == 401:
            logger.error(f"Authentication failed against {endpoint}. Check your token.")
            sys.exit(1)

        if response.status_code == 429:
            logger.error(
                f"Rate limited by {endpoint}: too many recent failed auth attempts "
                "from this host. Check your token, then wait before retrying."
            )
            sys.exit(1)

        response.raise_for_status()
        remote_data = response.json()

    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch config from {endpoint}: {e}")
        sys.exit(1)

    try:
        full_config = FullConfig.model_validate(remote_data)
    except Exception:
        logger.exception("Remote config failed validation against FullConfig schema.")
        sys.exit(1)

    config_dict = full_config.config.model_dump()
    overrides = local_settings.config_overrides.model_dump(exclude_none=True)

    if overrides:
        logger.info(f"Applying local overrides: {list(overrides.keys())}")
        config_dict.update(overrides)

    try:
        # Re-validate the 'config' portion with overrides applied
        final_config = Config.model_validate(config_dict)
        final_services = (
            full_config.services
        )  # Services are usually not overridden locally

    except Exception:
        logger.exception("Final merged config failed Pydantic validation.")
        sys.exit(1)

    logger.info("Configuration successfully loaded, merged, and validated.")
    return final_services, final_config


def stderr_log_format(record: "loguru.Record") -> str:
    # Escape < so loguru's color parser doesn't choke on HTML in exception messages.
    # Also escape { } so format_map doesn't treat message content as placeholders.
    safe_msg = (
        record["message"].replace("<", r"\<").replace("{", "{{").replace("}", "}}")
    )
    return (
        f"[<dim>{{time:YY-MM-DD HH:mm:ss}}</dim>] "
        f"<level>{{level: <8}}</level> | "
        f"<level>{safe_msg}</level>\n"
        "{exception}"
    )


class RunLogSink:
    """Ship this run's log records to the winnonah site in batches.

    Records are queued and posted from a background thread so a slow or
    unreachable site never blocks or fails the run. Each record carries the
    `client_id` set by `set_log_client`, if any.
    """

    BATCH_SIZE = 200
    FLUSH_INTERVAL_SECONDS = 2.0

    def __init__(self, app_name: str, api_url: str, secret: str):
        self.app_name = app_name
        self.run_id = str(uuid.uuid4())
        self.endpoint = f"{api_url.rstrip('/')}/api/internal/run-logs"
        self.headers = {"Authorization": f"Bearer {secret}"}
        self.queue: queue.Queue[dict | None] = queue.Queue()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def write(self, message: "loguru.Message") -> None:
        record = message.record
        exception = None
        if record["exception"] is not None:
            exception = "".join(traceback.format_exception(*record["exception"]))
        self.queue.put(
            {
                "time": record["time"].isoformat(),
                "level": record["level"].name,
                "source": f"{record['name']}:{record['function']}:{record['line']}",
                "message": record["message"],
                "exception": exception,
                "clientId": record["extra"].get("client_id"),
            }
        )

    def close(self) -> None:
        """Flush everything still queued and stop the thread."""
        self.queue.put(None)
        self.thread.join(timeout=30)

    def _run(self) -> None:
        batch: list[dict] = []
        done = False
        while not done:
            try:
                item = self.queue.get(timeout=self.FLUSH_INTERVAL_SECONDS)
                if item is None:
                    done = True
                else:
                    batch.append(item)
            except queue.Empty:
                pass
            if batch and (done or len(batch) >= self.BATCH_SIZE or self.queue.empty()):
                self._post(batch)
                batch = []

    def _post(self, lines: list[dict]) -> None:
        # Logging here would feed this sink again, so failures go to stderr only.
        payload = {"runId": self.run_id, "app": self.app_name, "lines": lines}
        try:
            requests.post(
                self.endpoint, json=payload, headers=self.headers, timeout=10
            ).raise_for_status()
        except requests.RequestException as e:
            sys.stderr.write(f"Failed to send run logs: {e}\n")


def add_run_log_sink(app_name: str) -> None:
    """Start shipping this process's logs to the site, flushing at exit."""
    settings = load_local_settings()
    sink = RunLogSink(app_name, settings.api_url, settings.api_secret)
    logger.add(sink.write, level="DEBUG")
    atexit.register(sink.close)


def set_log_client(client_id: int | str | None) -> None:
    """Tag every following log record with this client, until called again."""
    logger.configure(
        extra={"client_id": int(client_id) if client_id is not None else None}
    )


# emr_failure.reason is part of a composite primary key (clientId, reason),
# capping it at 767 chars. Exception messages (e.g. Selenium's TimeoutException,
# which appends a full Stacktrace) can run far longer than that, so they need
# truncating before they're used as the reason, or the DB insert fails outright.
MAX_FAILURE_REASON_LENGTH = 767

# Selenium renders every WebDriverException as "Message: <msg>\nStacktrace:\n...".
# The stacktrace alone can blow past MAX_FAILURE_REASON_LENGTH, and when <msg> is
# empty (a bare WebDriverWait timeout has no message and no stacktrace) all that
# survives is a useless "Message:". Either way the raw string is a bad failure
# reason: it gets stored verbatim and then re-inserted every run by
# check_client_failed, so it sticks around on the dashboard as "Message:".
_SELENIUM_MESSAGE_PREFIX = re.compile(r"^\s*message:\s*", re.IGNORECASE)


def clean_failure_reason(reason: str) -> str:
    """Strip Selenium's 'Message:/Stacktrace:' wrapper from an error string,
    falling back to a readable label when nothing meaningful is left."""
    without_trace = re.split(
        r"\n\s*Stacktrace:", reason, maxsplit=1, flags=re.IGNORECASE
    )[0]
    if not _SELENIUM_MESSAGE_PREFIX.match(without_trace):
        return reason
    body = _SELENIUM_MESSAGE_PREFIX.sub("", without_trace).strip()
    # A message-less WebDriverException stringifies as "Message: None".
    if not body or body == "None":
        return "browser automation error (no detail)"
    return body


def add_failure(
    config: Config,
    client_id: int,
    error: str,
    failed_date: date,
    full_name: str,
    *,
    add_to_sheet: bool | None = True,
    add_to_db: bool | None = True,
    asd_adhd: str | None = None,
    daeval: Literal["DA", "EVAL", "DAEVAL", "Records"] | None = None,
    questionnaires_needed: list[str] | None = None,
    questionnaires_generated: list[dict[str, str]] | None = None,
) -> None:
    """Add a client to the failure sheet and database."""
    error = clean_failure_reason(error)[:MAX_FAILURE_REASON_LENGTH]

    logger.debug(
        f"Failure information: {client_id}, {error}, {failed_date}, {full_name}, {asd_adhd}, {daeval}, {questionnaires_needed}, {questionnaires_generated}"
    )

    if add_to_sheet:
        add_to_failure_sheet(
            config,
            client_id,
            error,
            failed_date,
            full_name,
            asd_adhd=asd_adhd,
            daeval=daeval,
            questionnaires_needed=questionnaires_needed,
            questionnaires_generated=questionnaires_generated,
        )

    if add_to_db:
        add_failure_to_db(config, client_id, error, failed_date, daeval)


def check_distance(x: date) -> int:
    """Calculate the number of days between the given date and today.

    Args:
        x (date): The date to calculate the distance from.

    Returns:
        int: The number of days between x and today, in the practice's timezone.
    """
    delta = now_business().date() - x
    return delta.days
