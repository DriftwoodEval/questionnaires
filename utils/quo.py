"""Quo (OpenPhone) client for this project.

The API logic lives in `driftwood_common.quo_client`. This subclass reads the
sending number and the Quo users from `Config` and `Services`, and caches
message history for the length of a run.
"""

from datetime import date, datetime

from driftwood_common.quo import (
    API_BASE,
    InvalidPhoneNumberError,
    MessageDirection,
    to_e164,
)
from driftwood_common.quo_client import QuoClient
from driftwood_common.timezone import business_date_to_utc
from loguru import logger

from utils.custom_types import Config, Services


def phone_key(phone: str) -> str:
    try:
        return to_e164(phone)
    except InvalidPhoneNumberError:
        return phone


class Quo(QuoClient):
    """The shared Quo client, set up from this project's config and services."""

    def __init__(self, config: Config, services: Services):
        users = services.openphone.users
        super().__init__(
            services.openphone.key,
            main_number=services.openphone.main_number,
            default_user=self._resolve_user_id(config.name, users),
            business_timezone=config.business_timezone,
        )
        self.config = config
        self.referral_user = self._resolve_user_id(config.referral_sender_name, users)
        # (phone, direction) -> (since the fetch covered, messages newest first)
        self._history: dict[
            tuple[str, MessageDirection | None],
            tuple[datetime | None, list[tuple[dict, datetime]]],
        ] = {}

    @staticmethod
    def _resolve_user_id(config_name: str, users: dict) -> str | None:
        """Matches config name to Quo user ID by first name."""
        target_name = config_name.lower()
        for name, user in users.items():
            if name.lower().split()[0] == target_name:
                return user.id
        logger.error(f"User '{config_name} not found in Quo. Using number owner.")
        return None

    def get_no_referral_phones(self) -> set[str]:
        """Phone numbers of Quo contacts with "Don't Send Referral" checked.

        If Quo can't be reached, returns an empty set so referral texts still go out.
        """
        contacts: list[dict] = []
        params: dict[str, str | int] = {"maxResults": 50}
        try:
            while True:
                response = self.session.get(
                    f"{API_BASE}contacts", params=params, timeout=30
                )
                response.raise_for_status()
                body = response.json()
                contacts.extend(body.get("data", []))
                if not body.get("nextPageToken"):
                    break
                params["pageToken"] = body["nextPageToken"]
        except Exception as e:
            logger.error(
                f"Could not read Quo contacts, sending referral texts anyway: {e}"
            )
            return set()
        return phones_with_checked_field(contacts, DONT_SEND_REFERRAL_FIELD)

    def _get_messages(
        self,
        client_phone: str,
        direction: MessageDirection | None,
        since: date | datetime | None,
    ) -> list[tuple[dict, datetime]]:
        """Serve repeat history lookups for a phone from one fetch.

        A cached fetch answers any later lookup with the same direction and
        an equal or later `since`: the API returns the newest messages, so
        trimming the older window to the later `since` gives the same list a
        fresh fetch would. `send_text` drops the phone's entries.
        """
        if isinstance(since, date) and not isinstance(since, datetime):
            since = business_date_to_utc(since, self.business_timezone)
        key = (phone_key(client_phone), direction)

        cached = self._history.get(key)
        if cached is not None:
            cached_since, messages = cached
            if cached_since is None or (since is not None and cached_since <= since):
                return [m for m in messages if since is None or m[1] >= since]

        messages = super()._get_messages(client_phone, direction, since)
        # An empty list is also what a failed lookup returns, so don't keep it.
        if messages:
            self._history[key] = (since, messages)
        return messages

    def send_text(self, message: str, to_number: str, *args, **kwargs) -> dict | None:
        """Send a text, then forget the cached history for that phone."""
        try:
            return super().send_text(message, to_number, *args, **kwargs)
        finally:
            phone = phone_key(to_number)
            for key in [k for k in self._history if k[0] == phone]:
                del self._history[key]


DONT_SEND_REFERRAL_FIELD = "Don't Send Referral"


def phones_with_checked_field(contacts: list[dict], field_name: str) -> set[str]:
    """E.164 phone numbers of contacts whose checkbox field `field_name` is checked."""
    phones: set[str] = set()
    for contact in contacts:
        checked = any(
            f.get("name", "").strip().lower() == field_name.lower()
            and f.get("value") is True
            for f in contact.get("customFields") or []
        )
        if not checked:
            continue
        for entry in contact.get("defaultFields", {}).get("phoneNumbers") or []:
            if entry.get("value"):
                phones.add(phone_key(entry["value"]))
    return phones
