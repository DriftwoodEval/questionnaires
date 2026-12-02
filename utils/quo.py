"""Quo (OpenPhone) client for this project.

The API logic lives in `driftwood_common.quo_client`. This subclass reads the
sending number and the Quo users from `Config` and `Services`, and caches
message history for the length of a run.
"""

from datetime import date, datetime

from driftwood_common.quo import InvalidPhoneNumberError, MessageDirection, to_e164
from driftwood_common.quo_client import QuoClient
from driftwood_common.timezone import business_date_to_utc
from loguru import logger

from utils.custom_types import Config, Services


def _phone_key(phone: str) -> str:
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
        self.private_pay_referral_user = self._resolve_user_id(
            config.private_pay_sender_name, users
        )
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
        key = (_phone_key(client_phone), direction)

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
            phone = _phone_key(to_number)
            for key in [k for k in self._history if k[0] == phone]:
                del self._history[key]
