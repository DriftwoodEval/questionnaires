import re

from utils.custom_types import RecordsContact

# Common misspellings seen on client forms, mapped to the canonical district name.
MISSPELLINGS = {
    "berkley": "berkeley",
}

# The client hasn't finished onboarding yet. Routine, so these stay off the
# failure sheet.
INCOMPLETE_ONBOARDING_REASONS = ("portal not opened", "docs not signed")


class RecordsRequestError(Exception):
    """An expected consent-form/validation problem whose message is safe to surface.

    Lets the failure handler fall back to "Unhandled error" only for genuinely
    unexpected crashes, not for known human-readable failures.
    """


def classify_failure(error: Exception, client_name: str) -> tuple[str, bool]:
    """Return the message to report for a failed records request, and whether it
    belongs on the failure sheet."""
    reason = str(error)
    if reason in INCOMPLETE_ONBOARDING_REASONS:
        return reason, False
    if isinstance(error, RecordsRequestError):
        return reason, True
    return f"Unhandled error for {client_name}", True


def normalize_district(name: str | None) -> str:
    if not name:
        return ""

    pattern = r"\b(county school district|school district|county)\b"

    clean = re.sub(rf"(?i){pattern}", "", name)

    normalized = " ".join(clean.split()).lower()

    return MISSPELLINGS.get(normalized, normalized)


def resolve_school_contact(
    name: str, school_contacts: dict[str, RecordsContact]
) -> tuple[str, RecordsContact] | tuple[None, None]:
    """Helper to find a contact by name or alias."""
    name = name.lower().strip()
    if name in school_contacts:
        return name, school_contacts[name]
    for canonical_name, contact in school_contacts.items():
        if name in [a.lower().strip() for a in contact.aliases]:
            return canonical_name, contact
    return None, None
