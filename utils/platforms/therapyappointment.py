import re
from datetime import datetime
from time import sleep

from driftwood_common.constants import BUSINESS_TIMEZONE
from driftwood_common.timezone import business_to_utc
from loguru import logger
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
)
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.remote.webelement import WebElement
from selenium.webdriver.support.ui import WebDriverWait

from utils.constants import SCHOOL_RECORDS_ADULT_AGE
from utils.custom_types import Services
from utils.selenium import (
    click_element,
    find_element,
)

# TherapyAppointment "Docs & Forms" link text for each school-records consent
# form pair. Charter-school clients sign the "Charter School ..." variants,
# where the school is entered under "To be provided to:" instead of a "School
# District" label. Clients SCHOOL_RECORDS_ADULT_AGE or older never have these
# assigned, and check_if_docs_signed ignores them if they are.
STANDARD_RECEIVING = "Receiving Consent to Release of Information"
STANDARD_SENDING = "Sending Consent to Release of Information"
CHARTER_RECEIVING = "Charter School Receiving Release of Information"
CHARTER_SENDING = "Charter School Sending Release of Information"
SCHOOL_RECORDS_FORM_NAMES = frozenset(
    {STANDARD_RECEIVING, STANDARD_SENDING, CHARTER_RECEIVING, CHARTER_SENDING}
)


def login_ta(
    driver: WebDriver,
    services: Services,
    admin: bool = False,
) -> None:
    """Log in to TherapyAppointment."""
    actions = ActionChains(driver)
    logger.debug("Entering username")
    username_field = find_element(driver, By.NAME, "user_username")
    username_field.send_keys(
        services.therapyappointment.admin_username
        if admin
        else services.therapyappointment.username
    )

    logger.debug("Entering password")
    password_field = find_element(driver, By.NAME, "user_password")
    password_field.send_keys(
        services.therapyappointment.admin_password
        if admin
        else services.therapyappointment.password
    )

    logger.debug("Submitting login form")
    actions.send_keys(Keys.ENTER)
    actions.perform()


def check_and_login_ta(
    driver: WebDriver,
    services: Services,
    first_time: bool = False,
    admin: bool = False,
) -> None:
    """Check if logged in to TherapyAppointment and log in if not."""
    ta_url = "https://portal.therapyappointment.com"
    if first_time:
        logger.debug("First time login to TherapyAppointment, logging in now.")
        driver.get(ta_url)
        login_ta(driver, services, admin)
        return
    try:
        logger.debug("Checking if logged in to TherapyAppointment")
        driver.get(ta_url)
        find_element(driver, By.XPATH, "//*[contains(text(), 'Clients')]", timeout=2)
        logger.debug("Already logged in to TherapyAppointment")
    except (NoSuchElementException, TimeoutException):
        logger.debug("Not logged in to TherapyAppointment, logging in now.")
        login_ta(driver, services, admin)


def go_to_client(driver: WebDriver, services: Services, client_id: str) -> str | None:
    """Navigates to the given client in TA and returns the client's URL."""
    # Callers pass the bare numeric client ID (or, from qsend, an already
    # formatted "Human Friendly ID"). Normalize to TA's own display format
    # ("C" + zero-padded 9 digits) so it can be matched exactly against the
    # Account Number cell text below.
    client_id = f"C{re.sub(r'\\D', '', client_id).zfill(9)}"

    def _search_clients(driver: WebDriver, client_id: str) -> None:
        actions = ActionChains(driver)
        logger.info(f"Searching for {client_id} on TA")
        sleep(2)

        logger.debug("Trying to escape random popups")
        actions.send_keys(Keys.ESCAPE)
        actions.perform()

        logger.debug("Entering client ID")
        client_id_label = find_element(
            driver, By.XPATH, "//label[text()='Account Number']"
        )
        client_id_field = client_id_label.find_element(
            By.XPATH, "./following-sibling::input"
        )
        client_id_field.send_keys(client_id)

        logger.debug("Clicking search")
        click_element(driver, By.CSS_SELECTOR, "button[aria-label='Search']")

    def _go_to_client_loop(
        driver: WebDriver, services: Services, client_id: str
    ) -> str:
        check_and_login_ta(driver, services)
        sleep(1)
        logger.debug("Navigating to Clients section")
        click_element(driver, By.XPATH, "//*[contains(text(), 'Clients')]")

        for attempt in range(3):
            try:
                _search_clients(driver, client_id)
                break
            except Exception as e:
                if attempt == 2:
                    logger.error(f"Failed to search after 3 attempts: {e}")
                    raise e
                logger.warning(f"Failed to search: {e}, trying again")
                driver.refresh()

        sleep(1)

        logger.debug("Selecting client profile")

        # The client list table is present (populated with all clients) even
        # before a search runs, and Vuetify may keep already-visible rows
        # mounted while search results are still loading. Scoping to the row
        # whose Account Number cell matches client_id - rather than any row
        # with the generic "Press Enter to view the profile of" link - avoids
        # both clicking a stale/wrong row and racing the search's AJAX filter.
        click_element(
            driver,
            By.XPATH,
            f"//tr[.//td[normalize-space(text())='{client_id}']]"
            "//a[contains(@aria-description, 'Press Enter to view the profile of')]",
        )

        current_url = driver.current_url
        logger.success(f"Navigated to client profile: {current_url}")
        return current_url

    for attempt in range(3):
        try:
            return _go_to_client_loop(driver, services, client_id)
        except Exception as e:
            if attempt == 2:
                logger.error(f"Failed to go to client after 3 attempts: {e}")
                return None
            logger.error(f"Failed to go to client, trying again: {e}")
    return None


def check_if_opened_portal(driver: WebDriver) -> bool:
    """Check if the TA portal has been opened by the client."""
    logger.info("Checking if portal has been opened...")
    try:
        xpath = "//*[contains(normalize-space(.), 'Send Portal Invitation') or contains(normalize-space(.), 'Resend Portal Invitation') or contains(normalize-space(.), 'Username:')]"
        element = find_element(driver, By.XPATH, xpath, 3)
        element_text = element.text
        if (
            "Send Portal Invitation" in element_text
            or "Resend Portal Invitation" in element_text
        ):
            return False
        return "Username:" in element_text
    except TimeoutException:
        return False


_FORM_ROWS_XPATH = "//tbody[@id='online-forms-rows']/tr"
_FORM_NAME_XPATH = "//div[contains(@class, 'doc-name')]"


def _form_named_xpath(name: str) -> str:
    """XPath for the name cell of a Docs & Forms row named `name`.

    Matches the name's own text, not the whole cell, since a category chip
    ("Clinical") can sit beside the name inside the same cell.
    """
    return f"{_FORM_NAME_XPATH}[.//text()[normalize-space(.)='{name}']]"


def form_link_xpath(link_text: str) -> str:
    """XPath for the clickable link of a completed Docs & Forms row named `link_text`."""
    return f"{_FORM_NAME_XPATH}//a[normalize-space(.)='{link_text}']"


def _row_text(row: WebElement, xpath: str) -> str:
    """Text of the first element matching `xpath` inside a row, or "" if none."""
    try:
        return row.find_element(By.XPATH, xpath).text
    except NoSuchElementException:
        return ""


def _row_form_name(row: WebElement) -> str:
    """Form name of a Docs & Forms row, whether it's a link or plain text.

    The name cell can also hold a category chip ("Clinical"), which is
    removed so only the name is left.
    """
    try:
        cell = row.find_element(By.XPATH, f".{_FORM_NAME_XPATH}")
    except NoSuchElementException:
        return ""
    name = cell.text
    for chip in cell.find_elements(By.XPATH, ".//span[contains(@class, 'docs-chip')]"):
        name = name.replace(chip.text, "")
    return name.strip()


def _row_status(row: WebElement) -> str:
    """Status chip text of a Docs & Forms row, e.g. "Completed 11/3/26".

    The form name cell has its own docs-chip (the category, e.g. "Clinical"),
    so chips inside the name div are skipped.
    """
    return _row_text(
        row,
        ".//span[contains(@class, 'docs-chip')]"
        "[not(ancestor::div[contains(@class, 'doc-name')])]",
    )


_SHOW_ALL_XPATH = "//button[normalize-space(.)='Show All']"


def open_docs_and_forms(driver: WebDriver) -> None:
    """Open the client's Docs & Forms tab with every row visible."""
    click_element(driver, By.LINK_TEXT, "Docs & Forms")
    show_all_docs_rows(driver)


def show_all_docs_rows(driver: WebDriver) -> None:
    """Expand the Docs & Forms list on the current page so every row is visible.

    TA shows only the first few rows until "Show All" is clicked, so a form
    further down the list is invisible until then. Raises TimeoutException if
    the rows never load. A list short enough to have no Show All button is
    fine as is.
    """
    find_element(driver, By.XPATH, _FORM_ROWS_XPATH, 10)

    # The button can render a moment after the rows, so wait briefly for it.
    try:
        button = find_element(driver, By.XPATH, _SHOW_ALL_XPATH, 5)
    except TimeoutException:
        logger.info("No Show All button found on Docs & Forms")
        return
    logger.info("Clicking Show All on Docs & Forms")
    driver.execute_script("arguments[0].click();", button)
    try:
        WebDriverWait(driver, 10).until(
            lambda d: not d.find_elements(By.XPATH, _SHOW_ALL_XPATH)
        )
    except TimeoutException:
        logger.warning("Show All button still present after clicking it")


def check_if_docs_signed(driver: WebDriver, age: int | None = None) -> bool:
    """Check if the TA docs have been signed by the client.

    A client SCHOOL_RECORDS_ADULT_AGE or older is never sent for school
    records, so an unsigned school consent-to-release form
    (SCHOOL_RECORDS_FORM_NAMES) doesn't count against them here.
    """
    logger.info("Checking if docs have been signed...")
    try:
        xpath = "//div[contains(normalize-space(.), 'has completed registration') or contains(normalize-space(.), 'has not completed registration')]"
        element = find_element(driver, By.XPATH, xpath, 3)
        logger.info(
            f"Registration banner: {element.text!r} (displayed={element.is_displayed()})"
        )
        if "has not completed registration" in element.text:
            return False
    except TimeoutException:
        return False

    try:
        open_docs_and_forms(driver)
    except TimeoutException:
        return False

    rows = driver.find_elements(By.XPATH, _FORM_ROWS_XPATH)
    logger.info(f"Docs & Forms rows found: {len(rows)}")
    if not rows:
        return False

    exempt_forms = (
        SCHOOL_RECORDS_FORM_NAMES
        if age is not None and age >= SCHOOL_RECORDS_ADULT_AGE
        else frozenset()
    )

    unsigned = []
    for row in rows:
        status_text = _row_status(row)
        form_name = _row_form_name(row)
        logger.info(f"Docs row: {form_name!r} status={status_text!r}")
        if status_text.startswith("Completed"):
            continue
        if exempt_forms and form_name in exempt_forms:
            logger.info(f"Exempt by age ({age}): {form_name!r}")
            continue
        unsigned.append(status_text)

    if unsigned:
        logger.info(f"Docs not fully signed. Unsigned statuses: {unsigned}")
        return False
    return True


# Status chip reads e.g. "Completed 11/3/26" (date only, no time).
_COMPLETED_STATUS_RE = re.compile(r"Completed\s+(\d{1,2}/\d{1,2}/\d{2,4})")
# The Assigned cell's title attribute reads e.g. "11/2/26 11:15 AM".
_ASSIGNED_DATE_RE = re.compile(r"(\d{1,2}/\d{1,2}/\d{2,4})\s+(\d{1,2}:\d{2}\s*[AP]M)")


def _business_ts_to_utc(date_str: str, time_str: str) -> datetime | None:
    """Parse a TA-rendered business-local "M/D/Y H:MM AM" into a naive UTC datetime.

    TherapyAppointment renders these timestamps in business-local time;
    session_started_at (from the DB) is a true UTC instant, so normalize to UTC.
    """
    year_fmt = "%y" if len(date_str.rsplit("/", maxsplit=1)[-1]) == 2 else "%Y"
    try:
        naive_business = datetime.strptime(
            f"{date_str} {time_str}", f"%m/%d/{year_fmt} %I:%M %p"
        )
    except ValueError:
        return None
    return business_to_utc(naive_business, BUSINESS_TIMEZONE).replace(tzinfo=None)


def find_form_link_for_session(
    driver: WebDriver, link_text: str, session_started_at: datetime | None
) -> WebElement:
    """Find the newest completed Docs & Forms link matching `link_text`.

    Clients can go through more than one session over time, and TA keeps every
    prior copy of a form (e.g. "Receiving Consent to Release of Information") in
    the same Docs & Forms list. We always want the newest copy, ordered by its
    Assigned date. If that newest copy has not been completed yet - even when an
    older copy has - the client still owes us a signature, so raise and let the
    caller treat it as "docs not signed" rather than acting on a stale form.
    A not-yet-started copy has no link, so match on the form-name cell too.

    The status chip shows only a completion date, not a time, so a completion
    counts as the end of that business day.
    """
    rows = driver.find_elements(
        By.XPATH,
        f"{_FORM_ROWS_XPATH}[.{_form_named_xpath(link_text)}]",
    )
    if not rows:
        raise NoSuchElementException(f"No form found with link text: {link_text}")

    # (assigned_at, completed_at | None, row) for each readable copy.
    dated_rows: list[tuple[datetime, datetime | None, WebElement]] = []
    for row in rows:
        try:
            assigned_span = row.find_element(
                By.XPATH, ".//td[@data-label='Assigned']/span"
            )
        except NoSuchElementException:
            continue
        assigned_text = assigned_span.get_attribute("title") or assigned_span.text
        assigned_match = _ASSIGNED_DATE_RE.search(assigned_text)
        if not assigned_match:
            logger.warning(
                f"Unparseable Assigned date for '{link_text}': {assigned_text!r}"
            )
            continue
        assigned_at = _business_ts_to_utc(*assigned_match.groups())
        if assigned_at is None:
            continue

        status_match = _COMPLETED_STATUS_RE.search(_row_status(row))
        completed_at = (
            _business_ts_to_utc(status_match.group(1), "11:59 PM")
            if status_match
            else None
        )
        dated_rows.append((assigned_at, completed_at, row))

    if not dated_rows:
        raise NoSuchElementException(
            f"No '{link_text}' form with a readable Assigned date found"
        )

    newest_assigned_at = max(assigned_at for assigned_at, _, _ in dated_rows)
    newest_batch = [
        (completed_at, row)
        for assigned_at, completed_at, row in dated_rows
        if assigned_at == newest_assigned_at
    ]
    if any(completed_at is None for completed_at, _ in newest_batch):
        raise NoSuchElementException(
            f"Newest '{link_text}' form (assigned {newest_assigned_at} UTC) is not completed"
        )

    completed_batch: list[tuple[datetime, WebElement]] = [
        (completed_at, row)
        for completed_at, row in newest_batch
        if completed_at is not None
    ]
    newest_completed_at, chosen_row = max(completed_batch, key=lambda pair: pair[0])
    if session_started_at is not None and newest_completed_at < session_started_at:
        raise NoSuchElementException(
            f"Newest '{link_text}' form completed {newest_completed_at} UTC, "
            f"before session start ({session_started_at})"
        )
    return chosen_row.find_element(By.XPATH, f".{_FORM_NAME_XPATH}//a")


def form_link_present(driver: WebDriver, link_text: str) -> bool:
    """Whether a completed (clickable) Docs & Forms row with this link text exists.

    Assumes the Docs & Forms list is the current view.
    """
    return bool(driver.find_elements(By.XPATH, form_link_xpath(link_text)))


def form_row_present(driver: WebDriver, form_name: str) -> bool:
    """Whether the Docs & Forms list has a row for this form at all.

    A form assigned but not yet completed shows as plain text rather than a
    link, so this matches either. Assumes the Docs & Forms list is the current
    view.
    """
    return bool(driver.find_elements(By.XPATH, _form_named_xpath(form_name)))


def assign_online_forms(driver: WebDriver, form_names: list[str]) -> None:
    """Assign online forms to the client whose Docs & Forms list is open in TA.

    Callers must already be on the Docs & Forms view (they check what's there
    first). Opens the Assign panel, ticks each form by its visible name (the
    checkbox id is a per-form UUID, but the label text is stable), and submits.
    """
    logger.info(f"Assigning online forms: {', '.join(form_names)}")
    click_element(driver, By.XPATH, "//a[@title='Assign Online Forms']")
    for name in form_names:
        click_element(
            driver,
            By.XPATH,
            f"//label[normalize-space(text())='{name}']",
            scroll=True,
        )
    click_element(
        driver, By.XPATH, "//a[normalize-space(text())='Assign Selected Forms']"
    )
    # Wait for the assign panel to close and the list to redraw with the new rows.
    find_element(
        driver,
        By.XPATH,
        f"//*[normalize-space(text())='{form_names[0]}']",
        10,
    )


def resend_portal_invite(driver: WebDriver, services: Services, client_id: str) -> None:
    """Resend the TA portal invite to the client."""
    go_to_client(driver, services, client_id)
    try:
        click_element(
            driver,
            By.XPATH,
            "//span[contains(normalize-space(text()), 'Resend Portal Invitation')]",
        )
    except Exception:
        raise


def send_message_ta(
    driver: WebDriver,
    client_url: str,
    message: str,
    subject: str = "Please complete the questionnaire(s) below. Thank you.",
) -> None:
    """Sends a message in TherapyAppointment to the client.

    Args:
        driver (WebDriver): The Selenium WebDriver instance used for browser automation.
        client_url (str): The URL of the client's profile page in TherapyAppointment.
        message (str): The message to be sent to the client, formatted as a string with newlines.
        subject (str, optional): The subject of the message. Defaults to "Please complete the questionnaire(s) below. Thank you."
    """
    logger.info("Navigating to client URL")
    driver.get(client_url)

    logger.debug("Accessing Messages section")
    messages_tab_attempts = 3
    for attempt in range(messages_tab_attempts):
        try:
            click_element(
                driver,
                By.XPATH,
                "//a[@role='tab' and contains(normalize-space(.), 'Messages')]",
            )
            break
        except TimeoutException:
            if attempt == messages_tab_attempts - 1:
                raise
            # click_element already retries against the same DOM without
            # reloading, so if that's still timing out the page itself
            # likely never finished loading. Re-navigating gives it a fresh
            # chance instead of repeatedly polling a stuck page.
            logger.warning(
                f"Timed out finding Messages tab, reloading and retrying ({attempt + 1}/{messages_tab_attempts})."
            )
            driver.get(client_url)

    logger.debug("Initiating new message")
    # The page renders this link twice - once in a "visible-sm visible-xs"
    # mobile-only column and once in a "hidden-sm hidden-xs" desktop-only
    # column - both with the same href. At our 1920x1080 window size only
    # the desktop copy is actually displayed, but an unscoped locator
    # matches the mobile copy first (it comes first in the DOM), which
    # never becomes clickable and just times out.
    click_element(
        driver,
        By.XPATH,
        "//div[contains(@class, 'hidden-sm') and contains(@class, 'hidden-xs')]"
        "//a[contains(@href, 'createMessageThread')]",
    )
    sleep(1)

    logger.debug("Setting message subject")
    find_element(driver, By.ID, "message_thread_subject").send_keys(subject)
    sleep(1)

    logger.debug("Entering message content")
    text_field = find_element(driver, By.XPATH, "//section/div/div[3]")
    text_field.click()
    sleep(1)
    text_field.send_keys(message)
    sleep(1)

    text_field.click()
    click_element(driver, By.CSS_SELECTOR, "button[type='submit']")
    logger.success("Submitted TA message")
