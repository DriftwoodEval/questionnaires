import requests
from loguru import logger

from utils.misc import load_local_settings


def send_slack_alert(message: str) -> None:
    """Post an alert to the Slack channel set in local_config.yml.

    For failures that email can't report, such as a broken Google login. Never
    raises, so a Slack problem can't interrupt the run. Keep client details out
    of `message`.
    """
    settings = load_local_settings()
    if not settings.slack_bot_token or not settings.slack_channel_id:
        logger.warning("Slack is not set up in local_config.yml, alert not sent")
        return

    try:
        response = requests.post(
            "https://slack.com/api/chat.postMessage",
            json={"channel": settings.slack_channel_id, "text": message},
            headers={"Authorization": f"Bearer {settings.slack_bot_token}"},
            timeout=10,
        )
        response.raise_for_status()
        # Slack reports most errors in the body of a 200 response.
        body = response.json()
        if not body.get("ok"):
            logger.error(f"Slack rejected the alert: {body.get('error')}")
    except requests.RequestException as e:
        logger.error(f"Failed to send Slack alert: {e}")
