from unittest.mock import MagicMock

import pytest
import requests

from utils import slack


@pytest.fixture
def post(monkeypatch):
    post = MagicMock()
    post.return_value.json.return_value = {"ok": True}
    monkeypatch.setattr("utils.slack.requests.post", post)
    return post


def set_up_slack(monkeypatch, token="token", channel="C1"):
    settings = MagicMock(slack_bot_token=token, slack_channel_id=channel)
    monkeypatch.setattr("utils.slack.load_local_settings", lambda: settings)


def test_posts_to_the_channel(monkeypatch, post):
    set_up_slack(monkeypatch)
    slack.send_slack_alert("broken")
    assert post.call_args.kwargs["json"] == {"channel": "C1", "text": "broken"}


@pytest.mark.parametrize(("token", "channel"), [("", "C1"), ("token", "")])
def test_does_nothing_when_not_set_up(monkeypatch, post, token, channel):
    set_up_slack(monkeypatch, token, channel)
    slack.send_slack_alert("broken")
    post.assert_not_called()


def test_never_raises(monkeypatch, post):
    set_up_slack(monkeypatch)
    post.side_effect = requests.ConnectionError("slack down")
    slack.send_slack_alert("broken")
