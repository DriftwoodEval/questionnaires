from types import SimpleNamespace

import pytest
from selenium.common.exceptions import TimeoutException
from urllib3.exceptions import MaxRetryError, ReadTimeoutError

from utils.selenium import (
    _raise_socket_timeouts_as_timeout_exception,
    quit_selenium,
)

ERRORS = [
    ReadTimeoutError(None, "/session", "Read timed out. (read timeout=25)"),  # type: ignore[arg-type]
    MaxRetryError(None, "/session", ReadTimeoutError(None, "/session", "x")),  # type: ignore[arg-type]
]


@pytest.mark.parametrize("error", ERRORS)
def test_socket_timeouts_become_timeout_exception(error):
    def execute(*_args, **_kwargs):
        raise error

    executor = SimpleNamespace(execute=execute)
    _raise_socket_timeouts_as_timeout_exception(executor)  # type: ignore[arg-type]
    with pytest.raises(TimeoutException):
        executor.execute("cmd", {})


def test_other_results_pass_through():
    executor = SimpleNamespace(execute=lambda *_a, **_k: {"ok": 1})
    _raise_socket_timeouts_as_timeout_exception(executor)  # type: ignore[arg-type]
    assert executor.execute("cmd", {}) == {"ok": 1}


def test_quit_selenium_never_raises_when_quit_hangs():
    def quit_hangs():
        raise ReadTimeoutError(None, "/session", "Read timed out")  # type: ignore[arg-type]

    quit_selenium(SimpleNamespace(quit=quit_hangs))  # type: ignore[arg-type]
