"""`eventually` itself, in the fast gate: no container, so no `containers` marker."""

import urllib.error
import urllib.request

import pytest

from tests.containers.conftest import eventually
from tests.unclosed_answers import left_open, server_answering


def _get(port: int) -> bytes:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as answer:
        body: bytes = answer.read()
        return body


def test_a_poll_outlasts_a_dropped_connection_and_closes_every_error_answer() -> None:
    # The 503 is the first answer of a Prometheus that is still starting. `eventually`
    # keeps the error for its message, in a cycle with its own frame, so the
    # answer stayed open until the collector ran: at the end of the session.
    with server_answering(None, 500, 503, 200) as server:
        got: list[bytes] = []
        port = server.server_port
        assert left_open(lambda: got.append(eventually(lambda: _get(port)))) == []
    assert got == [b"ok"]


def test_a_deadline_missed_on_a_503_names_it_as_the_cause_and_closes_it() -> None:
    def poll(port: int) -> None:
        with pytest.raises(AssertionError, match="the server did not hold") as missed:
            eventually(lambda: _get(port), timeout_s=0, what="the server")
        cause = missed.value.__cause__
        assert isinstance(cause, urllib.error.HTTPError)
        assert cause.code == 503

    with server_answering(503) as server:
        assert left_open(lambda: poll(server.server_port)) == []
