"""An override of a standard-library method keeps the base's parameter names.

`http.server` calls the methods its handlers override, and a later CPython, or
a mixin, may pass an argument by keyword: `send_error(code, message,
explain=...)` is how the base documents it. An override that renames a
parameter (to quiet an unused-argument lint, say) answers such a call with a
`TypeError`, a traceback where a 4xx answer was due. So for each of the three
HTTP request handlers, every method it defines that a standard-library base
also defines takes the base's parameters, by name and in order.
"""

import inspect
from http.server import BaseHTTPRequestHandler
from typing import Any, cast, override

import pytest

from gregoreo.gateway.adapters.http import http_gateway
from gregoreo.gateway.application.ingest_stream import IngestStream
from gregoreo.ingest.adapters.remote_write import http_ingest
from gregoreo.query.adapters.http import query_http
from tests.gateway_peers import Connects


def _renamed(cls: type) -> list[str]:
    """Each method of `cls` whose parameters differ from those of the
    standard-library base that defines it: `name: ours != base's`."""
    found = []
    for name, ours in vars(cls).items():
        for base in cls.__mro__[1:]:
            theirs = vars(base).get(name)
            if base.__module__.startswith("gregoreo") or not inspect.isfunction(theirs):
                continue
            mine, base_params = (list(inspect.signature(f).parameters) for f in (ours, theirs))
            if mine != base_params:
                found.append(f"{name}: {mine} != {base_params}")
            break
    return found


# Made with nothing behind them: a handler class reads its closure only when a
# request comes, never when it is made.
_HANDLERS = {
    "ingest": http_ingest.handler(cast(Any, None), 1.0, cast(Any, None)),
    "gateway": http_gateway.handler(IngestStream(Connects()), 1.0),
    "query": query_http.handler(cast(Any, None), 0.0, 0.0, 1.0),
}


@pytest.mark.parametrize("process", sorted(_HANDLERS))
def test_a_handler_keeps_the_parameter_names_of_the_methods_it_overrides(process: str) -> None:
    cls = _HANDLERS[process]
    assert issubclass(cls, BaseHTTPRequestHandler)
    assert _renamed(cls) == []


def test_the_check_sees_a_renamed_parameter() -> None:
    class Renamed(BaseHTTPRequestHandler):
        @override
        def send_error(
            self, code: int, message: str | None = None, _explain: str | None = None
        ) -> None:
            pass

        @override
        def log_message(self, format: str, *args: Any) -> None:
            pass

    assert _renamed(Renamed) == [
        "send_error: ['self', 'code', 'message', '_explain'] != ['self', 'code', 'message', 'explain']"
    ]
