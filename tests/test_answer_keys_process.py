"""query's answers carry exactly their documented keys when read from the real
process, over the wire, as tests/test_answer_keys.py checks them in process.

In process a chart's points are tuples and an answer is a dict; on the wire
both are JSON, read back here: what a client gets is what is checked. Real
processes (`-m process`): the gateway takes samples by remote write that fire
and resolve an alert, `query` serves the same data directory, and every
route's answer is walked with the in-process test's walker and its table of
documented keys, never with gregoreo's own output.
"""

import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

import pytest

from tests.ingest_process import Gateway, IngestProcess, series
from tests.test_answer_keys import Seen, expected, walk
from tests.test_end_to_end import CHECK, DEADLINE, SERIES, killed, listening, start, terminate
from tests.test_query_http import get

pytestmark = pytest.mark.process


def _json(url: str, path: str) -> dict[str, Any]:
    status, _, body = get(url, path)
    assert status == 200, (path, status, body)
    answer: dict[str, Any] = json.loads(body)
    return answer


def _episodes(url: str, count: int) -> list[dict[str, Any]]:
    """hot's episodes once `query` shows `count` closed ones, at most DEADLINE seconds."""
    deadline = time.monotonic() + DEADLINE
    while True:
        status, _, body = get(url, "/api/checks/hot")
        if status == 200:
            episodes: list[dict[str, Any]] = json.loads(body)["episodes"]
            if sum(e["closed"] is not None for e in episodes) >= count:
                return episodes
        assert time.monotonic() < deadline, f"query shows no {count} closed episodes: {body!r}"
        time.sleep(0.05)


def test_every_answer_read_from_the_query_process_holds_its_documented_keys(
    tmp_path: Path,
    gateway: Gateway,
) -> None:
    config = tmp_path / "config"
    (config / "checks").mkdir(parents=True)
    (config / "checks" / "hot.json").write_text(json.dumps(CHECK))
    data = tmp_path / "data"
    data.mkdir()
    ingest = IngestProcess(config, data, gateway.path)
    query = start("query", "--data", str(data), "--config", str(config), "--port", "0")
    try:
        url = listening(query)
        t = int(time.time() * 1000) - 60_000
        for i, value in enumerate([0.95, 0.5, 0.95, 0.5, 0.95]):
            assert gateway.write([series(SERIES, t + i * 15_000, value)]) == 204
        episodes = _episodes(url, 2)
        seen = Seen({}, [])
        shard = _json(url, "/api/shard")
        walk(seen, "ReadShardAnswer", shard, episode=False)
        walk(seen, "CheckAnswer", _json(url, "/api/checks/hot"), episode=False)
        for episode in episodes:
            key, lsn = episode["group_key"], episode["opened"]["lsn"]
            alert = f"/api/alerts/hot/{quote(key, safe='')}/{lsn}"
            walk(seen, "EvidenceAnswer", _json(url, alert), episode=False)
            chart = urlencode({"check": "hot", "group_key": key, "opening_lsn": lsn})
            walk(seen, "SeriesAnswer", _json(url, f"/api/series?{chart}"), episode=False)
        before: int | None = None
        while True:
            page = _json(url, "/api/timeline" + ("" if before is None else f"?before={before}"))
            walk(seen, "TimelineAnswer", page, episode=False)
            if (before := page["next"]) is None:
                break
        assert terminate(query)[0] == 0
        assert ingest.terminate() == 0
    finally:
        killed(query, ingest)
    # An open episode, closed ones, transitions and a config among the facts.
    assert {"ReadShardAnswer", "CheckAnswer", "EvidenceAnswer", "SeriesAnswer"} <= set(seen.keys)
    assert {"transition", "config_applied"} <= set(seen.keys)
    wrong = [
        f"{name}: missing {sorted(part.required - keys)}, extra {sorted(keys - part.required - part.optional)}"
        for name, found in seen.keys.items()
        for part in [expected(name)]
        for keys in set(found)
        if not part.required <= keys <= part.required | part.optional
    ]
    assert wrong == []
    assert seen.wrong == []
