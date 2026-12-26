"""After every start of a random walk, all who say what is in force say the same (docs/adr/0085).

`ingest` writes a definition once. After that it is a record of the log, a part of each
snapshot, and an entry of the audit, each read by other code. A start edits checks, removes
them and brings them back, its samples roll the log, and retention deletes the segments that
had the records. Then the log's reading (local and full), `verify`, a `query` open all along
and one just opened are asked, and the walk itself knows the answer: the config it started with.
"""

import contextlib
import json
import re
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple
from urllib.parse import quote

from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Retention
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.verify import verify_log
from tests.definitions_in_force import state_of
from tests.definitions_section import identity_of
from tests.explain_store import WALL, Receipts
from tests.hypothesis_profiles import examples
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store
from tests.test_retention import Clock

SECOND = 1_000


class Start(NamedTuple):
    """What one run of `ingest` is given: a config, and samples, one each second."""

    checks: dict[str, float]  # the threshold of each, by name
    samples: Sequence[tuple[str, float]] = ()  # the host and the value
    segment_size: int = 256
    ttl: int | None = None


STARTS = st.builds(
    Start,
    # An "@" in a name, as an identity has one of its own.
    st.dictionaries(st.sampled_from(["hot", "hot@b", "warm"]), st.sampled_from([0.7, 0.8, 0.9])),
    st.lists(
        st.tuples(st.sampled_from("ab"), st.sampled_from([0.1, 0.75, 0.85, 0.95])), max_size=12
    ),
    st.sampled_from([256, 600, 2_000]),
    st.sampled_from([None, 3 * SECOND, 20 * SECOND]),
)

SAMPLES = [("a", 0.95), ("b", 0.1), ("a", 0.75), ("b", 0.85)] * 3
# What a random walk may miss: one removed and back with no roll between, 0.9, 0.8 and 0.9
# again, and a definition whose record retention deleted, in a config that stays.
EDITS = [
    Start({"warm": 0.7}),
    Start({}),
    Start({"warm": 0.7}),
    Start({"hot": 0.9, "hot@b": 0.7}, SAMPLES),
    Start({"hot": 0.8, "hot@b": 0.7}, SAMPLES),
    Start({"hot": 0.9, "hot@b": 0.7}),
    Start({"hot": 0.9, "hot@b": 0.7}, SAMPLES, ttl=3 * SECOND),
    Start({"hot@b": 0.7}, SAMPLES, ttl=3 * SECOND),
    Start({}, SAMPLES),
    Start({"hot": 0.9, "warm": 0.8}, SAMPLES, ttl=3 * SECOND),
]


def _definition(name: str, threshold: float) -> bytes:
    """The definition's canonical bytes, by hand."""
    return (
        '{"debounce":null,"independent_by":["host"],"matcher":{"__name__":"temp"},'
        f'"max_gap":null,"name":"{name}","resolve_debounce":null,"semantics":1,'
        f'"threshold":{threshold},"type":"threshold"}}'
    ).encode()


def _told(
    live: LiveShard, name: str, defined: dict[str, bytes], rule: float, *, runs: bool
) -> None:
    """The answer and the page of `name`: every definition it had, the one that runs if a
    config lists it, and the rule it last ran under, with the threshold `rule`."""
    path = f"checks/{quote(name, safe='')}"
    answer = answer_of(live, f"/api/{path}")
    assert answer["live_identity"] == (identity_of(_definition(name, rule)) if runs else None)
    said = {
        identity: json.dumps(entry["definition"], sort_keys=True, separators=(",", ":")).encode()
        for identity, entry in answer["definitions"].items()
    }
    assert said == {i: one for i, one in defined.items() if json.loads(one)["name"] == name}
    rules = re.findall(r'<p class="sub">([^<]* on temp[^<]*)</p>', page_of(live, f"/{path}"))
    assert rules == [f"&gt; {rule:g} on temp, per host"]


def _walk(data: Path, starts: Sequence[Start]) -> set[str]:
    """Each start in turn, and everyone asked after it. What the walk met, for the counts."""
    clock, met = Clock(WALL), set[str]()
    rules: dict[str, float] = {}  # the last threshold of each name
    defined: dict[str, bytes] = {}  # every definition there was, by identity

    def run(start: Start) -> None:
        checks = [
            Check(name, {"__name__": "temp"}, threshold, independent_by=["host"])
            for name, threshold in start.checks.items()
        ]
        retention = None if start.ttl is None else Retention(start.ttl)
        with open_disk_store(
            data,
            checks,
            Receipts(),
            clock,
            segment_size=start.segment_size,
            retention=retention,
        ) as store:
            for host, value in start.samples:
                clock.now += SECOND
                store.append({"__name__": "temp", "host": host}, clock.now, value)

    def read(wanted: dict[str, bytes]) -> None:
        """The log's reading and `verify`."""
        with DiskMedium(data, base_of, read_only=True) as medium:
            config, held = state_of(medium)
            assert state_of(medium, full_read=True) == (config, held)
            assert config is None or config.identities == tuple(sorted(wanted))
            assert {i: entry.event.definition for i, entry in held.items()} == wanted
            verify_log(medium, None)
            heads = sorted(base_of(name) for name in medium.names() if name.startswith("wal/"))
        if len(heads) > 1:
            met.add("the log rolls")
        if heads[0] > 0:
            met.add("retention deletes a segment")
        if any(entry.lsn < heads[0] for entry in held.values()):
            met.add("a definition in force is older than the log")

    def ask(live: LiveShard, start: Start) -> None:
        caught_up(live)
        for name, rule in rules.items():
            _told(live, name, defined, rule, runs=name in start.checks)

    with contextlib.ExitStack() as opened:
        all_along: LiveShard | None = None
        before: dict[str, bytes] = {}
        for start in starts:
            run(start)
            texts = [_definition(name, threshold) for name, threshold in start.checks.items()]
            wanted = {identity_of(text): text for text in texts}
            if (wanted.keys() - before.keys()) & defined.keys():
                met.add("a definition is written again")
            if before.keys() - wanted.keys():
                met.add("a definition is dropped")
            rules |= start.checks
            defined |= wanted
            before = wanted
            read(wanted)
            if all_along is None:
                all_along = opened.enter_context(query_of(data))
            ask(all_along, start)
            with query_of(data) as fresh:
                ask(fresh, start)
    return met


@settings(max_examples=examples(20), deadline=None)
@given(st.lists(STARTS, min_size=1, max_size=10))
def test_every_reader_agrees_on_what_is_in_force_after_every_start(starts: list[Start]) -> None:
    with tempfile.TemporaryDirectory() as directory:
        met = _walk(Path(directory) / "data", starts)
    for one in sorted(met):
        event(one)


def test_the_edits_by_hand_meet_everything_a_walk_is_for(tmp_path: Path) -> None:
    # Said here, as a random run only counts it: a walk that never rolled would agree with ease.
    assert _walk(tmp_path / "data", EDITS) == {
        "a definition is dropped",
        "a definition is written again",
        "a definition in force is older than the log",
        "retention deletes a segment",
        "the log rolls",
    }
