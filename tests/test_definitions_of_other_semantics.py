"""A definition written under a semantics number that this release does not implement.

The audit is never deleted, so it holds the definitions of every release there was, and of a
later one after a step back. Of such a definition only its name and its number are known. It
is recorded, and shown as it is stored, with a note that names the number. What it means is
not known: nothing is derived from its other keys, though they look like ones that are.
"""

import hashlib
import html
import json
import re
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks import InvalidDefinition
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.query import open_series_cache
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.fragments import page_renderers
from gregoreo.query.application.live_shard import START, LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import WEB, defined, firing, removed, resolved
from tests.board_tools import tree
from tests.check_facts import (
    CPU_90,
    CPU_90_IDENTITY,
)
from tests.definition_pages import opened
from tests.explain_store import WALL, A, Receipts, hot
from tests.hypothesis_profiles import examples
from tests.readers import (
    GivenAudit,
    answer_of,
    caught_up,
    explained,
    page_of,
    query_of,
    told_since,
)
from tests.stores import open_disk_store
from tests.test_definitions_from_the_log import CPU_READ, EVERY_KEY_READ

KEY = group_key(WEB)


def bytes_of(members: Mapping[str, Any]) -> bytes:
    return json.dumps(members, sort_keys=True, separators=(",", ":")).encode()


def identity_of(definition: bytes) -> str:
    return f"cpu_high@{hashlib.sha256(definition).hexdigest()[:16]}"


# The keys this release knows, each with a value it could read, and "above" turned round.
FAMILIAR = CPU_READ | {"semantics": 2, "threshold": 0.25, "direction": "below"}

FOREIGN: dict[str, dict[str, Any]] = {
    "familiar": FAMILIAR,
    "only the envelope": {"name": "cpu_high", "semantics": 2},
    "an expression tree": {
        "name": "cpu_high",
        "semantics": 7,
        "root": {"op": "above", "of": [{"op": "series", "matcher": [["job", "=~", "a.*"]]}]},
        "type": "expression",
    },
    "every key of another type": {
        "name": "cpu_high",
        "semantics": 2,
        "type": ["threshold"],
        "matcher": [["job", "api"]],
        "threshold": {"above": 0.5, "below": 0.1},
        "debounce": "10s",
        "resolve_debounce": 3,
        "max_gap": [1],
        "independent_by": 5,
    },
    "values out of range": FAMILIAR
    | {"debounce": {"ms": 10**30}, "threshold": 10**300, "max_gap": -1, "matcher": {}},
    "nulls": dict.fromkeys(CPU_READ) | {"name": "cpu_high", "semantics": 2},
    "a string for the threshold": FAMILIAR | {"threshold": "0.25", "debounce": {"ms": "1"}},
    "truths": FAMILIAR | {"threshold": True, "max_gap": False, "debounce": {"ms": True}},
    "markup": {
        "name": "cpu_high",
        "semantics": 2,
        "</pre><script>alert(1)</script>": '"><img src=x onerror=alert(1)>',
        "threshold": "</pre><b>",
    },
    "a large number": FAMILIAR | {"semantics": 2**70},
}

FIRED = 100_000


@pytest.fixture(scope="module")
def series(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SeriesCache]:
    """The samples of the series that fires, around the time it does."""
    data = tmp_path_factory.mktemp("series") / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        for t in range(FIRED * 10 - 60_000, FIRED * 10 + 75_000, 15_000):
            store.append({"instance": "web-1"}, t, 0.97 if t >= FIRED * 10 else 0.1)
    with open_series_cache(data) as cache:
        yield cache


def serving(cache: SeriesCache, *entries: AuditEntry) -> LiveShard:
    live: LiveShard
    renderers = page_renderers(
        lambda identity: live.definition(identity), lambda: live.newest(), lambda: live.overdue
    )
    live = LiveShard(Explorer(GivenAudit(*entries)), cache, **renderers)
    return caught_up(live)


ALERT = f"alerts/cpu_high/{KEY}/{FIRED}"
SERIES = f"/api/series?check=cpu_high&group_key={KEY}&opening_lsn={FIRED}"


def says_only_what_it_knows(live: LiveShard, definition: bytes) -> None:
    """Every page and every answer about an alert that this definition opened."""
    identity, stored = identity_of(definition), json.loads(definition)
    semantics = f"semantics {stored['semantics']}"

    for target in ("/api/checks/cpu_high", f"/api/{ALERT}"):
        answer = answer_of(live, target)
        [entry] = answer["definitions"] if "definitions" in answer else [answer["definition"]]
        assert (entry["definition"], entry["source"]) == (stored, "config"), target
        assert semantics in entry["note"], target
        assert "not recorded" not in entry["note"], target

    printed = html.escape(json.dumps(stored, indent=2, ensure_ascii=False, sort_keys=True))
    for target in ("/checks/cpu_high", f"/{ALERT}"):
        page = page_of(live, target)
        [section] = [s for s in tree(page).walk() if s.attrs.get("id") == "definitions"]
        assert semantics in section.text(), target
        shown_as = re.findall(r"<pre>(.*?)</pre>", page, re.DOTALL)
        assert [json.loads(html.unescape(one)) for one in shown_as] == [stored], printed
        assert "not recorded" not in page, target
        assert "<script>alert" not in page, target
        assert "<img src=x" not in page, target

    # No rule is told: not what it watches, not what the value was held to, not a line on the
    # chart, and no diagram of a machine that this release does not have.
    assert '<p class="sub">&gt;' not in page_of(live, "/checks/cpu_high")
    alert = page_of(live, f"/{ALERT}")
    [why] = re.findall(r'<div class="card" data-card="why">.*?</div>', alert)
    assert "0.97" in why
    assert "&gt; " not in why
    assert f"{identity}: threshold" not in alert
    [diagram] = re.findall(r"no diagram: ([^<]*)", alert)
    assert semantics in diagram
    assert "no threshold definition recorded" not in diagram

    reset = told_since(live, START)
    for board in (page_of(live, "/"), reset.data):
        [value] = re.findall(r'<div class="value">([^<]*)</div>', board)
        assert "0.97" in value
        assert "&gt;" not in value

    # The chart shows the samples, over the window it has when nothing is known.
    unknown = serving_unknown(live)
    chart = answer_of(live, SERIES)
    assert chart["points"]
    assert (chart["start"], chart["end"], chart["points"]) == unknown
    for target in ("/api/shard", "/api/timeline", f"/timeline?before={FIRED + 1}"):
        page_of(live, target)


def serving_unknown(live: LiveShard) -> tuple[Any, Any, Any]:
    """The window and the points of the same alert's chart with no definition in the log."""
    found = live.alert("cpu_high", KEY, FIRED)
    assert found is not None
    chart = live.chart({**found, "definition": None})
    answer = json.loads(json.dumps(chart))
    return answer["start"], answer["end"], answer["points"]


def alerted(definition: bytes, *after: AuditEntry) -> tuple[AuditEntry, ...]:
    version = identity_of(definition).partition("@")[2]
    return (
        defined(10, definition),
        firing(FIRED, "cpu_high", version),
        *after,
    )


@pytest.mark.parametrize("members", FOREIGN.values(), ids=FOREIGN)
def test_a_definition_of_other_semantics_is_shown_and_not_interpreted(
    series: SeriesCache, members: dict[str, Any]
) -> None:
    definition = bytes_of(members)
    says_only_what_it_knows(serving(series, *alerted(definition)), definition)


_JSON = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(-(10**20), 10**20)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.sampled_from(["", "0.5", "</pre><script>alert(1)</script>", "\ud800", "\x00\n", "é😀"])
    | st.text(max_size=8),
    lambda inner: (
        st.lists(inner, max_size=3)
        | st.dictionaries(st.sampled_from(["ms", "samples", "job", "a"]), inner, max_size=3)
    ),
    max_leaves=6,
)


@st.composite
def _foreign(draw: st.DrawFn) -> bytes:
    """A definition of this release with some keys gone, some changed and some of its own."""
    members: dict[str, Any] = dict(EVERY_KEY_READ)
    for key in draw(st.sets(st.sampled_from(sorted(members.keys() - {"name", "semantics"})))):
        if draw(st.booleans()):
            del members[key]
        else:
            members[key] = draw(_JSON)
    if draw(st.booleans()):
        members["threshold"] = draw(_JSON)
    members |= draw(st.dictionaries(st.sampled_from(["direction", "for", "z<b>"]), _JSON))
    members["semantics"] = draw(st.sampled_from([2, 3, 10**9, 2**63]))
    return bytes_of(members)


@settings(max_examples=examples(60), deadline=None)
@given(definition=_foreign())
@example(definition=bytes_of(FAMILIAR))
def test_no_definition_of_other_semantics_breaks_a_page(
    series: SeriesCache, definition: bytes
) -> None:
    try:
        entries = alerted(definition)
    except InvalidDefinition:
        event("refused where it is stored")
        return
    members = json.loads(definition)
    threshold = members.get("threshold", "gone")
    event(f"the threshold is {type(threshold).__name__ if threshold != 'gone' else 'gone'}")
    says_only_what_it_knows(serving(series, *entries), definition)


def test_a_check_page_tells_no_older_rule_as_the_one_of_its_newest_definition(
    series: SeriesCache,
) -> None:
    """The summary is of the newest definition recorded. This release cannot read that one, and
    the one before it is no answer to "what does the check watch"."""
    foreign = bytes_of(FAMILIAR)
    old, new = (i.partition("@")[2] for i in (CPU_90_IDENTITY, identity_of(foreign)))
    live = serving(
        series,
        defined(10, CPU_90),
        firing(FIRED, "cpu_high", old),
        defined(FIRED + 100, foreign),
        removed(FIRED + 100, "cpu_high", old),
        firing(FIRED + 101, "cpu_high", new),
    )
    assert '<p class="sub">&gt;' not in page_of(live, "/checks/cpu_high")

    # The change between them is one of stored values, and both are stored.
    answer = answer_of(live, f"/api/{ALERT}")
    assert answer["definition"]["definition"] == json.loads(CPU_90)
    [change] = [row["change"] for row in answer["facts"] if row["kind"] == "check_defined"]
    assert change == {
        "from": CPU_90_IDENTITY,
        "to": identity_of(foreign),
        "difference": [
            {"key": "direction", "before": None, "after": "below", "absent": "before"},
            {"key": "semantics", "before": 1, "after": 2, "absent": None},
            {"key": "threshold", "before": 90.0, "after": 0.25, "absent": None},
        ],
        "note": None,
    }
    # The first version is this release's own, and nothing hides its rule.
    alert = page_of(live, f"/{ALERT}")
    assert "0.97 &gt; 90" in alert
    assert f"{CPU_90_IDENTITY}: threshold 90.0" in alert
    assert f"{identity_of(foreign)}: threshold" not in alert
    # And the next alert has no rule told, though the one before had.
    after = answer_of(live, f"/api/alerts/cpu_high/{KEY}/{FIRED + 101}")["definition"]
    assert (after["lsn"], after["definition"]) == (FIRED + 100, FAMILIAR)
    assert "semantics 2" in after["note"]


def test_a_closed_alert_of_other_semantics_is_explained_too(series: SeriesCache) -> None:
    definition = bytes_of(FAMILIAR)
    version = identity_of(definition).partition("@")[2]
    closed = resolved(FIRED + 3_000, "cpu_high", version)
    live = serving(series, *alerted(definition, closed))
    answer = answer_of(live, f"/api/{ALERT}")
    assert answer["closed"]["identity"] == identity_of(definition)
    assert answer["definition"]["definition"] == FAMILIAR
    alert = page_of(live, f"/{ALERT}")
    assert "semantics 2" in alert
    assert "not recorded" not in alert


# The whole way, from a store to the command's output. The number is changed as a release
# changes it (tests/test_evaluation_semantics.py): what one release wrote, another reads.


def of_release(monkeypatch: pytest.MonkeyPatch, number: int, data: Path) -> str:
    """`hot` fires on host a, in a store of a release with this number; its identity."""
    with monkeypatch.context() as release:
        release.setattr(check_module, "EVALUATION_SEMANTICS", number)
        check = hot()
        with open_disk_store(data, [check], Receipts(), lambda: WALL) as store:
            store.append(A, 1_000, 0.1)
            store.append(A, 16_000, 0.95)
        return check.identity


@pytest.mark.parametrize(("wrote", "reads"), [(1, 2), (2, 1)], ids=["older", "later"])
def test_a_shard_of_another_release_is_read_and_explained(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    wrote: int,
    reads: int,
) -> None:
    data = tmp_path / "data"
    identity = of_release(monkeypatch, wrote, data)
    monkeypatch.setattr(check_module, "EVALUATION_SEMANTICS", reads)
    assert hot().identity != identity
    key = group_key(Labels.of({"host": "a"}))

    with query_of(data) as live:
        caught_up(live)
        page = page_of(live, f"/alerts/hot/{key}/{opened(live, 'hot', key)}")
        board, check = page_of(live, "/"), page_of(live, "/checks/hot")
        assert live.shard()["reader"]["audit_problem"] is None
    assert f"semantics {wrote}" in page
    assert "0.95 &gt; 0.9" not in page + board
    assert '<p class="sub">&gt;' not in check
    assert "not recorded" not in page + board + check

    text = explained(capsys, data, "hot", "--group", "host=a")
    under = [line for line in text.splitlines() if f"under {identity}: " in line]
    in_block = [line for line in text.splitlines() if line.startswith(f"  {identity}  ")]
    for lines in (under, in_block):
        [line] = lines
        assert '"threshold": 0.9' in line
        assert f"semantics {wrote}" in line
    assert "not recorded" not in text
    of_the_alert = json.loads(explained(capsys, data, "hot", "--group", "host=a", "--json"))
    [of_the_check] = json.loads(explained(capsys, data, "hot", "--json"))["definitions"]
    assert of_the_check["identity"] == identity
    for entry in (of_the_alert["definition"], of_the_check):
        assert entry["definition"]["semantics"] == wrote
        assert f"semantics {wrote}" in entry["note"]
    assert identity.partition("@")[0] in explained(capsys, data, "hot")


def test_explain_reads_one_shard_with_the_definitions_of_two_releases(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The start after the number was raised defines the check again: the alert that it closes
    is of the first number, and the next one of the second."""
    data = tmp_path / "data"
    old = of_release(monkeypatch, 1, data)
    monkeypatch.setattr(check_module, "EVALUATION_SEMANTICS", 2)
    new = hot().identity
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 31_000, 0.96)
    of_the_check = json.loads(explained(capsys, data, "hot", "--json"))
    told = {entry["identity"]: entry for entry in of_the_check["definitions"]}
    assert {i: entry["definition"]["semantics"] for i, entry in told.items()} == {old: 1, new: 2}
    assert "semantics 1" in told[old]["note"]
    assert told[new]["note"] is None

    second, first = (episode["opened"]["lsn"] for episode in of_the_check["episodes"])
    where = ("hot", "--group", "host=a", "--opened")
    before = json.loads(explained(capsys, data, *where, str(first), "--json"))
    after = json.loads(explained(capsys, data, *where, str(second), "--json"))
    assert before["definition"]["definition"]["semantics"] == 1
    assert "semantics 1" in before["definition"]["note"]
    assert after["definition"]["definition"]["semantics"] == 2
    assert after["definition"]["note"] is None
    [change] = [row["change"] for row in before["facts"] if row["kind"] == "check_defined"]
    assert change["difference"] == [
        {"key": "semantics", "before": 1, "after": 2, "absent": None},
    ]
    assert "semantics 1 -> 2" in explained(capsys, data, *where, str(first))
