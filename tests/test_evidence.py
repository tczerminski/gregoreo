"""The evidence contract: one alert episode explained from its facts, and the check,
shard and timeline answers built beside it (gregoreo/query/application/evidence.py),
read through `Explorer` (gregoreo/query/application/explorer.py).

Most tests drive a real store in `tmp_path` and read its `audit.log` back
through `open_explorer`, read-only, as `gregoreo explain` and `query` do: the
evidence is then of entries a store really wrote, in the order it wrote them.
Hand-built entries (tests/audit_entries.py) are used only for shapes a short
test can't make a store write (a duplicate delivery, TTL and retention facts,
compaction), and go through `CheckedView`, which refuses any shape the audit
scanner would.
"""

import json
import math
import os
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, get_args

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    DeliveryFailed,
    DeliveryRestored,
    DropReason,
    ErrorValue,
    Labels,
    RetentionForced,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    SegmentCompactedEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import Check, Samples
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.status_json import error_text, number
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.ingest.application.config import Config
from gregoreo.query.application import facts
from gregoreo.query.application.evidence import (
    PENDING,
    Closed,
    Definitions,
    EpisodeFact,
    EvidenceAnswer,
    blocked_by,
    check,
    episode_summary,
    evidence,
    shard,
    timeline,
)
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.facts import (
    Change,
    cause_of,
    cause_of_closing,
    fact,
    labels_object,
)
from gregoreo.query.application.live_shard import delta_text
from gregoreo.query.domain.episodes import ClosedBy, Episode, Position, group_key
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DOWN,
    WEB,
    config,
    defined,
    delivered,
    delivery,
    firing,
    fold,
    phase,
    quarantined,
    removed,
    resolved,
)
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
)
from tests.explain_store import (
    GROUP_A,
    GROUP_B,
    TEMP,
    WALL,
    A,
    B,
    NanBuggy,
    Nobody,
    Receipts,
    Switch,
    hot,
    nanny,
    shard_config,
    warm,
)
from tests.hypothesis_profiles import examples
from tests.page_tools import EVERY_KIND, every_kind
from tests.port_serving import gateway_status
from tests.readers import open_explorer
from tests.stores import audit_writes, open_disk_store

CAUSES = ("sample", "defined check", "dropped series", "removed check")
"""The one vocabulary of `cause` in an answer's facts and decisions: what
decided a transition (Cause) and what closed an episode (ClosedBy), mapped
into one set. Written out here, not imported: the expected words are the
test's, never gregoreo's own output."""


@contextmanager
def explored(data: Path, config: Config | None = None) -> Iterator[Explorer]:
    with open_explorer(data, config) as explorer:
        explorer.refresh()
        yield explorer


def only_episode(explorer: Explorer, name: str = "hot") -> Episode:
    [episode] = explorer.view.episodes(name)
    return episode


def explain(explorer: Explorer, episode: Episode) -> EvidenceAnswer:
    found = evidence(
        explorer.view, episode.check, episode.group_key, episode.opening_lsn, explorer.definition
    )
    assert found is not None
    # Whatever it says is JSON as any parser takes it: no NaN, no Infinity.
    assert json.loads(json.dumps(found, allow_nan=False)) == found
    # One vocabulary of causes, and every decision tied to the identity that
    # made it, with that identity's definition entry beside it.
    decisions: list[Mapping[str, object]] = [found["opened"], found["closed"] or found["opened"]]
    decisions += [f for f in found["facts"] if f["kind"] == "transition"]
    for decision in decisions:
        assert decision["cause"] in CAUSES
        assert decision["identity"] in found["definitions"]
    assert_one_cause_vocabulary(found)
    return found


def _closed(found: EvidenceAnswer) -> Closed:
    """The episode's closing: the episode must be closed."""
    assert found["closed"] is not None, "the episode is still open"
    return found["closed"]


def _change(row: EpisodeFact) -> Change:
    """What a definition changed: the row must be the definition of a check that ran before."""
    assert row["kind"] == "check_defined", row
    assert row["change"] is not None, row
    return row["change"]


def assert_one_cause_vocabulary(answer: object) -> None:
    """One key, one shape: wherever an answer's facts and decisions say `cause`,
    it is a word of CAUSES, never an object (a quarantine fact's failing
    sample is `failure`). Problem rows are `/status`'s, whose `cause` is
    that sample: they are left out."""
    if isinstance(answer, dict):
        for key, value in answer.items():
            if key == "cause":
                assert value in CAUSES, value
            if key != "problems":
                assert_one_cause_vocabulary(value)
    elif isinstance(answer, list):
        for value in answer:
            assert_one_cause_vocabulary(value)


def position(episode: Episode, i: int) -> dict[str, Any]:
    p = episode.positions[i]
    return {"offset": p.offset, "index": p.index}


def delivery_position(episode: Episode, i: int) -> dict[str, Any]:
    p = episode.delivery_positions[i]
    return {"offset": p.offset, "index": p.index}


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


# The contract, whole: one alert a sample opened and a sample closed.


def test_a_sample_opened_episode_with_a_matching_config_is_explained_whole(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.5)
        opened = store.append(A, 2_000, 0.95)
        closed = store.append(A, 3_000, 0.1)
    with explored(data, shard_config(hot())) as explorer:
        episode = only_episode(explorer)
        found = explain(explorer, episode)
        first, second = episode.deliveries
        version = hot().version
        identity = f"hot@{version}"
        assert found == {
            "lsn": explorer.view.lsn,
            "check": "hot",
            "version": version,
            "identity": identity,
            "definitions": {
                identity: {"definition": hot().definition(), "source": "config", "note": None}
            },
            "group": {"host": "a"},
            "group_key": group_key(GROUP_A),
            "opened": {
                "lsn": opened,
                "at": 2_000,
                "clock": "data",
                "cause": "sample",
                "identity": identity,
                "inputs": [{"labels": A, "value": 0.95, "timestamp": 2_000}],
            },
            "closed": {
                "lsn": closed,
                "at": 3_000,
                "clock": "data",
                "cause": "sample",
                "identity": identity,
                "inputs": [{"labels": A, "value": 0.1, "timestamp": 3_000}],
                "drop": None,
            },
            "quarantined_since": None,
            "blocked_by": None,
            "facts": [
                {
                    "kind": "transition",
                    "lsn": opened,
                    "at": 2_000,
                    "clock": "data",
                    "role": "cause",
                    "position": position(episode, 0),
                    "identity": identity,
                    "from": "ok",
                    "to": "firing",
                    "cause": "sample",
                    "inputs": [{"labels": A, "value": 0.95, "timestamp": 2_000}],
                    "drop": None,
                },
                {
                    "kind": "transition",
                    "lsn": closed,
                    "at": 3_000,
                    "clock": "data",
                    "role": "cause",
                    "position": position(episode, 1),
                    "identity": identity,
                    "from": "firing",
                    "to": "ok",
                    "cause": "sample",
                    "inputs": [{"labels": A, "value": 0.1, "timestamp": 3_000}],
                    "drop": None,
                },
            ],
            "deliveries": [
                {
                    "lsn": first.lsn,
                    "at": WALL,
                    "clock": "wall",
                    "position": delivery_position(episode, 0),
                    "also_at": [],
                    "decision_lsn": opened,
                    "identity": identity,
                    "state": "firing",
                    "recipient": "alice",
                    "channel": "slack",
                    "target": "#ops",
                    "reference": f"ref-{opened}",
                },
                {
                    "lsn": second.lsn,
                    "at": WALL,
                    "clock": "wall",
                    "position": delivery_position(episode, 1),
                    "also_at": [],
                    "decision_lsn": closed,
                    "identity": identity,
                    "state": "ok",
                    "recipient": "alice",
                    "channel": "slack",
                    "target": "#ops",
                    "reference": f"ref-{closed}",
                },
            ],
            "pending": "recorded from the next release",
        }
        assert PENDING == "recorded from the next release"
        # The order is the contract's too: JSON prints it, a reader scans it.
        assert list(found) == [
            "lsn",
            "check",
            "version",
            "identity",
            "definitions",
            "group",
            "group_key",
            "opened",
            "closed",
            "quarantined_since",
            "blocked_by",
            "facts",
            "deliveries",
            "pending",
        ]
        assert list(found["facts"][0])[:6] == ["kind", "lsn", "at", "clock", "role", "position"]


def test_the_positions_point_at_the_writes_that_hold_the_facts(data: Path) -> None:
    """Each position is (offset of the write, index in it): reading audit.log from
    that offset gives the entry back, which a later page reader relies on."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    with DiskMedium(data, read_only=True) as medium:
        follower = AuditFollower(medium)
        entries = follower.poll()
        by_place: dict[tuple[int, int], AuditEntry] = {}
        last, index = -1, -1
        for entry, offset in zip(entries, follower.last_offsets, strict=True):
            index = index + 1 if offset == last else 0
            last = offset
            by_place[(offset, index)] = entry
    for row in found["facts"] + found["deliveries"]:
        entry = by_place[(row["position"]["offset"], row["position"]["index"])]
        assert entry.lsn == row["lsn"]


def _several_checks() -> list[Check]:
    """Three checks on the one series: one fires at once, one waits two samples
    either way, one has a lower threshold. A sample can move several of them,
    and each move writes its lifecycle edge (PhaseEntry) before its alert's
    transition."""
    return [
        Check("hot", TEMP, 0.9, independent_by=["host"]),
        Check("slow", TEMP, 0.5, Samples(2), Samples(2), independent_by=["host"]),
        warm(),
    ]


def _held(view: ShardView) -> list[tuple[AuditEntry, Position]]:
    """Every entry the view holds, with its position: each check's own facts,
    each episode's facts, and the timeline's."""
    held: list[tuple[AuditEntry, Position]] = []
    for name in view.checks():
        held += zip(view.check_facts(name), view.check_positions(name), strict=True)
        for episode in view.episodes(name):
            held += zip(episode.facts, episode.positions, strict=True)
    placed = view.timeline_positions(None, 10_000)
    held += zip(view.timeline(None, 10_000), (Position(*p) for p in placed), strict=True)
    return held


@settings(
    max_examples=examples(25),
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    st.lists(
        st.lists(st.sampled_from([0.1, 0.6, 0.95]), min_size=1, max_size=6),
        min_size=1,
        max_size=5,
    )
)
def test_a_held_entrys_index_is_its_place_in_its_write_read_back_from_the_file(
    batches: list[list[float]],
) -> None:
    """Random batches of one series under several checks: a batch's audit
    write holds its samples' lifecycle edges and transitions, interleaved,
    and its deliveries follow in writes of their own. Every entry the view
    holds is, at its position, the entry the file holds there, read back
    write by write without the view's reader; a delivery held on its own is
    one of its report's deliveries there. So an index counts the lifecycle
    edges a page never shows."""
    with tempfile.TemporaryDirectory() as directory:
        data = Path(directory) / "data"
        with open_disk_store(data, _several_checks(), Receipts(), lambda: WALL) as store:
            t = 0
            for values in batches:
                samples = []
                for value in values:
                    t += 1_000
                    samples.append((A, t, value))
                assert not store.append_batch(samples).rejected
        writes = audit_writes(data)
        with explored(data, shard_config(*_several_checks())) as explorer:
            view = explorer.view
            held = _held(view)
            delivered = [
                (entry, position)
                for name in view.checks()
                for episode in view.episodes(name)
                for entry, position in zip(
                    episode.deliveries, episode.delivery_positions, strict=True
                )
            ]
    assert held
    for entry, position in held:
        written = writes[position.offset]
        assert written[position.index] == entry, (position, entry)
        if any(isinstance(e, PhaseEntry) for e in written[: position.index]):
            event("a held entry after a lifecycle edge in its write")
    for entry, position in delivered:
        kept = writes[position.offset][position.index]
        assert isinstance(kept, DeliveredEntry)
        assert kept.lsn == entry.lsn
        assert set(entry.delivered.deliveries) <= set(kept.delivered.deliveries)


# Definitions: by identity, only one that hashes to that identity.


V_90, V_80 = (named.rpartition("@")[2] for named in (CPU_90_IDENTITY, CPU_80_IDENTITY))
NOT_RECORDED = "definition not recorded: the log holds none for {}"


def test_another_version_s_definition_is_not_given_and_the_answer_says_why(data: Path) -> None:
    """The log defines `hot` with another threshold than the one that decided:
    the evidence must never show that threshold (it did not decide this)."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    identity = f"hot@{hot().version}"
    with explored(data, shard_config(hot(0.8))) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert found["definitions"] == {
        identity: {"definition": None, "source": None, "note": NOT_RECORDED.format(identity)}
    }
    assert "0.8" not in json.dumps(found)


def test_without_a_recorded_definition_there_is_none(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
        assert explorer.definition(f"hot@{hot().version}") is None
    [entry] = found["definitions"].values()
    assert (entry["definition"], entry["source"]) == (None, None)


def test_an_identity_that_no_longer_runs_still_gets_its_definition_by_hash(data: Path) -> None:
    """The check was removed, and the log still defines that very identity:
    the version is the hash of the definition, so it is the one that decided."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    identity = f"hot@{hot().version}"
    with explored(data, shard_config(hot())) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert found["definitions"] == {
        identity: {"definition": hot().definition(), "source": "config", "note": None}
    }


def test_each_decision_names_the_identity_that_made_it_and_only_its_definition(data: Path) -> None:
    """hot(0.5) fires on 0.6; hot is then defined with 0.9, under which 0.6
    fires nothing, so the alert is closed by the change. The opening was
    decided under 0.5: it names hot@old, whose definition is not recorded here; 0.9 is shown only under hot@new, never beside the 0.6 it didn't judge."""
    with open_disk_store(data, [hot(0.5)], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.6)
    with open_disk_store(data, [hot(0.9)], Receipts(), lambda: WALL):
        pass
    old, new = f"hot@{hot(0.5).version}", f"hot@{hot(0.9).version}"
    with explored(data, shard_config(hot(0.9))) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert (found["opened"]["lsn"], found["opened"]["identity"]) == (opened, old)
    assert found["opened"]["inputs"] == [{"labels": A, "value": 0.6, "timestamp": 1_000}]
    assert found["definitions"] == {
        old: {"definition": None, "source": None, "note": NOT_RECORDED.format(old)},
        new: {"definition": hot(0.9).definition(), "source": "config", "note": None},
    }
    # The change is a step of the episode, between the opening and the closing.
    # The old version's closing is what the definition did: no row of its own.
    kinds = [(f["kind"], f.get("identity")) for f in found["facts"]]
    assert kinds == [("transition", old), ("check_defined", new)]
    change = _change(found["facts"][1])
    assert change == {
        "from": old,
        "to": new,
        "difference": None,
        "note": f"definition before: not recorded ({old})",
    }
    assert _closed(found)["cause"] == "defined check"
    assert _closed(found)["identity"] == old


def test_a_definition_of_the_version_that_runs_already_changes_nothing() -> None:
    """The config listed it before its definition was in the audit."""
    view = fold(config(1, CPU_90_IDENTITY), defined(2, CPU_90))
    known: dict[str, Any] = {CPU_90_IDENTITY: {"threshold": 0.9}}
    found = check(view, "cpu_high", known.get)
    assert found is not None
    [row] = found["facts"]
    assert (row["kind"], row["lsn"]) == ("check_defined", 2)
    assert row["kind"] == "check_defined"
    assert (row["change"], row["again"]) == (None, False)


def _redefined(known: dict[str, Any]) -> EvidenceAnswer:
    """The evidence of an alert that fired under cpu_high at 0.9 and goes on under it at 0.8,
    a reader's definitions being `known`."""
    cpu = "cpu_high"
    view = fold(
        defined(1, CPU_90),
        firing(2, cpu, V_90),
        defined(3, CPU_80),
        removed(3, cpu, V_90),
        firing(3, cpu, V_80, cause=Cause.CONFIG),
    )
    [episode] = view.episodes("cpu_high")
    found = evidence(view, "cpu_high", episode.group_key, 2, known.get)
    assert found is not None
    return found


def test_a_change_between_two_known_definitions_lists_what_changed() -> None:
    """Both identities' definitions known: the definition's row says what moved."""
    # Only the keys the difference reads: a definition is compared key by key.
    found = _redefined(
        {
            CPU_90_IDENTITY: {"threshold": 0.5, "max_gap": None, "matcher": {"a": "b"}},
            CPU_80_IDENTITY: {"threshold": 0.9, "max_gap": 60_000, "matcher": {"a": "b"}},
        }
    )
    assert _change(found["facts"][1]) == {
        "from": CPU_90_IDENTITY,
        "to": CPU_80_IDENTITY,
        "difference": [
            {"key": "max_gap", "before": None, "after": 60_000, "absent": None},
            {"key": "threshold", "before": 0.5, "after": 0.9, "absent": None},
        ],
        "note": None,
    }
    assert [e["source"] for e in found["definitions"].values()] == ["config", "config"]


def test_a_key_one_definition_omits_is_absent_not_null() -> None:
    """A definition without independent_by (a check grouping by no label omits
    it) and one with it: the key is absent before, which null would hide; an
    explicit null against an absent key is a difference too (the hashes differ)."""
    found = _redefined(
        {
            CPU_90_IDENTITY: {"threshold": 0.5, "debounce": None},
            CPU_80_IDENTITY: {"threshold": 0.5, "independent_by": ["host"]},
        }
    )
    assert _change(found["facts"][1])["difference"] == [
        {"key": "debounce", "before": None, "after": None, "absent": "after"},
        {"key": "independent_by", "before": None, "after": ["host"], "absent": "before"},
    ]


def test_a_change_from_a_definition_that_is_not_recorded_says_so() -> None:
    found = _redefined({CPU_80_IDENTITY: {"x": 1}})  # what it holds is not read
    assert _change(found["facts"][1]) == {
        "from": CPU_90_IDENTITY,
        "to": CPU_80_IDENTITY,
        "difference": None,
        "note": f"definition before: not recorded ({CPU_90_IDENTITY})",
    }


def test_a_removal_inside_an_alert_is_no_change_of_its_definition() -> None:
    """The last row of the alert is the removal, with its time and nothing to compare."""
    view = fold(config(1, "cpu@v1"), firing(2), removed(3))
    [episode] = view.episodes("cpu")
    found = evidence(view, "cpu", episode.group_key, 2, lambda _identity: None)
    assert found is not None
    assert found["facts"][1:] == [
        {
            "kind": "check_removed",
            "lsn": 3,
            "at": 1_003,
            "clock": "wall",
            "role": "cause",
            "position": {"offset": 102, "index": 0},
            "identity": "cpu@v1",
        }
    ]


def test_the_first_definition_of_a_check_has_no_change() -> None:
    view = fold(defined(1, CPU_90))
    found = check(view, "cpu_high", lambda _identity: None)
    assert found is not None
    assert found["facts"] == [
        {
            "kind": "check_defined",
            "lsn": 1,
            "at": AT,
            "clock": "wall",
            "position": {"offset": 100, "index": 0},
            "identity": CPU_90_IDENTITY,
            "change": None,
            "again": False,
        }
    ]


# How an episode opens and closes.


def test_an_episode_a_definition_opened_has_no_inputs(data: Path) -> None:
    """`warm` is added while temp{host="a"} is already above its threshold: its
    definition announces FIRING, and no sample decided it."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    with explored(data, shard_config(hot(), warm())) as explorer:
        episode = only_episode(explorer, "warm")
        found = explain(explorer, episode)
    identity = f"warm@{warm().version}"
    assert found["opened"] == {
        "lsn": episode.opening_lsn,
        "at": 1_000,  # the series' newest sample time: when the definition met the data
        "clock": "data",
        "cause": "defined check",
        "identity": identity,
        "inputs": [],
    }
    assert found["definitions"][identity]["definition"] == warm().definition()
    assert found["closed"] is None
    # What opened it stands before the opening.
    assert [(f["kind"], f.get("cause")) for f in found["facts"]] == [
        ("check_defined", None),
        ("transition", "defined check"),
    ]


def test_a_version_change_continues_the_episode_and_shows_the_definition_that_made_it(
    data: Path,
) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with open_disk_store(data, [hot(0.8)], Receipts(), lambda: WALL):
        pass
    old, new = f"hot@{hot().version}", f"hot@{hot(0.8).version}"
    with explored(data, shard_config(hot(0.8))) as explorer:
        episode = only_episode(explorer)
        found = explain(explorer, episode)
        [definition] = explorer.view.check_facts("hot")
        [place] = explorer.view.check_positions("hot")
    assert found["identity"] == new
    assert found["definitions"] == {
        old: {"definition": None, "source": None, "note": NOT_RECORDED.format(old)},
        new: {"definition": hot(0.8).definition(), "source": "config", "note": None},
    }
    assert (found["opened"]["lsn"], found["opened"]["identity"]) == (opened, old)
    assert found["closed"] is None
    assert [(f["kind"], f.get("identity")) for f in found["facts"]] == [
        ("transition", old),
        ("check_defined", new),
        ("transition", new),
    ]
    _, change, announced = found["facts"]
    assert change == {
        "kind": "check_defined",
        "lsn": definition.lsn,
        "at": WALL,
        "clock": "wall",
        "role": "cause",
        "position": {"offset": place.offset, "index": place.index},
        "identity": new,
        "change": {
            "from": old,
            "to": new,
            "difference": None,
            "note": f"definition before: not recorded ({old})",
        },
        "again": False,
    }
    assert announced["kind"] == "transition"
    assert (announced["cause"], announced["inputs"]) == ("defined check", [])
    decided = announced["lsn"]
    # The closing's delivery (no group) and the announcement's, both on it.
    assert [(d["decision_lsn"], d["identity"], d["state"]) for d in found["deliveries"]] == [
        (opened, old, "firing"),
        (decided, old, "ok"),
        (decided, new, "firing"),
    ]


def test_an_episode_closed_by_its_checks_removal(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL + 5):
        pass
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    # The removal is the one row beside the opening: no config is a fact of an alert.
    assert [f["kind"] for f in found["facts"]] == ["transition", "check_removed"]
    removal = found["facts"][-1]
    assert (removal["at"], removal["clock"]) == (WALL + 5, "wall")
    assert found["closed"] == {
        "lsn": removal["lsn"],
        "at": WALL + 5,
        "clock": "wall",
        "cause": "removed check",
        "identity": f"hot@{hot().version}",
        "inputs": [],
        "drop": None,
    }


def test_an_episode_closed_by_a_drop_is_in_wall_time_and_names_the_series(data: Path) -> None:
    """A drop's closing is stamped with the drop's own time, the wall clock: the
    evidence says which clock, so a reader never puts it on the data axis."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        dropped = store.append(B, 1_000, 0.1)
        store.drop_series({"host": "a"}, "decommissioned")
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert dropped is not None
    assert found["closed"] == {
        "lsn": found["facts"][-1]["lsn"],
        "at": WALL,
        "clock": "wall",
        "cause": "dropped series",
        "identity": f"hot@{hot().version}",
        "inputs": [],
        "drop": {"reason": "operator", "note": "decommissioned", "series": A},
    }
    assert found["facts"][-1]["clock"] == "wall"


# Numbers: JSON numbers, NaN and the infinities as strings.


def test_an_infinite_input_is_a_string(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, math.inf)
        store.append(A, 2_000, -math.inf)
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert found["opened"]["inputs"][0]["value"] == "+Inf"
    assert _closed(found)["inputs"][0]["value"] == "-Inf"


def test_causes_are_one_closed_vocabulary() -> None:
    """What decided a transition (Cause) and what closed an episode (ClosedBy)
    map into one set, and nothing else is ever said."""
    # From the types, not a copy of them: a new Cause or ClosedBy fails here
    # until it is mapped into CAUSES.
    transitions = {cause: cause_of(resolved(1, cause=cause)) for cause in Cause}
    assert transitions == {
        Cause.SAMPLE: "sample",
        Cause.CONFIG: "defined check",
        Cause.SERIES_DROPPED: "dropped series",
    }
    closings = {by: cause_of_closing(by) for by in get_args(ClosedBy.__value__)}
    assert closings == {
        "sample": "sample",
        "drop": "dropped series",
        "defined": "defined check",
        "removed": "removed check",
    }
    said = set(transitions.values()) | set(closings.values())
    assert said == set(CAUSES)  # every word said, and nothing else
    with pytest.raises(KeyError):
        cause_of_closing("config")  # type: ignore[arg-type]  # not a ClosedBy: refused


def test_every_audit_entry_kind_is_a_fact_row_or_named_as_none() -> None:
    """Each member of the AuditEntry union has a fact row (`fact`) or is in
    facts.py's one set of kinds that are not fact rows, NOT_FACT_ROWS. A
    series' lifecycle edge (PhaseEntry) is in it: edges come at sample rate,
    and pages show a lifecycle from its fold, not as rows. EVERY_KIND holds
    an entry of every other kind, and each has a row with a kind word of
    its own. So a kind added to the union fails here until it gets a row
    (and its place in EVERY_KIND) or is excluded by name."""
    union = set(get_args(AuditEntry.__value__))
    excluded = getattr(facts, "NOT_FACT_ROWS", None)
    assert excluded is not None, "facts.py names no set of kinds that are not fact rows"
    assert set(excluded) <= union, set(excluded) - union
    held = {type(entry) for entry in EVERY_KIND}
    assert union - set(excluded) <= held, union - set(excluded) - held
    words: dict[type, str] = {}
    for entry in (entry for entry in EVERY_KIND if type(entry) not in excluded):
        row = fact(entry, Position(0, 0))
        assert row["lsn"] == entry.lsn
        assert words.setdefault(type(entry), row["kind"]) == row["kind"]
    assert len(set(words.values())) == len(words), words


def test_a_lifecycle_edge_handed_to_fact_is_refused() -> None:
    """Callers leave NOT_FACT_ROWS out before they build rows, so only a direct
    call hands `fact` a PhaseEntry: it is refused with ValueError (a
    contract, not an assert that `python -O` would strip), whether the edge
    is a sample's or a drop's."""
    for edge in (phase(5), phase(6, dropped=DropReason.TTL)):
        with pytest.raises(ValueError, match="a phase entry is no fact row"):
            fact(edge, Position(0, 0))


def test_a_config_handed_to_fact_is_refused() -> None:
    """The checks it lists are defined and removed by facts of their own."""
    with pytest.raises(ValueError, match="a config is no fact row"):
        fact(config(5, "cpu@v1"), Position(0, 0))


def test_the_default_live_delta_has_one_row_for_every_entry_but_an_edge_or_a_config() -> None:
    """`NOT_FACT_ROWS` is exactly {PhaseEntry, ConfigEntry}: a new exclusion is a decision
    (a kind that leaves the live delta is a kind a page never shows as a
    row), taken here on purpose, not by adding a type to the set. The check
    is on the rendered delta, not on the set alone: over EVERY_KIND (an entry
    of every other kind) `delta_text` writes one row per entry, so a kind
    that vanished from the delta, as a transition would if it were added to
    the set, leaves a line missing.

    One entry of a kind that has a row is none: the closing of the version
    before, which is what a definition did and no removal of the check."""
    assert {PhaseEntry, ConfigEntry} == facts.NOT_FACT_ROWS
    closing, removal = removed(16, version="v1"), EVERY_KIND[-1]
    assert closing in EVERY_KIND
    assert isinstance(removal, CheckRemovedEntry)
    told = [
        entry.lsn for entry in EVERY_KIND if not isinstance(entry, ConfigEntry) and entry != closing
    ]
    rows = [((i, 0), entry) for i, entry in enumerate(EVERY_KIND)]
    # A definition's row says what it changed, which the view it was folded into knows.
    text = delta_text(every_kind(), rows)
    lines = text.split("\n")
    assert [json.loads(line)["lsn"] for line in lines] == told
    removals = [row for row in map(json.loads, lines) if row["kind"] == "check_removed"]
    assert [row["lsn"] for row in removals] == [removal.lsn]
    # A config alone is no line at all.
    assert delta_text(ShardView(), [((0, 0), config(2, "cpu@v1"))]) == ""


def test_number_is_a_number_unless_json_has_none() -> None:
    assert number(0.25) == 0.25
    assert number(3) == 3
    assert number(math.nan) == "NaN"
    assert number(math.inf) == "+Inf"
    assert number(-math.inf) == "-Inf"


# Context: what happened beside the alert, marked as such.


def test_a_scraping_leader_change_is_context_and_its_nan_sample_a_string(data: Path) -> None:
    """Replica y takes over with a staleness marker (NaN) while the alert is open:
    a fact every open alert of the shard shows, and about none of them."""
    cluster = {"gregoreo_cluster": "eu"}
    with open_disk_store(
        data, [hot()], Receipts(), lambda: WALL, scrapers=ScrapersConfig()
    ) as store:
        store.append({**A, **cluster, "__replica__": "x"}, 1_000, 0.95)
        store.append({**A, **cluster, "__replica__": "y"}, 40_000, math.nan)
    with explored(data) as explorer:
        episode = only_episode(explorer)
        found = explain(explorer, episode)
    [transition, change] = found["facts"]
    assert transition["role"] == "cause"
    assert change == {
        "kind": "scraping_leader_changed",
        "lsn": change["lsn"],
        "at": 40_000,
        "clock": "data",
        "role": "context",
        "position": position(episode, 1),
        "cluster": "eu",
        "previous": "x",
        "leader": "y",
        "sample": {"labels": {**A, **cluster}, "value": "NaN", "timestamp": 40_000},
    }


# Derived claims: each says so, and names the fact it rests on.


def test_a_quarantine_freezes_the_alert_from_its_failed_lsn(data: Path) -> None:
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failed = store.append(A, 2_000, math.nan)
    with explored(data, shard_config(nanny())) as explorer:
        episode = only_episode(explorer, "nanny")
        found = explain(explorer, episode)
    quarantine = found["facts"][1]
    assert quarantine == {
        "kind": "check_quarantined",
        "lsn": quarantine["lsn"],
        "at": WALL,
        "clock": "wall",
        "role": "cause",
        "position": position(episode, 1),
        "identity": f"nanny@{nanny().version}",
        "failed_lsn": failed,
        "failure": {"lsn": failed, "labels": A, "timestamp": 2_000, "value": "NaN"},
        "error": "ZeroDivisionError: bug in nanny",
    }
    assert found["quarantined_since"] == {
        "derived": True,
        "failed_lsn": failed,
        "until": None,  # still open: quarantined now
        "fact": quarantine["lsn"],
    }
    # The definition is still the config's: a quarantine changes no version.
    assert found["definitions"][f"nanny@{nanny().version}"]["definition"] == nanny().definition()


def test_a_quarantined_alert_closed_later_was_quarantined_until_its_closing(data: Path) -> None:
    """Quarantined, then the check is removed: quarantined from the failure to
    the removal."""
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failed = store.append(A, 2_000, math.nan)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer, "nanny"))
    held = found["quarantined_since"]
    assert held is not None
    assert (held["failed_lsn"], held["until"]) == (failed, _closed(found)["lsn"])


def test_a_quarantine_of_a_version_the_alert_left_does_not_freeze_it(data: Path) -> None:
    """v1 is quarantined, then v2 continues the alert: v2 decides again."""
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)
    moved = Check("nanny", TEMP, 0.8, independent_by=["host"])
    with open_disk_store(data, [moved], Receipts(), lambda: WALL):
        pass
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer, "nanny"))
    assert "check_quarantined" in [f["kind"] for f in found["facts"]]
    assert found["quarantined_since"] is None


def test_the_earliest_failure_is_where_the_alert_froze() -> None:
    """Two quarantines of one identity (a second with an earlier failed LSN, as
    /status allows): quarantined from the earliest failed LSN, resting on its fact."""
    view = fold(
        config(1, "cpu@v1"),
        firing(2),
        quarantined(10, failed_lsn=9),
        quarantined(11, failed_lsn=5),
    )
    [episode] = view.episodes("cpu")
    found = evidence(view, "cpu", episode.group_key, 2, lambda _identity: None)
    assert found is not None
    assert found["quarantined_since"] == {
        "derived": True,
        "failed_lsn": 5,
        "until": None,
        "fact": 11,
    }


def test_an_undelivered_decision_behind_its_own_failure_is_blocked(data: Path) -> None:
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with explored(data) as explorer:
        episode = only_episode(explorer)
        found = explain(explorer, episode)
        [problem] = explorer.view.problems()
    failing = found["facts"][1]
    assert failing == {
        "kind": "delivery_failed",
        "lsn": problem.since_lsn,
        "at": WALL,
        "clock": "wall",
        "role": "cause",
        "position": position(episode, 1),
        "notification": {"identity": f"hot@{hot().version}", "group": {"host": "a"}, "lsn": opened},
        "error": "Unreachable: the pager is down",
    }
    assert found["deliveries"] == []
    # The problem's id is its fact's LSN (Problem.id), so `fact` names both.
    assert problem.id == problem.since_lsn
    assert found["blocked_by"] == {"derived": True, "fact": problem.id, "decisions": [opened]}


def test_an_alert_is_blocked_behind_another_alerts_failure(data: Path) -> None:
    """Delivery is in LSN order: b's decision waits behind a's, whose failure is
    the fact. b's episode does not hold that fact; its claim names it."""
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        b_opened = store.append(B, 1_000, 0.95)
    with explored(data) as explorer:
        [b] = [e for e in explorer.view.episodes("hot") if e.group == GROUP_B]
        found = explain(explorer, b)
        [problem] = explorer.view.problems()
    assert [f["kind"] for f in found["facts"]] == ["transition"]
    assert found["blocked_by"] == {"derived": True, "fact": problem.id, "decisions": [b_opened]}


def test_delivery_restored_unblocks_and_shows_what_ended_the_failure(data: Path) -> None:
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        receiver.up = True
        store.append(B, 1_000, 0.1)  # a batch, and after it a turn
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert [f["kind"] for f in found["facts"]] == [
        "transition",
        "delivery_failed",
        "delivery_restored",
    ]
    restored = found["facts"][2]
    assert (restored["role"], restored["at"], restored["clock"]) == ("cause", WALL, "wall")
    assert set(restored) == {"kind", "lsn", "at", "clock", "role", "position"}
    assert [d["decision_lsn"] for d in found["deliveries"]] == [opened]
    assert found["blocked_by"] is None


def test_a_closed_episode_still_says_what_closed_it_after_later_facts(data: Path) -> None:
    """The closing decision's delivery fails, and is restored later: both facts
    come after the closing one, which `closed` must still find."""
    receiver = Switch(up=True)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        receiver.up = False
        closed = store.append(A, 2_000, 0.1)
        receiver.up = True
        store.append(B, 2_000, 0.1)
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert [f["kind"] for f in found["facts"]][-2:] == ["delivery_failed", "delivery_restored"]
    assert _closed(found)["lsn"] == closed
    assert _closed(found)["inputs"][0]["value"] == 0.1
    assert found["blocked_by"] is None


def test_a_decision_delivered_before_the_failure_is_not_blocked(data: Path) -> None:
    """Delivered to nobody before delivery started failing: the notification went out,
    and the evidence says that it was told to no one."""
    with open_disk_store(data, [hot()], Nobody(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(B, 1_000, 0.95)
    with explored(data) as explorer:
        [a] = [e for e in explorer.view.episodes("hot") if e.group == GROUP_A]
        found = explain(explorer, a)
        assert explorer.view.problems()
    [told] = found["deliveries"]
    assert told["decision_lsn"] == a.opening_lsn
    assert [told[k] for k in ("recipient", "channel", "target", "reference")] == [""] * 4
    assert found["blocked_by"] is None


def test_a_removal_owed_behind_a_failure_is_a_blocked_decision(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Switch(up=False), lambda: WALL):
        pass
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    removal = _closed(found)["lsn"]
    assert [d["decision_lsn"] for d in found["deliveries"]] == [opened]
    blocked = found["blocked_by"]
    assert blocked is not None
    assert blocked["decisions"] == [removal]


# Deliveries: at least once stays visible.


def test_a_repeated_delivery_lists_where_it_was_repeated() -> None:
    view = fold(
        config(1, "cpu@v1"),
        firing(2),
        delivered(3, delivery(2)),
        delivered(4, delivery(2)),
    )
    [episode] = view.episodes("cpu")
    found = evidence(view, "cpu", episode.group_key, 2, lambda _identity: None)
    assert found is not None
    [row] = found["deliveries"]
    # writes(): offsets 100, 101, ... one per LSN; the repeat is LSN 4's write.
    assert (row["lsn"], row["position"], row["also_at"]) == (
        3,
        {"offset": 102, "index": 0},
        [{"offset": 103, "index": 0}],
    )


# Unknown addresses.


def test_an_unknown_episode_has_no_evidence() -> None:
    view = fold(config(1, "cpu@v1"), firing(2))
    key = group_key(WEB)
    nothing: Definitions = lambda _identity: None  # noqa: E731
    assert evidence(view, "cpu", key, 3, nothing) is None
    assert evidence(view, "cpu", "0" * 16, 2, nothing) is None
    assert evidence(view, "nope", key, 2, nothing) is None
    assert evidence(view, "cpu", key, 2, nothing) is not None


# The check answer.


def test_a_check_lists_its_episodes_newest_first_with_its_definition(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        first = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        second = store.append(A, 3_000, 0.95)
    with explored(data, shard_config(hot())) as explorer:
        found = check(explorer.view, "hot", explorer.definition)
        facts = explorer.view.check_facts("hot")
        positions = explorer.view.check_positions("hot")
    assert found is not None
    version = hot().version
    assert {k: v for k, v in found.items() if k not in ("episodes", "facts")} == {
        "lsn": found["lsn"],
        "name": "hot",
        "section": "live",
        "identities": [f"hot@{version}"],
        "live_identity": f"hot@{version}",
        "periods": [{"from": facts[0].lsn, "to": None}],
        "definitions": {
            f"hot@{version}": {"definition": hot().definition(), "source": "config", "note": None}
        },
        "pending": PENDING,
    }
    assert [(e["opened"]["lsn"], e["closed"] is None) for e in found["episodes"]] == [
        (second, True),
        (first, False),
    ]
    assert list(found["episodes"][0]) == ["group_key", "group", "identity", "opened", "closed"]
    assert found["facts"] == [
        {
            "kind": "check_defined",
            "lsn": facts[0].lsn,
            "at": WALL,
            "clock": "wall",
            "position": {"offset": positions[0].offset, "index": positions[0].index},
            "identity": f"hot@{version}",
            "change": None,
            "again": False,
        }
    ]


def test_a_removed_check_keeps_its_definitions_by_identity_and_its_period_ends(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    with explored(data, shard_config(hot(0.8))) as explorer:
        found = check(explorer.view, "hot", explorer.definition)
    assert found is not None
    assert found["section"] == "removed"
    assert found["live_identity"] is None
    [period] = found["periods"]
    assert period["to"] is not None
    # Every identity the check ever had, also after its removal: another is defined here.
    identity = f"hot@{hot().version}"
    assert found["definitions"] == {
        identity: {"definition": None, "source": None, "note": NOT_RECORDED.format(identity)}
    }
    # What made it live is not recorded, so the removal is the one fact of it.
    assert [f["kind"] for f in found["facts"]] == ["check_removed"]


def test_an_unknown_check_has_no_answer() -> None:
    assert check(ShardView(), "hot", lambda _identity: None) is None


def test_a_subscribed_checks_delivery_is_a_fact_of_the_check(data: Path) -> None:
    """A check added with `subscribe` (a test tool): its decisions are not in the
    audit, so its delivery joins no episode and shows on the check."""
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        store.subscribe(hot())
        decided = store.append(A, 1_000, 0.95)
    with explored(data) as explorer:
        found = check(explorer.view, "hot", explorer.definition)
    assert found is not None
    [row] = found["facts"]
    assert row["kind"] == "delivered"
    assert "up_to" not in row
    assert row["deliveries"] == [
        {
            "decision_lsn": decided,
            "identity": f"hot@{hot().version}",
            "group": {"host": "a"},
            "state": "firing",
            "recipient": "alice",
            "channel": "slack",
            "target": "#ops",
            "reference": f"ref-{decided}",
            "at": WALL,
        }
    ]


# The shard answer.


def test_the_shard_says_what_burns_and_what_is_broken(data: Path) -> None:
    with open_disk_store(data, [hot(), NanBuggy()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failed = store.append(A, 2_000, math.nan)
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL):
        pass  # nanny is gone: removed, and its quarantine closed
    with explored(data) as explorer:
        found = shard(explorer.view)
        problems = explorer.view.problems()
    assert found["lsn"] == explorer.view.lsn
    assert found["checks"] == {"live": ["hot"], "quarantined": [], "removed": ["nanny"]}
    assert [(a["check"], a["group"]) for a in found["open_alerts"]] == [("hot", {"host": "a"})]
    assert set(found["open_alerts"][0]) == {
        "check",
        "group_key",
        "group",
        "identity",
        "opened",
        "closed",
    }
    [failing] = problems
    assert found["problems"] == [
        {
            "id": failing.id,
            "kind": "delivery_failed",
            "subject": "deliver",
            "since": {"lsn": failing.since_lsn, "at": "2025-12-06T05:46:40Z"},
            "cause": None,
            "error": "Unreachable: the pager is down",
        }
    ]
    assert_one_cause_vocabulary(found)
    assert found["pending"] == PENDING
    assert failed is not None


def test_a_quarantine_that_failed_on_no_sample_has_a_null_failure() -> None:
    """A check that raised on no sample (a config's announcement): its fact row
    still has `failure`, null, one shape whatever the quarantine."""
    row = fact(quarantined(3, sampled=False), Position(0, 0))
    assert row["kind"] == "check_quarantined"
    assert row["failure"] is None
    assert "cause" not in row


def test_the_shards_problems_are_the_problems_status_shows(data: Path) -> None:
    """One problem, one shape: a real store with a quarantine (its cause a NaN)
    and a failing receiver, the gateway's `/status` of it, and
    the shard answer folded from its audit. Each problem row is `/status`'s,
    key for key, without `impact` and `remedy`, which `/status` computes
    from the store's state now and the audit does not hold."""
    with open_disk_store(data, [hot(), NanBuggy()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)
        _, body = gateway_status(store)
    shown = body["problems"]
    assert [p["kind"] for p in shown] == ["delivery_failed", "check_quarantined"]
    with explored(data) as explorer:
        found = shard(explorer.view)
    expected = [{k: v for k, v in p.items() if k not in ("impact", "remedy")} for p in shown]
    assert found["problems"] == expected
    assert [list(p) for p in found["problems"]] == [list(p) for p in expected]  # same order


def test_a_quarantined_check_and_its_problem_with_a_nan_cause(data: Path) -> None:
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failed = store.append(A, 2_000, math.nan)
    with explored(data) as explorer:
        found = shard(explorer.view)
        [problem] = explorer.view.problems()
    assert found["checks"] == {"live": [], "quarantined": ["nanny"], "removed": []}
    assert found["problems"] == [
        {
            "id": problem.id,
            "kind": "check_quarantined",
            "subject": f"nanny@{nanny().version}",
            "since": {"lsn": problem.since_lsn, "at": "2025-12-06T05:46:40Z"},
            "cause": {
                "lsn": failed,
                "series": 'temp{host="a"}',
                "timestamp": 2_000,
                "value": "NaN",
            },
            "error": "ZeroDivisionError: bug in nanny",
        }
    ]
    assert json.loads(json.dumps(found, allow_nan=False)) == found
    assert_one_cause_vocabulary(found)


# The timeline, and every fact kind it can hold.


def test_the_timeline_pages_newest_first_with_a_cursor(data: Path) -> None:
    with open_disk_store(data, [hot()], Nobody(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)  # delivered to nobody: its episode's, not the timeline's
        store.drop_series({"host": "a"}, "gone")
        for again in (2_000, 3_000):
            store.append(A, again, 0.1)
            store.drop_series({"host": "a"}, f"gone at {again}")
    with explored(data) as explorer:
        whole = timeline(explorer.view, None, 100)
        first = timeline(explorer.view, None, 1)
        rest = timeline(explorer.view, first["next"], 100)
        assert json.loads(json.dumps(whole, allow_nan=False)) == whole
    kinds = [f["kind"] for f in whole["facts"]]
    assert kinds == ["operator_drop"] * 3
    assert first["facts"] == whole["facts"][:1]
    assert rest["facts"] == whole["facts"][1:]
    assert rest["next"] is None  # nothing older
    notes = [f["note"] for f in whole["facts"] if f["kind"] == "operator_drop"]
    assert notes == ["gone at 3000", "gone at 2000", "gone"]
    drop = whole["facts"][2]
    assert drop["kind"] == "operator_drop"
    assert {k: drop[k] for k in ("at", "clock", "note", "series")} == {
        "at": WALL,
        "clock": "wall",
        "note": "gone",
        "series": [A],
    }
    assert whole["lsn"] == explorer.view.lsn


def test_an_empty_timeline_has_no_cursor() -> None:
    assert timeline(ShardView(), None, 10) == {"lsn": -1, "facts": [], "next": None}


def test_every_shard_fact_kind_reads_on_its_own() -> None:
    """The kinds a short test can't make a store write (TTL, retention,
    compaction), each with its kind-specific fields and no position."""
    view = fold(
        ScrapersConfigEntry(1, ScrapersConfigApplied(ScrapersConfig(), 10)),
        ScrapersConfigEntry(2, ScrapersConfigApplied(None, 20)),
        TTLDropEntry(3, 30, 2, SeriesId(4), SeriesId(9)),
        RetentionEntry(4, RetentionForced(0, 100, "ttl", 40)),
        SegmentCompactedEntry(5, SegmentCompacted(0, 100, bytes(range(32)), 4096)),
        delivered(6),
        # As the store writes a restore: after the failure it ends.
        config(7, "cpu@v1"),
        firing(8),
        DeliveryFailedEntry(9, DeliveryFailed("cpu", "v1", WEB, 8, DOWN, 90)),
        DeliveryRestoredEntry(10, DeliveryRestored(100)),
    )
    # Each row's position is where the fold wrote it; the kinds' own fields are
    # what is compared here.
    rows = [
        {key: value for key, value in fact(entry, Position(0, 0)).items() if key != "position"}
        for entry in view.timeline(None, 100)
    ][::-1]
    assert rows == [
        {
            "kind": "scrapers_config_applied",
            "lsn": 1,
            "at": 10,
            "clock": "wall",
            "config": {
                "cluster_label": "gregoreo_cluster",
                "replica_label": "__replica__",
                "failover_timeout_ms": 30_000,
            },
        },
        {"kind": "scrapers_config_applied", "lsn": 2, "at": 20, "clock": "wall", "config": None},
        {
            "kind": "ttl_drop",
            "lsn": 3,
            "at": 30,
            "clock": "wall",
            "count": 2,
            "lowest": 4,
            "highest": 9,
        },
        {
            "kind": "retention_forced",
            "lsn": 4,
            "at": 40,
            "clock": "wall",
            "start": 0,
            "end": 100,
            "reason": "ttl",
        },
        {
            "kind": "segment_compacted",
            "lsn": 5,
            "at": None,
            "clock": None,
            "start": 0,
            "end": 100,
            "physical_hash": bytes(range(32)).hex(),
            "size": 4096,
        },
        {"kind": "delivered", "lsn": 6, "at": None, "clock": None, "deliveries": []},
        {
            "kind": "delivery_failed",
            "lsn": 9,
            "at": 90,
            "clock": "wall",
            "notification": {"identity": "cpu@v1", "group": {"instance": "web-1"}, "lsn": 8},
            "error": "RuntimeError: receiver is down",
        },
        {"kind": "delivery_restored", "lsn": 10, "at": 100, "clock": "wall"},
    ]


def test_a_drop_closing_written_by_hand_reads_as_the_store_writes_it() -> None:
    view = fold(
        config(1, "cpu@v1"),
        firing(2),
        OperatorDropEntry(3, 30, "gone", (WEB,)),
        resolved(3, cause=Cause.SERIES_DROPPED),
    )
    [episode] = view.episodes("cpu")
    found = evidence(view, "cpu", episode.group_key, 2, lambda _identity: None)
    assert found is not None
    assert found["closed"] is not None
    assert _closed(found)["drop"] == {
        "reason": DropReason.OPERATOR.value,
        "note": "gone",
        "series": {"instance": "web-1"},
    }


def test_labels_are_an_object_of_strings() -> None:
    assert labels_object(Labels.of({"b": "2", "a": "1"})) == {"a": "1", "b": "2"}
    assert labels_object(Labels.of({})) == {}


# Explorer: follows, applies, says why it stopped.


def test_refresh_applies_what_was_appended_since(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        with open_explorer(data, None) as explorer:
            assert explorer.view.lsn == -1
            explorer.refresh()
            before = explorer.view.lsn
            assert explorer.view.episodes("hot")[0].closing_lsn is None
            closed = store.append(A, 2_000, 0.1)
            explorer.refresh()
            assert explorer.view.lsn > before
            assert explorer.view.episodes("hot")[0].closing_lsn == closed
            assert explorer.problem is None


def test_an_explorer_says_why_it_stopped_following(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        os.unlink(data / AUDIT)
        explorer.refresh()
        assert explorer.problem == "audit.log is gone"


def test_an_explorer_of_a_missing_directory_refuses(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError), open_explorer(tmp_path / "nowhere", None):
        pass  # pragma: no cover


def test_errors_read_as_a_traceback_line() -> None:
    view = fold(config(1, "cpu@v1"), firing(2), quarantined(3, failed_lsn=2))
    [row] = shard(view)["problems"]
    assert row["error"] == "ZeroDivisionError: float division by zero"
    quiet = ErrorValue("KeyError", "")
    assert error_text(quiet) == "KeyError"


# --- what an episode and the view hold, read, never searched for ---------------


def test_an_episode_carries_the_transition_that_opened_it() -> None:
    # Set when the episode is made, by the FIRING that makes it, and kept
    # through a version change that continues it under another identity:
    # the opening is the episode's own, not its first fact found again.
    opening = firing(2)
    view = fold(
        config(1, "cpu@v1"),
        opening,
        config(3, "cpu@v2"),
        removed(3),
        firing(3, version="v2", cause=Cause.CONFIG),
    )
    [episode] = view.episodes("cpu")
    assert episode.opening == opening
    assert episode.version == "v2"
    assert episode_summary(episode)["opened"]["lsn"] == opening.lsn


def test_blocked_by_reads_the_failing_fact_the_view_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The view holds the DeliveryFailed of its open delivery problem where
    # it placed it; blocked_by reads it there, never looking it up again on
    # the timeline, so no timeline can make it answer otherwise.
    failing = DeliveryFailedEntry(9, DeliveryFailed("cpu", "v1", WEB, 8, DOWN, 90))
    view = fold(config(7, "cpu@v1"), firing(8), failing)
    [episode] = view.episodes("cpu")

    def _no_lookup(_before: int | None, _limit: int) -> list[AuditEntry]:
        raise AssertionError("blocked_by looked the failing fact up on the timeline")

    monkeypatch.setattr(view, "timeline", _no_lookup)
    assert blocked_by(view, episode) == {"derived": True, "fact": 9, "decisions": [8]}


def test_a_second_delivery_failed_inside_an_outage_leaves_it_the_first_s() -> None:
    # `ingest` writes one DeliveryFailed per outage; were a second one
    # written inside it, the outage stays the first's, as the problem does:
    # `fact` names the problem's opening fact, and a decision between the
    # two is still blocked, the outage owing from the first's LSN.
    first = DeliveryFailedEntry(9, DeliveryFailed("cpu", "v1", WEB, 8, DOWN, 90))
    second = DeliveryFailedEntry(11, DeliveryFailed("cpu", "v1", WEB, 10, DOWN, 92))
    view = fold(config(7, "cpu@v1"), firing(8), first, resolved(10), second)
    [problem] = view.problems()
    assert view.outage() == first
    assert problem.id == first.lsn
    [episode] = view.episodes("cpu")
    assert blocked_by(view, episode) == {"derived": True, "fact": 9, "decisions": [8, 10]}
