"""Every part of query's answers carries exactly its documented keys.

The answers are typed (TypedDicts, total, `NotRequired` only where a key is
documented as conditional). These tests pin the keys twice, against an
expected table written here from the documented answers
(gregoreo/query/docs/api.md, the builders' docstrings), never from
gregoreo's own output:

- real answers: a real store's audit, read through `query`'s HTTP routes,
  and a fold of an entry of every kind (the kinds a short test cannot make
  a store write: TTL, retention, compaction). Every part and every fact
  kind is reached, each holds its required keys and no other, and a
  conditional key is there exactly when its condition holds;
- the types: each TypedDict's required and optional keys are the table's.
"""

import importlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.query import open_series_log
from gregoreo.query.application.board import board_model
from gregoreo.query.application.chart import episode_chart
from gregoreo.query.application.evidence import (
    EvidenceAnswer,
    check,
    evidence,
    shard,
    timeline,
)
from gregoreo.query.application.live_shard import LiveShard, delta_text
from tests.explain_store import WALL, NanBuggy, Switch, hot, nanny, shard_config
from tests.page_tools import EVERY_KIND, answered, every_kind
from tests.readers import open_live_shard
from tests.stores import open_disk_store

# --- the expected keys, as documented ---------------------------------------


@dataclass(frozen=True)
class Part:
    """An answer part: the module its type lives in, its type's name, the keys
    it always has, and those it has only when documented so."""

    module: str
    type: str
    required: frozenset[str]
    optional: frozenset[str] = frozenset()


def _part(module: str, name: str, required: str, optional: str = "") -> Part:
    return Part(
        f"gregoreo.{module}", name, frozenset(required.split()), frozenset(optional.split())
    )


FACTS = "query.application.facts"
EVIDENCE = "query.application.evidence"
HEAD = "kind lsn at clock position"
"""Every fact row's head; `role`, on an episode's facts only, is its
conditional key."""
HEAD_OPTIONAL = "role"

ROWS = {
    "transition": _part(
        FACTS, "TransitionRow", f"{HEAD} identity from to cause inputs drop", HEAD_OPTIONAL
    ),
    "check_removed": _part(FACTS, "CheckRemovedRow", f"{HEAD} identity cause", HEAD_OPTIONAL),
    "config_applied": _part(FACTS, "ConfigAppliedRow", f"{HEAD} sha identities", HEAD_OPTIONAL),
    "operator_drop": _part(FACTS, "OperatorDropRow", f"{HEAD} note series", HEAD_OPTIONAL),
    "ttl_drop": _part(FACTS, "TTLDropRow", f"{HEAD} count lowest highest", HEAD_OPTIONAL),
    "retention_forced": _part(
        FACTS, "RetentionForcedRow", f"{HEAD} start end reason", HEAD_OPTIONAL
    ),
    "segment_compacted": _part(
        FACTS, "SegmentCompactedRow", f"{HEAD} start end physical_hash size", HEAD_OPTIONAL
    ),
    "delivered": _part(FACTS, "DeliveredRow", f"{HEAD} deliveries", HEAD_OPTIONAL),
    "scraping_leader_changed": _part(
        FACTS, "ScrapingLeaderChangedRow", f"{HEAD} cluster previous leader sample", HEAD_OPTIONAL
    ),
    "scrapers_config_applied": _part(
        FACTS, "ScrapersConfigAppliedRow", f"{HEAD} config", HEAD_OPTIONAL
    ),
    "check_quarantined": _part(
        FACTS, "CheckQuarantinedRow", f"{HEAD} identity failed_lsn failure error", HEAD_OPTIONAL
    ),
    "delivery_failed": _part(
        FACTS, "DeliveryFailedRow", f"{HEAD} notification error", HEAD_OPTIONAL
    ),
    "delivery_restored": _part(FACTS, "DeliveryRestoredRow", HEAD, HEAD_OPTIONAL),
}
"""One row per fact kind, by its `kind`."""

PARTS = {
    # A config among an episode's facts: with the change it made to the
    # episode (evidence.py, `_change`), always.
    "EpisodeConfigRow": _part(
        EVIDENCE, "EpisodeConfigRow", f"{HEAD} sha identities change", HEAD_OPTIONAL
    ),
    "PositionObject": _part(FACTS, "PositionObject", "offset index"),
    "InputSample": _part(FACTS, "InputSample", "labels value timestamp"),
    "DropObject": _part(FACTS, "DropObject", "reason note series"),
    "FailureObject": _part(FACTS, "FailureObject", "lsn labels timestamp value"),
    "DeliveredReceipt": _part(
        FACTS,
        "DeliveredReceipt",
        "decision_lsn identity group state recipient channel target reference at",
    ),
    "ScrapersConfigObject": _part(
        FACTS, "ScrapersConfigObject", "cluster_label replica_label failover_timeout_ms"
    ),
    "FailedNotification": _part(FACTS, "FailedNotification", "identity group lsn"),
    "ProblemRow": _part(
        "facts.domain.status_json", "ProblemRow", "id kind subject since cause error"
    ),
    "ProblemSince": _part("facts.domain.status_json", "ProblemSince", "lsn at"),
    "ProblemCause": _part("facts.domain.status_json", "ProblemCause", "lsn series timestamp value"),
    "EvidenceAnswer": _part(
        EVIDENCE,
        "EvidenceAnswer",
        "lsn check version identity definitions group group_key opened closed"
        " quarantined_since blocked_by facts deliveries pending",
    ),
    "DefinitionEntry": _part(EVIDENCE, "DefinitionEntry", "definition source note"),
    "Opened": _part(EVIDENCE, "Opened", "lsn at clock cause identity inputs"),
    "Closed": _part(EVIDENCE, "Closed", "lsn at clock cause identity inputs drop"),
    "QuarantinedSince": _part(EVIDENCE, "QuarantinedSince", "derived failed_lsn until fact"),
    "BlockedBy": _part(EVIDENCE, "BlockedBy", "derived fact decisions"),
    "Change": _part(EVIDENCE, "Change", "from to difference note"),
    "Difference": _part(EVIDENCE, "Difference", "key before after absent"),
    "EpisodeDelivery": _part(
        EVIDENCE,
        "EpisodeDelivery",
        "lsn at clock position also_at decision_lsn identity state recipient channel target reference",
    ),
    "EpisodeSummary": _part(EVIDENCE, "EpisodeSummary", "group_key group identity opened closed"),
    "OpenAlert": _part(EVIDENCE, "OpenAlert", "check group_key group identity opened closed"),
    "CheckAnswer": _part(
        EVIDENCE,
        "CheckAnswer",
        "lsn name section identities live_identity periods definitions episodes facts pending",
    ),
    "Period": _part(EVIDENCE, "Period", "from to"),
    "ShardAnswer": _part(EVIDENCE, "ShardAnswer", "lsn checks open_alerts problems pending"),
    "Sections": _part(EVIDENCE, "Sections", "live quarantined dead"),
    "TimelineAnswer": _part(EVIDENCE, "TimelineAnswer", "lsn facts next"),
    "Reader": _part(
        "query.application.live_shard",
        "Reader",
        "caught_up audit_problem series_problem poller_failure audit_doubt series_doubt",
    ),
    "ReadShardAnswer": _part(
        "query.application.live_shard",
        "ReadShardAnswer",
        "lsn checks open_alerts problems pending reader",
    ),
    "ChartAnswer": _part(
        "query.application.chart", "ChartAnswer", "series start end points beyond_retention note"
    ),
    "SeriesAnswer": _part(
        "query.application.chart",
        "SeriesAnswer",
        "lsn series start end points beyond_retention note",
    ),
    "BoardAlert": _part(
        "query.application.board",
        "BoardAlert",
        "check group_key group identity opened closed threshold sent told quarantined",
    ),
    "CheckRow": _part(
        "query.application.board", "CheckRow", "name section answer axis state open sent"
    ),
    "OldestOwed": _part("query.application.board", "OldestOwed", "check group lsn href"),
    "BoardModel": _part(
        "query.application.board",
        "BoardModel",
        "lsn shard alerts problems owed owed_case oldest overdue_since newest checks",
    ),
}

# Where a part holds others: key -> (part, shape). Shape "one" is the part
# or None, "list" a list of them, "values" a dict of them; "row" a fact row
# (or a list of them), dispatched by its kind.
NESTED: dict[str, dict[str, tuple[str, str]]] = {
    "transition": {"inputs": ("InputSample", "list"), "drop": ("DropObject", "one")},
    "EpisodeConfigRow": {
        "change": ("Change", "one"),
        "position": ("PositionObject", "one"),
    },
    "delivered": {"deliveries": ("DeliveredReceipt", "list")},
    "scraping_leader_changed": {"sample": ("InputSample", "one")},
    "scrapers_config_applied": {"config": ("ScrapersConfigObject", "one")},
    "check_quarantined": {"failure": ("FailureObject", "one")},
    "delivery_failed": {"notification": ("FailedNotification", "one")},
    "Change": {"difference": ("Difference", "list")},
    "ProblemRow": {"since": ("ProblemSince", "one"), "cause": ("ProblemCause", "one")},
    "EvidenceAnswer": {
        "definitions": ("DefinitionEntry", "values"),
        "opened": ("Opened", "one"),
        "closed": ("Closed", "one"),
        "quarantined_since": ("QuarantinedSince", "one"),
        "blocked_by": ("BlockedBy", "one"),
        "facts": ("", "row"),
        "deliveries": ("EpisodeDelivery", "list"),
    },
    "Opened": {"inputs": ("InputSample", "list")},
    "Closed": {"inputs": ("InputSample", "list"), "drop": ("DropObject", "one")},
    "EpisodeDelivery": {"position": ("PositionObject", "one")},
    "CheckAnswer": {
        "periods": ("Period", "list"),
        "definitions": ("DefinitionEntry", "values"),
        "episodes": ("EpisodeSummary", "list"),
        "facts": ("", "row"),
    },
    "ShardAnswer": {
        "checks": ("Sections", "one"),
        "open_alerts": ("OpenAlert", "list"),
        "problems": ("ProblemRow", "list"),
    },
    "ReadShardAnswer": {
        "checks": ("Sections", "one"),
        "open_alerts": ("OpenAlert", "list"),
        "problems": ("ProblemRow", "list"),
        "reader": ("Reader", "one"),
    },
    "TimelineAnswer": {"facts": ("", "row")},
    "BoardModel": {
        "shard": ("ShardAnswer", "one"),
        "alerts": ("BoardAlert", "list"),
        "checks": ("CheckRow", "list"),
        "oldest": ("OldestOwed", "one"),
    },
    "CheckRow": {"answer": ("CheckAnswer", "one")},
}
# A fact row's position, wherever the row is.
for _kind in ROWS:
    NESTED.setdefault(_kind, {})["position"] = ("PositionObject", "one")


# --- walking real answers ---------------------------------------------------


@dataclass
class Seen:
    """What the walk met: each part's key sets, and the conditional keys
    found where their condition did not hold (or missing where it did)."""

    keys: dict[str, list[frozenset[str]]]
    wrong: list[str]


def walk(seen: Seen, name: str, value: Mapping[str, Any], *, episode: bool) -> None:
    """Record `value` as part `name`, then each part it holds.

    `episode`: a row among an episode's facts (an evidence answer's), where
    `role` is; a config there is an EpisodeConfigRow."""
    if episode and name == "config_applied":
        name = "EpisodeConfigRow"
    keys = frozenset(value)
    seen.keys.setdefault(name, []).append(keys)
    if (name in ROWS or name == "EpisodeConfigRow") and ("role" in keys) != episode:
        seen.wrong.append(f"{name}.role {'missing' if episode else 'present'}: {value}")
    for key, (part, shape) in NESTED.get(name, {}).items():
        held = value.get(key)
        if held is None:
            continue
        items = [held] if shape == "one" else list(held.values()) if shape == "values" else held
        for item in items:
            if shape == "row":
                walk(
                    seen,
                    item["kind"],
                    item,
                    episode=name == "EvidenceAnswer",
                )
            else:
                walk(seen, part, item, episode=False)


def _get(live: LiveShard, path: str) -> dict[str, Any]:
    reply = answered(live, "GET", path)
    assert reply.status == 200, (path, reply.status)
    answer: dict[str, Any] = json.loads(reply.body)
    return answer


C = {"__name__": "temp", "host": "c"}
D = {"__name__": "temp", "host": "d"}
A_EU = {"__name__": "temp", "host": "a", "gregoreo_cluster": "eu"}
B = {"__name__": "temp", "host": "b"}


def _story(data: Path) -> None:
    """A real store's audit with every fact kind a short run makes: a
    scraping leader change, deliveries, a delivery that fails and is restored,
    an operator drop closing an episode, a config change closing another
    (with its difference), a quarantine with its alert open, and a delivery
    failing at the end, an open problem that blocks an open alert."""
    receiver = Switch(up=True)
    with open_disk_store(
        data, [hot(0.5)], receiver, lambda: WALL, scrapers=ScrapersConfig()
    ) as store:
        store.append({**A_EU, "__replica__": "x"}, 1_000, 0.6)
        store.append({**A_EU, "__replica__": "y"}, 40_000, math.nan)
        receiver.up = False
        store.append(B, 1_000, 0.6)
        receiver.up = True
        store.append(B, 2_000, 0.6)
        store.drop_series({"host": "b"}, "gone")
    with open_disk_store(
        data, [hot(0.9), NanBuggy()], receiver, lambda: WALL, scrapers=ScrapersConfig()
    ) as store:
        store.append(C, 1_000, 0.95)
        store.append(C, 2_000, math.nan)
        receiver.up = False
        store.append(D, 1_000, 0.95)


def _answers(seen: Seen, live: LiveShard, evidences: list[EvidenceAnswer]) -> None:
    """Every route's answer for the shard `live` follows, walked; each
    episode's evidence kept in `evidences` for its chart."""
    for _ in range(10_000):
        live.tick()
        if live.shard()["reader"]["caught_up"]:
            break
    answer = _get(live, "/api/shard")
    walk(seen, "ReadShardAnswer", answer, episode=False)
    for name in [n for names in answer["checks"].values() for n in names]:
        found = _get(live, f"/api/checks/{quote(name, safe='')}")
        walk(seen, "CheckAnswer", found, episode=False)
        for episode in found["episodes"]:
            key, lsn = episode["group_key"], episode["opened"]["lsn"]
            alert = f"/api/alerts/{quote(name, safe='')}/{quote(key, safe='')}/{lsn}"
            walk(seen, "EvidenceAnswer", _get(live, alert), episode=False)
            query = urlencode({"check": name, "group_key": key, "opening_lsn": lsn})
            walk(
                seen,
                "SeriesAnswer",
                _get(live, f"/api/series?{query}"),
                episode=False,
            )
            # The same answer again (its status checked above), as the type
            # episode_chart takes: JSON decodes to no declared shape.
            kept: EvidenceAnswer = json.loads(answered(live, "GET", alert).body)
            evidences.append(kept)
    before: int | None = None
    while True:
        page = _get(live, "/api/timeline" + ("" if before is None else f"?before={before}"))
        walk(seen, "TimelineAnswer", page, episode=False)
        if (before := page["next"]) is None:
            break
    model, _, _ = live.snapshot(board_model)
    walk(seen, "BoardModel", model, episode=False)


# cpu's definitions before and after its config change (EVERY_KIND's LSN 16),
# both known: the change's difference is listed.
_DEFINITIONS = {
    "cpu@v1": Check("cpu", {"__name__": "cpu"}, 0.5).definition(),
    "cpu@v2": Check("cpu", {"__name__": "cpu"}, 0.9, max_gap=60).definition(),
}


def _every_kind(seen: Seen) -> None:
    """The answers over a fold of an entry of every kind, and the live
    stream's delta of them (where a `delivered` row lists its receipts)."""
    view = every_kind()
    for line in delta_text(view, [((i, 0), e) for i, e in enumerate(EVERY_KIND)]).split("\n"):
        row = json.loads(line)
        walk(seen, row["kind"], row, episode=False)
    walk(seen, "ShardAnswer", shard(view), episode=False)
    walk(seen, "TimelineAnswer", timeline(view, None, 1_000), episode=False)
    for name in ("cpu", "mem"):
        found = check(view, name, _DEFINITIONS.get)
        assert found is not None
        walk(seen, "CheckAnswer", found, episode=False)
        for e in view.episodes(name):
            answer = evidence(view, name, e.group_key, e.opening_lsn, _DEFINITIONS.get)
            assert answer is not None
            walk(seen, "EvidenceAnswer", answer, episode=False)


@pytest.fixture(scope="module")
def seen(tmp_path_factory: pytest.TempPathFactory) -> Seen:
    data = tmp_path_factory.mktemp("answers") / "data"
    _story(data)
    found = Seen({}, [])
    evidences: list[EvidenceAnswer] = []
    with open_live_shard(data, shard_config(hot(0.9), nanny())) as live:
        _answers(found, live, evidences)
    with open_series_log(data) as log:
        for answer in evidences:
            walk(found, "ChartAnswer", episode_chart(log, answer, None), episode=False)
    _every_kind(found)
    return found


def expected(name: str) -> Part:
    return ROWS[name] if name in ROWS else PARTS[name]


def test_every_part_and_every_fact_kind_is_reached(seen: Seen) -> None:
    assert set(seen.keys) == set(ROWS) | set(PARTS), (set(ROWS) | set(PARTS)) ^ set(seen.keys)


def test_each_part_holds_its_required_keys_and_no_other(seen: Seen) -> None:
    wrong = [
        f"{name}: missing {sorted(part.required - keys)}, extra {sorted(keys - part.required - part.optional)}"
        for name, found in seen.keys.items()
        for part in [expected(name)]
        for keys in set(found)
        if not part.required <= keys <= part.required | part.optional
    ]
    assert wrong == []


def test_a_conditional_key_is_there_exactly_when_documented(seen: Seen) -> None:
    assert seen.wrong == []


def test_every_condition_is_met_and_unmet_somewhere(seen: Seen) -> None:
    """A rule never exercised both ways would pass whatever the answers did."""
    assert {"role" in keys for keys in seen.keys["transition"]} == {True, False}


# --- the types --------------------------------------------------------------


@pytest.mark.parametrize("part", [*ROWS.values(), *PARTS.values()], ids=lambda part: part.type)
def test_each_answer_type_has_the_documented_keys(part: Part) -> None:
    """RED until the answer TypedDicts exist: AttributeError names the type."""
    typed: Any = getattr(importlib.import_module(part.module), part.type)
    required, optional = frozenset(typed.__required_keys__), frozenset(typed.__optional_keys__)
    assert (required, optional) == (part.required, part.optional)
