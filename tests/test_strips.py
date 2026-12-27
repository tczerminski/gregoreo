"""The time strips: an episode's lanes under its chart, a check's history by LSN
(strips.py). From real stores' evidence, and from fixture evidence for what no
store writes yet (PENDING, RESOLVING)."""

import html
import math
import re
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.status_json import iso_time
from gregoreo.ingest.application.config import Config
from gregoreo.query.application.evidence import (
    CheckAnswer,
    Closed,
    EpisodeSummary,
    EvidenceAnswer,
    Opened,
    Period,
    check,
    evidence,
)
from gregoreo.query.application.facts import (
    CheckQuarantinedRow,
    FactRow,
    ScrapingLeaderChangedRow,
    TransitionRow,
)
from gregoreo.query.application.placing import sample_places
from gregoreo.query.application.row_strips import COLUMNS, row_strip
from gregoreo.query.application.strips import (
    episode_strip,
    history_spans,
    placed,
    state_spans,
    version_spans,
    when,
)
from gregoreo.query.application.svg import GLYPH_WIDTH
from tests.announcing import open_announcing_store
from tests.board_tools import tree
from tests.check_lives import Shard
from tests.explain_store import (
    TEMP,
    WALL,
    A,
    B,
    NanBuggy,
    Receipts,
    Switch,
    hot,
    nanny,
    shard_config,
)
from tests.page_tools import segments
from tests.readers import caught_up, query_of
from tests.stores import open_disk_store
from tests.test_evidence import explored, only_episode


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


def explained(data: Path, name: str = "hot", config: Config | None = None) -> EvidenceAnswer:
    with explored(data, config) as explorer:
        episode = only_episode(explorer, name)
        found = evidence(
            explorer.view, name, episode.group_key, episode.opening_lsn, explorer.definition
        )
    assert found is not None
    return found


def assert_every_state_segment_has_text(svg: str) -> list[dict[str, Any]]:
    """Colour is never the only carrier: each state segment wide enough for one
    (GLYPH_WIDTH and its margins) has a word or a glyph, and every one a
    title with an LSN. A narrower one carries none: glyphs in slivers pile on
    each other (tests/test_board_geometry.py)."""
    found = segments(svg)
    assert found, "no segments"
    for seg in found:
        if float(seg["width"]) >= GLYPH_WIDTH + 4:
            assert seg["text"].strip(), seg
        assert seg["title"].strip(), seg
    return found


def test_a_version_change_is_two_bands_with_a_marker_old_to_new(data: Path) -> None:
    """hot fired under 0.9 (not recorded), was defined again with 0.8 (recorded), then 0.5 resolved it."""
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_announcing_store(data, [hot(0.8)], Receipts(), lambda: WALL) as store:
        store.append(A, 2_000, 0.85)
        store.append(A, 3_000, 0.5)
    found = explained(data, config=shard_config(hot(0.8)))
    old, new = f"hot@{hot().version}", f"hot@{hot(0.8).version}"
    drawn = episode_strip(found, 0, 10_000, 800, places={})
    shown = re.findall(
        r'<g class="band"><title>([^<]*)</title><rect x="([^"]*)"[^>]*width="([^"]*)"'
        r'[^>]*fill="([^"]*)"',
        drawn,
    )

    def at(value: str) -> float:
        # A hatched band is drawn apart from the plot, at a share of the
        # strip's width (its hatch keeps its angle); a plain one in px.
        return float(value[:-1]) * 8 if value.endswith("%") else float(value)

    # Along the axis, by where each band starts and then where it ends. The
    # old band fired and was replaced at the same data time, so it is 1 px
    # wide and starts where the new one does: ordered by start alone, the tie
    # fell to the title, so to the versions' hashes, which any change of a
    # definition's bytes reorders.
    bands = [
        (title, fill)
        for _, _, title, fill in sorted(
            (at(x), at(x) + at(width), title, fill) for title, x, width, fill in shown
        )
    ]
    assert [title.split(" · LSN")[0] for title, _ in bands] == [
        f"{old} · definition not recorded",
        new,
    ]
    assert bands[0][1] == "url(#hatch-unknown)"  # not recorded: hatched
    assert bands[1][1].startswith("#")  # a neutral hue
    # One arrow on every page, the readout's: `→`, never `->`.
    assert f"▲ @{hot().version[:8]}→@{hot(0.8).version[:8]}" in drawn
    assert "definition not recorded" in drawn
    states = assert_every_state_segment_has_text(drawn)
    assert [s["class"] for s in states] == ["seg s-ok", "seg s-firing", "seg s-ok"]
    assert all("LSN" in s["title"] for s in states)


def test_the_version_bands_lie_in_the_version_lane(data: Path) -> None:
    """The version lane is the strip's top lane: every band, plain or hatched,
    lies there (y 4, 18 high), its word centred on it; the state lane comes
    below, after the change markers' line."""
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_announcing_store(data, [hot(0.8)], Receipts(), lambda: WALL) as store:
        store.append(A, 2_000, 0.85)
        store.append(A, 3_000, 0.5)
    drawn = episode_strip(explained(data, config=shard_config(hot(0.8))), 0, 10_000, 800, places={})
    bands = re.findall(
        r'<g class="band"><title>[^<]*</title><rect x="[^"]*" y="([^"]*)"[^>]*height="([^"]*)"',
        drawn,
    )
    assert len(bands) == 2
    assert all((float(y), float(h)) == (4, 18) for y, h in bands), bands
    # Each band's word, centred on the lane (a known version's on the plot, an
    # unrecorded one's beside its chip).
    # An unrecorded version's word too narrow to fit is "?".
    words = re.findall(r'<text x="[^"]*" y="([^"]*)" fill="[^"]*">(@[^<]*|\?)</text>', drawn)
    assert len(words) == 2, words
    assert all(float(y) == 4 + 18 / 2 + 4 for y, _ in words), words


TITLED = re.compile(r'<g class="([^"]*)"[^>]*><title>([^<]*)</title>')


def assert_every_titled_element_has_an_lsn_and_a_clock(svg: str) -> list[tuple[str, str]]:
    """Every titled `<g>` of a strip (bands, segments, the opening segment,
    change marks, event marks) says its LSN and its clock."""
    found = TITLED.findall(svg)
    assert found
    for kind, text in found:
        assert re.search(r"LSN \d+", text), (kind, text)
        assert "clock" in text, (kind, text)
    return found


def test_every_mark_has_a_title_with_an_lsn_and_its_clock(data: Path) -> None:
    receiver = Switch(up=True)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        receiver.up = False
        store.append(A, 2_000, 0.5)
        receiver.up = True
        store.append(A, 3_000, 0.95)
    with open_disk_store(data, [hot(0.8)], receiver, lambda: WALL) as store:
        store.append(A, 4_000, 0.95)  # a version change of the open alert, then its removal
    with open_disk_store(data, [], receiver, lambda: WALL):
        pass
    with explored(data, shard_config(hot(0.8))) as explorer:
        view = explorer.view
        drawn = [
            # The removal closed the alert at the group's last sample before it.
            episode_strip(found, 0, 10_000, 800, places=sample_places(found, lambda *_: 4_000))
            for e in view.episodes("hot")
            if (found := evidence(view, "hot", e.group_key, e.opening_lsn, explorer.definition))
            is not None
        ]
    titled = [
        pair for svg in drawn for pair in assert_every_titled_element_has_an_lsn_and_a_clock(svg)
    ]
    kinds = {kind for kind, _ in titled}
    # The version change is the episode strip's own marker (`mark change wall`).
    assert {"band", "seg s-ok", "seg s-firing", "mark", "mark wall", "mark change wall"} <= kinds
    marks = [text for kind, text in titled if kind.startswith("mark")]
    assert any(m.startswith("delivered") for m in marks)
    assert any(m.startswith("delivery failed") for m in marks)
    assert any(m.startswith("delivery restored") for m in marks)


def test_a_wall_clock_fact_is_drawn_as_placed_and_says_where(data: Path) -> None:
    """A definition, a delivery, a failing delivery: no data time of their own. Each
    is drawn apart (class `wall`, a dashed tick) and its title says it was
    placed in audit order; a decision is timed, not placed."""
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [hot(0.8)], receiver, lambda: WALL) as store:
        receiver.up = True
        store.append(A, 2_000, 0.5)
    found = explained(data, config=shard_config(hot(0.8)))
    drawn = episode_strip(found, 0, 10_000, 800, places={})
    walls = re.findall(r'<g class="mark[^"]*wall"[^>]*><title>([^<]*)</title>', drawn)
    assert walls
    assert all("placed" in title for title in walls)
    assert all("wall clock" in title or "(no clock)" in title for title in walls)
    assert any("check defined" in title for title in walls)
    # The tick under the icon, in the mark or in the SVG that places it.
    assert re.search(
        r'<g class="mark wall"[^>]*><title>[^<]*</title>(?:<svg [^>]*>)?<line [^>]*stroke-dasharray',
        drawn,
    )
    timed = re.findall(r'<g class="mark"[^>]*><title>([^<]*)</title>', drawn)
    assert timed
    assert not any("placed" in title for title in timed)
    assert all("data clock" in title for title in timed)


def test_a_quarantine_lays_frozen_over_the_firing_alert(data: Path) -> None:
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)
    found = explained(data, "nanny", shard_config(nanny()))
    states = assert_every_state_segment_has_text(episode_strip(found, 0, 10_000, 800, places={}))
    assert [s["class"] for s in states] == ["seg s-ok", "seg s-firing", "seg s-quarantined"]
    assert "quarantined" in states[-1]["title"]
    assert "(derived)" in states[-1]["title"]


def test_a_frozen_alert_closed_by_its_removal_ends_with_no_state(data: Path) -> None:
    """Nothing evaluates the check from there on, so no state follows, and no word of one."""
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    found = explained(data, "nanny")
    spans = state_spans(found, placed(found, places={}), 0, 10_000, places={})
    assert [s.kind for s in spans] == ["ok", "firing", "quarantined"]
    # Quarantined until the removal, which has the place of the data time before it.
    assert spans[2].end == 2_000


def test_a_version_change_keeps_the_alert_firing_in_the_state_lane(data: Path) -> None:
    """A definition that leaves the alert on ends no state."""
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_announcing_store(data, [hot(0.8)], Receipts(), lambda: WALL):
        pass
    found = explained(data, config=shard_config(hot(0.8)))
    spans = state_spans(found, placed(found, places={}), 0, 10_000, places={})
    assert [s.kind for s in spans] == ["ok", "firing"]  # one segment: it never stopped
    bands = version_spans(found, placed(found, places={}), 10_000, places={})
    assert [b.kind for b in bands] == [f"hot@{hot().version}", f"hot@{hot(0.8).version}"]


def test_a_removed_check_ends_its_last_band_at_the_closing(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    found = explained(data)
    [band] = version_spans(found, placed(found, places={}), 10_000, places={})
    assert band.end == 1_000  # placed at the last data time before the removal


def fixture_evidence(*transitions: tuple[str, str, int]) -> EvidenceAnswer:
    """Evidence of fixture transitions (from, to, at): what a later branch's
    PENDING and RESOLVING facts are expected to read as (a transition row
    whose state is "pending" or "resolving")."""
    rows: list[TransitionRow] = [
        {
            "kind": "transition",
            "lsn": lsn,
            "at": at,
            "clock": "data",
            "role": "cause",
            "position": {"offset": lsn, "index": 0},
            "identity": "cpu@v1",
            "from": src,
            "to": dst,
            "cause": "sample",
            "inputs": [{"labels": {"__name__": "cpu"}, "value": 0.9, "timestamp": at}],
            "drop": None,
        }
        for lsn, (src, dst, at) in enumerate(transitions, start=1)
    ]
    opening = next(row for row in rows if row["to"] == "firing")
    assert opening["at"] is not None
    opened: Opened = {
        "lsn": opening["lsn"],
        "at": opening["at"],
        "clock": "data",
        "cause": opening["cause"],
        "identity": opening["identity"],
        "inputs": opening["inputs"],
    }
    return {
        "lsn": len(rows),
        "check": "cpu",
        "version": "v1",
        "identity": "cpu@v1",
        "definitions": {"cpu@v1": {"definition": None, "source": None, "note": "not recorded"}},
        "group": {},
        "group_key": "0" * 16,
        "opened": opened,
        "closed": None,
        "quarantined_since": None,
        "blocked_by": None,
        "facts": [*rows],
        "deliveries": [],
        "pending": "recorded from the next release",
    }


def test_pending_and_resolving_draw_hatched_in_their_destinations_colour() -> None:
    found = fixture_evidence(
        ("ok", "pending", 100),
        ("pending", "firing", 200),
        ("firing", "resolving", 300),
        ("resolving", "firing", 400),
    )
    drawn = episode_strip(found, 0, 500, 800, places={})
    states = assert_every_state_segment_has_text(drawn)
    assert [s["class"] for s in states] == [
        "seg s-ok",
        "seg s-pending",
        "seg s-firing",
        "seg s-resolving",
        "seg s-firing",
    ]
    assert states[1]["fill"] == "url(#hatch-pending)"
    assert states[3]["fill"] == "url(#hatch-resolving)"
    assert states[1]["text"] == "pending"
    assert states[3]["text"] == "resolving"


def test_the_same_state_again_extends_its_segment_titled_by_its_first_decision() -> None:
    """FIRING announced again at 200 decides no new state: one segment from 100
    to the resolve, and its title is the decision that began it."""
    found = fixture_evidence(
        ("ok", "firing", 100), ("firing", "firing", 200), ("firing", "ok", 300)
    )
    spans = state_spans(found, placed(found, places={}), 0, 500, places={})
    assert [(s.kind, s.start, s.end) for s in spans] == [
        ("ok", 0, 100),
        ("firing", 100, 300),
        ("ok", 300, 500),
    ]
    assert spans[1].title.startswith("ok → firing (sample) · LSN 1 · "), spans[1].title


def test_without_pending_facts_no_pending_segment_is_drawn(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    drawn = episode_strip(explained(data), 0, 10_000, 800, places={})
    assert "s-pending" not in drawn
    assert "s-resolving" not in drawn


def test_when_says_the_clock_or_that_there_is_none() -> None:
    assert when(None, None) == "no time of its own (no clock)"
    # The moment and its clock, never the epoch's milliseconds.
    said = when(1_765_000_000_000, "wall")
    assert said.startswith("2025-12-06T05:46:40Z"), said
    assert "wall clock" in said, said
    assert "1765000000000" not in said, said


# A check's history, by LSN.


def _history(
    lsn: int,
    section: Check.State,
    periods: list[Period],
    episodes: list[EpisodeSummary],
    facts: list[FactRow],
) -> CheckAnswer:
    """A check's answer of the parts history_spans reads; the rest as for a
    check of one identity with no definition recorded."""
    return {
        "lsn": lsn,
        "name": "cpu",
        "section": section,
        "identities": ["cpu@v1"],
        "live_identity": None,
        "periods": periods,
        "definitions": {},
        "episodes": episodes,
        "facts": facts,
        "pending": "",
    }


def _episode(
    group: dict[str, str], opened: int, closed: int | None, key: str = "0" * 16
) -> EpisodeSummary:
    """An episode of `group` opened and closed at those LSNs (None: open);
    its decisions' other parts are not what history_spans reads."""
    closing: Closed | None = None
    if closed is not None:
        closing = {
            "lsn": closed,
            "at": closed,
            "clock": "data",
            "cause": "sample",
            "identity": "cpu@v1",
            "inputs": [],
            "drop": None,
        }
    return {
        "group_key": key,
        "group": group,
        "identity": "cpu@v1",
        "opened": {
            "lsn": opened,
            "at": opened,
            "clock": "data",
            "cause": "sample",
            "identity": "cpu@v1",
            "inputs": [],
        },
        "closed": closing,
    }


def answer_of(data: Path, name: str, config: Config | None = None) -> CheckAnswer:
    with explored(data, config) as explorer:
        found = check(explorer.view, name, explorer.definition)
    assert found is not None
    return found


def test_a_checks_history_is_ok_firing_ok_by_lsn(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        closed = store.append(A, 2_000, 0.5)
    found = answer_of(data, "hot")
    spans, lo, hi = history_spans(found)
    assert [s.kind for s in spans] == ["ok", "firing", "ok"]
    assert (spans[1].start, spans[1].end) == (opened, closed)
    assert (lo, hi) == (found["periods"][0]["from"], found["lsn"] + 1)


def test_a_quarantined_check_is_frozen_to_now_and_a_removed_one_removed(data: Path) -> None:
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)
    spans, _, _ = history_spans(answer_of(data, "nanny"))
    assert [s.kind for s in spans] == ["ok", "firing", "quarantined"]
    assert "quarantined" in spans[-1].title
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    found = answer_of(data, "nanny")
    spans, _, _ = history_spans(found)
    assert [s.kind for s in spans] == ["ok", "firing", "quarantined", "removed"]


def test_a_quarantine_whose_end_no_fact_of_the_check_tells_is_an_instant() -> None:
    """A subscribed identity's: no definition and no removal of the check follows it, so it
    ends where its fact is, and no end is invented."""
    found = _history(
        20,
        "removed",
        [],
        [],
        [
            {
                "kind": "check_quarantined",
                "lsn": 10,
                "at": 1,
                "clock": "wall",
                "position": {"offset": 10, "index": 0},
                "identity": "cpu@v9",
                "failed_lsn": 9,
                "failure": None,
                "error": "E: x",
            }
        ],
    )
    spans, _, _ = history_spans(found)
    assert [(s.kind, s.start, s.end) for s in spans] == [
        ("quarantined", 10, 11),
        ("removed", 11, 21),
    ]


def _of_hot(data: Path) -> CheckAnswer:
    """The answer of `hot` with every definition that the log has of it."""
    with query_of(data) as live:
        found = caught_up(live).check("hot")
    assert found is not None
    return found


def test_a_removal_of_an_older_version_ends_no_quarantine(data: Path) -> None:
    """The version that raised still runs and still decides nothing."""
    shard = Shard(data, "by hand")
    shard.define("hot", 0.9)
    shard.define("hot", 0.8)
    shard.samples(0.1)
    shard.quarantine("hot")
    shard.remove_old("hot", 0.9)
    shard.samples(0.2)
    found = _of_hot(data)
    [fact, removal] = found["facts"][-2:]
    assert (fact["kind"], removal["kind"]) == ("check_quarantined", "check_removed")
    spans, _, hi = history_spans(found)
    assert [(s.kind, s.start) for s in spans] == [
        ("ok", found["facts"][0]["lsn"]),
        ("quarantined", fact["lsn"]),
    ]
    assert spans[-1].end == hi


@pytest.mark.parametrize("wide", [1, 40], ids=["an LSN a column", "forty"])
def test_a_column_that_ends_where_the_check_began_says_that_no_version_ran(
    data: Path, wide: int
) -> None:
    """The columns are cut by the axis, and an edge may fall on the first definition itself:
    the column before it holds no LSN of any version."""
    shard = Shard(data, "by hand")
    shard.define("first", 0.9)
    shard.samples(*[0.1] * 9)
    shard.define("hot", 0.9)
    shard.samples(*[0.1] * 60)
    found = _of_hot(data)
    began = found["periods"][0]["from"]
    axis = (began - 5 * wide, began + (COLUMNS - 5) * wide)
    assert axis[0] > 0
    titles = re.findall(
        r'<g class="seg s-(\w+)"><title>([^<]*) · LSN (\d+)', row_strip(found, 300, axis)
    )
    assert titles[:2] == [
        ("removed", "no version runs", str(axis[0])),
        ("ok", "ok", str(began)),
    ]


def test_a_version_change_is_one_live_period_and_a_marker(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL):
        pass
    moved = Check("hot", TEMP, 0.8, independent_by=["host"])
    with open_disk_store(data, [moved], Receipts(), lambda: WALL):
        pass
    found = answer_of(data, "hot")
    spans, _, _ = history_spans(found)
    assert [s.kind for s in spans] == ["ok"]


def test_a_frozen_span_inside_a_longer_state_cuts_it_in_two() -> None:
    """FROZEN from 200 to 300 laid over FIRING from 100 to 500: FIRING, FROZEN,
    FIRING again, as a quarantine closed by a later definition would read."""
    found = fixture_evidence(("ok", "firing", 100), ("firing", "ok", 500))
    quarantine: CheckQuarantinedRow = {
        "kind": "check_quarantined",
        "lsn": 2,
        "at": 7,
        "clock": "wall",
        "role": "cause",
        "position": {"offset": 2, "index": 0},
        "identity": "cpu@v1",
        "failed_lsn": 2,
        "failure": {"lsn": 2, "labels": {}, "timestamp": 200, "value": 1.0},
        "error": "E: x",
    }
    leader: ScrapingLeaderChangedRow = {
        "kind": "scraping_leader_changed",
        "lsn": 3,
        "at": 300,
        "clock": "data",
        "role": "context",
        "position": {"offset": 3, "index": 0},
        "cluster": "eu",
        "previous": "a",
        "leader": "b",
        "sample": {"labels": {"__name__": "up"}, "value": 1.0, "timestamp": 300},
    }
    closing = found["facts"][1].copy()
    closing["lsn"] = 4
    found["facts"] = [found["facts"][0], quarantine, leader, closing]
    found["quarantined_since"] = {"derived": True, "failed_lsn": 2, "until": 3, "fact": 2}
    spans = state_spans(found, placed(found, places={}), 0, 1_000, places={})
    assert [(s.kind, s.start, s.end) for s in spans] == [
        ("ok", 0, 100),
        ("firing", 100, 200),
        ("quarantined", 200, 300),
        ("firing", 300, 500),
        ("ok", 500, 1_000),
    ]
    drawn = episode_strip(found, 0, 1_000, 800, places={})
    assert "scraping leader a → b (context)" in drawn
    [mark] = [
        g
        for g in tree(drawn).tagged("g")
        if "mark" in g.classes()
        and any("scraping leader a → b" in "".join(map(str, t.children)) for t in g.tagged("title"))
    ]
    [use] = mark.tagged("use")
    assert use.attrs["href"].endswith("#server"), use.attrs
    assert_every_state_segment_has_text(drawn)


def test_a_check_firing_in_two_overlapping_groups_is_one_firing_span() -> None:
    found = _history(
        30,
        "live",
        [{"from": 1, "to": None}],
        [_episode({"host": "a"}, 5, 20), _episode({"host": "a"}, 20, None)],
        [],
    )
    spans, _, _ = history_spans(found)
    # Closed and reopened at one LSN by the same group: one segment, not two.
    assert [(s.kind, s.start, s.end) for s in spans] == [("ok", 1, 5), ("firing", 5, 31)]


def test_a_history_span_says_its_whole_range_and_the_groups_it_is_of() -> None:
    """One definition after another keeps the check live: one span, titled from the
    first LSN to the last. Group b firing beside a is another span: its title
    names both."""
    found = _history(
        30,
        "live",
        [{"from": 1, "to": 5}, {"from": 5, "to": None}],
        [_episode({"host": "a"}, 10, None), _episode({"host": "b"}, 20, None, "1" * 16)],
        [],
    )
    spans, _, _ = history_spans(found)
    assert [(s.kind, s.start, s.end) for s in spans] == [
        ("ok", 1, 10),
        ("firing", 10, 20),
        ("firing", 20, 31),
    ]
    assert [s.title.split(" · ")[:2] for s in spans] == [
        ["ok: live, nothing firing", "LSN 1 to 9"],
        ["firing: host=a", "LSN 10 to 19"],
        ["firing: host=a, host=b", "LSN 20 to 30"],
    ]


def test_a_span_that_starts_under_the_frozen_one_keeps_only_its_tail() -> None:
    """FROZEN from 200 to 300 laid over FIRING from 100 to 250 and the OK after
    it: FIRING cut at 200, OK kept from 300 on."""
    found = fixture_evidence(("ok", "firing", 100), ("firing", "ok", 250))
    quarantine: CheckQuarantinedRow = {
        "kind": "check_quarantined",
        "lsn": 2,
        "at": 7,
        "clock": "wall",
        "role": "cause",
        "position": {"offset": 2, "index": 0},
        "identity": "cpu@v1",
        "failed_lsn": 2,
        "failure": {"lsn": 2, "labels": {}, "timestamp": 200, "value": 1.0},
        "error": "E: x",
    }
    leader: ScrapingLeaderChangedRow = {
        "kind": "scraping_leader_changed",
        "lsn": 3,
        "at": 300,
        "clock": "data",
        "role": "context",
        "position": {"offset": 3, "index": 0},
        "cluster": "eu",
        "previous": "a",
        "leader": "b",
        "sample": {"labels": {"__name__": "up"}, "value": 1.0, "timestamp": 300},
    }
    closing = found["facts"][1].copy()
    closing["lsn"] = 4
    found["facts"] = [found["facts"][0], quarantine, leader, closing]
    found["quarantined_since"] = {"derived": True, "failed_lsn": 2, "until": 3, "fact": 2}
    spans = state_spans(found, placed(found, places={}), 0, 1_000, places={})
    assert [(s.kind, s.start, s.end) for s in spans] == [
        ("ok", 0, 100),
        ("firing", 100, 200),
        ("quarantined", 200, 300),
        ("ok", 300, 1_000),
    ]


def _check_with(groups: int) -> CheckAnswer:
    """A live check whose `groups` hosts each fired once, in turn."""
    return _history(
        10 * groups + 10,
        "live",
        [{"from": 1, "to": None}],
        [_episode({"host": f"h{i}"}, 10 * i + 2, 10 * i + 8, f"{i:016x}") for i in range(groups)],
        [],
    )


def test_two_groups_taking_turns_are_a_lane_each_not_one_series_flapping() -> None:
    found = _check_with(2)
    # The whole check fires twice; each group only for its own.
    whole = history_spans(found)[0]
    assert [s.kind for s in whole] == ["ok", "firing", "ok", "firing", "ok"]
    h0 = history_spans(found, found["episodes"][:1])[0]
    assert [(s.kind, s.start, s.end) for s in h0] == [("ok", 1, 2), ("firing", 2, 8), ("ok", 8, 31)]
    assert "firing: host=h0" in h0[1].title


def test_the_dead_whole_history_strip_is_gone() -> None:
    """The check page draws its history as row strips (row_strips.py); the
    old one-figure strip of a lane per group had no caller left."""
    from gregoreo.query.application import strips

    assert not hasattr(strips, "history_strip")
    assert not hasattr(strips, "GROUP_LANES")


DAY = 86_400_000


def test_a_quarantine_by_a_lagging_group_never_moves_frozen_back_along_the_axis(data: Path) -> None:
    """Group b's producer is a day behind: its NaN fails nanny while a's alert
    fires. On a's strip FROZEN starts at or after a's last data-time fact,
    never a day back at b's sample time (where a was not even firing yet);
    every place in audit order is at or after the one before it. The
    quarantine's mark names the failing sample and its own time.

    The quarantine's fact row, in a's episode:

        {
          "kind": "check_quarantined",
          "clock": "wall",
          "failure": {
            "labels": {
              "__name__": "temp",
              "host": "b"
            },
            "timestamp": 1000,
            "value": "NaN"
          }
        }
    """
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, DAY + 1_000, 0.95)
        store.append(B, 1_000, math.nan)
    found = explained(data, "nanny", shard_config(nanny()))
    facts = placed(found, places={})
    [quarantine] = [row for _, row in facts if row["kind"] == "check_quarantined"]
    assert quarantine["failure"] is not None
    assert quarantine["failure"]["timestamp"] == 1_000  # the setting: b lags a day
    last_data = max(
        at for _, row in facts if row["clock"] == "data" and (at := row["at"]) is not None
    )
    assert last_data == DAY + 1_000
    places = [t for t, _ in facts]
    assert places == sorted(places), places
    assert all(t >= last_data for t, row in facts if row["kind"] == "check_quarantined")

    spans = state_spans(found, facts, 0, 2 * DAY, places={})
    # OK until a opened (not cut a day early at b's sample), then FROZEN from
    # a's last data-time fact on: a's FIRING is covered, never pushed back.
    assert spans[0].kind == "ok"
    assert spans[0].end == DAY + 1_000
    frozen = spans[-1]
    assert frozen.kind == "quarantined"
    assert frozen.start >= last_data
    assert all(s.start >= last_data for s in spans[1:]), spans

    drawn = episode_strip(found, 0, 2 * DAY, 800, places={})
    states = assert_every_state_segment_has_text(drawn)
    assert states[0]["class"] == "seg s-ok"
    assert states[-1]["class"] == "seg s-quarantined"
    marks = re.findall(r'<g class="mark wall"[^>]*><title>([^<]*)</title>', drawn)
    [title] = [html.unescape(m) for m in marks if m.startswith("quarantined")]
    # Its failing sample, by its labels, and that sample's own (data) time.
    assert 'host="b"' in title, title
    # Its time: ISO, or in ms as a decision's inputs say theirs ("at 1000").
    assert iso_time(1_000) in title or "at 1000 " in f"{title} ", title
    assert "wall clock" in title  # the quarantine's own clock, as before
