"""Where a fact lands on an axis of data time, and what its mark says of its place: the
rule that an alert's strip (strips.py) and its chart (alert_page.py) share.

A transition carries data time; a definition, a removal, a quarantine or a
delivery carries wall time, and data time can lie far from wall time (a backfill, a skewed producer:
chart.py, `chart_window`). So a fact without data time is placed at the
data time of the last data-clocked fact before it in audit order, which
is the truth about its order; its own time and clock are in its title.
A definition that left the alert on, or opened it, has a transition of its
own, in data time: the definition is placed there, where its version took
over. At the fact before it, the version's band and threshold would start a
decision too early, over samples that it did not judge.
Options were plotting wall times on the data axis (a definition hours away
from the decisions it changed) or this. A delivery is placed at its
decision. Such a mark is drawn apart from the data-time ones (class
`wall`, a dashed tick under its glyph), and its title says where it was
placed and why; the chart's end follows the same rule (chart.py,
`chart_window`).
"""

from collections.abc import Collection

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.evidence import EpisodeFact, EvidenceAnswer
from gregoreo.query.application.fact_text import Row
from gregoreo.query.application.facts import (
    DEFINED_CHECK,
    CheckDefinedRow,
    FailureObject,
    InputSample,
)

WALL_NOTE = "placed in audit order, at the data time of the data-time fact before it"
"""What a wall-clock mark's title says of its place on a data-time axis."""
OWN_NOTE = "placed at the data time of its own decision"
"""The same, of a definition that opened the alert or left it on (`own_decisions`)."""
_PLACES = {
    "check_quarantined": (
        "placed at its failing sample's data time, or at the data-time fact before it"
        " when that is later"
    ),
    "delivery": "placed at its decision's data time",
}


def when(at: int | None, clock: str | None) -> str:
    """A time as its title says it: ISO time and its clock, or that it has none."""
    if at is None:
        return "no time of its own (no clock)"
    return f"{iso_time(at)} ({clock} clock)"


def own_decisions(evidence: EvidenceAnswer) -> dict[int, int]:
    """Where each definition that opened the alert or left it on is placed, by its LSN: the
    data time of its own transition, the next one of its cause in the audit's order. By the
    order and not by one LSN: beside a config the transition is at the config's."""
    places: dict[int, int] = {}
    defined = None
    for row in evidence["facts"]:
        if row["kind"] == "check_defined":
            defined = row["lsn"]
        elif (
            row["kind"] == "transition"
            and row["cause"] == DEFINED_CHECK
            and defined is not None
            and row["at"] is not None
        ):
            places[defined] = row["at"]
    return places


def placed_title(row: Row, what: str, took_over: Collection[int] = ()) -> str:
    """A mark's title: what it is, its LSN, its own time and clock, and, for a
    fact without data time, where the data-time axis placed it. `took_over`:
    the LSNs of `own_decisions`, for a mark of a definition."""
    text = f"{what} · LSN {row['lsn']} · {when(row['at'], row['clock'])}"
    if row["clock"] == "data":
        return text
    place = OWN_NOTE if row["lsn"] in took_over else WALL_NOTE
    if row["kind"] == "check_quarantined" and row["failure"] is not None:
        # The place names the sample it comes from, as a decision's inputs
        # say theirs: its labels name the group (maybe not this episode's)
        # and its own data time, which the place may not be (`placed`). A
        # quarantine on no sample is placed like any wall fact, and says so.
        place = f"{_PLACES['check_quarantined']}; failing sample {input_text(row['failure'])}"
    elif row["kind"] == "delivery":
        place = _PLACES["delivery"]
    return f"{text} · {place}"


def placed(evidence: EvidenceAnswer) -> list[tuple[int, EpisodeFact]]:
    """Each fact row with its place on the data-time axis (module docstring).

    A quarantine is placed at its failing sample's time when it has one: that
    sample is in data time, and is where the check stopped deciding. But the
    failing sample may be another group's, and another group's producer may
    lag (or lead) this one's by any amount: placed at that time alone, a
    quarantine a day behind would start quarantined where this episode was not
    even firing yet, and every wall fact after it would inherit that place.
    So a quarantine is placed at the later of its failing sample's time and
    the place before it: the audit order is the truth about which came
    first, and the axis must not contradict it. Options were the failing
    sample's time alone (the jump back above), the place before it alone
    (drops the failing sample's time, which is where the check stopped when
    it is later), or the later of the two (this); the sample and its own
    time are in the mark's title either way.

    A data-time fact keeps its own time, even when it is earlier than the
    place before it: a PENDING decided before the FIRING that opened the
    episode is drawn before the opening, where it happened. Within one
    episode those facts are one group's, in order; what can still go back
    is a fact after a quarantine placed ahead of it (a leading producer,
    then a re-arm), gregoreo/query/docs/gotchas.md.
    """
    took_over = own_decisions(evidence)
    last = evidence["opened"]["at"]
    out: list[tuple[int, EpisodeFact]] = []
    for row in evidence["facts"]:
        if row["clock"] == "data" and row["at"] is not None:
            last = row["at"]
        elif row["lsn"] in took_over:
            last = took_over[row["lsn"]]
        elif row["kind"] == "check_quarantined" and row["failure"] is not None:
            last = max(last, row["failure"]["timestamp"])
        out.append((last, row))
    return out


def redefinitions(
    facts: list[tuple[int, EpisodeFact]], opened: int
) -> list[tuple[int, CheckDefinedRow]]:
    """The definitions that changed the version of an alert open since LSN `opened`, each with
    its place. The one that opened it is none: its version is the alert's first."""
    return [(t, row) for t, row in facts if row["kind"] == "check_defined" and row["lsn"] > opened]


def place_at(lsn: int, facts: list[tuple[int, EpisodeFact]]) -> int:
    """The place of the closing at `lsn`: that of the last row up to it. A closing by a
    definition has no row of its own, and beside a config its LSN is the config's: the
    definition is the row before it."""
    return next(t for t, row in reversed(facts) if row["lsn"] <= lsn)


def input_text(sample: InputSample | FailureObject) -> str:
    labels = ",".join(f'{k}="{v}"' for k, v in sample["labels"].items())
    return f"{{{labels}}} = {sample['value']} at {iso_time(sample['timestamp'])}"
