"""Where a fact lands on an axis of data time, and what its mark says of its place: the
rule that an alert's strip (strips.py) and its chart (alert_page.py) share.

A transition carries data time; a definition, a removal, a drop, a quarantine or a
delivery carries wall time, and data time can lie far from wall time (a backfill, a skewed producer:
chart.py, `chart_window`). What is true of such a fact is its order in the log: it came
after some data and before other. So:

- **A fact that stopped the check deciding** (what closed the alert in wall time, or a
  quarantine on no sample) is placed at the later of two times: that of the data-time fact
  before it, and that of the newest sample of the alert's group before it in the log
  (`sample_places`). The check judged that sample and the alert was on, so the picture is red
  until there.
- **A definition that left the alert on, or opened it**, has a transition of its own, in
  data time: the definition is placed there, where its version took over. At the fact
  before it, the version's band and threshold would start a decision too early, over
  samples that it did not judge.
- **A quarantine on a sample** has that sample's time (`placed`), and a **delivery** its
  decision's place.
- **Any other** (a delivery failed or restored, a leader change) is placed at the fact before
  it.

Why the samples, and not the facts alone: an alert that fires steadily has no fact for as
long as it does, so by the facts it ended where it opened, an hour before it did. Options
were plotting wall times on the data axis (a definition hours away from the samples it came
after), the facts alone, or this. The cost is a read of the log (series_cache.py, `last_sample`),
and that the picture changes when retention deletes the last sample: the place is then that
of the fact before it, and the title says so.

Newest by the samples' own times, not by the log's order: the group may hold several series,
and one whose clock is behind would end the alert before samples that kept it on.

A mark in wall time is drawn apart from the data-time ones (class `wall`, a dashed tick
under its glyph), and its title says where it was placed and why (`place_notes`); the chart
reaches every place (chart.py, `chart_window`).
"""

from collections.abc import Callable, Mapping

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.chart import Selector
from gregoreo.query.application.definitions import interpreted
from gregoreo.query.application.evidence import Closed, EpisodeFact, EvidenceAnswer
from gregoreo.query.application.fact_text import Row
from gregoreo.query.application.facts import (
    DEFINED_CHECK,
    CheckDefinedRow,
    FailureObject,
    InputSample,
    TransitionRow,
)

WALL_NOTE = "placed in audit order, at the data time of the data-time fact before it"
"""What a wall-clock mark's title says of its place on a data-time axis."""
SAMPLE_NOTE = "placed in audit order, at the group's last sample before it"
"""The same, when that sample is later than the data-time fact (`sample_places`)."""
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
    order and not by one LSN: beside a config the transition is at the config's. Only the next
    one: a later one is of a version whose definition the audit does not hold."""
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
            defined = None
    return places


def closing_lsn(evidence: EvidenceAnswer, closed: Closed) -> int:
    """The LSN of the fact that closed the alert. What a definition closed is told by the
    definition's row, whose LSN beside a config is not the closing's. With no such row (the
    audit does not hold the definition) it is the closing's."""
    if closed["cause"] == DEFINED_CHECK:
        own = own_decisions(evidence)
        for row in evidence["facts"]:
            # Any other definition of the alert opened it or left it on.
            if row["kind"] == "check_defined" and row["lsn"] not in own:
                return row["lsn"]
    return closed["lsn"]


def sample_places(
    evidence: EvidenceAnswer, last_sample: Callable[[Selector, int], int | None]
) -> Mapping[int, int]:
    """The facts that stopped the check deciding, each at the time of the alert's group's
    newest sample before it, where that is later than the data-time fact before it
    (the module docstring's rule). `last_sample` reads the log (series_cache.py).

    The group's series are those that the check matched: by the definition of the version
    that ran. With that one not recorded, or of other semantics, none is known, and the
    fact before it is the place."""
    stopped = [
        (row["lsn"], row["identity"])
        for row in evidence["facts"]
        if row["kind"] == "check_quarantined" and row["failure"] is None
    ]
    closed = evidence["closed"]
    if closed is not None and closed["clock"] != "data":
        stopped.append((closing_lsn(evidence, closed), closed["identity"]))
    # Each against the facts alone, not against the places found here: a closing right after a
    # quarantine stands at the same sample, and its title has to say so too.
    facts = placed(evidence, {})
    places: dict[int, int] = {}
    for lsn, identity in stopped:
        definition = interpreted(evidence["definitions"][identity]["definition"])
        if definition is None:
            continue
        group = Selector(Labels.of(definition["matcher"]), Labels.of(evidence["group"]))
        at = last_sample(group, lsn)
        if at is not None and at > place_at(lsn, facts, {}):
            places[lsn] = at
    return places


def place_notes(evidence: EvidenceAnswer, places: Mapping[int, int]) -> dict[int, str]:
    """What the title of a wall-time fact says of its place, by the fact's LSN, where it is
    not at the data-time fact before it."""
    return dict.fromkeys(own_decisions(evidence), OWN_NOTE) | dict.fromkeys(places, SAMPLE_NOTE)


def placed_title(row: Row, what: str, notes: Mapping[int, str]) -> str:
    """A mark's title: what it is, its LSN, its own time and clock, and, for a
    fact without data time, where the data-time axis placed it (`notes`: `place_notes`)."""
    text = f"{what} · LSN {row['lsn']} · {when(row['at'], row['clock'])}"
    if row["clock"] == "data":
        return text
    place = notes.get(row["lsn"], WALL_NOTE)
    if row["kind"] == "check_quarantined" and row["failure"] is not None:
        # The place names the sample it comes from, as a decision's inputs
        # say theirs: its labels name the group (maybe not this episode's)
        # and its own data time, which the place may not be (`placed`).
        place = f"{_PLACES['check_quarantined']}; failing sample {input_text(row['failure'])}"
    elif row["kind"] == "delivery":
        place = _PLACES["delivery"]
    return f"{text} · {place}"


def placed(
    evidence: EvidenceAnswer, places: Mapping[int, int]
) -> list[tuple[int, EpisodeFact]]:
    """Each fact row with its place on the data-time axis (module docstring); `places`:
    `sample_places`, {} for a caller that has no log to read. It has no default, here
    or in any function that draws by it: a caller that forgot it would draw a wrong picture (an
    alert that fired for an hour ends where it opened), and nothing would fail.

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
        elif row["lsn"] in places:
            last = places[row["lsn"]]
        elif row["kind"] == "check_quarantined" and row["failure"] is not None:
            last = max(last, row["failure"]["timestamp"])
        out.append((last, row))
    return out


def version_changes(
    evidence: EvidenceAnswer, facts: list[tuple[int, EpisodeFact]]
) -> list[tuple[int, CheckDefinedRow | TransitionRow]]:
    """Where the version of the open alert changed, each with the fact that says it: the
    definition, or, where the audit does not hold it, the decision by which the alert went
    on. The definition that opened the alert is none: its version is the alert's first."""
    held = evidence["opened"]["identity"]
    found: list[tuple[int, CheckDefinedRow | TransitionRow]] = []
    for t, row in facts:
        if (
            (row["kind"] == "check_defined" or row["kind"] == "transition")
            and row["lsn"] > evidence["opened"]["lsn"]
            and row["identity"] != held
        ):
            held = row["identity"]
            found.append((t, row))
    return found


def place_at(lsn: int, facts: list[tuple[int, EpisodeFact]], places: Mapping[int, int]) -> int:
    """The place of the closing at `lsn`: by its sample, else that of the last row up to it.
    A closing by a definition has no row of its own, and beside a config its LSN is the
    config's: the definition is the row before it."""
    if lsn in places:
        return places[lsn]
    return next(t for t, row in reversed(facts) if row["lsn"] <= lsn)


def input_text(sample: InputSample | FailureObject) -> str:
    labels = ",".join(f'{k}="{v}"' for k, v in sample["labels"].items())
    return f"{{{labels}}} = {sample['value']} at {iso_time(sample['timestamp'])}"
