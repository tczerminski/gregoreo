"""Marble diagrams: a check's series phase machine as a picture a test can run.

A diagram is a fenced block with the language `marble`, in a Markdown file:

    ```marble
    check:   threshold 0.9, debounce 2
    value:   0.1  0.95  0.95  0.1
    count:   .    1     .     .
    phase:   OK   PEND  FIRE  OK
    notify:  .    .     ●     ○
    ```

One line is one row, `name:` and then whitespace-separated columns; one
column is one sample. `check:` is the check, `debounce` a count or a time (`30s`);
`series:` (a name per column) and `t:` (the data time of each column in
seconds) are optional inputs; `value:` holds the samples (`NaN` is a NaN);
`count:`, `phase:`, `fact:` and `notify:` are what the check is expected to
do. `fact:` is the edge of the series' lifecycle the sample was recorded as
(`.` none, `+P` PENDING_ENTERED, `-P` PENDING_CANCELLED, `FIRE` FIRED, `+R`
RESOLVING_ENTERED, `-R` RESOLVING_CANCELLED, `OK` RESOLVED, `~`
WINDOW_RESTARTED), read from the check's own decisions. See
gregoreo/facts/docs/checks.md ("Reading the marble diagrams") for what each row means, and
docs/adr/0043-one-check-type.md for why the format is a contract.

Why a fenced block of its own, and not a table or an image. Options were:

- A Markdown table: it renders as a table on GitHub, but a row of 12 samples
  is 12 columns of pipes, and a diff of one changed sample touches every
  line of it. A table is also not what a marble diagram looks like: the
  eye follows aligned symbols, not cell borders.
- An image drawn by a tool (Mermaid, SVG): nice to look at, but the source
  of the image is not the thing the test runs, so the two drift apart, which
  is exactly what executable diagrams are for. A picture also can't be
  reviewed line by line in a pull request.
- A block of plain text with no language (what gregoreo/facts/docs/checks.md drew by hand
  before): reads well in raw Markdown, but nothing can tell it from any
  other code block, so nothing runs it. A language tag is the one hook a
  collector needs, and GitHub still shows the block verbatim.
- A fenced `marble` block (chosen): reads as aligned text everywhere, the
  text is the test input and the expected output at once, and `render`
  keeps the columns aligned, so the docs' diagrams look the same.

Why the expected rows are optional: a diagram usually makes one point (the
count resets, a NaN is skipped), and a row that is not about that point is
noise. A row that is absent is not compared; a row that is there must be
right in every column. `verify` runs the check and compares only what the
diagram claims.

Why the check is fed through `Check.apply`, with real log entries:
that is the real entry point, so NaN filtering, per-series state and the
alert's "first series in, last series out" rule are the code's own, not a
second copy in the helper. The check line has a grammar of its own for
`debounce`, `resolve_debounce` and `max_gap` (`debounce_of`, `ms_of`): a
definition has numbers alone, and `30s` reads better than 30000.

This is a test helper: no code in gregoreo/ knows about it.
"""

import math
import re
from collections.abc import Callable
from dataclasses import dataclass, field

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import Alert, Check, SeriesPhase, SeriesPhaseChanged, SeriesState
from gregoreo.facts.domain.checks.debounce import Debounce, Duration, Samples

# The order rows are drawn in: inputs, then what the check is expected to do.
ROWS = ("check", "series", "t", "value", "count", "phase", "fact", "notify")
_EXPECTED = ("count", "phase", "fact", "notify")
PHASE_WORDS = {
    SeriesPhase.OK: "OK",
    SeriesPhase.PENDING: "PEND",
    SeriesPhase.FIRING: "FIRE",
    SeriesPhase.RESOLVING: "RESOLV",
}
_NOTIFY_FIRING, _NOTIFY_RESOLVED, _NOTHING = "●", "○", "."
# Each edge by its name, so this table is written here and not taken from the
# code it checks. A sample with no edge (a count going up, a NaN) is `.`.
_FACTS = {
    "PENDING_ENTERED": "+P",
    "PENDING_CANCELLED": "-P",
    "FIRED": "FIRE",
    "RESOLVING_ENTERED": "+R",
    "RESOLVING_CANCELLED": "-R",
    "RESOLVED": "OK",
    "WINDOW_RESTARTED": "~",
}
# A sample every 15 s, the usual scrape interval, when a diagram gives no `t:`.
_DEFAULT_STEP_S = 15
_SPACES_BETWEEN_COLUMNS = 2


class MarbleError(ValueError):
    """A diagram that is malformed, misaligned or wrong, with `file:line:` in front."""


@dataclass(frozen=True)
class CheckSpec:
    """The check line, parsed: the arguments of a `Check`."""

    threshold: float
    debounce: Debounce | None = None
    resolve_debounce: Debounce | None = None
    max_gap: int | None = None  # ms, as the check takes it


@dataclass(frozen=True)
class Marble:
    """A diagram: the check line as written, and every row's tokens as written.

    Tokens stay strings, so `render` gives back what was written ("0.95" is
    not reformatted to 0.95 and then to "0.950"); `parse` has already
    checked each one, so `run` can convert them without a second set of errors.
    """

    check: str
    rows: dict[str, tuple[str, ...]]
    spec: CheckSpec
    # The line of each row in its file, for an error that points at the row.
    # Not part of equality: the same diagram drawn elsewhere is the same diagram.
    lines: dict[str, int] = field(default_factory=dict, compare=False)


def _number(token: str) -> float | None:
    """A finite float, or None. float() alone would accept "inf" and "nan"."""
    try:
        value = float(token)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def check_spec(text: str, where: str) -> CheckSpec:
    """`threshold 0.9, debounce 3, resolve_debounce 2, max_gap 30s` as a CheckSpec."""
    items = [item.strip() for item in text.split(",")]
    first, *settings = items
    words = first.split()
    if len(words) != 2 or words[0] != "threshold":
        raise MarbleError(f"{where}: the check must start with `threshold <number>`, not {first!r}")
    threshold = _number(words[1])
    if threshold is None:
        raise MarbleError(f"{where}: {words[1]!r} is not a number")
    found: dict[str, str] = {}
    for item in settings:
        if not item:
            raise MarbleError(f"{where}: an empty setting (a stray comma?)")
        key, _, value = item.partition(" ")
        if key not in ("debounce", "resolve_debounce", "max_gap"):
            raise MarbleError(
                f"{where}: unknown setting {key!r} (debounce, resolve_debounce or max_gap)"
            )
        if key in found:
            raise MarbleError(f"{where}: {key!r} twice")
        if not value.strip():
            raise MarbleError(f"{where}: {key!r} needs a value")
        found[key] = value.strip()

    def debounce(key: str) -> Debounce | None:
        if key not in found:
            return None
        word = found[key]
        return _parse(debounce_of, int(word) if word.isdigit() else word, key, where)

    max_gap = _parse(ms_of, found["max_gap"], "max_gap", where) if "max_gap" in found else None
    return CheckSpec(threshold, debounce("debounce"), debounce("resolve_debounce"), max_gap)


def ms_of(word: object) -> int:
    """`30s` in milliseconds: one number and one unit of ms, s, m, h."""
    found = re.fullmatch(r"([1-9][0-9]*)(ms|s|m|h)", str(word))
    if found is None:
        raise ValueError(f"must be a duration like 30s, not {word!r}")
    return int(found[1]) * {"ms": 1, "s": 1_000, "m": 60_000, "h": 3_600_000}[found[2]]


def debounce_of(value: int | str) -> Debounce:
    """An integer is a count of samples, a string a duration."""
    if value == 0:
        raise ValueError("is 0, omit it for no debounce")
    return Samples(value) if isinstance(value, int) else Duration(ms_of(value))


def _parse[V, T](parser: Callable[[V], T], value: V, key: str, where: str) -> T:
    try:
        return parser(value)
    except ValueError as error:
        raise MarbleError(f"{where}: {key!r} {error}") from None


def _token_ok(row: str, token: str) -> str | None:
    """What is wrong with a token of this row, or None."""
    match row:
        case "value":
            return None if token == "NaN" or _number(token) is not None else "a number"  # noqa: S105 (a diagram token, no secret)
        case "count":
            return None if token == "." or (token.isascii() and token.isdigit()) else "a count"  # noqa: S105 (a diagram token, no secret)
        case "phase":
            return None if token in PHASE_WORDS.values() else "a phase"
        case "fact":
            return None if token == _NOTHING or token in _FACTS.values() else "a fact"
        case "notify":
            ok = (_NOTIFY_FIRING, _NOTIFY_RESOLVED, _NOTHING)
            return None if token in ok else "a notification"
        case "t":
            return None if token.isascii() and token.isdigit() else "a time"
        case _:  # series: any word
            return None


def _non_decreasing(times: tuple[str, ...], where: str) -> None:
    """Refuse a `t:` row that goes back in time.

    Data time only moves forward in a diagram, as in the log: the store
    refuses a sample older than its series' newest (strict order per
    series, gregoreo/ingest/docs/gotchas.md), so a diagram with a decreasing time would
    show a sequence that can never happen. Equal times are allowed: two
    series scraped at once share a time. Options were checking per series
    (closer to the store's rule, but a diagram that jumps back for another
    series reads as time going backwards) or across the whole row (chosen):
    a reader follows one time axis, left to right.
    """
    for column in range(1, len(times)):
        if int(times[column]) < int(times[column - 1]):
            raise MarbleError(
                f"{where}: t: column {column + 1} ({times[column]}) is before "
                f"column {column} ({times[column - 1]}); time only moves forward"
            )


def parse(block: str, origin: str = "marble", first_line: int = 1) -> Marble:
    """The diagram in `block`; MarbleError, naming `origin:line`, when it is malformed.

    `first_line` is the line in `origin` of the block's first line.
    """
    texts: dict[str, str] = {}
    lines: dict[str, int] = {}
    block_lines = block.splitlines()
    for offset, raw in enumerate(block_lines):
        text = raw.strip()
        if not text:
            continue
        where = f"{origin}:{first_line + offset}"
        name, colon, rest = text.partition(":")
        if not colon or " " in name:
            raise MarbleError(f"{where}: a row is `name: columns`, not {text!r}")
        if name not in ROWS:
            raise MarbleError(f"{where}: unknown row {name!r} (one of {', '.join(ROWS)})")
        if name in texts:
            raise MarbleError(f"{where}: row {name!r} twice")
        texts[name], lines[name] = rest.strip(), first_line + offset
    end = f"{origin}:{first_line + len(block_lines)}"
    if "check" not in texts:
        raise MarbleError(f"{end}: no `check:` row")
    if "value" not in texts:
        raise MarbleError(f"{end}: no `value:` row")

    spec = check_spec(texts["check"], f"{origin}:{lines['check']}")
    rows: dict[str, tuple[str, ...]] = {}
    for name, text in texts.items():
        if name == "check":
            continue
        where = f"{origin}:{lines[name]}"
        tokens = tuple(text.split())
        if not tokens:
            raise MarbleError(f"{where}: {name!r} has no columns")
        for token in tokens:
            if (wrong := _token_ok(name, token)) is not None:
                raise MarbleError(f"{where}: {name}: {token!r} is not {wrong}")
        rows[name] = tokens
    if "t" in rows:
        _non_decreasing(rows["t"], f"{origin}:{lines['t']}")
    width = len(rows["value"])
    for name, tokens in rows.items():
        if len(tokens) != width:
            raise MarbleError(
                f"{origin}:{lines[name]}: {name!r} has {len(tokens)} "
                f"column{'s' * (len(tokens) != 1)}, but `value:` has {width}"
            )
    return Marble(texts["check"], rows, spec, lines)


def run(m: Marble) -> Marble:
    """The diagram with `count`, `phase` and `notify` computed by a real check,
    and `fact` too when the diagram has that row.

    Each column is one `SampleAppended` fed through `Check.apply`, in
    column order. `count` and `phase` are the column's own series' state
    after its sample (`.` for no window); `notify` is the alert's
    notification that sample caused: ● when the alert went FIRING, ○ when it
    went OK. The alert is one per check, so with several series only the
    first to fire and the last to resolve notify (gregoreo/facts/docs/checks.md). `fact` is
    the edge of the column's `SeriesPhaseChanged`, from the check's
    `decided()`, or `.` when the sample decided none.

    Why `fact` only when asked: a row the diagram does not have is not
    compared, and `run` gives back the rows it was given plus what it
    computed for them; the other expected rows are cheap and always there.
    """
    values = [math.nan if v == "NaN" else float(v) for v in m.rows["value"]]
    names = m.rows.get("series", ("-",) * len(values))
    times = (
        tuple(int(t) for t in m.rows["t"])
        if "t" in m.rows
        else tuple(i * _DEFAULT_STEP_S for i in range(len(values)))
    )
    spec = m.spec
    check = Check(
        "marble",
        {"__name__": "m"},
        spec.threshold,
        spec.debounce,
        spec.resolve_debounce,
        spec.max_gap,
    )
    ids = {name: SeriesId(i) for i, name in enumerate(dict.fromkeys(names), start=1)}
    lsn = 0

    def apply(event: DomainEvent) -> None:
        nonlocal lsn
        check.apply(Recorded(lsn, event))
        lsn += 1

    for name, series_id in ids.items():
        apply(SeriesDefined(series_id, Labels.of({"__name__": "m", "series": name})))
    counts, phases, facts, notes = [], [], [], []
    for name, seconds, value in zip(names, times, values, strict=True):
        series_id = ids[name]
        apply(SampleAppended(series_id, Sample(seconds * 1000, value)))
        state = check.state(series_id)
        assert state is not None  # defined above, and the check observes it
        window = (
            state.window
            if isinstance(state, (SeriesState.Pending, SeriesState.Resolving))
            else None
        )
        counts.append(str(window.count) if window else ".")
        phases.append(PHASE_WORDS[state.phase])
        if "fact" in m.rows:
            changes = [d for d in check.decided() if isinstance(d, SeriesPhaseChanged)]
            assert len(changes) <= 1  # one series moves once per sample
            facts.append(_FACTS[changes[0].edge.name] if changes else _NOTHING)
        drained = check.drain()
        assert len(drained) <= 1  # one transition at most per sample
        sent = drained[0] if drained else None
        notes.append(
            _NOTHING
            if sent is None
            else _NOTIFY_FIRING
            if sent.to_state is Alert.State.FIRING
            else _NOTIFY_RESOLVED
        )
    computed = {"count": tuple(counts), "phase": tuple(phases), "notify": tuple(notes)}
    if "fact" in m.rows:
        computed["fact"] = tuple(facts)
    return Marble(
        m.check,
        {**m.rows, **computed},
        m.spec,
        m.lines,
    )


def render(m: Marble) -> str:
    """The diagram as text, columns aligned, rows in the order of ROWS.

    The canonical layout of a block in the docs: a column is as wide as its
    widest token, columns are two spaces apart, and every row starts at the
    same offset. `verify` demands it, so a diagram can be read in raw
    Markdown without counting characters.
    """
    columns = [max(len(m.rows[row][i]) for row in m.rows) for i in range(len(m.rows["value"]))]
    label = max(len(row) for row in ("check", *m.rows)) + 1 + _SPACES_BETWEEN_COLUMNS
    out = [f"{'check:':<{label}}{m.check}"]
    for row in ROWS[1:]:
        if row in m.rows:
            cells = (" " * _SPACES_BETWEEN_COLUMNS).join(
                token.ljust(width) for token, width in zip(m.rows[row], columns, strict=True)
            )
            out.append(f"{row + ':':<{label}}{cells}".rstrip())
    return "\n".join(out) + "\n"


def verify(block: str, origin: str = "marble", first_line: int = 1) -> None:
    """Run the diagram and compare what it claims; MarbleError names the first difference.

    Two things are checked: that the block is laid out as `render` draws it
    (aligned), and that every expected row present equals what the check
    does, column by column, left to right. The first column that differs is
    reported, with its time and value, since a later one is often only a
    consequence of it.
    """
    m = parse(block, origin, first_line)
    written = [
        (first_line + offset, line.rstrip())
        for offset, line in enumerate(block.splitlines())
        if line.strip()
    ]
    drawn = render(m)
    for (number, line), canonical in zip(written, drawn.splitlines(), strict=True):
        if line != canonical:
            # The whole block, not just this row: realigning one row often
            # widens a column, which moves every other row too. Options were
            # the one row (then a fix takes one round per row) or the block
            # (chosen): one paste and the diagram is aligned.
            raise MarbleError(
                f"{origin}:{number}: not aligned, the canonical row is {canonical!r}"
                " (tests/marble.py `render` draws it); replace the block with:\n" + drawn
            )
    done = run(m)
    times = m.rows.get("t") or tuple(str(i * _DEFAULT_STEP_S) for i in range(len(m.rows["value"])))
    for column in range(len(m.rows["value"])):
        for row in _EXPECTED:
            if row in m.rows and m.rows[row][column] != done.rows[row][column]:
                raise MarbleError(
                    f"{origin}:{m.lines[row]}: {row}, column {column + 1} "
                    f"(t={times[column]} s, value {m.rows['value'][column]}): "
                    f"expected {m.rows[row][column]}, got {done.rows[row][column]}"
                )
