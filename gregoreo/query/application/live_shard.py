"""The shard as `gregoreo query` serves it: one `Explorer` and one `SeriesCache`,
polled by one thread, read by many; and the changes since a position, for
the live stream (docs/adr/0031).

The threads. One poller (`run`) calls `tick` every 200 ms; request
handlers call the answers (`shard`, `check`, `alert`, `timeline`,
`series`) and the stream's followers call `follow`. They share one lock,
which guards the view and the deltas kept:

- `tick` reads one bounded poll of the audit (`writes_per_poll` whole
  writes) and polls the series cache without it (the cache has its own
  locks, and its reads never wait on its poll's disk reads:
  series_cache.py), then holds it while it folds what it read. Why that
  order: `tick`.
- An answer holds it while it builds its dicts from the view, and nothing
  else: a chart takes its episode's evidence under it, and reads its points
  through the cache without it, so a cold read (up to seconds) holds up no
  one.

Options were a lock per answer kind (the view is one structure, and one
fact moves several answers), immutable views swapped per poll (a copy of
every episode per poll, or persistent structures the standard library has
none of), or this one lock, held for one fold of a bounded chunk or one
answer. Why the poll is bounded: the first is the whole audit, which is
never deleted; unbounded, the readers would wait for all of it. Bounded,
the first catch-up is a run of short folds, each answer whole as of its
`lsn`, and `reader.caught_up` false until the poll reaches the file's end.

Why the series cache is folded before the port opens and the audit is not
(gregoreo.query.open_series_cache folds it once before giving it): a chart asked
of a cache that never folded would answer "the log is not created yet",
which is false, where a shard answer of a partly folded audit is true as of
its `lsn` and says it is behind. The cache's fold is bounded by the hot
tail (two segments: seconds, once per start); the audit's is not. Options
were a "warming" answer for charts (a third answer shape for every client,
and the poller blocked by the fold anyway, since it runs inside `poll`),
or folding both before serving (a `query` that answers nothing for as long
as the audit is long), or this.

A known delay: a refold of the series cache (its `Reset`, after the reader
slept past a retention) runs inside its `poll`, on the poller, for seconds;
the audit is not folded meanwhile, so the stream's events wait that long.
Kept there: one poller, and a refold is rare.

The number of stream clients is not bounded: one thread each, as for any
request. The default listen address is 127.0.0.1, the same host's.

The stream. Each tick that folded live changes keeps a delta: the entries
it folded, each with its place in audit.log (`ShardView.position`: the
write's offset and the entry's index in it). An event is named by the
position of the last entry it carries (`event_id`), so a client's
`Last-Event-ID` says exactly what it has, and a reconnect gets exactly the
entries after it (`changes_after`), or a `reset` when they are older than
the deltas kept or the id is not one of this audit's. What is kept is
bounded twice: the newest `kept_deltas` (1000) holding at most `kept_rows`
(5000) entries, so a resume renders at most that many under the lock, at
any audit length. A catch-up's chunks (the first fold, or a burst past one
poll's bound) are not kept: they are history, which a `reset` serves.

A position, not the LSN: one write holds entries of several LSNs, and an
id that named an LSN could not say how far into a write the client got.
Options for resuming were a second follower started at the client's
offset (the scanner's ordering state needs the audit from its header, so a
follower can't start mid-file) or the deltas the view's poller keeps (this).

What an event carries is rendered by `render_delta` (the folded entries)
and `render_reset` (the shard whole), both called under the lock with the
view, and `render_reader` (the reader state): `delta_text`, `reset_text` and
`reader_text` here, JSON lines; `query` gives the page's HTML fragments in
their place (query/application/fragments.py). The stream itself only frames
(query/adapters/http/query_http.py).

The reader state. Besides the audit's entries, a client shows how this
process follows the shard (`shard`'s `reader`: caught up, and why following
stopped). It changes without an entry: a follower meets damage, the poller
fails. Each tick compares it with the last, and a change wakes the
followers, which send a `reader` event, named by the position they are at
(it moves nothing). Every stream sends one first, once it caught up, so a
change between a page's render and its stream's connect is not lost, nor
one a browser's own reconnect (which keeps only the last event's id)
missed. Options were a token of the state the page shows, sent only when it
differs (a reconnect made by the browser carries no token, so a stale
"catching up" could stay) or always one (this: a few dozen bytes a connect).

The watch (`BoardWatch`, docs/adr/0084). A tick that read the audit soundly to its end tells
it what is owed. No entry says that the oldest turned overdue, so that is an event of its own,
`overdue`, which moves nothing. Its end has none: an entry carries it, but for
a restart of `query`, which an open page does not hear of (the ADR says why that is accepted).
"""

import json
import logging
import re
import threading
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import Literal, NamedTuple, Protocol, TypedDict

from gregoreo.facts.domain.audit import AuditEntry, CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.board_watch import BoardWatch, still_overdue
from gregoreo.query.application.chart import (
    LogMoved,
    LogRefused,
    Point,
    Selector,
    SeriesAnswer,
    SeriesLog,
    chart_series,
    episode_chart,
    lead_window,
)
from gregoreo.query.application.definitions import ParsedDefinition
from gregoreo.query.application.evidence import (
    CheckAnswer,
    Definitions,
    EvidenceAnswer,
    ShardAnswer,
    TimelineAnswer,
    check,
    check_fact,
    evidence,
    shard,
    timeline,
)
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.facts import NOT_FACT_ROWS
from gregoreo.query.application.placing import sample_places
from gregoreo.query.domain.episodes import Position as Place
from gregoreo.query.domain.shard_view import ShardView

logger = logging.getLogger(__name__)

WRITES_PER_POLL = 1000
"""Whole audit writes folded per tick at most. A write is a store batch's
entries, a handful; 1000 of them fold in a few ms, which is how long a reader
may wait for the lock during a catch-up. A check's definition takes longer, as it is
parsed there: 29 us for a small one, up to 1.7 ms for one of 16 KB, so 1.7 s for 1000
writes of the largest. Accepted: definitions are few and small. Parsing them before the
lock is taken (`Explorer.read`) is what would change it."""

KEPT_DELTAS = 1000
"""Deltas kept for reconnects: at one per 200 ms tick with news, over three
minutes of a busy shard; an id older than the oldest gets a `reset`."""

KEPT_ROWS = 5000
"""Entries kept in those deltas at most, and so the most a resume renders
under the lock. Bounds the work of a reconnect and its event's size: 5000
fact rows rendered are about 0.5 MB of JSON lines in about 14 ms (measured,
one-fact entries), where a `reset` (the shard answer, whose size is the open
alerts and problems, not the history) costs less past that. Kept, the rows
are references to entries the view holds anyway: about 100 bytes each
(measured), 0.5 MB at the bound.
Options were the count of deltas alone (a tick folds up to 1000 writes, so
1000 deltas could hold a million rows, and a resume render all of them under
the lock) or a byte budget (the bytes are the rendered text's, known only
once rendered)."""

POLL_INTERVAL_S = 0.2
COALESCE_S = 0.25
KEEPALIVE_S = 15.0

type Position = tuple[int, int]
"""(offset of the write in audit.log, index of the entry in it)."""

START: Position = (-1, -1)
"""Before the first entry: the position of an empty view."""

UNKNOWN: Position = (-2, -2)
"""A client's position that can't be read: before every other, so it is
older than any delta kept and gets a `reset`."""

type Row = tuple[Position, AuditEntry]

_EVENT_ID = re.compile(r"(0|[1-9][0-9]{0,18})-(0|[1-9][0-9]{0,18})")


def event_id(position: Position) -> str:
    """`offset-index`, the SSE id of the event ending at `position`; "" for
    START, which SSE reads as "no id"."""
    return "" if position == START else f"{position[0]}-{position[1]}"


def parse_event_id(text: str) -> Position | None:
    """The position an `event_id` wrote, None for any other text. Canonical
    decimals only (no sign, no leading zero, at most 19 digits: an offset a
    file can have), so a position has one spelling."""
    match = _EVENT_ID.fullmatch(text)
    return None if match is None else (int(match[1]), int(match[2]))


@dataclass(frozen=True)
class Event:
    """What the stream sends: `delta` (entries folded after the client's position) or `reset`
    (the shard whole), up to `position`; or, at it, the `reader` state or the `overdue` word."""

    kind: Literal["delta", "reset", "reader", "overdue"]
    position: Position
    data: str

    @property
    def id(self) -> str:
        return event_id(self.position)


class Reader(TypedDict):
    """How this process follows the shard: caught up, and why following
    stopped, if it did (`LiveShard.shard`'s `reader`; facts.py says why an
    answer part is a TypedDict)."""

    caught_up: bool
    audit_problem: str | None
    series_problem: str | None
    poller_failure: str | None
    audit_doubt: str | None
    series_doubt: str | None


class ReadShardAnswer(ShardAnswer):
    """`GET /api/shard`: the shard answer and `reader`. A type of its own, not
    `reader` optional on ShardAnswer: this answer always has it, the stream's
    `reset` never does."""

    reader: Reader


class PolledLog(SeriesLog, Protocol):
    """The series cache as the poller sees it: a log to read, polled."""

    @property
    def problem(self) -> str | None: ...

    @property
    def doubt(self) -> str | None: ...

    def poll(self) -> None: ...

    def last_sample(self, selector: Selector, lsn: int, since: int | None = None) -> int | None: ...

    @property
    def newest(self) -> int | None: ...


type RenderDelta = Callable[[ShardView, Sequence[Row]], str]
type RenderReset = Callable[[ShardView], str]
type RenderReader = Callable[[Reader], str]
type RenderOverdue = Callable[[ShardView, BoardWatch.Overdue], str]


def _line(answer: object) -> str:
    # One line each: json.dumps escapes every newline inside a string.
    return json.dumps(answer, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def delta_text(
    view: ShardView, rows: Sequence[Row], definitions: Definitions = lambda _: None
) -> str:
    """The folded entries as fact rows (evidence.py, `check_fact`), one JSON object per line.
    Entries that are no fact row (NOT_FACT_ROWS) are skipped, so a write of those alone is an
    empty delta. So are a definition written again and the closing of a version by a
    definition: they are none of the check's facts, and no page has a row of them. The view
    knows which those are, however far it has gone on since. `definitions` says what each
    version is; left out, a change says that the one before is not recorded."""

    def _named(entry: AuditEntry) -> str | None:
        """The check that a definition or a removal is of; None for any other entry."""
        match entry:
            case CheckDefinedEntry():
                return entry.defined.check
            case CheckRemovedEntry():
                return entry.check
            case _:
                return None

    # Each check's facts looked through once, not once per entry of it.
    names = {name for _, entry in rows if (name := _named(entry)) is not None}
    own = {entry for name in names for entry in view.check_facts(name)}
    return "\n".join(
        _line(check_fact(view, entry, Place(*position), definitions))
        for position, entry in rows
        if type(entry) not in NOT_FACT_ROWS and (_named(entry) is None or entry in own)
    )


def reset_text(view: ShardView) -> str:
    """The shard answer (evidence.py, `shard`), on one line."""
    return _line(shard(view))


def reader_text(reader: Reader) -> str:
    """The reader state, on one line."""
    return _line(reader)


def overdue_text(view: ShardView, word: BoardWatch.Overdue) -> str:
    """How many are owed, the oldest one and since when it is, on one line."""
    return _line({"count": view.owed(), "oldest_lsn": word.oldest, "since": iso_time(word.since)})


class LiveShard:
    """The explorer and series cache of one `query` process: see the module docstring."""

    class AlertPage(NamedTuple):
        """What an alert's page is made of, all as of one moment: its evidence, its
        check's answer, the LSNs of its decisions not sent (its other episodes' too:
        the marble diagram shows those), and the position its stream starts at."""

        evidence: EvidenceAnswer
        check: CheckAnswer
        unsent: set[int]
        position: Position

    class CheckPage(NamedTuple):
        """What a check's page is made of, all as of one moment: its answer, and its
        episodes not sent, by (group key, opening LSN), as two groups' episodes can
        open at one LSN."""

        check: CheckAnswer
        unsent: set[tuple[str, int]]

    class Options(TypedDict, total=False):
        """The keyword options of a LiveShard, as `open_live_shard` passes them on."""

        writes_per_poll: int
        kept_deltas: int
        kept_rows: int
        render_delta: RenderDelta
        render_reset: RenderReset
        render_reader: RenderReader
        render_overdue: RenderOverdue
        watch: BoardWatch
        coalescing_wait: Callable[[float], object]

    def __init__(
        self,
        explorer: Explorer,
        series: PolledLog,
        *,
        writes_per_poll: int = WRITES_PER_POLL,
        kept_deltas: int = KEPT_DELTAS,
        kept_rows: int = KEPT_ROWS,
        render_delta: RenderDelta | None = None,
        render_reset: RenderReset = reset_text,
        render_reader: RenderReader = reader_text,
        render_overdue: RenderOverdue = overdue_text,
        watch: BoardWatch | None = None,
        coalescing_wait: Callable[[float], object] | None = None,
    ) -> None:
        self._explorer = explorer
        self._series = series
        self._writes_per_poll = writes_per_poll
        self._render_delta = render_delta or partial(delta_text, definitions=explorer.definition)
        self._render_reset = render_reset
        self._render_reader = render_reader
        self._render_overdue = render_overdue
        self._watch = BoardWatch() if watch is None else watch
        self._lock = threading.Lock()
        # Notified by every tick that folded something or turned the oldest overdue, and by stop.
        self._changed = threading.Condition(self._lock)
        # Each delta is the rows one tick folded, oldest first; `_base` is the
        # position the oldest kept one follows (START while none was dropped).
        self._deltas: deque[tuple[Row, ...]] = deque()
        self._kept_deltas = kept_deltas
        self._kept_rows = kept_rows
        self._rows = 0  # in the kept deltas
        self._base = START
        self._halt = threading.Event()
        # What `follow` waits a coalescing window with, given its length: the
        # halt's wait by default, which `stop` cuts short. An option for the
        # stream tests: "a burst inside one window is one event" needs a
        # window that closes after the burst's last tick. By a clock the
        # scheduler decides that: a short window can close before the last
        # tick, and a long one only makes it rarer and the test slower.
        self._coalescing_wait = self._halt.wait if coalescing_wait is None else coalescing_wait
        self._followers = 0
        self._parked = 0
        self._poller_failure: str | None = None
        # The reader state the followers last heard of, and how many times it
        # changed: a follower that saw another count sends it.
        self._reader_seen = self._reader()
        self._reader_changes = 0

    @property
    def position(self) -> Position:
        with self._lock:
            return self._explorer.view.position

    @property
    def kept(self) -> int:
        """How many deltas are kept for reconnects."""
        with self._lock:
            return len(self._deltas)

    @property
    def followers(self) -> int:
        """How many `follow` calls are running: one per connected stream.

        A test seam: nothing in gregoreo reads it; the stream tests wait on
        it (a follower connected, or gone) instead of sleeping. The
        dead-code gate keeps it by name (vulture_whitelist.py)."""
        with self._lock:
            return self._followers

    @property
    def parked(self) -> int:
        """How many `follow` calls wait for a change now; not those in their
        coalescing window.

        A test seam, as `followers`, which counts a stream before its first
        check for changes: what is written then is sent at once, not
        coalesced. Once parked, a follower is woken by the next change."""
        with self._lock:
            return self._parked

    @property
    def overdue(self) -> BoardWatch.Overdue | None:
        """As last judged: `still_overdue` checks it. No lock: the renderers ask under it."""
        return self._watch.overdue

    # The poller.

    def tick(self) -> bool:
        """One poll of both: at most `writes_per_poll` audit writes read, the
        series cache's new records, then those writes folded. True when audit
        writes may still wait.

        The order: the audit read, then the cache polled, then the audit
        applied. `ingest` writes a batch to the WAL before its audit entries,
        so every audit entry folded was read before the cache poll began, and
        its WAL record precedes it: the cache holds every series the view
        names, and a chart read at any moment finds the series of every alert
        the view shows; when the poll stopped short on a failure it doesn't
        believe yet, such a chart says the series log could not be read on
        the last poll (SeriesCache.read), never "no series". The other orders each leave
        a gap where a chart says "no series" for an alert firing on one:
        folding the audit before the
        poll (a chart read between the two), or polling first and reading
        the audit after (a batch landing between the poll and the read is
        folded with its series not polled yet, until the next tick). Options
        for the order were these three, or noting the audit's readable end
        before the poll and folding only up to it (the same rule, with a
        second pass over the same bytes); reading first costs nothing, the
        follower having one consumer, this thread, and the lock is held only
        to apply.
        """

        def _forget() -> None:
            """Keep no delta: a client older than the view's position gets a reset."""
            self._deltas.clear()
            self._rows = 0
            self._base = self._explorer.view.position

        read = self._explorer.read(self._writes_per_poll)
        self._series.poll()
        with self._lock:
            live = self._explorer.caught_up
            try:
                rows = self._explorer.apply(read)
            except Exception:
                # The view moved by the entries applied before the failure,
                # with no delta of them: every client older than now is reset,
                # never left with a gap it can't see, and woken to get it.
                _forget()
                self._changed.notify_all()
                raise
            self._note_reader()
            if rows:
                if live and len(rows) <= self._kept_rows:
                    # Kept as a live delta, the oldest dropped past
                    # `kept_deltas` or `kept_rows`.
                    self._deltas.append(tuple(rows))
                    self._rows += len(rows)
                    while len(self._deltas) > self._kept_deltas or self._rows > self._kept_rows:
                        dropped = self._deltas.popleft()
                        self._rows -= len(dropped)
                        self._base = dropped[-1][0]
                else:
                    # A live delta longer than every kept row: none is kept,
                    # so a client older than now gets a reset. A catch-up's
                    # chunk is history, not a change: no client can have seen
                    # part of it but one that connected during the catch-up,
                    # which a reset serves as well.
                    _forget()
                self._changed.notify_all()
            explorer = self._explorer
            # A read stopped by damage or an error is `caught_up` as well: hence all three.
            if explorer.caught_up and explorer.problem is None and explorer.doubt is None:
                lsn = oldest[0].lsn if (oldest := explorer.view.oldest_owed()) else 0
                if self._watch.told(Owed.Summary(explorer.view.owed(), lsn)):
                    self._changed.notify_all()
            return not self._explorer.caught_up

    def run(self, interval: float = POLL_INTERVAL_S) -> None:
        """Tick until `stop`: at once again while the audit is behind, else every
        `interval` seconds.

        A tick that raises is a bug (the followers never raise for what the
        files do): logged, said in `shard`'s `reader`, and the poller stops,
        so the answers stay those of the last good fold and say so. Options
        were retrying (the same bug every 200 ms, in the log as often) or
        ending the process (a dashboard gone for a bug in one of its parts).
        """
        while not self._halt.is_set():
            try:
                behind = self.tick()
            except Exception as error:
                logger.exception("query's poller stopped")
                with self._lock:
                    self._poller_failure = f"{type(error).__name__}: {error}"
                    self._note_reader()
                return
            if not behind:
                self._halt.wait(interval)

    def stop(self) -> None:
        """End `run` and every `follow`, at once."""
        with self._lock:
            self._halt.set()
            self._changed.notify_all()

    # The answers: the evidence contract's, built under the lock.

    def _reader(self) -> Reader:
        """How this process follows the shard (under the lock)."""
        return {
            "caught_up": self._explorer.caught_up,
            "audit_problem": self._explorer.problem,
            "series_problem": self._series.problem,
            "poller_failure": self._poller_failure,
            "audit_doubt": self._explorer.doubt,
            "series_doubt": self._series.doubt,
        }

    def _note_reader(self) -> None:
        """Wake the followers if the reader state changed (under the lock)."""
        now = self._reader()
        if now != self._reader_seen:
            self._reader_seen = now
            self._reader_changes += 1
            self._changed.notify_all()

    def shard(self) -> ReadShardAnswer:
        """The shard answer, and `reader`: how this process follows the shard
        (caught up, and why following stopped, if it did)."""
        with self._lock:
            return {**shard(self._explorer.view), "reader": self._reader()}

    def snapshot[T](self, build: Callable[[ShardView], T]) -> tuple[T, Reader, Position]:
        """`build(view)`, the reader state and the view's position, all as of one
        moment: what a page is rendered from, and the position its stream
        starts at, so nothing between the render and the stream is lost."""
        with self._lock:
            view = self._explorer.view
            return build(view), self._reader(), view.position

    def definition(self, lsn: int) -> ParsedDefinition | None:
        """The definition in the fact at `lsn`, None when not recorded. For the
        renderers, as `overdue` is: they run while the lock is held, so it takes none."""
        return self._explorer.definition(lsn)

    def check(self, name: str) -> CheckAnswer | None:
        with self._lock:
            return check(self._explorer.view, name, self._explorer.definition)

    def check_page(self, name: str) -> LiveShard.CheckPage | None:
        """None for no such check."""
        with self._lock:
            view = self._explorer.view
            found = check(view, name, self._explorer.definition)
            if found is None:
                return None
            unsent = {(e.group_key, e.opening_lsn) for e in view.episodes(name) if view.unsent(e)}
            return LiveShard.CheckPage(found, unsent)

    def alert_page(self, name: str, group_key: str, opening_lsn: int) -> LiveShard.AlertPage | None:
        """None for no such episode. In one hold: a fact folded between two would be on
        half of the page, or on neither the page nor its stream."""
        with self._lock:
            view, definition = self._explorer.view, self._explorer.definition
            found = evidence(view, name, group_key, opening_lsn, definition)
            checked = check(view, name, definition)
            if found is None or checked is None:
                return None
            unsent = {
                lsn
                for episode in view.episodes(name)
                if episode.group_key == group_key
                for lsn in view.unsent(episode)
            }
            return LiveShard.AlertPage(found, checked, unsent, view.position)

    def alert(self, name: str, group_key: str, opening_lsn: int) -> EvidenceAnswer | None:
        with self._lock:
            return evidence(
                self._explorer.view, name, group_key, opening_lsn, self._explorer.definition
            )

    def timeline(self, before: int | None, limit: int) -> TimelineAnswer:
        with self._lock:
            return timeline(self._explorer.view, before, limit)

    def series(self, name: str, group_key: str, opening_lsn: int) -> SeriesAnswer | None:
        """The episode's chart (chart.py, `episode_chart`) through the series cache,
        with the `lsn` of the evidence it was placed by; None for no such
        episode. Asked for, never computed per delta."""
        found = self.alert(name, group_key, opening_lsn)
        return None if found is None else self.chart(found)

    def chart(
        self, evidence: EvidenceAnswer, places: Mapping[int, int] | None = None
    ) -> SeriesAnswer:
        """The chart of the episode `evidence` explains, placed by it. `places`: this class's
        `places` of it, for a caller that draws more by them; None: asked for here."""
        # The chart ends at the newest data time the log holds, never at the
        # wall clock (chart.py, `chart_window`).
        if places is None:
            places = self.places(evidence)
        chart = episode_chart(self._series, evidence, self._series.newest, places=places)
        return {"lsn": evidence["lsn"], **chart}

    def places(self, evidence: EvidenceAnswer) -> Mapping[int, int]:
        """Where the group's samples put the episode's wall-time facts (placing.py). None for
        a fact whose samples can't be read: a page is a display, as a chart is, and the
        fact's title then says the place it has without them."""

        def _last(group: Selector, lsn: int, since: int) -> int | None:
            try:
                return self._series.last_sample(group, lsn, since)
            except LogMoved, LogRefused:
                return None

        return sample_places(evidence, _last)

    def folded(self, evidence: EvidenceAnswer, chart: SeriesAnswer) -> list[Point]:
        """The samples that the alert page's marble diagrams fold: the chart's, and those
        just before its window (chart.py, `lead_window`), where the wait may have begun.
        None written before the alert's definition: its check has not seen them
        (docs/adr/0089), and folded they would begin a wait that nobody waited.

        Before, by the log's order: a sample has its sender's clock and a definition the
        store's. A segment is read for it, once for a definition and a series
        (`last_sample`). Empty when the log can't say, and the page then draws no
        diagram: one with samples that may not belong there could be wrong."""
        definition = evidence["definition"]
        if definition is None:
            return []  # and nothing to fold them by
        selector, _ = chart_series(evidence)
        try:
            before = self._series.last_sample(selector, definition["lsn"])
        except LogMoved, LogRefused:
            return []
        window = lead_window(evidence, chart)
        lead = episode_chart(self._series, evidence, None, window, places={})["points"]
        return [p for p in (*lead, *chart["points"]) if before is None or p[0] > before]

    def newest(self) -> int | None:
        """The newest sample time the series log holds (None before any): the
        shard's data-time "now", where an open episode's chart ends."""
        return self._series.newest

    # The stream.

    def changes_after(self, position: Position) -> Event | None:
        """What a client at `position` lacks: None when it has everything, a
        `delta` of the entries after it, or a `reset` when they are not all
        kept (or `position` is not one of this audit's)."""
        with self._lock:
            view = self._explorer.view
            now = view.position
            if position == now:
                return None
            if position < self._base or position > now:
                return Event("reset", now, self._render_reset(view))
            missed: list[tuple[Row, ...]] = []
            # Newest first, back to the delta the client is inside of: a
            # reconnect costs what it missed, not every delta kept.
            for delta in reversed(self._deltas):
                missed.append(delta)
                if delta[0][0] <= position:
                    break
            rows = [row for delta in reversed(missed) for row in delta if row[0] > position]
            return Event("delta", now, self._render_delta(view, rows))

    def overdue_at(self, position: Position, seen: int) -> tuple[int, Event | None]:
        """The crossings a client at `position` has seen after this, and the event it lacks. One
        that ended counts as seen, or `follow` would spin; a client behind gets its delta first."""
        with self._lock:
            view, crossings = self._explorer.view, self._watch.crossings
            word = still_overdue(view, self._watch.overdue)
            if word is None or crossings == seen:
                return crossings, None
            if view.position != position:
                return seen, None
            return crossings, Event("overdue", position, self._render_overdue(view, word))

    def follow(
        self,
        after: Position | None,
        send: Callable[[Event | None], object],
        *,
        coalesce: float = COALESCE_S,
        keepalive: float = KEEPALIVE_S,
    ) -> None:
        """Send a client at `after` (now, with None) what it lacks, then each change,
        until `stop`. `send(None)` is a keepalive, every `keepalive` seconds
        of quiet: a client that went away is found by the write, whose error
        `send` raises, and which ends this.

        Coalescing: a change seen is sent `coalesce` seconds later, with
        whatever else came meanwhile, so a burst is one event, and two at
        most when it straddles a window. Options were sending at once and
        then at most one event per window (a burst over two polls becomes
        three events: the first at once, the rest at each window's end),
        or a delay after the first change (this): 250 ms more latency for a
        lone change, against fewer events in a burst. The catch-up on
        connect is sent at once: the client already waited.

        A client that reads slowly is not spaced out: once a send returns,
        what came during it is sent at once, as one event, since everything
        after the client's position goes in each. Its own slowness is its
        coalescing; a wait on top would only make it later. Options were
        enforcing the window after every send (a lagging client lags more)
        or this.

        The reader state is sent once the client caught up, on every connect,
        and each change of it after (module docstring); then `overdue`, if it is.
        """
        with self._lock:
            self._followers += 1
            position = self._explorer.view.position if after is None else after
            told = crossed = -1  # nothing told yet: the current state goes first
        try:
            while not self._halt.is_set():
                event = self.changes_after(position)
                if event is not None:
                    send(event)
                    position = event.position
                    continue
                with self._lock:
                    changes, state = self._reader_changes, self._reader()
                if changes != told:
                    send(Event("reader", position, self._render_reader(state)))
                    told = changes
                    continue
                crossed, overdue = self.overdue_at(position, crossed)
                if overdue is not None:
                    send(overdue)
                    continue

                # Defaults bind what this pass saw: the loop rebinds the names.
                def _moved(at: Position = position, seen: int = told, past: int = crossed) -> bool:
                    return (
                        self._halt.is_set()
                        or self._explorer.view.position != at
                        or self._reader_changes != seen
                        or self._watch.crossings != past
                    )

                with self._changed:
                    self._parked += 1
                    moved = self._changed.wait_for(_moved, keepalive)
                    self._parked -= 1
                if not moved:
                    send(None)
                else:
                    self._coalescing_wait(coalesce)
        finally:
            with self._lock:
                self._followers -= 1
