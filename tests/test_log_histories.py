"""Random histories of a log, each step held to a model that never asks gregoreo.

A history mixes what the other tests take one or two at a time: batches, rolls,
compactions left open over other steps, series dropped by hand and past the TTL,
segments deleted by age and by size, catalog generations, restarts that read the
hot tail or the whole log, and a process killed inside any of these, or inside the
start after it. After each step four answers agree: the log `ingest` holds, a
`LogReader` opened afresh beside it as `query` and `verify` open one (read-only,
local and full), and the model (`Model`).

The model is the reason for the file. The equivalence machines compare two
gregoreo stores, so a fault both share passes them. Here the events of the log are
predicted, in order, from what was sent, the TTL and the names of the files in the
directory: a name says where a segment starts, so the test knows which one took
each event, and a file that is gone says which events are.

Seeded, not drawn by Hypothesis: the test has to reach certain cases together
(`_REACHED`), and only fixed runs let that be asserted. The cost is no shrinking:
a failure names its seed and lists its steps, and `_history(seed, ...)` runs it
again. The deep profile runs more seeds.
"""

import copy
import os
import random
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import override

from gregoreo import ingest
from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    OperatorDropEntry,
    RetentionEntry,
    SegmentCompactedEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import CatalogDrop
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.disk_faults import Unsynced
from tests.hypothesis_profiles import examples
from tests.stores import locked_reader, read_segment, with_log, writer_of

HOSTS = "abcde"
EVER = 2**62

# An event as the model says it: what happened, then to what.
#   ("defined", series ID, host)    ("sample", series ID, time, value)
#   ("dropped", series IDs)         ("deleted", segment)    ("compacted", segment)
type Event = tuple[object, ...]


def _labels(host: str) -> dict[str, str]:
    return {"__name__": "cpu", "host": host}


# --- the process that is killed ---------------------------------------------------


class Mortal(Unsynced):
    """The real calls of a process that can be killed at the n-th call that changes
    a file: before it, or after it (a write, half done). Nothing written is lost, as
    after `kill -9`; what a power cut loses is CachingOps' (tests/disk_faults.py),
    so no call syncs here.

    It also weighs the directory at each segment's delete, for the disk limit:
    `decided_at`, by the segment's start, the bytes there were before the fact of the
    deletion, which is the last record written before it but for the audit's; `left_at`,
    the bytes there were after the last delete."""

    class Killed(OSError):
        """The process ended at this call."""

    def __init__(self, root: Path) -> None:
        self._root = root
        self._audit = -1
        self._last_record = 0
        self.decided_at: dict[int, int] = {}
        self.left_at = 0
        self._until: int | None = None
        self._torn = False
        self.dead = False

    def kill_at(self, n: int | None, *, torn: bool = False) -> None:
        """None: not at all."""
        self._until, self._torn = n, torn

    def _dies(self) -> bool:
        """Whether the process dies once this call had its effect; raises if before."""
        if not self.dead and self._until is not None:
            self._until -= 1
            self.dead = self._until == 0
            if self.dead and self._torn:
                return True
        if self.dead:
            raise Mortal.Killed
        return False

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        dies = bool(flags & os.O_CREAT) and self._dies()
        try:
            fd = super().open(path, flags, mode)
        except FileExistsError:
            # The log opens a file that is there after this refusal: dead, it does not.
            if dies:
                raise Mortal.Killed from None
            raise
        if dies:
            super().close(fd)
            raise Mortal.Killed
        if Path(path).name == AUDIT:
            self._audit = fd
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        if self._dies():
            super().write(fd, data[: len(data) // 2])
            raise Mortal.Killed
        if fd != self._audit:
            self._last_record = len(data)
        return super().write(fd, data)

    @override
    def truncate(self, fd: int, size: int) -> None:
        dies = self._dies()
        super().truncate(fd, size)
        if dies:
            raise Mortal.Killed

    @override
    def unlink(self, path: str | os.PathLike[str]) -> None:
        dies = self._dies()
        name = Path(path)
        if name.parent.name == "wal":
            start, counted = int(name.stem), Files(self._root).counted
            # Its open `.col` goes first, if it has one: only then was it decided.
            self.decided_at.setdefault(start, counted - self._last_record)
            self.left_at = counted - name.stat().st_size
        super().unlink(path)
        if dies:
            raise Mortal.Killed


# --- the model ----------------------------------------------------------------------


class Files:
    """The directory's listing: each segment's forms by its start, every size, and
    `counted`, the bytes the disk limit counts: every file's but the audit's."""

    def __init__(self, root: Path) -> None:
        self.sizes = {
            str(path.relative_to(root)): path.stat().st_size
            for path in root.rglob("*")
            if path.is_file()
        }
        self.counted = sum(size for name, size in self.sizes.items() if name != AUDIT)
        self.forms: dict[int, set[str]] = {}
        for name in sorted(self.sizes):
            if name.startswith("wal/"):
                self.forms.setdefault(int(name[4:-4]), set()).add(name[-3:])


class Model:
    """What the log holds, by the test's own account: the events each segment took,
    those of deleted segments too, as only the files say which are left."""

    def __init__(self, ttl: int, limit: int | None) -> None:
        self.ttl, self.limit = ttl, limit
        self.now = 1_000
        self.segments: dict[int, list[Event]] = {0: []}
        self.live: dict[int, str] = {}  # series ID -> host
        self.newest: dict[int, int] = {}  # of the live ones
        self.given = 0  # the highest series ID given: none is given twice
        self.left: set[object] = set()  # the drops the last whole roll took from the catalog

    @property
    def active(self) -> int:
        return max(self.segments)

    def facts(self, *kinds: str) -> list[Event]:
        return [e for events in self.segments.values() for e in events if e[0] in kinds]

    def named(self, kind: str) -> set[object]:
        """The segments a fact of this kind names."""
        return {segment for _, segment in self.facts(kind)}

    def batch(self, samples: Iterable[tuple[str, float]]) -> list[Event]:
        """The events of a batch at `now`; a host with no live series gets a new one."""
        ids = {host: sid for sid, host in self.live.items()}
        given, events = self.given, list[Event]()
        for host, value in samples:
            if host not in ids:
                given += 1
                ids[host] = given
                events.append(("defined", given, host))
            events.append(("sample", ids[host], self.now, value))
        return events

    def write(self, events: Iterable[Event]) -> None:
        """`events` go to the active segment."""
        for event in events:
            self.segments[self.active].append(event)
            match event:
                case ("defined", int(sid), str(host)):
                    self.live[sid], self.given = host, sid
                case ("sample", int(sid), int(t), _):
                    self.newest[sid] = t
                case ("dropped", tuple(ids)):
                    for sid in ids:
                        del self.live[sid], self.newest[sid]
                case _:
                    assert event[0] in {"deleted", "compacted"}  # no series changed

    def closed(self) -> list[int]:
        """The closed segments no fact deleted, oldest first."""
        return [s for s in sorted(self.segments)[:-1] if s not in self.named("deleted")]

    def taken(self, segment: int) -> list[tuple[int, int, float]]:
        """The samples segment `segment` took: series ID, time, value."""
        samples = list[tuple[int, int, float]]()
        for event in self.segments[segment]:
            match event:
                case ("sample", int(sid), int(t), float(value)):
                    samples.append((sid, t, value))
                case _:
                    assert event[0] != "sample"
        return samples

    def newest_in(self, segment: int) -> int | None:
        return max((t for _, t, _ in self.taken(segment)), default=None)

    def stale(self) -> list[Event]:
        """The drop a roll now writes, for the series past the TTL."""
        ids = tuple(sorted(s for s, t in self.newest.items() if t < self.now - self.ttl))
        return [("dropped", ids)] if ids else []

    def roll(self, start: int, deleted: int, *, dropped: bool = True) -> None:
        """A roll at `start` whose retention deleted the `deleted` oldest segments."""
        self.segments[start] = []
        self.write([("deleted", s) for s in self.closed()[:deleted]])
        self.write(self.stale() if dropped else [])

    def past_the_ttl(self) -> int:
        """How many of the oldest closed segments the TTL deletes at a roll now: never the
        newest closed one, which is the hot tail's."""
        for i, segment in enumerate(closed := self.closed()[:-1]):
            newest = self.newest_in(segment)
            if newest is not None and newest >= self.now - self.ttl:
                return i
        return len(closed)

    def compactable(self) -> int | None:
        done = self.named("compacted")
        return next((s for s in self.closed()[:-1] if s not in done), None)

    # What the log answers.

    def retained(self, files: Files) -> list[int]:
        """The segments there are; the start of one a roll never finished is not among
        them (`segments` has only those that began)."""
        return [s for s in sorted(self.segments) if s in files.forms]

    def catalog(self, left: set[object]) -> list[Event]:
        """The definitions and drops ever written, without the drops `left` and the
        definitions of their series."""
        gone = {sid for ids in left if isinstance(ids, tuple) for sid in ids}
        return [
            e
            for e in self.facts("defined", "dropped")
            if (e[1] not in gone if e[0] == "defined" else e[1] not in left)
        ]

    def may_leave(self) -> set[object]:
        """The drops of deleted segments: no segment left holds a record of their series."""
        deleted = self.named("deleted")
        return {
            e[1]
            for s, events in self.segments.items()
            if s in deleted
            for e in events
            if e[0] == "dropped"
        }

    def replay(self, starts: Sequence[int]) -> list[Event]:
        """What a replay of the segments `starts` gives: first the definitions below
        them of the series still live there, which the catalog keeps."""
        below = [e for s in sorted(self.segments) if s < starts[0] for e in self.segments[s]]
        gone = {
            sid
            for kind, ids, *_ in below
            if kind == "dropped" and isinstance(ids, tuple)
            for sid in ids
        }
        kept = [e for e in below if e[0] == "defined" and e[1] not in gone]
        return kept + [e for s in starts for e in self.segments[s]]

    def newest_below(self, start: int) -> dict[int, int]:
        """Each live series' newest sample time where segment `start` begins: what its
        snapshot holds."""
        before = Model(self.ttl, self.limit)
        for segment in sorted(s for s in self.segments if s < start):
            before.write(self.segments[segment])
        return before.newest

    def samples(self, starts: Sequence[int]) -> list[tuple[int, int, float]]:
        """As `read_series` orders them: by segment, then by series, then by time."""
        return [s for start in starts for s in sorted(self.taken(start), key=lambda s: s[0])]


# --- what gregoreo answers, in the model's words -------------------------------------


def _events(recorded: Iterable[Recorded[DomainEvent]]) -> list[Event]:
    def plain(event: DomainEvent) -> Iterator[Event]:
        match event:
            case SeriesDefined(sid, labels):
                yield "defined", sid, dict(labels.pairs)["host"]
            case SampleAppended(sid, sample):
                yield "sample", sid, sample.timestamp, sample.value
            case SeriesDropped():
                yield "dropped", event.series_ids
            case RetentionForced():
                yield "deleted", event.start
            case SegmentCompacted():
                yield "compacted", event.start
            case _:
                raise AssertionError(f"no history writes {event}")

    return [e for r in recorded for e in plain(r.event)]


class History:
    """One directory's life under one seed."""

    def __init__(self, seed: int, root: Path, reached: Counter[str]) -> None:
        self.rng = random.Random(seed)
        self.root, self.reached = root, reached
        self.size = self.rng.choice([150, 250, 400])
        ttl = self.rng.choice([15_000, 40_000, 10_000_000])
        self.model = Model(ttl, self.rng.choice([None, 1_000, 4_000, 8_000]))
        # The open compaction: its segment, the records not written yet, its hash.
        self.job: tuple[int, list[tuple[int, bytes]], bytes] | None = None
        self.unread: set[int] = set()  # what the last start skipped, and nothing read
        self.steps: list[str] = []
        self._start()

    # The process.

    def _start(self, *, kill: tuple[int, bool] | None = None, full_read: bool = False) -> None:
        self.ops = Mortal(self.root)
        self.medium = DiskMedium(self.root, base_of, ops=self.ops)
        if kill is not None:
            self.ops.kill_at(kill[0], torn=kill[1])
        log = LogWriter(
            self.medium,
            self.size,
            new_log_id=lambda: bytes(16),
            new_reader=locked_reader(full_read=full_read),
        )
        try:
            store = ingest.open_store_over(
                log,
                (),
                None,
                lambda: self.model.now,
                retention=Retention(self.model.ttl, max_disk_bytes=self.model.limit),
                scrapers=None,
            )
        except BaseException:
            self.medium.close()
            raise
        self.ops.kill_at(None)
        self.store = with_log(store, log, self.medium)
        # One above the highest ID given, also when that series has left the catalog since
        # and only the generation's header knows it. A history seldom starts again after
        # a second generation without it: tests/test_drop_series.py holds that one.
        assert log.next_series_id() == (self.model.given + 1 if self.model.given else 0)
        self.unread = {s.start for s in log.segments()} - {*log.replay_starts()}

    def _drawn_kill(self, most: int) -> tuple[int, bool]:
        """At which changing call the process is killed, and whether after its effect."""
        return self.rng.randint(1, most), self.rng.random() < 0.5

    def _stop(self) -> None:
        self.store.close()
        self.medium.close()
        self.job = None

    def close(self) -> None:
        self._stop()

    # The steps.

    def step(self) -> None:
        kinds = {"batch": 12, "quiet": 2, "drop": 2, "compact": 4, "restart": 1}
        kind = self.rng.choices([*kinds], [*kinds.values()])[0]
        kill = self._drawn_kill(14) if self.rng.random() < 0.15 else None
        self.steps.append(f"{kind} {kill}")
        if kind == "restart":
            self._restart(kill)
        elif kind == "compact":
            self._compact(kill)
        else:
            self._write(kind, kill)
        self._check()

    def _write(self, kind: str, kill: tuple[int, bool] | None) -> None:
        model = self.model
        if kind == "drop":
            if not model.live:
                return
            sid = self.rng.choice(sorted(model.live))
            host = model.live[sid]
            self._act(
                [("dropped", (sid,))], kill, lambda: self.store.drop_series(_labels(host), "")
            )
            return
        # A quiet shard: the next roll finds series, and segments, past the TTL.
        model.now += 25_000 if kind == "quiet" else self.rng.choice([500, 1_000, 2_000, 6_000])
        hosts = [h for h in HOSTS if self.rng.random() < 0.6] or ["a"]
        samples = [(h, float(self.rng.randrange(100))) for h in hosts]
        batch = [(_labels(h), model.now, v) for h, v in samples]
        self._act(model.batch(samples), kill, lambda: self.store.append_batch(batch))

    def _compact(self, kill: tuple[int, bool] | None) -> None:
        """Begin a compaction or go on with the open one, and leave it there, commit it or
        abort it."""
        begins = self.job is None
        if self.job is None:
            start = self.store.compactable()
            assert start == self.model.compactable()
            if start is None:
                return
            # As the builder's child does: the file read by its name, past the log.
            built = compacted.build(self.store.log_id, start, read_segment(self.medium, start))
            self.job = start, list(built.records), built.physical_hash
        start, records, physical_hash = self.job
        how = self.rng.choice(["leave", "leave", "commit", "commit", "commit", "abort"])
        n = self.rng.randint(0, len(records)) if how == "leave" else len(records)
        self.job = (start, records[n:], physical_hash) if how == "leave" else None

        def work() -> None:
            assert not begins or self.store.compaction_begin(start)
            if how == "abort":
                self.store.compaction_abort(start)
                return
            # No empty slice after the last record: the builder sends none.
            assert not records[:n] or self.store.compaction_write(start, records[:n])
            assert how == "leave" or self.store.compaction_commit(start, physical_hash)

        self._act([("compacted", start)] if how == "commit" else [], kill, work)
        self.reached[f"compaction: {how}"] += 1

    def _restart(self, kill: tuple[int, bool] | None) -> None:
        self.reached["restart under an open compaction"] += self.job is not None
        self._stop()
        self._recover(kill)

    def _recover(self, kill: tuple[int, bool] | None) -> None:
        """Start again; a start that is killed changed no answer, and the next goes on."""
        while kill is not None:
            try:
                self._start(kill=kill)
            except Mortal.Killed:
                self.reached["killed in a start"] += 1
                self._check_readers()
                kill = self._drawn_kill(4) if self.rng.random() < 0.5 else None
            else:
                return  # it made fewer calls
        full_read = self.rng.random() < 0.3
        self._start(full_read=full_read)
        self.reached["full-read start" if full_read else "local start"] += 1

    def _act(
        self, own: list[Event], kill: tuple[int, bool] | None, work: Callable[[], object]
    ) -> None:
        """`work`, which writes the events `own` and may then roll; or part of it, if
        the process is killed."""
        if kill is not None:
            self.ops.kill_at(kill[0], torn=kill[1])
        self.ops.decided_at.clear()
        try:
            work()
        except Mortal.Killed:
            self._stop()
            self._find_what_was_written(own)
            self._recover(self._drawn_kill(4) if self.rng.random() < 0.3 else None)
            return
        self.ops.kill_at(None)
        model = self.model
        model.write(own)
        files = Files(self.root)
        if (start := max(files.forms)) == model.active:
            return
        closed = [*model.closed(), model.active]
        gone = [s for s in closed if s not in files.forms]
        assert gone == closed[: len(gone)], "not the oldest"
        self.reached["roll"] += 1
        self.reached["deleted a segment never read"] += len(self.unread & {*gone})
        self.reached["deleted a .col"] += len(model.named("compacted") & {*gone})
        stale = model.stale()
        self.reached["series past the TTL"] += len(stale)
        before = copy.deepcopy(model)
        model.roll(start, len(gone))
        model.left = model.may_leave()
        before.segments[start] = []
        by_age = before.past_the_ttl()
        self.reached["deleted by age"] += by_age
        self.reached["deleted the newest closed"] += len(gone) == len(closed)
        self.reached["deleted by size"] += len(gone) - by_age
        assert len(gone) >= by_age
        if model.limit is None:
            assert len(gone) == by_age, "a segment within the TTL went"
        else:
            # Each one more was decided over the limit, and it was enough. The drop past
            # the TTL is written after the last delete, so it may go over again.
            for segment in gone[by_age:]:
                assert self.ops.decided_at[segment] > model.limit, "deleted within the limit"
            if gone or not stale:
                left = self.ops.left_at if gone else files.counted
                assert left <= model.limit or len(gone) == len(closed), "still over the limit"
                self.reached["left within the limit"] += left <= model.limit
        if self.job is not None and self.job[0] in gone:
            assert not self.store.compaction_write(self.job[0], [])
            self.job = None
            self.reached["deleted under an open compaction"] += 1

    def _find_what_was_written(self, own: list[Event]) -> None:
        """Which part of the killed step the log holds: the model becomes the one that
        fits, of those the step's order allows. Its own events, which are one record;
        the roll; each deletion's fact, oldest first; the drop past the TTL."""
        files = Files(self.root)
        wrote = copy.deepcopy(self.model)
        wrote.write(own)
        allowed = [self.model, wrote] if own else [self.model]
        if (start := max(files.forms)) != self.model.active:
            # A roll begins once the step's record is whole: beside a newer segment's
            # file, finished or not, a log without that record has lost it.
            allowed = [wrote]
            for deleted in range(len(wrote.closed()) + 2):
                for dropped in (False, True):
                    model = copy.deepcopy(wrote)
                    model.roll(start, deleted, dropped=dropped)
                    allowed.append(model)
        events, starts = self._read_full()
        fit = [m for m in allowed if m.retained(files) == starts and m.replay(starts) == events]
        assert fit, f"no part of the step leaves {events[-8:]} in {starts}"
        written, self.model = bool(own) and fit[0] is not self.model, fit[0]
        self.reached["killed with the step's record written"] += written
        both = [s for s, forms in files.forms.items() if len(forms) > 1]
        self.reached["killed between a fact and its delete"] += bool(
            {*files.forms} & self.model.named("deleted") or {*both} & self.model.named("compacted")
        )
        self.reached["killed in a roll"] += start not in self.model.segments
        self._check_readers()

    # What is held to the model.

    def _read_full(self) -> tuple[list[Event], list[int]]:
        with DiskMedium(self.root, base_of, read_only=True) as medium:
            log = LogReader(medium, full_read=True)
            try:
                return _events(log.recover()[1]), log.replay_starts()
            finally:
                log.close()

    def _check_manifest(self, manifest: Iterable[ManifestEntry], files: Files) -> None:
        model, done = self.model, self.model.named("compacted")
        assert [(e.start, e.newest_timestamp, e.compacted, e.size) for e in manifest] == [
            (
                s,
                model.newest_in(s),
                s in done,
                files.sizes[f"wal/{s:020d}.{'col' if s in done else 'seg'}"],
            )
            for s in model.closed()
        ]

    def _check_audit(self, entries: Iterable[AuditEntry], *, behind: int) -> None:
        """Every fact but the data's, in order; at most `behind` of the last not there.
        A drop is compared by its count, which is all the audit keeps of one past the TTL."""

        def plain(entry: AuditEntry) -> Event:
            match entry:
                case RetentionEntry(_, forced):
                    return "deleted", forced.start
                case SegmentCompactedEntry(_, fact):
                    return "compacted", fact.start
                case TTLDropEntry():
                    return "dropped", entry.count
                case OperatorDropEntry():
                    return "dropped", len(entry.labels)
                case _:
                    raise AssertionError(f"no history audits {entry}")

        expected = [
            (kind, len(what)) if isinstance(what, tuple) else (kind, what)
            for kind, what in self.model.facts("deleted", "dropped", "compacted")
        ]
        got = [plain(e) for e in entries]
        assert got == expected[: len(got)]
        assert len(got) >= len(expected) - behind

    def _check_catalog(self, entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]]) -> None:
        """The catalog holds each series until the roll that deletes its drop, no longer.
        A roll killed in between may have left them, to the next one."""
        got: list[Event] = [
            ("defined", e.series_id, dict(e.labels.pairs)["host"])
            if isinstance(e, SeriesDefined)
            else ("dropped", e.series_ids)
            for _, e in entries
        ]
        model = self.model
        assert got in (model.catalog(model.left), model.catalog(model.may_leave()))
        self.reached["a series left the catalog"] += len(got) < len(model.catalog(set()))

    def _check_readers(self, *, behind: int = 1) -> None:
        """A reader opened now, beside a writer or after a killed one, answers as the model."""
        model, files = self.model, Files(self.root)
        starts = model.retained(files)
        for full_read in (False, True):
            replayed = starts if full_read else starts[-2:]
            with DiskMedium(self.root, base_of, read_only=True) as medium:
                log = LogReader(medium, full_read=full_read)
                try:
                    snapshot, events = log.recover()
                    assert _events(events) == model.replay(replayed)
                    assert log.replay_starts() == replayed
                    assert snapshot.last_timestamps == model.newest_below(starts[-1])
                    first = log.first_snapshot()
                    assert first.last_timestamps == model.newest_below(replayed[0])
                    self._check_manifest(log.manifest(), files)
                    self._check_audit(log.read_audit(), behind=behind)
                    assert log.gone() == {}
                    if behind == 0:
                        self._check_catalog(log.catalog_entries())
                    # The segments a local read skipped are read here, on asking.
                    assert _events(log.replay(0)) == model.replay(starts)
                    ids = range(1, model.given + 1)
                    assert [*log.read_series(ids, 0, EVER)] == model.samples(starts)
                finally:
                    log.close()

    def _check(self) -> None:
        """Between two steps: the files, the live log and store, and the readers."""
        model, files = self.model, Files(self.root)
        starts, done = model.retained(files), model.named("compacted")
        assert starts == [*model.closed(), model.active]
        forms = {s: {".col" if s in done else ".seg"} for s in starts}
        if self.job is not None:
            forms[self.job[0]].add(".col")
        assert files.forms == {s: {form[1:] for form in both} for s, both in forms.items()}
        assert sum(name.endswith(".catalog") for name in files.sizes) == 1
        log = writer_of(self.store)
        assert [(s.start, s.newest_timestamp, s.compacted) for s in log.segments()] == [
            (s, model.newest_in(s), s in done) for s in starts
        ]
        self._check_manifest(log.manifest(), files)
        self._check_audit(log.read_audit(), behind=0)
        oldest = model.now - model.ttl
        samples = [
            (sid, t, v) for sid, t, v in model.samples(starts) if sid in model.live and t >= oldest
        ]
        latest = {sid: (t, v) for sid, t, v in samples}
        got = [(sid, labels, (s.timestamp, s.value)) for sid, labels, s in self.store.latest({})]
        assert got == [
            (sid, Labels.of(_labels(model.live[sid])), latest[sid]) for sid in sorted(latest)
        ]
        # Not at every step: these read every segment, and what a start left unread
        # must also be met unread, by retention and by a compaction.
        if self.rng.random() < 0.3:
            assert _events(log.replay(0)) == model.replay(starts)
            rows = self.store.read_series({}, 0, EVER)
            assert [(sid, s.timestamp, s.value) for sid, _, s in rows] == samples
            self.unread = set()
        self._check_readers(behind=0)
        self.reached["a segment never read"] += bool(self.unread)
        self.reached["a later catalog generation"] += f"series.{0:020d}.catalog" not in files.sizes


# What the histories are for: each must have been reached, or they prove less than
# they say. Counted over all the seeds; `_history` prints none of it.
_REACHED = {
    "roll",
    "deleted by age",
    "deleted by size",
    "left within the limit",
    "deleted the newest closed",
    "deleted a .col",
    "a segment never read",
    "deleted a segment never read",
    "deleted under an open compaction",
    "series past the TTL",
    "a later catalog generation",
    "a series left the catalog",
    "compaction: commit",
    "compaction: abort",
    "compaction: leave",
    "restart under an open compaction",
    "local start",
    "full-read start",
    "killed with the step's record written",
    "killed in a roll",
    "killed between a fact and its delete",
    "killed in a start",
}


def _history(seed: int, root: Path, reached: Counter[str]) -> None:
    root.mkdir()
    history = History(seed, root, reached)
    try:
        for _ in range(45):
            history.step()
    except BaseException as error:
        error.add_note(f"seed {seed}, its steps (kind, kill): {'; '.join(history.steps)}")
        raise
    finally:
        history.close()


def test_a_random_history_answers_as_its_model_after_every_step(tmp_path: Path) -> None:
    reached: Counter[str] = Counter()
    for seed in range(examples(30)):
        _history(seed, tmp_path / str(seed), reached)
    assert {what for what in _REACHED if not reached[what]} == set(), reached
