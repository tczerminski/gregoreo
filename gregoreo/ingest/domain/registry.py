import struct
from collections.abc import Mapping
from typing import Literal

from gregoreo.facts.domain.events import (
    DomainEvent,
    RetentionForced,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import (
    OutOfOrderSample,
    Sample,
    SampleConflict,
    Series,
    SeriesId,
    TooFarInFuture,
    TooOld,
)


class UnknownSeries(Exception):
    pass


class DuplicateSeries(Exception):
    pass


class SeriesRegistry:
    """Aggregate root: all series and their samples.
    `record` decides which events a command produces without changing state;
    `apply` is the only place state changes, used both live and on recovery.
    """

    def __init__(self) -> None:
        self._by_id: dict[SeriesId, Series] = {}
        self._by_labels: dict[Labels, Series] = {}
        # Inverted index for reads: label pair -> series having it, in id order
        # (a dict used as an ordered set). Updated only when a series is defined or dropped.
        #
        # Why: without it, latest(matcher) scanned every series, and the
        # polling baseline was charged for work no real TSDB does, flattering
        # push. Costs memory per label pair, and nothing per sample. Not
        # used by the write path (push routes per series, see the store).
        self._postings: dict[tuple[str, str], dict[SeriesId, None]] = {}
        # Newest sample time per series: what the out-of-order guard checks
        # (RecordScratchpad). Kept apart from the samples on purpose (docs/adr/0027):
        # after a restart from a snapshot, or once retention drops a series'
        # samples, the samples no longer say how far a series got, and a late
        # sample must still be refused. One int per series; a snapshot
        # carries the map, `restore_last_timestamps` takes it back.
        self._last: dict[SeriesId, int] = {}
        # One above the highest ID ever applied, dropped or not (docs/adr/0030).
        # Why a counter: options were max(_by_id) + 1, which forgets the IDs
        # of dropped series and hands the highest one out again (a late
        # Delivered or a snapshot naming it would then mean another series),
        # or this, which is also O(1) where max() was O(N) per batch.
        self._next_id = 1
        # Where the hot tail begins (H, the newest closed segment's start)
        # and the active segment (A), as LSNs: what each series' marks count
        # from (Series). Both 0 until the first roll: a log without segments
        # is all hot tail. docs/adr/0042, "Memory is the hot tail".
        self._hot = 0
        self._active = 0

    @property
    def next_id(self) -> int:
        """The ID the next new series gets; never one a series had."""
        return self._next_id

    def restore_next_id(self, next_id: int) -> None:
        """Take back a stored counter (the catalog's): it only moves forward.

        The counter may be above every defined ID, when the highest series
        were dropped, and no log of definitions shows that.
        """
        self._next_id = max(self._next_id, next_id)

    def get(self, labels: Labels) -> Series | None:
        return self._by_labels.get(labels)

    def labels(self) -> dict[SeriesId, Labels]:
        """Every defined series' labels, by ID."""
        return {sid: series.labels for sid, series in self._by_id.items()}

    def labels_of(self, series_id: SeriesId) -> Labels:
        """A defined series' labels; KeyError for one that isn't."""
        return self._by_id[series_id].labels

    def last_timestamp(self, series_id: SeriesId) -> int:
        """The newest sample time of a defined series (every series has one)."""
        return self._last[series_id]

    def last_timestamps(self) -> dict[SeriesId, int]:
        return dict(self._last)

    def restore_last_timestamps(self, timestamps: Mapping[SeriesId, int]) -> None:
        """Take back a snapshot's newest times; UnknownSeries for one not defined.

        A time only moves forward: the guard must never accept a sample
        older than one already seen, whichever of the two knew of it.
        """
        for series_id, timestamp in timestamps.items():
            if series_id not in self._by_id:
                raise UnknownSeries(f"newest time for undefined series {series_id}")
            self._last[series_id] = max(timestamp, self._last.get(series_id, timestamp))

    def _matching(self, matcher: Mapping[str, str]) -> list[SeriesId]:
        """Every series whose labels include `matcher` (exact pairs), in id order.

        Id order without sorting: postings and `_by_id` are filled as series
        are defined, and IDs only grow (`_next_id`), so insertion order is
        id order, also after drops (a dropped series leaves both; a series
        defined again gets a higher ID and goes last).
        """
        if not matcher:
            return list(self._by_id)
        postings = sorted((self._postings.get(pair, {}) for pair in matcher.items()), key=len)
        smallest, rest = postings[0], postings[1:]
        return [sid for sid in smallest if all(sid in p for p in rest)]

    def latest(
        self, matcher: Mapping[str, str], oldest: int | None = None
    ) -> list[tuple[SeriesId, Labels, Sample]]:
        """The newest sample of every series whose labels include `matcher`, in id order;
        with `oldest`, none older than it (kept as `evict_before(oldest)` would)."""
        out = []
        for sid in self._matching(matcher):
            series = self._by_id[sid]
            if series.samples and (oldest is None or series.samples[-1].timestamp >= oldest):
                out.append((sid, series.labels, series.samples[-1]))
        return out

    def select(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels]]:
        """Every series whose labels include `matcher`, in id order, sampled in RAM or not.

        What a drop selects (docs/adr/0030): the same matching as `latest`
        and as checks, but a series whose samples retention evicted from
        RAM is still a series, and still there to drop.
        """
        return [(sid, self._by_id[sid].labels) for sid in self._matching(matcher)]

    def record(self, labels: Labels, sample: Sample) -> list[DomainEvent]:
        """The events one sample produces; changes no state (see RecordScratchpad).

        `[]` for an exact duplicate (a retained sample with the same time and
        value, bit for bit): accepted, and nothing to write. A refusal raises
        (OutOfOrderSample, SampleConflict), never returns `[]`.
        """
        return self.scratchpad().record(labels, sample)

    def scratchpad(self, oldest: int | None = None, newest: int | None = None) -> RecordScratchpad:
        """Decide the events of several samples before any of them is applied.

        With bounds, a sample older than `oldest` or newer than `newest` is
        refused (TooOld, TooFarInFuture): the shard's retention window.
        """
        return RecordScratchpad(self, self._by_labels, self._last, oldest, newest)

    def evict_before(self, timestamp: int) -> None:
        """Drop every sample older than `timestamp` (retention, docs/adr/0029).

        Definitions stay, and so does each series' newest time: a series
        whose samples all aged out is still known, keeps its ID, and still
        refuses a sample older than one it had. O(series) per call, made once
        per segment roll, not per sample. Each series' marks move with the
        samples dropped (Series._drop_front).
        """
        for series in self._by_id.values():
            series.evict_before(timestamp)

    # --- eviction by position (docs/adr/0042, "Memory is the hot tail") ------
    #
    # Memory is the hot tail, the newest closed segment and the active one,
    # plus each series' newest sample: exactly what a restart that replays
    # from the hot tail holds, so live and restart decide every resend alike
    # (`_is_duplicate` searches what is held). Options for evicting a segment's
    # samples were time (a sample's time says nothing about its segment, and
    # a restart would hold other samples than live), the segment's own read
    # when it leaves (I/O on `ingest`'s one thread, remote once segments are cold), or
    # marks set at each roll (this): O(series) per roll, from memory.

    def roll(self, at: int) -> None:
        """A segment begins at `at`: the old active one is the newest closed, and
        each series drops the samples older than it, keeping its newest.

        Called live right after the log rolls, before retention runs, and on
        replay before the first entry at or past each segment's start but
        the first (`restore_newest`), or after the last entry for a start no
        entry reached (a segment with no event yet, right after a roll)."""
        for series in self._by_id.values():
            series.roll()
        self._hot, self._active = self._active, at

    def restore_newest(self, newest: Mapping[SeriesId, tuple[Sample, int]], at: int) -> None:
        """Replay reached its first segment, at `at`: each series in `newest` (that
        segment's snapshot, `Snapshot.newest_samples`) holds that sample alone,
        written at the LSN given, and its time is the series' newest; the hot
        tail starts at `at`. UnknownSeries, before anything changes, for a
        series not defined.

        Before any sample or roll is applied (RuntimeError otherwise): what
        the replay brings later lies at or after `at`. The segments before
        `at` are gone or not replayed, and of them a live registry holds only
        each series' newest (a roll keeps nothing else of them), so a restart
        holds the same.
        """
        # A raise, not an assert, so it holds under `python -O` too; a
        # RuntimeError because the caller, not the log, is wrong. Options were
        # documenting the rule alone (a seed made later in a replay would
        # silently replace what a series holds, and its marks would count
        # from a hot tail that already moved) or this.
        if self._active or any(series.samples for series in self._by_id.values()):
            raise RuntimeError("restore_newest must come before any sample or roll is applied")
        for series_id in newest:
            if series_id not in self._by_id:
                raise UnknownSeries(f"newest sample for undefined series {series_id}")
        for series_id, (sample, lsn) in newest.items():
            self._by_id[series_id].seed(sample, lsn)
            self._last[series_id] = sample.timestamp
        self._hot = self._active = at

    def newest_samples(self) -> dict[SeriesId, tuple[Sample, int]]:
        """Each series' newest held sample and the LSN it was written at, for a
        snapshot (`Snapshot.newest_samples`); a series holding none is left out."""
        return {
            series_id: (series.samples[-1], series.lsn)
            for series_id, series in self._by_id.items()
            if series.samples
        }

    def held_samples(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Every held sample of the series whose labels include `matcher`, series in id
        order, each in time order; a copy, so no caller reaches a `Series`."""
        return [
            (sid, self._by_id[sid].labels, sample)
            for sid in self._matching(matcher)
            for sample in self._by_id[sid].samples
        ]

    def apply(self, event: DomainEvent, lsn: int) -> None:
        """Apply an event written at `lsn`: the only place state changes."""
        match event:
            case SeriesDefined(series_id, labels):
                if series_id in self._by_id or labels in self._by_labels:
                    raise DuplicateSeries(f"series {series_id} {labels} already defined")
                # Below the counter: an ID some series had, perhaps dropped
                # since. IDs are never reused (docs/adr/0030): a Delivered,
                # a snapshot or a reader holding the old ID would otherwise
                # mean another series. RecordScratchpad never does this, so only a
                # log that contradicts itself gets here; recovery refuses it
                # first, as corruption (LogReader).
                if series_id < self._next_id:
                    raise DuplicateSeries(f"series {series_id}: ID handed out before")
                series = Series(series_id, labels)
                self._by_id[series_id] = series
                self._by_labels[labels] = series
                for pair in labels.pairs:
                    self._postings.setdefault(pair, {})[series_id] = None
                self._next_id = max(self._next_id, series_id + 1)
            case SampleAppended(series_id, sample):
                known = self._by_id.get(series_id)
                if known is None:
                    raise UnknownSeries(f"sample for undefined series {series_id}")
                known.append(sample, lsn)
                self._last[series_id] = sample.timestamp
            case RetentionForced(_, end, _, _):
                # Every held sample written below `end` goes with the deleted
                # segment, live and on replay alike: the fact is dispatched
                # both ways, so a restart past it holds what live holds.
                # The newest times (the out-of-order guard's) stay.
                for series in self._by_id.values():
                    series.forget(end, self._hot)
            case SeriesDropped(series_ids):
                # All or nothing: a drop naming one unknown series changes none.
                for series_id in series_ids:
                    if series_id not in self._by_id:
                        raise UnknownSeries(f"drop of undefined series {series_id}")
                for series_id in series_ids:
                    series = self._by_id.pop(series_id)
                    del self._by_labels[series.labels]
                    # A series defined and never sampled has no newest time yet.
                    self._last.pop(series_id, None)
                    for pair in series.labels.pairs:
                        postings = self._postings[pair]
                        del postings[series_id]
                        if not postings:
                            # A pair no series has is not kept: churn (pods that
                            # come and go) would grow the index without bound.
                            del self._postings[pair]
            case _:
                pass  # deliveries, definitions, scraping and problem facts hold no series


class RecordScratchpad:
    """Decides the events of a batch of samples without changing the registry.

    The registry only changes in `apply`, after the events are durable. A
    batch is written as a whole before anything is applied, so deciding its
    second sample must already see what its first one would do: a new series
    defined earlier in the batch, a later timestamp for a series that already
    got one. This keeps those effects on the side, in the scratchpad.

    `undo` takes back the last `record`, for a sample the log then refuses to
    encode (labels too long): it must not leave a definition behind that later
    samples of the batch would refer to.
    """

    def __init__(
        self,
        registry: SeriesRegistry,
        by_labels: Mapping[Labels, Series],
        last: Mapping[SeriesId, int],
        oldest: int | None,
        newest: int | None,
    ) -> None:
        # The registry's own maps, read-only here. Options were its public
        # `get` and `last_timestamp` (a call more, twice per sample) or this.
        self._registry = registry
        self._registry_by_labels = by_labels
        self._registry_last = last
        self._oldest, self._newest = oldest, newest
        self._new: dict[Labels, SeriesId] = {}  # series defined in this batch
        self._last: dict[SeriesId, int] = {}  # newest timestamp per series in this batch
        # The value of every sample recorded in this batch, by (series, time):
        # a retry inside one request (or a batch that repeats a sample) is a
        # duplicate of a sample not yet in the registry. Kept per sample, not
        # only per series' newest, for the same reason `Series.value_at`
        # searches every retained one (see `record`).
        self._values: dict[tuple[SeriesId, int], float] = {}
        self._next_id: int | None = None
        self._undo: (
            tuple[Literal["sample"], SeriesId, int | None, int]
            | tuple[Literal["new"], Labels, SeriesId, int]
            | None
        ) = None

    def record(self, labels: Labels, sample: Sample) -> list[DomainEvent]:
        # Bounds first, before a new series is defined for a sample refused.
        if self._oldest is not None and sample.timestamp < self._oldest:
            raise TooOld(f"sample at {sample.timestamp} is older than {self._oldest}")
        if self._newest is not None and sample.timestamp > self._newest:
            raise TooFarInFuture(f"sample at {sample.timestamp} is after {self._newest}")
        series = self._registry_by_labels.get(labels)
        if series is not None or labels in self._new:
            series_id = series.id if series is not None else self._new[labels]
            # This batch's newest time, else the registry's (not its newest
            # sample: see SeriesRegistry._last). A series has one either way.
            last = self._last.get(series_id)
            if last is None:
                last = self._registry_last[series_id]
            if sample.timestamp <= last:
                # Defined here, not at the top: only a sample not after its
                # series' last time pays for the closures, never one in order.
                def _is_duplicate() -> bool:
                    """True if `sample` was already written as is; SampleConflict if with
                    another value.

                    False if its series has no sample at that time, in this batch or
                    retained: then it is out of order, as before.
                    """
                    # Why any retained time, not only the newest (docs/adr/0033,
                    # "Idempotent retries"): Prometheus resends a batch it got no 2xx
                    # for, and a queue that is behind sends up to max_samples_per_send
                    # (2000) samples covering several scrapes, so a resent batch holds
                    # several times of one series. Comparing with the newest alone would
                    # refuse all the others as out of order: a 400, and Prometheus counts
                    # the batch as failed. Options were: refuse (today, a 400 per retry);
                    # accept a duplicate by time alone (a different value at that time
                    # would vanish silently); or this, accept it only with the same value,
                    # and refuse a different one as a conflict, naming both.
                    #
                    # This batch first: a sample recorded earlier in it is not in the
                    # registry yet. Then the held samples: the hot tail and each series'
                    # newest (SeriesRegistry.roll). A series keeps its newest time
                    # (SeriesRegistry._last) past its samples, so a resend of a sample no
                    # longer held is out of order, not a duplicate: it can no longer be
                    # told from a late one. That is a sample past the TTL, one whose
                    # segment retention deleted, and, since eviction is by position, one
                    # older than the hot tail's start other than the series' newest
                    # (docs/adr/0042, "The behaviour that changes for users": refused,
                    # a 400, where it was a duplicate while every retained sample was
                    # held). Options were holding every retained sample (memory growing
                    # with the TTL, and a restart from the hot tail holding less than
                    # live, so the two decided differently) or this: live and restart
                    # hold the same, so they decide the same, and Prometheus and vmagent
                    # resend within minutes, which the hot tail covers.
                    key = (series_id, sample.timestamp)
                    if key in self._values:
                        stored: float | None = self._values[key]
                    elif series is not None:
                        stored = series.value_at(sample.timestamp)
                    else:
                        stored = None
                    if stored is None:
                        return False
                    # Bit for bit, not ==: a NaN is never == itself, and Prometheus marks
                    # staleness with one NaN payload (0x7ff0000000000002) that must not
                    # match another NaN; and 0.0 == -0.0, but they are different samples.
                    if _bits(stored) == _bits(sample.value):
                        return True
                    raise SampleConflict(
                        f"series {series_id}: sample at {sample.timestamp} is {sample.value!r}, "
                        f"but {stored!r} is already written there"
                    )

                def _bits(value: float) -> bytes:
                    return struct.pack("<d", value)

                if _is_duplicate():
                    # Nothing to undo: a duplicate changed nothing here, and
                    # the store doesn't encode it (it has no events).
                    self._undo = None
                    return []
                raise OutOfOrderSample(
                    f"series {series_id}: sample at {sample.timestamp} is not after {last}"
                )
            self._undo = ("sample", series_id, self._last.get(series_id), sample.timestamp)
            self._last[series_id] = sample.timestamp
            self._values[series_id, sample.timestamp] = sample.value
            return [SampleAppended(series_id, sample)]
        if self._next_id is None:
            # The registry's counter, which survives drops: IDs are never
            # reused because of it (docs/adr/0030).
            self._next_id = self._registry.next_id
        series_id = SeriesId(self._next_id)
        self._next_id += 1
        self._new[labels] = series_id
        self._last[series_id] = sample.timestamp
        self._values[series_id, sample.timestamp] = sample.value
        self._undo = ("new", labels, series_id, sample.timestamp)
        return [SeriesDefined(series_id, labels), SampleAppended(series_id, sample)]

    def series_id(self, labels: Labels) -> SeriesId | None:
        """The series with these labels, the registry's or one this batch defines so
        far; None for none. The definition of an undone `record` is not one."""
        series = self._registry_by_labels.get(labels)
        return self._new.get(labels) if series is None else series.id

    def undo(self) -> None:
        """Take back the last `record`."""
        match self._undo:
            case ("sample", series_id, previous, timestamp):
                if previous is None:
                    del self._last[series_id]
                else:
                    self._last[series_id] = previous
                del self._values[series_id, timestamp]
            case ("new", labels, series_id, timestamp):
                del self._new[labels]
                del self._last[series_id]
                del self._values[series_id, timestamp]
                self._next_id = series_id  # it was the last one handed out
            # `_undo` only ever holds the two shapes above or None, so the
            # match never falls through; coverage counts that as a branch.
            case None:  # pragma: no branch (the two shapes and None are every case)
                raise RuntimeError("nothing to undo")
        self._undo = None
