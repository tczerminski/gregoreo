"""The rules a log obeys, held by what reads it and by the live append.

As a log is read: its series' lives (`Lineage`), the succession of its
scraping leaders and its definitions in force (`Succession`), and the definitions
its facts cite (`CitedDefinitions`), hold what it has said so far and refuse
the event, or the snapshot, that contradicts it; `check_leader_changes` asks each
record alone for the sample behind a leader change. As it is read and as it is
written: `manifest_refusal` says which fact may change the manifest, and `advance`
makes the change. None of them reads a file.
"""

from collections.abc import Mapping, Sequence
from dataclasses import replace

from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    DomainEvent,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.bundle import ReportedEvent
from gregoreo.facts.domain.checks.definition import DEFINED
from gregoreo.facts.domain.scraping import ScrapingLeaders
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure.wal import WALCorrupted


class Lineage:
    """Which series exist at each point of the log, to refuse one that contradicts itself.

    docs/adr/0030. Fed every event recovery yields, in LSN order, the
    catalog's below the first segment included. A log we wrote never fails
    these; one that does was damaged or mixed with another, and the store
    must not start on it:
      - a series ID below one already handed out (IDs are never reused),
        or, after the catalog generation's start, below the next ID its
        header gives (the IDs compacted away count too);
      - a definition repeating the labels of a series not dropped before it;
      - a sample of a series dropped before it, or never defined;
      - a drop of a series never defined, or of one dropped already.

    Why here and not in the registry, which raises for most of these too:
    the registry's errors reach the caller as what they are (UnknownSeries,
    DuplicateSeries), right for code that passes a bad event, while this
    knows the events came from a medium and reports WALCorrupted, before
    the store has acted on any of them. Options were translating the
    registry's errors in the store (the application would have to know the
    infrastructure's error) or in the composition root (it would also catch
    a bug elsewhere and call it corruption). The cost: a set lookup per
    replayed event, and an ID and labels per live series while recovery
    runs, freed after it.
    """

    def __init__(self, generation: int = 0, floor: int = 0) -> None:
        self._alive: dict[SeriesId, Labels] = {}
        self._by_labels: dict[Labels, SeriesId] = {}
        self._dropped: set[SeriesId] = set()
        self._next_id = 0
        # The current catalog generation's LSN and the next ID its header
        # gives: every series defined at or after that LSN has an ID at
        # least that (docs/adr/0030).
        self._generation, self._floor = generation, floor

    def check(self, entry: Recorded[DomainEvent]) -> None:
        """Take the next event in; WALCorrupted if no series' life allows it."""
        match entry.event:
            case SeriesDefined(series_id, labels):
                if series_id < self._next_id:
                    raise WALCorrupted(
                        f"series {series_id} defined again at LSN {entry.lsn}: "
                        "its ID was handed out before"
                    )
                if entry.lsn >= self._generation and series_id < self._floor:
                    raise WALCorrupted(
                        f"series {series_id} defined at LSN {entry.lsn}, after catalog "
                        f"generation {self._generation}: below {self._floor}, the next ID it gives"
                    )
                if (other := self._by_labels.get(labels)) is not None:
                    raise WALCorrupted(
                        f"series {series_id} at LSN {entry.lsn} repeats the labels of "
                        f"series {other}, not dropped"
                    )
                self._alive[series_id] = labels
                self._by_labels[labels] = series_id
                self._next_id = series_id + 1
            case SampleAppended(series_id, _):
                if series_id not in self._alive:
                    raise WALCorrupted(
                        f"sample of series {series_id}, dropped or never defined, "
                        f"at LSN {entry.lsn}"
                    )
            case SeriesDropped(series_ids):
                self.drop(entry.lsn, series_ids)
            case _:
                pass  # deliveries, definitions, forced retention, scraping: no series' life

    def drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        """A drop at `lsn`: a record's, or a catalog entry's whose record is gone."""
        for series_id in series_ids:
            if series_id in self._dropped:
                raise WALCorrupted(f"series {series_id} dropped twice, at LSN {lsn}")
            if series_id not in self._alive:
                raise WALCorrupted(f"drop of series {series_id}, never defined, at LSN {lsn}")
        for series_id in series_ids:
            del self._by_labels[self._alive.pop(series_id)]
            self._dropped.add(series_id)

    @property
    def next_id(self) -> int:
        """One above every ID met, dropped or not: what no new series may get below."""
        return self._next_id

    def labels(self, series_id: SeriesId) -> Labels:
        """The labels of a series alive at this point of the log."""
        return self._alive[series_id]


class Succession:
    """Each new scraping leader must name its true predecessor (docs/adr/0034), and each
    snapshot must say what the log came to: its leaders, the checks' definitions in force
    (docs/adr/0085, docs/adr/0086) and the newest end (docs/adr/0087).

    Holds these at each point of the log, to refuse a log that contradicts
    them. Seeded from the first snapshot replayed and fed every event
    recovery yields after it, the same folds the store makes, so it holds
    what the store will. A log we wrote never fails these:
      - a change whose `previous` is not the cluster's leader at that point
        (None while it has one, or a replica that isn't it);
      - a change to the leader the cluster has already;
      - a later snapshot whose scrapers' config or leaders are not the replay's;
      - a later snapshot whose definitions, with what each replaced, or whose newest end
        are not the replay's. Its CRC
        and the chain are right when a writer with a fault wrote it, and once
        retention deletes the segments before it nothing is left to contradict it.

    Why here, as Lineage is for series, and not in ScrapingLeaders.apply: this
    knows the events came from a medium and reports WALCorrupted before the
    store acted on any of them, and the domain keeps `apply` a plain
    function of what it is told. The cost: the leaders are replayed twice
    per start, here and in the store, a dict lookup per sample; the
    definitions too, one per definition or removal.

    Of the definitions this holds which are in force, and refuses none: a fact that ends
    one is held to the definition it cites by `CitedDefinitions`, and to the one in force by
    the aggregate of `ingest` (`DefinedChecks`).
    """

    def __init__(self, first: Snapshot, lineage: Lineage) -> None:
        self._leaders = ScrapingLeaders(first.scrapers_config)
        self._leaders.restore(first.scraping_leaders, first.scrapers_config)
        # The definitions in force, by check name.
        self._definitions = dict(first.definitions)
        self._newest_end = first.newest_end
        self._lineage = lineage

    def check(self, entry: Recorded[DomainEvent]) -> None:
        """Take the next event in; WALCorrupted for a leader change the replay contradicts."""
        match entry.event:
            case ScrapingLeaderChanged(cluster, previous, leader) as change:
                held = self._leaders.table().get(cluster)
                current = held[0] if held is not None else None
                if leader == current:
                    raise WALCorrupted(
                        f"leader change of {cluster!r} at LSN {entry.lsn} to {leader!r}, "
                        "which leads it already"
                    )
                if previous != current:
                    raise WALCorrupted(
                        f"leader change of {cluster!r} at LSN {entry.lsn} replaces "
                        f"{previous!r}, but the leader is {current!r}"
                    )
                self._leaders.apply(change)
            case ScrapersConfigApplied() as applied:
                self._leaders.apply(applied)
            case SampleAppended(series_id, sample):
                # Checked by Lineage first: the series is alive.
                self._leaders.observe(self._lineage.labels(series_id), sample.timestamp)
            case CheckDefined() as event:
                self._definitions[event.check] = Recorded(entry.lsn, event, context=entry.context)
            case CheckRemoved(check=name):
                self._definitions.pop(name, None)
                self._newest_end = entry.lsn
            case _:
                pass  # no other fact moves a leader or a definition

    def agree(self, start: int, snapshot: Snapshot) -> None:
        """The log rolled to segment `start`: WALCorrupted if its snapshot disagrees with
        the replay to it."""
        if snapshot.scrapers_config != self._leaders.config:
            raise WALCorrupted(
                f"the scrapers' config in segment {start}'s snapshot disagrees with the log "
                "replayed up to it"
            )
        if snapshot.scraping_leaders != self._leaders.table():
            raise WALCorrupted(
                f"the scraping leaders in segment {start}'s snapshot disagree with the log "
                "replayed up to it"
            )
        said, replayed = snapshot.definitions, self._definitions
        if said != replayed:

            def _of(table: Mapping[str, Recorded[CheckDefined]]) -> str:
                held = table.get(first)
                if held is None:
                    return "none"
                return (
                    f"{held.event.identity} at LSN {held.lsn}, written at {held.event.at}, "
                    f"citing {held.context}"
                )

            first = min(i for i in said.keys() | replayed.keys() if said.get(i) != replayed.get(i))
            raise WALCorrupted(
                f"the definitions in segment {start}'s snapshot disagree with the log "
                f"replayed up to it: {first!r} is {_of(said)} in the snapshot and "
                f"{_of(replayed)} in the log"
            )
        if snapshot.newest_end != self._newest_end:
            raise WALCorrupted(
                f"the newest end in segment {start}'s snapshot disagrees with the log replayed "
                f"up to it: LSN {snapshot.newest_end} in the snapshot and "
                f"LSN {self._newest_end} in the log"
            )


def check_leader_changes(events: Sequence[Recorded[DomainEvent]]) -> None:
    """WALCorrupted for a scraping leader change its record doesn't follow with its
    sample: the next event, or the one after a SeriesDefined (docs/adr/0034).

    The store writes a change just before the events of the sample that
    caused it, in that sample's record, and the audit entry of the change
    carries that sample (docs/adr/0031). Recovery's catch-up takes it from
    there, so a change without it is damage. Options were the store
    refusing it at the end of replay (but the application doesn't know
    WALCorrupted, and it doesn't see records: a change at the end of one
    record would take the first sample of the next as its cause) or the
    log, which sees each record whole (this), before the store acts on any
    of it, as Succession does. For every change, not only those the audit
    lacks: a log we wrote never fails it, and damage is damage wherever.
    """
    for i, r in enumerate(events):
        if not isinstance(r.event, ScrapingLeaderChanged):
            continue
        after = [type(e.event) for e in events[i + 1 : i + 3]]
        if after[:1] != [SampleAppended] and after != [SeriesDefined, SampleAppended]:
            raise WALCorrupted(f"a scraping leader change at LSN {r.lsn} without its sample")


class CitedDefinitions:
    """A fact that ends a definition must cite it, by the LSN of that fact's first byte
    (docs/adr/0067): a CheckRemoved one of its name and version (`defined`, docs/adr/0086), a
    CheckDefined one of its name (`replaced`, docs/adr/0087). Both roles require a CheckDefined.

    Fed every event the replay reads, from the one at `start` on. A log we wrote never fails
    it. Whether the definition cited was still in force is not asked here: that is the
    aggregate's rule (`DefinedChecks.apply`, `ingest`), and this holds the reference alone.

    Below `start` nothing was read, so a fact that cites a definition there is kept in
    `unread` and not refused. For a reader of the whole log that is what retention deleted.
    For a start it is any older segment, which `verify` reads. Options were refusing it (a
    check that outlives its definition's segment could never be removed), or looking the LSN
    up in the first snapshot, which has the definitions in force there (but then this asks
    what was in force, the aggregate's rule again). Cost: a wrong LSN below `start` passes.

    It holds a name and a version per definition read, never its bytes.
    """

    def __init__(self, start: int) -> None:
        self._start = start
        self._defined: dict[int, tuple[str, str]] = {}
        self.unread: list[Recorded[ReportedEvent]] = []

    def check(self, entry: Recorded[DomainEvent]) -> None:
        """Take the next event in; WALCorrupted for a fact that cites anything else."""
        event = entry.event
        if not isinstance(event, CheckDefined | CheckRemoved):
            return
        removal = isinstance(event, CheckRemoved)
        for cited in entry.context:  # a first definition cites nothing
            check, version = self._defined.get(cited, (None, None))
            if cited < self._start:
                self.unread.append(Recorded(entry.lsn, event, context=entry.context))
            elif check != event.check or (removal and version != event.version):
                raise WALCorrupted(
                    f"{event.identity} {'removed' if removal else 'defined'} at LSN {entry.lsn}, "
                    f"citing LSN {cited}, where no definition it can end begins"
                )
        if isinstance(event, DEFINED.kind):
            self._defined[entry.lsn] = (event.check, event.version)


def manifest_refusal(
    manifest: dict[int, ManifestEntry], fact: RetentionForced | SegmentCompacted
) -> str | None:
    """Why `fact` can't follow `manifest`, or None if it can (docs/adr/0042,
    "Every deletion is a fact before its file goes").

    A RetentionForced names exactly the oldest entry: retention deletes
    oldest first, one segment per fact, so anything else names a segment
    that isn't next or a range that isn't one. A SegmentCompacted names a
    listed `.seg` by its exact range. One rule for the live append, which
    refuses with a ValueError before writing, and for recovery, which
    refuses the log with WALCorrupted: a fact the log accepts live is one
    it accepts on every start.
    """
    if isinstance(fact, RetentionForced):
        oldest = next(iter(manifest.values()), None)
        if oldest is None or (oldest.start, oldest.end) != (fact.start, fact.end):
            held = "none" if oldest is None else f"[{oldest.start}, {oldest.end})"
            return (
                f"RetentionForced of [{fact.start}, {fact.end}) does not name the oldest "
                f"closed segment in the manifest ({held})"
            )
        return None
    entry = manifest.get(fact.start)
    if entry is None:
        return f"SegmentCompacted of segment {fact.start}: no closed segment in the manifest"
    if entry.compacted:
        return f"segment {fact.start} is compacted already: a SegmentCompacted names it twice"
    if entry.end != fact.end:
        return f"segment {fact.start} ends at {entry.end}, yet its SegmentCompacted says {fact.end}"
    return None


def advance(manifest: dict[int, ManifestEntry], fact: RetentionForced | SegmentCompacted) -> None:
    """Apply a fact `manifest_refusal` accepted: a RetentionForced removes its
    entry, a SegmentCompacted turns its entry into the `.col` it names."""
    if isinstance(fact, RetentionForced):
        del manifest[fact.start]
        return
    manifest[fact.start] = replace(
        manifest[fact.start], compacted=True, physical_hash=fact.physical_hash, size=fact.size
    )
