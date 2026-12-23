"""The rules a log obeys, held by what reads it and by the live append.

As a log is read: its series' lives (`Lineage`) and the succession of its
scraping leaders (`ScrapingSuccession`) hold what it has said so far and
refuse the event that contradicts it. As it is read and as it is written:
`manifest_refusal` says which fact may change the manifest, and `advance`
makes the change. None of them reads a file.
"""

from collections.abc import Sequence
from dataclasses import replace

from gregoreo.facts.domain import (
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
                pass  # deliveries, configs, forced retention, scraping facts: no series' life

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


class ScrapingSuccession:
    """Each new scraping leader must name its true predecessor (docs/adr/0034).

    Holds each scraping cluster's leader at each point of the log, to refuse a
    log whose leader changes contradict it. Seeded from the oldest retained
    snapshot and fed every event recovery yields after it, the
    same `apply` and `observe` the store makes, so it holds what the store
    will. A log we wrote never fails these:
      - a change whose `previous` is not the cluster's leader at that point
        (None while it has one, or a replica that isn't it);
      - a change to the leader the cluster has already;
      - a later snapshot whose scrapers' config or leaders are not the replay's.

    Why here, as Lineage is for series, and not in ScrapingLeaders.apply: this
    knows the events came from a medium and reports WALCorrupted before the
    store acted on any of them, and the domain keeps `apply` a plain
    function of what it is told. The cost: the leaders are replayed twice
    per start, here and in the store, a dict lookup per sample.
    """

    def __init__(self, first: Snapshot, lineage: Lineage) -> None:
        self._leaders = ScrapingLeaders(first.scrapers_config)
        self._leaders.restore(first.scraping_leaders, first.scrapers_config)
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
            case _:
                pass  # no other fact moves a leader

    def agree(self, start: int, snapshot: Snapshot) -> None:
        """WALCorrupted if segment `start`'s snapshot disagrees with the replay to it."""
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
