import hashlib
import json
import math
import struct
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Protocol, runtime_checkable

from gregoreo.domain.events import Recorded, SampleAppended, SeriesDefined
from gregoreo.domain.labels import Labels
from gregoreo.domain.projection import Projection
from gregoreo.domain.series import Sample, SeriesId


class CheckState(Enum):
    OK = "ok"
    PENDING = "pending"
    FIRING = "firing"


# Explicit codes, not the enum's order or values: renaming or reordering a
# state in code must not change what a stored snapshot means. (The log has
# its own table for its records, infrastructure/event_log.py; a snapshot's
# check state is encoded here, in the domain, next to the states it holds.)
STATE_CODE = {CheckState.OK: 0, CheckState.PENDING: 1, CheckState.FIRING: 2}
CODE_STATE = {code: state for state, code in STATE_CODE.items()}


class MalformedState(ValueError):
    """Bytes that are not a check state or a check's snapshot as we write them.

    The domain's own error, as it can't import the infrastructure's
    WalCorrupted; whoever reads a snapshot from a medium turns it into one.
    """


# A series' state inside a check snapshot: SERIES_ID|LENGTH, then LENGTH
# bytes the check type encoded. Preceded by a u32 count.
_COUNT = struct.Struct("<I")
_SERIES_STATE = struct.Struct("<QI")


@dataclass(frozen=True, slots=True)
class Transition:
    """A check changed state for one series, because of the sample at `lsn`.

    Delivery is at least once: after a crash or a failed notify the same
    transition can arrive again. (check, series_id, lsn) identifies it, so
    consumers deduplicate by that triple.

    `version` says which definition of the check decided (see
    SeriesCheck.version): the same name can mean different rules over time.
    """

    check: str
    version: str
    series_id: SeriesId
    labels: Labels
    from_state: CheckState
    to_state: CheckState
    lsn: int
    timestamp: int
    value: float


@dataclass(frozen=True, slots=True)
class CheckRemoved:
    """A check left the config: close every alert of `check@version` (docs/adr/0026).

    One per removed identity, at the LSN of the ConfigApplied that removed
    it, naming no series and no causing sample. A receiver closes whatever
    it holds open for the identity and ignores it if it holds nothing: a
    resolve without a trigger is to be tolerated, like a duplicate under
    at least once. (check, version, lsn) identifies it.

    Why a type of its own, not a Transition with no series: options were
    (a) Transition with `series_id=None` (and no labels, no from-state, no
    timestamp, no value), which every consumer that reads a Transition's
    series would have to remember can be None, and would get wrong
    silently; (b) this, which a notifier has to handle on purpose, and
    whose meaning, "all of them", can't be mistaken for one series' resolve.
    Why per check, not per series: the check is gone with its matcher, so
    the store can't know every series it had open (a FIRING notified just
    before a crash may have no durable Delivered). One closing for all of
    them depends only on the log's identity sets, never on which checks
    happen to be configured today.
    """

    check: str
    version: str
    lsn: int


# What the store hands its notifier: a check's decision about one series,
# or the closing of a removed check.
type Notification = Transition | CheckRemoved


@runtime_checkable
class Check(Projection, Protocol):
    """A projection that decides. Decisions wait in an outbox until drained.

    `apply` stays pure: it only records transitions. Whoever drains decides
    what to do with them, which is how a replay can rebuild every decision
    without notifying anyone again.
    """

    name: str  # identifies the check in transitions, so unique within a store

    @property
    def version(self) -> str: ...

    @property
    def identity(self) -> str: ...

    def drain(self) -> list[Transition]: ...

    def series_states(self) -> list[tuple[SeriesId, Labels, CheckState]]:
        """Every series the check tracks and the state it is in now.

        What a new identity announces when it is applied (docs/adr/0026):
        warm-up discards its decisions, so only its state says where it is.
        """
        ...


class SeriesState(Protocol):
    @property
    def state(self) -> CheckState: ...


class SeriesCheck[S: SeriesState](ABC):
    """A check that judges every matching series on its own.

    Takes care of everything a check type has in common: which series it
    tracks, per-series state, and the outbox. A check type only says what a
    series starts as (`initial`) and how one sample moves it (`evaluate`).
    """

    def __init__(self, name: str, matcher: Mapping[str, str]) -> None:
        self.name = name
        self._matcher = frozenset(matcher.items())
        self._labels: dict[SeriesId, Labels] = {}
        self._states: dict[SeriesId, S] = {}
        self._outbox: list[Transition] = []

    @abstractmethod
    def definition(self) -> dict[str, object]:
        """Every parameter that changes what the check decides, JSON-ready.

        `{"type", "name", "matcher", ...}`. Whatever is left out here is a
        parameter that can change without the version changing, so a check
        type lists all of them.
        """

    @property
    def version(self) -> str:
        # Why a hash of the built check's parameters, options were: (a) a
        # hash of the config file text, which changes with whitespace, key
        # order or 0.9 vs 0.90 though nothing was decided differently, and
        # misses checks built in code; (b) a number someone bumps by hand,
        # which is forgotten exactly when it matters; (c) this. Sorted keys
        # and fixed separators make the JSON canonical; 16 hex chars (64
        # bits) is plenty to tell versions of one named check apart.
        canonical = json.dumps(self.definition(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]

    @property
    def identity(self) -> str:
        return f"{self.name}@{self.version}"

    @abstractmethod
    def initial(self) -> S: ...

    # Why explicit codecs per check type, not pickle: options were (a)
    # pickle, which ties the stored bytes to the class layout (rename a
    # field and old snapshots decode into something else or not at all),
    # runs code on load, and is useless to the Rust rewrite; (b) JSON, which
    # costs 3-4x the bytes for 100k+ series and still needs per-type code;
    # (c) this: a struct layout and explicit enum codes per state type, the
    # way the log's records are. A type's decode_state is as strict as the
    # log's decoders: anything but exactly what encode_state writes is
    # MalformedState, so a decoded state re-encodes to the same bytes.
    @staticmethod
    @abstractmethod
    def encode_state(state: S) -> bytes: ...

    @staticmethod
    @abstractmethod
    def decode_state(data: bytes) -> S:
        """The state `encode_state` wrote; MalformedState for anything else."""
        ...

    @abstractmethod
    def evaluate(self, current: S, sample: Sample) -> S: ...

    def observes(self, labels: Labels) -> bool:
        """Whether this check tracks a series with these labels (see Observer)."""
        # The one place a check's selection is defined: apply uses it to start
        # tracking a series, and the store uses it to route samples. Both
        # asking the same method is what makes routing unable to change a
        # decision. Matching is exact label equality only (no regex, no
        # negation): enough for every rule so far, and cheap to evaluate.
        return self._matcher <= set(labels.pairs)

    def apply(self, entry: Recorded) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels) if self.observes(labels):
                self._labels[series_id] = labels
                self._states[series_id] = self.initial()
            case SampleAppended(series_id, sample) if series_id in self._states:
                # Still checked, although the store routes only tracked series
                # here: a check must give the same answer when fed the whole
                # log by anyone (a test, a tool), routing is only an optimization.
                if math.isnan(sample.value):
                    # NaN says nothing about any threshold: the same as no
                    # sample. Prometheus uses NaN as a staleness marker, and
                    # treating it as "below" would resolve alerts on no data.
                    return
                before = self._states[series_id]
                after = self.evaluate(before, sample)
                self._states[series_id] = after
                if after.state is not before.state:
                    self._outbox.append(
                        Transition(
                            self.name,
                            self.version,
                            series_id,
                            self._labels[series_id],
                            before.state,
                            after.state,
                            entry.lsn,
                            sample.timestamp,
                            sample.value,
                        )
                    )
            # Anything else (series this check doesn't track, event types it
            # doesn't know) is none of its business.

    def drain(self) -> list[Transition]:
        transitions, self._outbox = self._outbox, []
        return transitions

    def series_states(self) -> list[tuple[SeriesId, Labels, CheckState]]:
        return [(sid, self._labels[sid], s.state) for sid, s in self._states.items()]

    def snapshot(self) -> bytes:
        """Every tracked series and its state, for `restore`. Labels are not
        included: the registry has them, and a snapshot stores them once."""
        parts = [_COUNT.pack(len(self._states))]
        for series_id, state in sorted(self._states.items()):
            encoded = self.encode_state(state)
            parts.append(_SERIES_STATE.pack(series_id, len(encoded)))
            parts.append(encoded)
        return b"".join(parts)

    def restore(self, data: bytes, labels: Mapping[SeriesId, Labels]) -> None:
        """Track exactly the series of `data`, in the states it holds.

        `labels` gives each series' labels (the registry, rebuilt first). The
        outbox is left alone: pending decisions are the store's to restore.
        All or nothing: a bad `data` leaves the check as it was.
        """
        try:
            (count,) = _COUNT.unpack_from(data)
        except struct.error:
            raise MalformedState("truncated check snapshot") from None
        pos, states, tracked = _COUNT.size, {}, {}
        previous = -1
        for _ in range(count):
            try:
                series_id, length = _SERIES_STATE.unpack_from(data, pos)
            except struct.error:
                raise MalformedState("truncated check snapshot") from None
            pos += _SERIES_STATE.size
            if series_id <= previous:
                raise MalformedState("check snapshot series not ascending")
            previous = series_id
            if pos + length > len(data):
                raise MalformedState("truncated check snapshot")
            sid = SeriesId(series_id)
            try:
                tracked[sid] = labels[sid]
            except KeyError:
                raise MalformedState(
                    f"check snapshot names series {series_id} with no labels"
                ) from None
            states[sid] = self.decode_state(data[pos : pos + length])
            pos += length
        if pos != len(data):
            raise MalformedState("trailing bytes in check snapshot")
        self._labels, self._states = tracked, states

    def state(self, series_id: SeriesId) -> S | None:
        return self._states.get(series_id)

    def states(self) -> dict[SeriesId, S]:
        return dict(self._states)
