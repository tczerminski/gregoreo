"""A series' state in a check: one variant per phase, and its bytes."""

import struct
from dataclasses import dataclass
from typing import ClassVar

from gregoreo.facts.domain.checks.base import MalformedState
from gregoreo.facts.domain.checks.phases import CODE_PHASE, PHASE_CODE, SeriesPhase, Window

# PHASE|HAS_SINCE|SINCE|COUNT|HAS_LAST_SEEN|LAST_SEEN. None is a flag byte
# with a zero value, not a sentinel number: every u64 is a real timestamp, 0
# too. COUNT sits right after SINCE because the two are one value, the
# window: the decoder checks them together (a start without samples, or
# samples without a start, is refused), and a reader of the bytes sees them
# side by side. Options were COUNT at the end (appended fields read as
# optional extras, which this one isn't) or a flag of its own (redundant:
# HAS_SINCE already says whether there is a window).
_STATE = struct.Struct("<BBQIBQ")
# The phases that wait out a debounce, and so the only ones with a window.
_WINDOWED = frozenset({SeriesPhase.PENDING, SeriesPhase.RESOLVING})


class SeriesState:
    """One series' place in the series phase machine: one variant per phase, each
    carrying only its own data.

    A namespace, not a base class: a check's state is the union `Variant`.
    Options were one class with optional fields (`since` None and `count` 0
    outside a window, a rule tying them together, and a check of it wherever
    a window was read) or a variant per phase (chosen): the window exists
    exactly where its phase has one, so a reader of a PENDING or RESOLVING
    state needs no check that it is there, and the type checker refuses
    reading one off OK or FIRING (AGENTS.md: never a lifecycle as optional
    fields). `phase` and `firing` are class constants of each variant, so
    `state.phase` and `state.firing` read the same on all four.

    The window of a PENDING or RESOLVING phase is the data time of its first
    sample and how many samples it holds, the latest included (`Window`).
    Both are kept whatever the debounce measures. Options were keeping only
    the one the check's debounce needs (`since` for Duration, `count` for
    Samples), or both. Both: a phase has one state shape whatever the
    definition says, so the state codec needs no definition to read a
    state, and a state never has to be migrated because the debounce form
    of a check changed. The price is 4 bytes per series in a snapshot.

    `last_seen` is the series' previous sample, for the gap rule. It is
    optional only in OK, the one state a series starts in before any sample;
    every other phase is entered by a sample.

    `firing` is whether the series fires, as its alert sees it: in FIRING,
    and in RESOLVING, which is still firing until its window closes. It is
    the phase's to say, not stored. A series used to have a three-valued
    outward state (ok, pending, firing), but nothing asked it anything but
    "firing?", so only that is kept; PENDING is asked of the phase itself.
    """

    @dataclass(frozen=True, slots=True)
    class OK:
        last_seen: int | None = None
        phase: ClassVar[SeriesPhase] = SeriesPhase.OK
        firing: ClassVar[bool] = False

    @dataclass(frozen=True, slots=True)
    class Pending:
        window: Window
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.PENDING
        firing: ClassVar[bool] = False

    @dataclass(frozen=True, slots=True)
    class Firing:
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.FIRING
        firing: ClassVar[bool] = True

    @dataclass(frozen=True, slots=True)
    class Resolving:
        window: Window
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.RESOLVING
        firing: ClassVar[bool] = True

    type Variant = SeriesState.OK | SeriesState.Pending | SeriesState.Firing | SeriesState.Resolving

    @staticmethod
    def window_of(state: SeriesState.Variant) -> Window | None:
        """The window `state` holds: PENDING's and RESOLVING's, none in OK or FIRING."""
        match state:
            case SeriesState.Pending(window) | SeriesState.Resolving(window):
                return window
            case (
                SeriesState.OK() | SeriesState.Firing()
            ):  # pragma: no branch (the four variants are every state)
                return None

    # Why an explicit codec, not pickle: options were (a) pickle, which ties the stored bytes to the
    # class layout (rename a field and old snapshots decode into something else or not at all), runs
    # code on load, and is useless to the Rust rewrite; (b) JSON, which costs 3-4x the bytes for
    # 100k+ series; (c) this: a struct layout and explicit enum codes, the way the log's records
    # are. `decode` is as strict as the log's decoders: anything but exactly what `encode` writes is
    # MalformedState, so a decoded state re-encodes to the same bytes.
    @staticmethod
    def encode(state: SeriesState.Variant) -> bytes:
        window, last_seen = SeriesState.window_of(state), state.last_seen
        return _STATE.pack(
            PHASE_CODE[state.phase],
            window is not None,
            0 if window is None else window.since,
            0 if window is None else window.count,
            last_seen is not None,
            last_seen or 0,
        )

    @staticmethod
    def decode(data: bytes) -> SeriesState.Variant:
        """The state `encode` wrote; MalformedState for anything else."""
        if len(data) != _STATE.size:
            raise MalformedState("threshold state has the wrong size")
        code, has_since, since, count, has_last, last_seen = _STATE.unpack(data)
        if code not in CODE_PHASE:
            raise MalformedState(f"unknown threshold phase {code}")
        # A flag is 0 or 1, and a missing value is 0: one encoding per state.
        if (
            has_since > 1
            or has_last > 1
            or (not has_since and since)
            or (not has_last and last_seen)
        ):
            raise MalformedState("bad optional field in threshold state")
        # A window has a start and at least one sample; no window has neither.
        # Either mix is a state evaluate never makes: a restart from it would
        # fire or resolve on a count nobody counted.
        if bool(has_since) != (count > 0):
            raise MalformedState("threshold state's count and since disagree")
        # And a window belongs to a waiting phase: PENDING and RESOLVING have
        # one, OK and FIRING never. A PENDING state without a window would
        # decode, then crash the next sample under a Duration debounce
        # (now - None); an OK state with one is a second encoding of OK.
        # Options were letting evaluate repair such a state (it would hide a
        # bad snapshot instead of refusing it, and the repair is a guess) or
        # refusing it here (chosen): one encoding per state, as for the flags.
        phase = CODE_PHASE[code]
        if bool(has_since) != (phase in _WINDOWED):
            raise MalformedState(f"threshold state's window does not fit phase {phase.name}")
        # Only OK is a state before any sample: every other phase is entered
        # by one, so it has a last sample. Without it the gap rule would
        # measure from nothing; evaluate never makes such a state, so it is
        # refused, not repaired, like the window above.
        if phase is SeriesPhase.OK:
            return SeriesState.OK(last_seen if has_last else None)
        if not has_last:
            raise MalformedState(f"threshold state in phase {phase.name} has no last sample")
        # The checks above hold the window to its phase: here PENDING and
        # RESOLVING have one, FIRING none.
        match phase:
            case SeriesPhase.PENDING:
                return SeriesState.Pending(Window(since, count), last_seen)
            case SeriesPhase.FIRING:
                return SeriesState.Firing(last_seen)
            case SeriesPhase.RESOLVING:  # pragma: no branch (the three phases are every phase)
                return SeriesState.Resolving(Window(since, count), last_seen)
