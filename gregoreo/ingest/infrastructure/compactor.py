"""Segment compaction beside `ingest`'s requests: built in a child, written between requests.

docs/adr/0040, "Who builds, who writes, who commits".

One job at a time, for the segment `store.compactable()` names. The
`Compactor` is a finite state machine that `ingest`'s loop moves by calling
`step()` between two requests; a step takes one row at most:

| From | On | To |
|---|---|---|
| IDLE | a compactable segment, its retry delay over: its child started | BUILDING |
| IDLE | the child cannot start | IDLE, a WARNING |
| BUILDING | the build is complete, and the store began the job | WRITING |
| BUILDING | the build failed, ran past its timeout, or its segment is gone | IDLE, a WARNING |
| BUILDING | closed: the build is killed | IDLE |
| WRITING | a slice written | WRITING |
| WRITING | nothing left to write: committed | IDLE |
| WRITING | the store cancelled the job | IDLE, a WARNING |
| WRITING | closed: the `.col` stays half written | IDLE |

The build is a child process (build_child.py), so `ingest` serves requests
while it runs. The store's calls are made here, on `ingest`'s one thread.

Why the loop calls `step()` at every round, traffic or not: a backlog the
last run left drains, and a failed build is tried again after its delay, in
an idle tenant too. The other option, a step after each write, leaves both
waiting for traffic. The cost is a question to the store, twice a second.

What goes wrong with a build is never a log failure: the `.seg` is still the
segment, whole. It is a WARNING, and another try later. What the store
raises while it writes the `.col` or commits is one: `step()` lets it out,
and the loop ends the process (http_ingest.py, `serve`).
"""

import logging
import os
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Protocol

from gregoreo.facts.infrastructure.compacted import Built
from gregoreo.facts.infrastructure.tenant_log import segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.build_child import BadBuild, command, decode

logger = logging.getLogger(__name__)

# How long a build may run before its child is killed. A build is CPU
# work over one segment (64 MiB by default, read, encoded and expanded once
# to prove it lossless): seconds in Python, so ten minutes means stuck (a
# hung disk read, a bug), not slow. Too short, and a slow machine never
# compacts (each try killed, then retried: wasted CPU, no harm); too long,
# and a stuck child holds the next jobs back that long. It errs long: a
# stuck child costs only time, as the `.seg` stays valid.
TIMEOUT_S = 600.0

# How long after a failed job the same segment may be tried again. A build
# that failed will likely fail again at once (a damaged `.seg` fails every
# time; a child the OOM killer took needs the memory back): a delay keeps a
# hot loop of children and failures off the machine. A minute is several
# rolls' worth for a busy tenant and nothing for compaction's purpose
# (disk, over days). Only for the same segment: once retention deleted it,
# the next one has nothing against it and starts at once. A child's start can
# outlive a segment with a short TTL, and a delay for every segment would then
# compact nothing while retention deletes the backlog.
# The cost (docs/adr/0040, head-of-line blocking): compaction goes oldest
# first, so while one segment keeps failing every newer one waits behind it,
# until retention deletes it (with no TTL, for good); each WARNING names it and
# that backlog.
RETRY_AFTER_S = 60.0

# How much of a `.col` one step appends: what a request may wait behind. Each
# record is synced on its own (ADR 0039: every append is), so 256 KiB is four
# 64 KiB records, four fsyncs between two requests (a few ms each on Linux).
# Smaller: a request waits less, and a `.col` takes more steps to write;
# larger: fewer steps, a longer wait for whoever comes next. A slice holds at
# least one record, so any value makes progress.
SLICE_BYTES = 256 << 10

# How much of a child's output one poll takes: what a Linux pipe holds
# (pipe(7)), so a larger read would find no more.
_PIPE_BYTES = 64 << 10

# How much of a failed child's standard error is read for its WARNING, from the
# end. The WARNING quotes the last line there that is not blank: the reason is
# the last line the child writes, and a traceback's last line too. The whole
# end would spread a traceback over several log lines, and a monitor counts
# lines. A longer line keeps its end; more of it would bury the segment and the
# backlog. With PYTHONVERBOSE set the interpreter writes its clean-up after the
# reason, and the WARNING quotes the last line of that: accepted, for a
# debugging switch.
_REASON_BYTES = 512


class BuildFailed(Exception):
    """A build gives nothing, and says why."""


class Build(Protocol):
    """One segment's `.col` being built somewhere else than on `ingest`'s thread."""

    def fileno(self) -> int:
        """A descriptor that is readable when `poll` has something to do."""
        ...

    def poll(self) -> Built | None:
        """The build once it is complete, None until then; never blocks. BuildFailed
        if there will be none. Not called again after either answer."""
        ...

    def kill(self) -> None:
        """End a build that has not answered, and leave nothing of it."""
        ...


def child_build(path: str, log_id: bytes, start: int) -> Build:
    """Start the build of the segment at `path` in a child process (build_child.py).

    OSError if the child cannot be started."""

    # Standard error is a file, read once the child ended: the WARNING then
    # says why beside the segment. Options were leaving it to `ingest`'s own
    # standard error (the reason on a line that names no segment), joining it
    # to standard output (one warning of the interpreter's would damage a good
    # frame) or a second pipe: nobody reads it before the exit, so a child that
    # writes more than it holds (PYTHONVERBOSE is enough) hangs until its
    # timeout, its reason lost. A write to a file waits for no reader. It needs
    # a writable temporary directory; `os.memfd_create` would need none, and
    # would hold in memory whatever the child writes.
    errors = tempfile.TemporaryFile()  # noqa: SIM115 (open until the child ended, not a with)
    try:
        process = subprocess.Popen(  # noqa: S603 (this interpreter, a module of gregoreo's)
            command(path, log_id, start), stdout=subprocess.PIPE, stderr=errors
        )
    except OSError:
        errors.close()
        raise
    if process.stdout is None:  # pragma: no cover (asked for as a pipe)
        raise RuntimeError("a child without its pipe")
    output = process.stdout.fileno()
    os.set_blocking(output, False)
    chunks: list[bytes] = []

    class Child:
        def fileno(self) -> int:
            return output

        def poll(self) -> Built | None:
            try:
                read = os.read(output, _PIPE_BYTES)
            except BlockingIOError:
                return None  # nothing to read yet
            if read:
                chunks.append(read)
                return None
            # The output ended, and the answer waits for the child's exit, which
            # follows at once. A child that closed its output and stayed would
            # have the loop ask again without a pause until the timeout:
            # requests are still served, and no child of ours does it. The other
            # option, waiting for the exit here, would hold every request
            # behind such a child.
            if process.poll() is None:
                return None
            with process, errors:  # closes the pipe and the file
                errors.seek(max(0, errors.seek(0, os.SEEK_END) - _REASON_BYTES))
                lines = errors.read().decode(errors="replace").strip().splitlines()
            # The status before the bytes: whatever a failed child left on its
            # standard output, a whole frame included, is no build.
            if process.returncode != 0:
                reason = "".join(lines[-1:])  # empty if the child wrote none
                raise BuildFailed(f"its child exited with {process.returncode}: {reason}")
            try:
                return decode(b"".join(chunks))
            except BadBuild as error:
                raise BuildFailed(f"its child's output is no build: {error}") from error

        def kill(self) -> None:
            # Waits for the exit, so no zombie stays. SIGKILL ends a child at
            # once, unless the kernel holds it in a disk read that hangs; the
            # log is on that disk, so its next write would hang as well.
            with process, errors:
                process.kill()

    return Child()


class Compactor:
    """Compacts one segment after another, a step at a time. See the module docstring.

    `start_build` starts the build of the segment at a start, and raises
    OSError when it cannot (`child_build`; tests script one). `clock` times
    the timeout and the retry delay; tests that need them deterministic give
    their own."""

    class State(Enum):
        IDLE = "idle"
        BUILDING = "building"
        WRITING = "writing"

    class Event(Enum):
        STARTED = "started"
        BUILT = "built"
        SLICE_WRITTEN = "slice_written"
        COMMITTED = "committed"
        GIVEN_UP = "given_up"
        CLOSED = "closed"

    # The module docstring's table. An event a state has no row for is a bug,
    # refused by the lookup itself (KeyError, which names both).
    TRANSITIONS = MappingProxyType(
        {
            (State.IDLE, Event.STARTED): State.BUILDING,
            (State.IDLE, Event.GIVEN_UP): State.IDLE,
            (State.BUILDING, Event.BUILT): State.WRITING,
            (State.BUILDING, Event.GIVEN_UP): State.IDLE,
            (State.BUILDING, Event.CLOSED): State.IDLE,
            (State.WRITING, Event.SLICE_WRITTEN): State.WRITING,
            (State.WRITING, Event.COMMITTED): State.IDLE,
            (State.WRITING, Event.GIVEN_UP): State.IDLE,
            (State.WRITING, Event.CLOSED): State.IDLE,
        }
    )

    @dataclass(eq=False)
    class Job:
        """One segment's compaction. A field with no default is set by the
        transition into the state that reads it, so none is `| None`."""

        start: int
        build: Build = field(init=False)
        deadline: float = field(init=False)
        built: Built = field(init=False)
        at: int = 0  # the first record of `built` not written yet

    def __init__(
        self,
        store: TimeSeriesStore,
        *,
        start_build: Callable[[int], Build],
        timeout_s: float = TIMEOUT_S,
        retry_after_s: float = RETRY_AFTER_S,
        slice_bytes: int = SLICE_BYTES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._store = store
        self._start_build = start_build
        self._timeout_s = timeout_s
        self._retry_after_s = retry_after_s
        self._slice_bytes = slice_bytes
        self._clock = clock
        self._state = Compactor.State.IDLE
        self._job: Compactor.Job  # there in every state but IDLE
        # The segment that failed last, and when it may be tried again.
        self._failed: int | None = None
        self._retry_at = 0.0

    @property
    def state(self) -> Compactor.State:
        return self._state

    def waits_on(self) -> int | None:
        """The descriptor whose output the next step waits for; None but in BUILDING."""
        return self._job.build.fileno() if self._state is Compactor.State.BUILDING else None

    def step(self) -> None:
        """One row of the table at most: a start, a read of the build's output, a slice
        or the commit. So a request waits behind one of them, never a whole `.col`."""

        def _start() -> None:
            start = self._store.compactable()
            if start is None or (start == self._failed and self._clock() < self._retry_at):
                return
            self._job = Compactor.Job(start)
            try:
                self._job.build = self._start_build(start)
            except OSError as error:
                # EAGAIN, ENOMEM, EMFILE: nothing ran and the log is untouched,
                # so a failed build, not a failed log.
                _given_up(f"could not start its build ({error!r})")
                return
            self._job.deadline = self._clock() + self._timeout_s
            self._move(Compactor.Event.STARTED)

        def _take_build() -> None:
            job = self._job
            try:
                built = job.build.poll()
            except BuildFailed as error:
                _given_up(f"failed in its build ({error})")
                return
            if built is None:
                # Asked first, timed after: a step may come late (a long
                # request) to a build long complete, and its answer counts.
                if self._clock() >= job.deadline:
                    job.build.kill()
                    _given_up(f"ran past its timeout of {self._timeout_s}s; its child killed")
                return
            if not self._store.compaction_begin(job.start):
                _given_up("was cancelled: its segment is no longer compactable")
                return
            job.built = built
            self._move(Compactor.Event.BUILT)

        def _write() -> None:
            """The next slice, as many records as fit in `slice_bytes` but at least one (a
            record may be larger than a slice); the commit once none is left."""
            job = self._job
            records = job.built.records
            if job.at == len(records):
                if self._store.compaction_commit(job.start, job.built.physical_hash):
                    self._move(Compactor.Event.COMMITTED)
                else:
                    # Retention deleted the segment, or the `.col` did not seal
                    # to the builder's hash: the store dropped the `.col`.
                    _given_up("was cancelled at its commit")
                return
            end, size = job.at, 0
            while end < len(records):
                size += HEADER_SIZE + len(records[end][1])
                if end > job.at and size > self._slice_bytes:
                    break
                end += 1
            if not self._store.compaction_write(job.start, records[job.at : end]):
                _given_up("was cancelled: retention deleted its segment")
                return
            job.at = end
            self._move(Compactor.Event.SLICE_WRITTEN)

        def _given_up(why: str) -> None:
            """Drop the job with a WARNING; the same segment waits out the retry delay.

            Options were an ERROR (nothing is lost, and nobody must act unless
            it repeats; a monitor can count these lines) or silence (a segment
            that never compacts would go unnoticed: the disk it costs is the
            point of compaction). One that repeats for a segment may mean a
            damaged `.seg`; `gregoreo verify` names it (gregoreo/ingest/docs/
            gotchas.md, "A damaged `.seg` older than the hot tail holds up
            compaction, not the start")."""
            start = self._job.start
            if self._store.compactable() == start:
                self._failed = start
                self._retry_at = self._clock() + self._retry_after_s
                count, size = self._store.compaction_backlog()
                outcome = (
                    f"the segment stays WAL, retried in {self._retry_after_s}s; "
                    f"the backlog it holds up, itself included: {count} segments "
                    f"({size} bytes) not compacted"
                )
            else:
                outcome = "the segment is gone (retention), the next one starts"
            logger.warning("compaction of segment %d %s; %s", start, why, outcome)
            self._move(Compactor.Event.GIVEN_UP)

        if self._state is Compactor.State.IDLE:
            _start()
        elif self._state is Compactor.State.BUILDING:
            _take_build()
        else:
            _write()

    def close(self) -> None:
        """Drop the job in flight, if any. A build is killed: `ingest` must not wait
        minutes for it to exit.

        A `.col` half written stays: the next start's recovery deletes it
        (finish_recovery), as after a crash."""
        if self._state is Compactor.State.BUILDING:
            self._job.build.kill()
        if self._state is not Compactor.State.IDLE:
            self._move(Compactor.Event.CLOSED)

    def _move(self, event: Compactor.Event) -> None:
        self._state = Compactor.TRANSITIONS[self._state, event]
        if self._state is Compactor.State.IDLE:
            del self._job  # a whole `.col`'s records, else held until the next job


def disk_compactor(store: TimeSeriesStore, data: str | os.PathLike[str]) -> Compactor:
    """`ingest`'s Compactor, for a store on a DiskMedium in `data`.

    The child reads `<data>/wal/<start>.seg`, the file the medium wrote, by an
    absolute path: it is another process, and must not depend on sharing this
    one's working directory."""
    root = os.path.abspath(data)
    return Compactor(
        store,
        start_build=lambda start: child_build(
            os.path.join(root, segment_name(start)), store.log_id, start
        ),
    )
