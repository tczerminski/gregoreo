"""The build child: builds one segment's `.col` in its own process, framed on standard output.

`python -m gregoreo.ingest.infrastructure.build_child <path> <log id in hex>
<start> <parent's pid>` (`command`) reads the closed segment at `path`,
builds its `.col` records (`compacted.build_from_path`) and writes them to
standard output as one frame. It writes nothing on disk.

Why a process: the build is CPU work in Python, and on `ingest`'s thread it
would hold every sample and check back for its whole length. Why a plain
child and a frame, where `ProcessPoolExecutor` has a protocol of its own: the
pool runs threads in its parent, and its answer is a pickle, which only
Python reads. The cost is this module, and an interpreter's start per build.

The frame is a contract, not a detail of this module: a compactor in another
language answers with the same bytes. All integers are little-endian:

    offset  size  field
    0       4     record count, u32
    then, for each record, in the `.col`'s order:
    +0      1     record type, u8
    +1      4     payload length, u32
    +5      n     payload, `length` bytes
    then:
    +0      32    the `.col`'s physical hash (SHA-256)
    and nothing after it.

One record of type 7 with the payload "ab", and a hash of 32 bytes 0x11:

    01000000 07 02000000 6162 1111...11

No version and no checksum in it. It lives for one pipe between a parent and
the child it started from its own installation, so the two cannot disagree on
a version, and the kernel does not damage a pipe. A compactor installed apart
from `ingest` would need a version first. What can happen is a child killed
halfway through its write, so a frame that is not whole is refused
(`BadBuild`).

The exit status is 0 with the frame on standard output; 1 with one line on
standard error when the build failed; 1 with nothing written when the parent
was gone at the start; 120, the interpreter's own, when that one line cannot
be written (standard error on a full device). Standard output counts only with
status 0.
"""

import ctypes
import os
import signal
import struct
import sys
from collections.abc import Sequence

from gregoreo.facts.infrastructure.compacted import Built, build_from_path
from gregoreo.facts.infrastructure.event_log import HASH_SIZE

_COUNT = struct.Struct("<I")
_RECORD = struct.Struct("<BI")  # type, payload length

PR_SET_PDEATHSIG = 1  # linux/prctl.h


class BadBuild(ValueError):
    """The bytes are not exactly one build's frame."""


def encode(built: Built) -> bytes:
    parts = [_COUNT.pack(len(built.records))]
    for rtype, payload in built.records:
        parts += (_RECORD.pack(rtype, len(payload)), payload)
    return b"".join([*parts, built.physical_hash])


def decode(data: bytes) -> Built:
    """The build `data` frames; BadBuild unless it is one whole frame and nothing more.

    A count or a length is only ever compared with the bytes there are, never
    allocated for: a damaged one can say 4 GiB."""
    at = 0

    def take(size: int) -> bytes:
        nonlocal at
        if size > len(data) - at:
            raise BadBuild(f"{size} bytes expected at {at}, {len(data) - at} left")
        at += size
        return data[at - size : at]

    (count,) = _COUNT.unpack(take(_COUNT.size))
    records = []
    for _ in range(count):
        rtype, length = _RECORD.unpack(take(_RECORD.size))
        records.append((rtype, take(length)))
    physical_hash = take(HASH_SIZE)
    if at != len(data):
        raise BadBuild(f"{len(data) - at} bytes after the frame")
    return Built(records, physical_hash)


def command(path: str, log_id: bytes, start: int) -> list[str]:
    """The command line that builds the segment at `path`, for this process as the parent."""
    return [
        sys.executable,
        "-m",
        "gregoreo.ingest.infrastructure.build_child",
        path,
        log_id.hex(),
        str(start),
        # Given, not asked for by the child: by the time the child can ask, the
        # parent may be dead and the answer another process.
        str(os.getpid()),
    ]


def main(argv: Sequence[str]) -> int:  # pragma: no cover (runs in the child only)
    """Build what `argv` (`command`'s arguments) names; the exit status."""
    path, log_id, start, parent = argv
    try:
        # The child must not outlive `ingest`, however it ends: after a kill -9
        # nobody reads the build, and each restart would leave one more child
        # working. Options were a thread that watches the parent (a thread, and
        # it waits for the GIL behind the build), polling `os.getppid()` between
        # steps (the build is one long step), or the kernel's own signal (this;
        # Linux only, as gregoreo is).
        #
        # The kernel sends it when the parent's *thread* that started the child
        # ends, not its process. That is the same moment for a parent with one
        # thread; one that starts the child from a short-lived thread would lose
        # it mid-build.
        #
        # A prctl that fails is a failed build, not a warning: the `.seg` stays
        # valid and the build is tried again, where a child without the signal
        # could be orphaned with nothing to show for it. The cost: where prctl
        # is forbidden (a seccomp profile), nothing is ever compacted, and each
        # try says why.
        libc = ctypes.CDLL(None, use_errno=True)
        # c_ulong: prctl is variadic and reads an unsigned long; a plain int
        # goes as a C int, which leaves the upper half undefined.
        if libc.prctl(PR_SET_PDEATHSIG, ctypes.c_ulong(signal.SIGKILL)) != 0:
            raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG) failed")
        # Only after the prctl: a parent that died before it sends no signal,
        # and is seen here, as the child has another parent by then; one that
        # dies after it sends the signal. The other way round, a death between
        # the two would go unseen. Nothing is written: nobody is there to read.
        if os.getppid() != int(parent):
            return 1
        # A Ctrl-C at the terminal reaches the whole foreground process group.
        # `ingest` stops on it and decides what becomes of its child; a child
        # that died of it first would look like a failed build.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        frame = encode(build_from_path(path, bytes.fromhex(log_id), int(start)))
        # Not through `sys.stdout.buffer`: a frame small enough to fit in it
        # stays there when its flush fails, and the interpreter flushes it once
        # more at its exit, fails again, and ends with 120 and lines of its own
        # on standard error. This file's buffer goes with it, so a write that
        # fails does so once, here. Options were `os.write` (it may write a
        # part, so it needs a loop) or a second file object (this).
        with open(sys.stdout.fileno(), "wb", closefd=False) as out:
            out.write(frame)
    except Exception as error:  # noqa: BLE001 (reported to the parent, as a failed build)
        # The repr, not a traceback: it is one line whatever the message holds,
        # and the parent logs it beside the segment it asked for.
        print(repr(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":  # pragma: no cover (runs in the child only)
    sys.exit(main(sys.argv[1:]))
