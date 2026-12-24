"""Power cuts over LazyFS: runs inside the container (tests/lazyfs/Containerfile).

    python tests/lazyfs/driver.py run [--seed N] [--cuts N]
    GREGOREO_LAZYFS_MUTANT=skip-segment-fsync python tests/lazyfs/driver.py run
    python tests/lazyfs/driver.py shrink
    GREGOREO_LAZYFS_MUTANT=skip-truncate-sync python tests/lazyfs/driver.py shrink

docs/adr/0039, "Four test levels", level 4. tests/test_kill9.py kills a real
`ingest`, but a kill leaves the page cache, so data written and not synced
survives it. LazyFS (a FUSE filesystem with a page cache of its own) drops it
on command: `lazyfs::clear-cache` through its faults FIFO. Each cut:

1. mount LazyFS over a root directory that outlives the mounts;
2. check the log left by the previous cut (as test_kill9 does: every
   acknowledged batch present, unless retention may have deleted it as a
   prefix; nothing unsent), with a fresh mount, so nothing cached survives;
3. start `python -m gregoreo ingest` with --data on the mount, send batches
   (rolls of 1 KiB segments and a 2 s retention, as test_kill9);
4. at a seeded random moment, cut the power: SIGSTOP ingest, clear LazyFS's
   cache and wait for LazyFS to say it is done, then SIGKILL ingest;
5. unmount.

Segment compaction runs as in production (a child builds each
closed segment's `.col`, ingest appends and commits it), so cuts land in
its writes and syncs too. The cuts in COL_CUTS first wait until a `.col`
is on the mount that the previous cut didn't find (a condition, as in
tests/test_kill9.py), and the run must have cut at least once with such a
new `.col` present. The child is not stopped by
the cut's SIGSTOP: it only reads closed segments, and exits on its own
once ingest is killed (build_child.py); the unmount waits for it.

Why stop the process before the clear, not kill it after: a power cut stops
the process and loses the cache at the same instant. Options were clearing
first and killing after (the process keeps running in between: a record
written before the clear and fsynced after it is acknowledged though the
clear dropped it, a state no power cut produces, so the test would fail on
a correct log) or killing first and clearing after (the kernel finishes a
killed process's pending requests, and LazyFS may then hold data the
process wrote but never synced, which the clear drops: right, but
SIGKILL's delivery and the clear race against LazyFS's worker threads).
SIGSTOP freezes every thread on its way back from the kernel: a request
already in LazyFS completes (as a disk completes a write in flight), but
no thread runs another line, so no acknowledgement leaves after the clear.

The mutants (GREGOREO_LAZYFS_MUTANT, read here only): ingest's composition
run in this file's `ingest` command over a `FileOps` subclass that skips one
durability step, to show whether LazyFS catches the bug. No production code
is patched; the variable is not read by gregoreo.

- `skip-segment-fsync`: a segment (a `.seg`) is synced only when the next
  file of wal/ is created; a `.col`, the catalog and the audit log are synced
  as they should be.
  A cut drops acknowledged batches: either recovery refuses because the
  audit or the catalog, both synced, hold what the log lost, or the log
  recovers and the acknowledgement rule finds an acknowledged batch gone.
  Options were skipping every
  fsync (the first version: the catalog is lost too, and recovery fails
  with WALCorrupted before the rule is ever asked, so it proved the
  clear, not the rule), never syncing a segment (closed segments lose
  their snapshots: WALCorrupted again) or this.

`shrink` (below) is the other direction of a size change: a torn tail cut
by a restart's truncate must stay cut after a power cut, which holds only
because the truncate is synced (fdatasync covers a size change, growing or
shrinking). Its mutant, `skip-truncate-sync`, skips exactly that sync.

No mutant for a missing directory sync: LazyFS can't see one (README.md
here). It passes create, unlink and mkdir straight through to its root
directory (lfs_create, lfs_unlink, lfs_mkdir) and has no fsyncdir (the
kernel answers fsync on a directory with success once LazyFS says ENOSYS),
so a directory entry is durable at once. tests/test_disk_crashes.py's
simulated page cache is what catches that one.
"""

import argparse
import errno
import os
import random
import resource
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, override

from gregoreo.facts.infrastructure.wal import WriteAheadLog

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT))  # run as a script: `tests` must import as a package

from gregoreo.__main__ import ready  # noqa: E402
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps  # noqa: E402
from gregoreo.facts.infrastructure.segments import SEGMENT_SUFFIX, base_of  # noqa: E402
from gregoreo.facts.infrastructure.wal import encode_record  # noqa: E402
from gregoreo.ingest import open_store  # noqa: E402
from gregoreo.ingest.adapters.remote_write.http_ingest import serve  # noqa: E402
from gregoreo.ingest.application.config import load_config  # noqa: E402
from gregoreo.ingest.application.delivery import Refusing  # noqa: E402
from gregoreo.ingest.infrastructure.compactor import disk_compactor  # noqa: E402
from tests.background import in_background  # noqa: E402
from tests.ingest_process import IngestProcess  # noqa: E402
from tests.kill_rule import check, recovered, sent_batches, write_config  # noqa: E402

LAZYFS = "/opt/lazyfs/lazyfs"
MUTANT = "GREGOREO_LAZYFS_MUTANT"
CUTS = 15
# Cut while ingest starts (importing, recovering, just bound), not after it
# has bound and taken batches: a power cut in recovery, which truncates a
# torn tail and syncs, must leave a log the next start recovers too.
STARTUP_CUTS = {4, 10}
# Cuts that wait for a `.col` in wal/ first (see the top); not every cut, so
# others still land before a start's first compaction.
COL_CUTS = {3, 8, 13}
SEED = 20261212
DEADLINE_S = 10.0
# The first mount of a driver process: LazyFS's first start in a fresh
# container on a cold runner (the binary and its libraries read from disk
# for the first time, /dev/fuse first opened, the 512 MB cache set up). CI
# run 50127033503 (lazyfs job, PR #20) timed out at DEADLINE_S on the job's
# first mount, while the job's three later mounts, each a new container on
# the same, now warm runner, mounted in time, and the rerun passed all four.
# Options were raising DEADLINE_S for every wait (a hang anywhere would then
# take longer to surface, for no measured reason) or a longer deadline for
# this one wait, where the slowness was seen. Decided: the latter, 60 s, six
# times the deadline that was missed, still far inside the test's
# RUN_TIMEOUT_S; a mount slower than that is reported with LazyFS's own
# output (wait_mounted), not just a timeout.
FIRST_MOUNT_DEADLINE_S = 60.0
COL_DEADLINE_S = 30.0  # for a `.col` to appear: only ever reached when the run fails


def _cols(data: Path) -> list[str]:
    return [name for name in os.listdir(data / "wal") if name.endswith(".col")]


# --- the mutants -----------------------------------------------------------------


class SkipSegmentFsync(FileOps):
    """Syncs a segment only when the next one is created: batches are acknowledged unsynced.

    The bug of a log that syncs on rotation instead of on every append.
    Options were never syncing a segment (the first try: a cut then loses
    a closed segment's snapshot, and recovery refuses the whole log with
    WALCorrupted before the acknowledgement rule is asked) or this: every
    closed segment is complete, so recovery succeeds (a newest segment
    whose snapshot didn't survive is deleted, as after a cut mid-roll) and
    the acknowledged batches of the active one are gone: the rule finds
    them missing, or, when the audit or the catalog (both synced) holds an
    entry of one of them, recovery refuses first, as the log lacks it.

    A `.col` is left alone. Its `.seg` is deleted once it is sealed, so a cut
    after an unsynced seal leaves neither, and recovery refuses the empty `.col`
    of a closed segment, before the rule is asked.

    By fd: `fsync` gets no path, so the fds `open` returned for segments are
    remembered (and forgotten on `close`, as the number is reused).
    """

    def __init__(self) -> None:
        self._segments: set[int] = set()

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        if os.path.basename(os.path.dirname(os.fspath(path))) != "wal":
            return super().open(path, flags, mode)
        # The rotation: the segments before are synced now, and before the
        # new file exists. After, a cut between the create and the sync
        # would leave an empty newest segment behind an incomplete one:
        # WALCorrupted, not the rule.
        for older in self._segments:
            super().fsync(older)
        fd = super().open(path, flags, mode)
        if os.fspath(path).endswith(SEGMENT_SUFFIX):
            self._segments.add(fd)
        return fd

    @override
    def close(self, fd: int) -> None:
        self._segments.discard(fd)
        super().close(fd)

    @override
    def fsync(self, fd: int) -> None:
        if fd not in self._segments:
            super().fsync(fd)


MUTANTS: dict[str, type[FileOps]] = {"skip-segment-fsync": SkipSegmentFsync}


class SkipTruncateSync(FileOps):
    """Skips the sync that follows a truncate: a cut tail is cut in the cache only.

    By fd, as SkipSegmentFsync: a truncate marks its fd, and the next sync
    of that fd is skipped. Every other sync (each append's) is made.
    """

    def __init__(self) -> None:
        self._truncated: set[int] = set()

    @override
    def truncate(self, fd: int, size: int) -> None:
        super().truncate(fd, size)
        self._truncated.add(fd)

    @override
    def fsync(self, fd: int) -> None:
        if fd in self._truncated:
            self._truncated.discard(fd)
            return
        super().fsync(fd)


SHRINK_MUTANTS: dict[str, type[FileOps]] = {"skip-truncate-sync": SkipTruncateSync}


def ingest_mutant(argv: list[str]) -> None:
    """`python -m gregoreo ingest`'s composition over the mutant named in MUTANT.

    Not `gregoreo.__main__.main`: its DiskMedium takes no FileOps, and
    patching it would be patching production code. The refusals and exit
    codes of __main__ are left out; a mutant run only needs the store, the
    server, the listening line IngestProcess waits for and the stop on SIGTERM.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args(argv)
    ops = MUTANTS[os.environ[MUTANT]]()
    with DiskMedium(args.data, base_of, ops=ops) as medium:
        store = open_store(medium, load_config(args.config), Refusing())
        # __main__'s own `ready`: the listening line, and SIGTERM stopping
        # the server as in production (the final start terminates it and
        # expects 0). And its compactor: the run waits for a `.col` (COL_CUTS),
        # and the mutant must fail the rule, not that wait.
        serve(
            store,
            "127.0.0.1",
            args.port,
            ready=lambda server: ready(server, signal.signal, server.stop),
            compactor=disk_compactor(store, args.data),
        )


# --- LazyFS ----------------------------------------------------------------------


def wait_mounted(
    process: subprocess.Popen[Any], mount: Path, stderr: Path, deadline_s: float
) -> None:
    """Return once `mount` is mounted; else fail with what LazyFS said.

    A LazyFS that exited (a missing /dev/fuse, a bad option, a crash) fails
    at once with its exit code and stderr, not after the deadline; one still
    running at the deadline fails with its stderr so far. A bare "timed out"
    could not tell a slow start from a dead one.
    """
    deadline = time.monotonic() + deadline_s
    while not os.path.ismount(mount):
        code = process.poll()
        if code is not None:
            raise AssertionError(
                f"LazyFS exited with {code} before mounting; its stderr:\n{_text(stderr)}"
            )
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"LazyFS still running but not mounted after {deadline_s:.0f} s; "
                f"its stderr so far:\n{_text(stderr)}"
            )
        time.sleep(0.01)


def _text(path: Path) -> str:
    return path.read_text(errors="replace") if path.exists() else ""


class LazyFS:
    """One mount of LazyFS: started, its FIFOs open, and unmounted on `close`."""

    # Whether this process has mounted LazyFS before (FIRST_MOUNT_DEADLINE_S).
    _mounted_before = False

    def __init__(self, work: Path) -> None:
        self.mount = work / "mnt"
        root = work / "root"  # what the "disk" holds: outlives every mount
        for directory in (self.mount, root):
            directory.mkdir(exist_ok=True)
        self._faults = work / "faults.fifo"
        done = work / "done.fifo"
        config = work / "lazyfs.toml"
        # The cache big enough never to evict (apply_eviction = false: data
        # leaves the cache only when synced), so what reaches the root
        # directory is exactly what was synced. fifo_path_completed: LazyFS
        # writes "finished::clear-cache" there once the clear is done, so
        # the kill waits for it instead of sleeping.
        config.write_text(
            "[faults]\n"
            f'fifo_path="{self._faults}"\n'
            f'fifo_path_completed="{done}"\n'
            "[cache]\napply_eviction=false\n"
            '[cache.simple]\ncustom_size="512mb"\nblocks_per_page=1\n'
            f'[filesystem]\nlog_all_operations=false\nlogfile="{work / "lazyfs.log"}"\n'
        )
        # The config path LazyFS is given must never contain "-o". main.cpp
        # (pinned commit 3edad01) tests the argument after `--config-path`
        # with strcasestr(arg, "-o"), takes a match for the next FUSE option,
        # and falls back to the relative config/default.toml, which aborts
        # the start (-6). Any work directory with "-o" in its name, in any
        # case, trips it; mkdtemp's suffix starts with "o" in 1 of 37 cases
        # per directory, about 10% of CI runs (calculated, not measured:
        # 1 - (36/37)^4 over the 4 directories of a job). The option was a
        # config file at a fixed path (a second place to keep clean).
        # Decided: start LazyFS in the work directory and pass
        # the bare name `lazyfs.toml`; main.cpp parses the config before it
        # mounts or daemonises, so the working directory is the only thing
        # it needs. Every other path it gets is absolute, as `work` is.
        # Its stderr goes to a file, read only when the mount fails: a pipe
        # nobody reads could fill and stall it.
        stderr = work / "lazyfs.stderr"
        with open(stderr, "wb") as sink:
            self._process = subprocess.Popen(
                [
                    *(LAZYFS, str(self.mount), "--config-path", config.name),
                    *("-o", "allow_other", "-o", "modules=subdir", "-o", f"subdir={root}"),
                    *("-s", "-f"),
                ],
                stdout=subprocess.DEVNULL,
                stderr=sink,
                cwd=work,
            )
        first = not LazyFS._mounted_before
        wait_mounted(
            self._process, self.mount, stderr, FIRST_MOUNT_DEADLINE_S if first else DEADLINE_S
        )
        LazyFS._mounted_before = True
        # LazyFS's faults worker opens the completion FIFO for writing,
        # which blocks until a reader opens it: open ours non-blocking, once
        # LazyFS has made it.
        _until(done.exists, "LazyFS's completion FIFO")
        self._done = os.open(done, os.O_RDONLY | os.O_NONBLOCK)

    def clear_cache(self) -> None:
        """Drop every byte not synced, and return once LazyFS says it has."""
        # Non-blocking, with a deadline: a blocking open of a FIFO waits for
        # a reader, forever if LazyFS is gone. LazyFS holds it open (O_RDWR)
        # while it runs, so ENXIO (no reader) only means it isn't up.
        fd = -1

        def opened() -> bool:
            nonlocal fd
            try:
                fd = os.open(self._faults, os.O_WRONLY | os.O_NONBLOCK)
            except OSError as error:
                if error.errno != errno.ENXIO:
                    raise
                return False
            return True

        _until(opened, "LazyFS's faults FIFO")
        try:
            os.write(fd, b"lazyfs::clear-cache\n")
        finally:
            os.close(fd)
        answer = b""
        deadline = time.monotonic() + DEADLINE_S
        while b"finished::clear-cache\n" not in answer:
            left = deadline - time.monotonic()
            assert left > 0, f"LazyFS never finished the clear: {answer!r}"
            if select.select([self._done], [], [], left)[0]:
                answer += os.read(self._done, 4096)

    def close(self) -> None:
        # Until it succeeds: a killed ingest's compaction child may hold a
        # segment open for the moment it takes to notice its parent is gone
        # (EBUSY). A condition with a deadline, not a sleep before one try.
        _until(
            lambda: (
                subprocess.run(
                    ["fusermount3", "-u", str(self.mount)], stderr=subprocess.DEVNULL, check=False
                ).returncode
                == 0
            ),
            "the mount to be released",
        )
        self._process.wait(DEADLINE_S)
        os.close(self._done)


def _until(condition: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + DEADLINE_S
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)


def _stopped(pid: int) -> bool:
    """Whether every thread of `pid` is stopped (state T in /proc), or gone.

    A thread that exits between the listing and the read is gone (no
    stat), and a zombie (Z) or dead (X) one runs nothing either: both count
    as stopped.
    """
    for task in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{task}/stat") as stat:
                # The state follows the command, which is in parentheses
                # and may hold spaces.
                state = stat.read().rpartition(")")[2].split()[0]
        except FileNotFoundError:
            continue
        if state not in "TtZX":
            return False
    return True


def power_cut(process: IngestProcess, lazyfs: LazyFS) -> None:
    """Stop the process, drop LazyFS's unsynced data, then kill the process (see the top)."""
    os.kill(process.proc.pid, signal.SIGSTOP)
    _until(lambda: _stopped(process.proc.pid), "ingest stopped")
    lazyfs.clear_cache()
    process.kill9()


# --- the run ---------------------------------------------------------------------


def run(seed: int, cuts: int) -> int:
    mutant = os.environ.get(MUTANT)
    if mutant is not None and mutant not in MUTANTS:
        raise SystemExit(f"{MUTANT}={mutant}: one of {sorted(MUTANTS)}")
    command = None if mutant is None else [sys.executable, __file__, "ingest"]
    print(f"seed {seed}, {cuts} cuts, medium: {mutant or 'DiskMedium'}", flush=True)
    work = Path(tempfile.mkdtemp(prefix="lazyfs-"))
    config = work / "config"
    write_config(config)
    rng = random.Random(seed)
    out: dict[str, Any] = {"sent": {}, "acked": set(), "lost": set(), "last_timestamp": 0}
    deleted_any = False
    startup = 0.3  # seconds from Popen to bound, measured at every start that waits
    unbound_cuts = 0
    cuts_with_new_col = 0
    cols_before: set[str] = set()  # the `.col` files at the previous cut
    began = time.monotonic()

    for cut in range(cuts + 1):
        lazyfs = LazyFS(work)
        try:
            data = lazyfs.mount / "data"
            if cut == 0:
                data.mkdir()
            else:
                now = int(time.time() * 1000)
                found = recovered(data)
                check(cut - 1, found, out, now)
                deleted_any = deleted_any or bool(out["acked"] - found.keys())
                print(
                    f"cut {cut - 1}: {len(out['acked'])} acknowledged, "
                    f"{len(out['lost'])} lost in flight, {len(found)} in the log",
                    flush=True,
                )
            if cut == cuts:
                final = IngestProcess(config, data, command=command)
                # 503: the check fired and its alerts are pending (Refusing);
                # from /status, as tests/test_kill9.py, since the TTL deletes
                # the segment of the one DeliveryFailing fact.
                code, body = final.status()
                assert code == 503, body
                assert [p["kind"] for p in body["problems"]] == ["delivery_failing"], body
                assert final.terminate() == 0, "".join(final.lines)
            elif cut in STARTUP_CUTS:
                # Mid-import, mid-recovery or just bound. The first within
                # 20 ms of Popen, before the interpreter can reach the bind,
                # so `unbound_cuts` below can't flake; the others within
                # the time the last start took (as tests/test_kill9.py).
                process = IngestProcess(config, data, wait=False, command=command)
                first = cut == min(STARTUP_CUTS)
                time.sleep(rng.uniform(0.0, 0.02 if first else startup))
                power_cut(process, lazyfs)
                # After the kill, the drain thread has read every line: no
                # listening line means it was cut before it bound.
                unbound_cuts += process.url is None
            else:
                started = time.monotonic()
                process = IngestProcess(config, data, command=command)
                startup = time.monotonic() - started
                stop = threading.Event()
                sending = in_background(sent_batches, process, cut, len(out["sent"]), stop, out)
                try:
                    time.sleep(rng.uniform(0.1, 0.8))
                    if cut in COL_CUTS:
                        deadline = time.monotonic() + COL_DEADLINE_S
                        while not set(_cols(data)) - cols_before:
                            assert time.monotonic() < deadline, "".join(process.lines)
                            time.sleep(0.01)
                    power_cut(process, lazyfs)
                    cols = set(_cols(data))
                    cuts_with_new_col += bool(cols - cols_before)
                    cols_before = cols
                finally:
                    stop.set()
                sending.result(DEADLINE_S)  # raises what the sender raised
        finally:
            lazyfs.close()

    # The run proved something only if it cut mid-batch, cut a start
    # before it bound, deleted by retention, and acknowledged more than one
    # batch per cut.
    assert out["lost"], "no cut caught a batch in flight"
    assert unbound_cuts, "no startup cut landed before the bind"
    assert deleted_any, "retention deleted nothing"
    assert len(out["acked"]) > cuts, f"only {len(out['acked'])} batches acknowledged"
    assert cuts_with_new_col, "no cut found a new .col: compaction never ran under the cuts"
    print(
        f"PASSED: {cuts} power cuts, {len(out['acked'])} batches acknowledged, "
        f"{len(out['lost'])} in flight, {cuts_with_new_col} cuts with a new .col, "
        f"{time.monotonic() - began:.1f} s",
        flush=True,
    )
    return 0


# --- a size change, both ways --------------------------------------------------

SEGMENT = "wal/00000000000000000000.seg"


def _log(data: Path, ops: FileOps) -> tuple[DiskMedium, WriteAheadLog]:
    """The one segment of `data`, opened (created if new) and not yet recovered."""
    medium = DiskMedium(data, base_of, ops=ops)
    return medium, medium.open(SEGMENT, 0)


def shrink() -> int:
    """A torn tail cut by a restart stays cut after a power cut; an append after it stays too.

    1. Two records appended (each synced), then a torn third record written
       and synced by hand: the disk holds a torn tail, as after a cut in
       the middle of an append whose bytes partly reached the disk.
    2. A restart: `recover()` truncates the tail and syncs.
    3. A power cut (LazyFS drops what was not synced), then a fresh mount.
    4. The file ends at the cut, without another recover; a restart reads
       the two records and appends the next one at the cut.
    5. Another power cut and a fresh mount: the append is there (the grow
       direction, which `run` checks under load).
    """
    mutant = os.environ.get(MUTANT)
    if mutant is not None and mutant not in SHRINK_MUTANTS:
        raise SystemExit(f"{MUTANT}={mutant}: one of {sorted(SHRINK_MUTANTS)}")
    ops = FileOps() if mutant is None else SHRINK_MUTANTS[mutant]()
    print(f"shrink, medium: {mutant or 'DiskMedium'}", flush=True)
    work = Path(tempfile.mkdtemp(prefix="lazyfs-"))

    lazyfs = LazyFS(work)
    try:
        data = lazyfs.mount / "data"
        data.mkdir()
        medium, wal = _log(data, ops)
        for _ in wal.recover():
            pass
        wal.append(1, b"first")
        wal.append(1, b"second")
        cut = wal.end
        wal.close()
        medium.close()
        torn = encode_record(cut, 1, b"third, never acknowledged")[:-7]
        fd = os.open(data / SEGMENT, os.O_WRONLY | os.O_APPEND)
        try:
            os.write(fd, torn)
            os.fsync(fd)
        finally:
            os.close(fd)
        assert os.path.getsize(data / SEGMENT) == cut + len(torn)
        medium, wal = _log(data, ops)
        assert [payload for _, _, payload in wal.recover()] == [b"first", b"second"]
        assert wal.end == cut
        assert os.path.getsize(data / SEGMENT) == cut
        wal.close()
        medium.close()
        lazyfs.clear_cache()
    finally:
        lazyfs.close()

    lazyfs = LazyFS(work)
    try:
        size = os.path.getsize(data / SEGMENT)
        assert size == cut, f"the power cut brought the torn tail back: {size} bytes, cut at {cut}"
        medium, wal = _log(data, ops)
        assert [payload for _, _, payload in wal.recover()] == [b"first", b"second"]
        assert wal.append(1, b"third") == cut, "the next append did not land at the cut"
        end = wal.end
        wal.close()
        medium.close()
        lazyfs.clear_cache()
    finally:
        lazyfs.close()

    lazyfs = LazyFS(work)
    try:
        assert os.path.getsize(data / SEGMENT) == end, "the power cut lost an acknowledged append"
        medium, wal = _log(data, ops)
        records = [payload for _, _, payload in wal.recover()]
        assert records == [b"first", b"second", b"third"], records
        wal.close()
        medium.close()
    finally:
        lazyfs.close()
    print(f"PASSED: shrink to {cut} and grow to {end} both survived a power cut", flush=True)
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] == ["ingest"]:
        ingest_mutant(argv[1:])
        return 0
    parser = argparse.ArgumentParser(prog="driver.py")
    commands = parser.add_subparsers(dest="command", required=True)
    runs = commands.add_parser("run", help="power cuts at seeded random moments")
    runs.add_argument("--seed", type=int, default=SEED)
    runs.add_argument("--cuts", type=int, default=CUTS)
    commands.add_parser("shrink", help="a cut torn tail and the next append survive power cuts")
    args = parser.parse_args(argv)
    # LazyFS aborts on unmount, over a thread it doesn't join ("terminate
    # called without an active exception"): harmless, but no core file. Every
    # child inherits the limit. Not a `preexec_fn` of LazyFS's own start: it
    # runs Python between fork and exec, and can deadlock there on a lock
    # another thread held at the fork.
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    if args.command == "shrink":
        return shrink()
    return run(args.seed, args.cuts)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
