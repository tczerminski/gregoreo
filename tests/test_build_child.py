"""The build child: a `.col` built in a plain child process, framed on its standard output.

What is pinned:
- the frame, byte for byte: a compactor written in another language meets the
  same one, so it is a literal here, never what `encode` answered;
- `decode` refuses whatever is not exactly one frame, and allocates nothing
  for a count or a length the data cannot hold;
- the child, only ever as a real process started from `command(...)`: `main`
  changes the process it runs in (its death signal, its SIGINT), so it is
  never called in the test process.

A test that needs the child held in its build gives it a FIFO as the
segment's path: the child blocks there until the test writes to it or closes it.

The module under test is imported inside the tests: missing, it fails each of
them by name, and the rest of the suite still collects.
"""

import errno
import os
import random
import select
import signal
import subprocess
import sys
import textwrap
import time
import tracemalloc
from pathlib import Path

import pytest

from gregoreo.facts.infrastructure.compacted import Built, build_from_path
from gregoreo.facts.infrastructure.tenant_log import segment_name
from tests.ingest_process import ROOT
from tests.stores import compact_inline, open_disk_store
from tests.test_compaction_store import LOG, SEGMENT_SIZE, batch_at

WAIT = 30  # seconds: only ever reached when a test is already failing
PIPE_BUFFER = 64 << 10  # what a Linux pipe holds before its writer blocks (pipe(7))
HASH = b"\x11" * 32
ENV = {**os.environ, "PYTHONPATH": str(ROOT)}


def _segment(data: Path, *, series: int | None = None) -> tuple[str, bytes, int]:
    """A closed segment a real store wrote: its path, its log's id and its start.

    Never the log's first: its start is 0, which a lost start would match.
    `series`: that many of them a batch, with values that do not compress,
    for a build of a chosen size; None for a few hundred bytes."""
    noise = random.Random(7)
    store = open_disk_store(data, segment_size=SEGMENT_SIZE)
    try:
        t = 0
        while not (start := store.compactable()):
            if start == 0:
                compact_inline(store)
                continue
            t += 1
            assert t < 20, "no segment became compactable"
            store.append_batch(
                batch_at(t)
                if series is None
                else [({"__name__": "m", "i": str(i)}, t, noise.random()) for i in range(series)]
            )
        return str(data / segment_name(start)), store.log_id, start
    finally:
        store.close()


def _run(command: list[str]) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        command, cwd=ROOT, env=ENV, capture_output=True, timeout=WAIT, check=False
    )


def _run_altered(change: str, command: list[str]) -> subprocess.CompletedProcess[bytes]:
    """Run `main` as `command` would, in a child whose surroundings `change` altered first."""
    script = (
        "import ctypes, errno, os, sys\n"
        "from gregoreo.ingest.infrastructure import build_child\n"
        f"{textwrap.dedent(change)}\n"
        "sys.exit(build_child.main(sys.argv[1:]))\n"
    )
    python, _, _, *arguments = command
    return _run([python, "-c", script, *arguments])


def _fifo(directory: Path) -> str:
    path = str(directory / "held.seg")
    os.mkfifo(path)
    return path


def _write_end(fifo: str) -> int:
    """The FIFO's write end, once a child has opened the other: it is in its build.

    A non-blocking open is refused (ENXIO) while nobody reads, so the wait
    is bounded, which a blocking open's would not be."""
    deadline = time.monotonic() + WAIT
    while True:
        try:
            fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            if error.errno != errno.ENXIO:
                raise
            assert time.monotonic() < deadline, "timed out waiting for the child to read"
            time.sleep(0.01)
        else:
            os.set_blocking(fd, True)
            return fd


# --- the frame -------------------------------------------------------------------


@pytest.mark.parametrize("records", [[], [(3, b"")], [(0, b"a"), (255, b""), (7, b"bc")]])
def test_a_build_survives_the_frame(records: list[tuple[int, bytes]]) -> None:
    from gregoreo.ingest.infrastructure.build_child import decode, encode

    built = Built(records, HASH)
    assert decode(encode(built)) == built


def test_a_real_build_survives_the_frame(tmp_path: Path) -> None:
    from gregoreo.ingest.infrastructure.build_child import decode, encode

    built = build_from_path(*_segment(tmp_path))
    assert built.records
    assert decode(encode(built)) == built


def test_the_frame_is_pinned() -> None:
    from gregoreo.ingest.infrastructure.build_child import encode

    # The record count, then the record: its type, its payload's length, its payload.
    expected = bytes.fromhex("01000000 07 02000000 6162") + b"\x11" * 32
    assert encode(Built([(7, b"ab")], b"\x11" * 32)) == expected


def test_a_frame_cut_anywhere_is_refused(tmp_path: Path) -> None:
    from gregoreo.ingest.infrastructure.build_child import BadBuild, decode, encode

    assert issubclass(BadBuild, ValueError)
    for built in (
        Built([], HASH),
        Built([(7, b"ab"), (3, b"")], HASH),
        build_from_path(*_segment(tmp_path)),
    ):
        frame = encode(built)
        for cut in range(len(frame)):
            with pytest.raises(BadBuild):
                decode(frame[:cut])
        with pytest.raises(BadBuild):
            decode(frame + b"\x00")


@pytest.mark.parametrize(
    ("end", "why"),
    [
        (b"\x07\x02\x00\x00\x00a", "2 bytes expected at 9, 1 left"),
        (b"\x07\x02\x00\x00\x00ab" + HASH + b"\x00\x00", "2 bytes after the frame"),
        # Read as signed, this length is -1: a step back, onto 32 bytes left for the hash.
        (b"\x07\xff\xff\xff\xff" + HASH[1:], "4294967295 bytes expected at 9, 31 left"),
    ],
    ids=["cut", "too long", "a length over 2 GiB"],
)
def test_a_refused_frame_says_where_it_went_wrong(end: bytes, why: str) -> None:
    from gregoreo.ingest.infrastructure.build_child import BadBuild, decode

    with pytest.raises(BadBuild, match=f"^{why}$"):
        decode(b"\x01\x00\x00\x00" + end)


@pytest.mark.parametrize(
    ("before", "after"),
    [(b"", HASH), (b"\x01\x00\x00\x00\x07", b"ab" + HASH)],
    ids=["count", "length"],
)
def test_a_number_the_data_cannot_hold_allocates_nothing(before: bytes, after: bytes) -> None:
    # Allocations are counted, not timed. The smallest number comes first:
    # code that did allocate for it (16 MiB at least) fails there, before the
    # largest asks the machine for tens of GiB.
    from gregoreo.ingest.infrastructure.build_child import BadBuild, decode

    for number in (1 << 24, 1 << 31, (1 << 32) - 1):
        frame = before + number.to_bytes(4, "little") + after
        tracemalloc.start()
        try:
            with pytest.raises(BadBuild):
                decode(frame)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert peak < 1 << 20, f"{peak} bytes allocated for {number}"


# --- the child -------------------------------------------------------------------


def test_the_command_runs_the_module_for_this_process() -> None:
    from gregoreo.ingest.infrastructure.build_child import command

    assert command("/data/wal/5.seg", b"\x00\xab" * 8, 5) == [
        sys.executable,
        "-m",
        "gregoreo.ingest.infrastructure.build_child",
        "/data/wal/5.seg",
        "00ab" * 8,
        "5",
        str(os.getpid()),
    ]


def test_the_child_prints_what_build_from_path_builds(tmp_path: Path) -> None:
    # A build a pipe cannot hold at once: the child's write blocks until the
    # reader takes it, and still arrives whole.
    from gregoreo.ingest.infrastructure.build_child import command, decode

    segment = _segment(tmp_path, series=6000)
    child = _run(command(*segment))
    assert (child.returncode, child.stderr) == (0, b"")
    assert len(child.stdout) > PIPE_BUFFER
    assert decode(child.stdout) == build_from_path(*segment)


@pytest.mark.parametrize("why", ["No such file or directory", "another log"])
def test_a_failed_build_exits_1_and_says_why(tmp_path: Path, why: str) -> None:
    from gregoreo.ingest.infrastructure.build_child import command

    path, log_id, start = _segment(tmp_path)
    if why == "another log":
        log_id = b"\xff" * 16
    else:
        path = str(tmp_path / "gone.seg")
    child = _run(command(path, log_id, start))
    assert (child.returncode, child.stdout) == (1, b"")
    [line] = child.stderr.decode().splitlines(keepends=True)
    assert line.endswith("\n")
    assert why in line


@pytest.mark.parametrize("series", [None, 6000], ids=["a small build", "a large build"])
def test_a_build_that_cannot_be_written_is_a_failed_build(
    tmp_path: Path, series: int | None
) -> None:
    # /dev/full refuses every write with ENOSPC. A small frame fits in a
    # buffer whole, so its write fails only when the buffer is flushed: at
    # the interpreter's exit at the latest, which would end the child with
    # 120 and lines of its own on stderr.
    from gregoreo.ingest.infrastructure.build_child import command

    with open("/dev/full", "wb") as full:
        child = subprocess.run(
            command(*_segment(tmp_path, series=series)),
            cwd=ROOT,
            env=ENV,
            stdout=full,
            stderr=subprocess.PIPE,
            timeout=WAIT,
            check=False,
        )
    assert child.returncode == 1
    [line] = child.stderr.decode().splitlines()
    assert "No space left on device" in line


def test_a_child_whose_parent_is_already_gone_builds_nothing(tmp_path: Path) -> None:
    # The segment is a FIFO nobody writes to: a child that began its build
    # before it looked at its parent would block there, and never exit.
    from gregoreo.ingest.infrastructure.build_child import command

    *arguments, parent = command(_fifo(tmp_path), LOG, 0)
    assert parent == str(os.getpid())
    child = _run([*arguments, str(os.getpid() + 1)])
    assert (child.returncode, child.stdout, child.stderr) == (1, b"", b"")


def test_no_parent_is_not_any_parent(tmp_path: Path) -> None:
    # 0 is what `getppid` answers for a parent outside the child's pid
    # namespace: a number to compare like any other, never a wildcard.
    from gregoreo.ingest.infrastructure.build_child import command

    *arguments, _ = command(_fifo(tmp_path), LOG, 0)
    child = _run([*arguments, "0"])
    assert (child.returncode, child.stdout, child.stderr) == (1, b"", b"")


def test_the_child_asks_to_die_with_its_parent_before_it_looks_for_it(tmp_path: Path) -> None:
    # The other way round, a parent that dies between the two leaves a child
    # that saw it alive and gets no signal. The child here is a script that
    # answers `os.getppid` itself: it asks the kernel which signal is set
    # at that moment, says so on stderr, and answers the truth.
    from gregoreo.ingest.infrastructure.build_child import command

    child = _run_altered(
        """
        PR_GET_PDEATHSIG = 2  # linux/prctl.h
        getppid = os.getppid

        def asked():
            death_signal = ctypes.c_int(-1)
            assert ctypes.CDLL(None).prctl(PR_GET_PDEATHSIG, ctypes.byref(death_signal)) == 0
            print("death signal", death_signal.value, file=sys.stderr)
            return getppid()

        os.getppid = asked
        """,
        command(*_segment(tmp_path)),
    )
    assert (child.returncode, child.stderr) == (0, b"death signal 9\n")


def test_a_child_that_cannot_ask_to_die_with_its_parent_builds_nothing(tmp_path: Path) -> None:
    # An option prctl does not know: EINVAL. The segment is a FIFO nobody
    # writes to, so a child that built all the same would never exit.
    from gregoreo.ingest.infrastructure.build_child import command

    child = _run_altered("build_child.PR_SET_PDEATHSIG = -1", command(_fifo(tmp_path), LOG, 0))
    assert (child.returncode, child.stdout) == (1, b"")
    [line] = child.stderr.decode().splitlines()
    assert "prctl" in line
    assert str(errno.EINVAL) in line


def test_a_failure_with_a_message_of_many_lines_is_still_one_line(tmp_path: Path) -> None:
    from gregoreo.ingest.infrastructure.build_child import command

    child = _run_altered(
        """
        def fails():
            raise ValueError("one\\ntwo")

        os.getppid = fails
        """,
        command(*_segment(tmp_path)),
    )
    assert (child.returncode, child.stdout) == (1, b"")
    [line] = child.stderr.decode().splitlines()
    assert "one" in line
    assert "two" in line


def test_what_ends_the_child_is_no_failed_build(tmp_path: Path) -> None:
    # Not an `Exception`: it passes through `main`, which reports nothing.
    from gregoreo.ingest.infrastructure.build_child import command

    child = _run_altered(
        """
        def ends():
            raise SystemExit(7)

        os.getppid = ends
        """,
        command(*_segment(tmp_path)),
    )
    assert (child.returncode, child.stdout, child.stderr) == (7, b"", b"")


def test_the_child_ignores_sigint(tmp_path: Path) -> None:
    # Ctrl-C reaches the whole foreground process group. The signal is sent
    # while the child waits for its segment, so it is there before the bytes
    # that let the build finish.
    from gregoreo.ingest.infrastructure.build_child import command, decode

    path, log_id, start = _segment(tmp_path)
    fifo = _fifo(tmp_path)
    with subprocess.Popen(
        command(fifo, log_id, start),
        cwd=ROOT,
        env=ENV,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as child:
        try:
            with open(_write_end(fifo), "wb") as segment:
                child.send_signal(signal.SIGINT)
                segment.write(Path(path).read_bytes())
            out, err = child.communicate(timeout=WAIT)
        finally:
            child.kill()
    assert (child.returncode, err) == (0, b"")
    assert decode(out) == build_from_path(path, log_id, start)


def test_the_child_ends_by_sigterm(tmp_path: Path) -> None:
    # Only SIGINT is ignored. A SIGTERM is for the child alone (an operator's,
    # a container's stop), and one in the middle of a build ends it: the
    # segment never comes, so nothing else would.
    from gregoreo.ingest.infrastructure.build_child import command

    fifo = _fifo(tmp_path)
    with subprocess.Popen(
        command(fifo, LOG, 0), cwd=ROOT, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    ) as child:
        try:
            with open(_write_end(fifo), "wb"):
                child.send_signal(signal.SIGTERM)
                out, err = child.communicate(timeout=WAIT)
        finally:
            child.kill()
    assert (child.returncode, out, err) == (-signal.SIGTERM, b"", b"")


@pytest.mark.process
def test_the_child_dies_with_its_parent(tmp_path: Path) -> None:
    # `ingest` may be killed -9 mid-build: its child must not live on. The
    # test holds the FIFO's write end, so the child never sees an end of
    # file it could exit on by itself, and its death is what closes the read
    # end: poll reports that as POLLERR, whether or not PID 1 has reaped it.
    from gregoreo.ingest.infrastructure.build_child import command

    fifo = _fifo(tmp_path)
    assert command(fifo, LOG, 0)  # the parent below imports it: missing, it fails here
    script = textwrap.dedent(
        f"""
        import subprocess
        from gregoreo.ingest.infrastructure.build_child import command
        subprocess.run(command({fifo!r}, {LOG!r}, 0))
        """
    )
    with subprocess.Popen([sys.executable, "-c", script], cwd=ROOT, env=ENV) as parent:
        try:
            write_end = _write_end(fifo)
        finally:
            parent.kill()
    try:
        poller = select.poll()
        poller.register(write_end, 0)
        assert poller.poll(WAIT * 1000) == [(write_end, select.POLLERR)], "the child lives on"
    finally:
        os.close(write_end)  # a child that did live on reads its end of file here
