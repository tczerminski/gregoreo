"""A `LogReader` opened at every system call of a living writer.

`query` and `verify` read the log beside `ingest`, with no lock and no word from
it, so a reader may open the directory between any two of the writer's calls. Here
it does: the writer runs one script (a creation, rolls, a compaction, one left open
and aborted, series dropped, segments deleted past the TTL, the audit written after
each fact), and at each call that changes a file readers open the log, local and
full. Each write is done in two halves with a look between them, as another process
may see it, so every record of every file is met torn.

Two questions, one per test:

- the log read at once, between two calls: all of what was written by then;
- a log opened, then read only after the writer went on: when the read is refused,
  so that `query` and `verify` must read again, and when it stands but names files
  in `LogReader.gone`, which `verify` then holds to the log's facts, and reads again
  only if none explains them.

The kill sweeps read what a dead writer left, after its last call. What they leave
to this file is the living one: no lock is free, no repair comes, and files go while
a reader holds them open.
"""

import contextlib
import os
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application.config import Retention
from tests.disk_faults import Unsynced
from tests.stores import compact_inline, open_test_store, read_segment

TTL = 12


@contextlib.contextmanager
def _noted(note: str) -> Iterator[None]:
    """A failure inside carries `note`: where in the script it was."""
    try:
        yield
    except BaseException as error:
        error.add_note(note)
        raise


class Watched(Unsynced):
    """The writer's calls, `look` run after each that changes a file, and in the middle
    of each write. The other calls (a read, a sync, a lock) leave the files as the look
    before them saw them.

    `changes`: how many looks there were, this one too; `whole`: the bytes of each
    file's finished writes, by name, from the writes themselves; `writes`: how many
    there were; `half`: the file whose write is half done; `deleted`: the files deleted,
    in order, each with the segment that holds the fact its deletion follows: the active
    one, as the fact is the writer's last write to the log. None for the `.col` of an
    aborted compaction, which no fact names."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.look: Callable[[], None] = lambda: None
        self.changes = 0
        self.whole: Counter[str] = Counter()
        self.writes: Counter[str] = Counter()
        self.half: str | None = None
        self.deleted: list[tuple[str, int | None]] = []
        self._names: dict[int, str] = {}

    def segments(self) -> list[int]:
        """The starts of the segments whose snapshot is whole: header, snapshot and its
        end are the first three writes of a segment's file."""
        names = self.root.glob("wal/*")
        return sorted({int(p.stem) for p in names if self.writes[f"wal/{p.stem}.seg"] >= 3})

    def present(self) -> set[str]:
        """The files there are now: an aborted `.col` may have been begun again."""
        return {self._name(path) for path in self.root.rglob("*")}

    def _look(self, where: str) -> None:
        self.changes += 1
        with _noted(f"at change {self.changes}, {where}"):
            self.look()

    def _name(self, path: str | os.PathLike[str]) -> str:
        return os.path.relpath(path, self.root)

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._names[fd] = self._name(path)
        if flags & os.O_CREAT:
            try:
                self._look(f"after the create of {self._names[fd]}")
            except BaseException:
                self.close(fd)  # the caller never gets it
                raise
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        name, half = self._names[fd], len(data) // 2
        assert super().write(fd, data[:half]) == half
        self.half = name
        self._look(f"in the middle of a write to {name}")
        self.half = None
        assert super().write(fd, data[half:]) == len(data) - half
        self.whole[name] += len(data)
        self.writes[name] += 1
        self._look(f"after a write to {name}")
        return len(data)

    @override
    def unlink(self, path: str | os.PathLike[str]) -> None:
        super().unlink(path)
        name = self._name(path)
        aborted = name.endswith(".col") and (self.root / name).with_suffix(".seg").exists()
        self.deleted.append((name, None if aborted else self.segments()[-1]))
        self._look(f"after the delete of {name}")

    @override
    def mkdir(self, path: str | os.PathLike[str]) -> None:
        super().mkdir(path)
        self._look(f"after the mkdir of {self._name(path)}")

    @override
    def truncate(self, fd: int, size: int) -> None:
        raise AssertionError("a writer that was never killed cuts nothing")


type Sample = tuple[int, float]  # time, value: no two of the script are equal


class Script:
    """What the writer does, and what of it was written, by the test's own account."""

    def __init__(self, root: Path) -> None:
        self.ops = Watched(root)
        # The samples of each segment, by its start: a batch goes to the segment that
        # is active as it begins, by the files' names. The batch in flight apart, with
        # how many writes its segment's file had before it: it is one record.
        self.sent: dict[str, list[Sample]] = {}
        self.in_flight: tuple[str, int, list[Sample]] | None = None
        self.now = 0

    def written(self, segment: int) -> list[Sample]:
        name = _seg(segment)
        samples = list(self.sent.get(name, ()))
        if self.in_flight is not None and self.in_flight[0] == name:
            _, before, batch = self.in_flight
            samples += batch if self.ops.writes[name] > before else []
        return samples

    def run(self) -> None:
        with (
            DiskMedium(self.ops.root, base_of, ops=self.ops) as medium,
            open_test_store(
                medium, clock=lambda: self.now, segment_size=160, retention=Retention(ttl_ms=TTL)
            ) as store,
        ):
            for t in range(1, 25):
                self.now = t
                hosts = "abc" if t < 6 else "ab"  # "c" falls silent, and is dropped
                batch = [({"host": h}, t, t + i / 4) for i, h in enumerate(hosts)]
                active = _seg(self.ops.segments()[-1])
                samples = [(t, v) for _, t, v in batch]
                self.in_flight = active, self.ops.writes[active], samples
                assert None not in store.append_batch(batch).lsns
                self.in_flight = None
                self.sent.setdefault(active, []).extend(samples)
                if t == 9:
                    store.drop_series({"host": "b"}, "by hand")
                if t in (12, 14, 20):
                    assert compact_inline(store) is not None
                if t in (16, 18):
                    start = store.compactable()
                    assert start is not None
                    built = compacted.build(store.log_id, start, read_segment(medium, start))
                    assert store.compaction_begin(start)
                    assert store.compaction_write(start, built.records[:2])
                    if t == 16:
                        store.compaction_abort(start)
                    else:
                        assert store.compaction_write(start, built.records[2:])
                        assert store.compaction_commit(start, built.physical_hash)


def _seg(start: int) -> str:
    return f"wal/{start:020d}.seg"


def _col(start: int) -> str:
    return f"wal/{start:020d}.col"


class Opened:
    """A log opened as `query` (local) or `verify` (full) opens it, not read yet."""

    def __init__(self, root: Path, *, full_read: bool) -> None:
        self.full_read = full_read
        self.mode = "full" if full_read else "local"
        self.medium = DiskMedium(root, base_of, read_only=True)
        self.names = set(self.medium.names())
        self.log = LogReader(self.medium, full_read=full_read)
        try:
            self.events = self.log.recover()[1]
        except BaseException:
            self.close()
            raise

    def read(self) -> list[Sample]:
        return [
            (r.event.sample.timestamp, r.event.sample.value)
            for r in self.events
            if isinstance(r.event, SampleAppended)
        ]

    def close(self) -> None:
        self.log.close()
        self.medium.close()


def test_a_reader_opened_at_every_call_reads_all_that_was_written(tmp_path: Path) -> None:
    script = Script(tmp_path)
    looks: Counter[str] = Counter()

    def look() -> None:
        segments = script.ops.segments()
        looks["looks"] += 1
        for full_read in (False, True):
            # No log until segment 0's snapshot is whole, and from then on always one.
            if not segments:
                with pytest.raises(LogNotCreated):
                    Opened(tmp_path, full_read=full_read)
                looks["not created"] += 1
                continue
            opened = Opened(tmp_path, full_read=full_read)
            with _noted(f"{opened.mode} read"), contextlib.closing(opened):
                read = segments if full_read else segments[-2:]
                assert opened.read() == [s for start in read for s in script.written(start)]
                # To the last whole record: no byte of a write half done, none less.
                active = segments[-1]
                assert opened.log.replayed_to() == active + script.ops.whole[_seg(active)]
                assert opened.log.gone() == {}
        names = {p.name for p in (tmp_path / "wal").glob("*")}
        half = script.ops.half or ""
        looks["half of a WAL record"] += half.endswith(".seg")
        looks["half of a .col record"] += half.endswith(".col")
        looks["half of an audit record"] += half == "audit.log"
        looks["half of a catalog record"] += half.endswith(".catalog")
        looks["a segment begun"] += bool(segments) and len({n[:-4] for n in names}) > len(segments)
        looks["both forms"] += len({n[:-4] for n in names}) < len(names)
        looks["two catalogs"] += len(list(tmp_path.glob("*.catalog"))) > 1

    script.ops.look = look
    script.run()
    assert all(looks.values()), looks
    assert script.ops.segments()[0] > 0  # retention deleted the oldest


# What each delay has to reach, by the reader's mode; more is no failure, as which outcomes
# a delay meets besides hangs on the script's sizes. The rule itself is asserted in `read`.
@pytest.mark.parametrize(
    ("held", "shares", "local", "full"),
    [
        # Read again after one change: only an aborted `.col`, as no roll fits in one.
        (1, 1, {"whole", "explained", "read again"}, {"whole", "explained", "read again"}),
        (10, 1, {"whole", "explained", "read again"}, {"whole", "explained", "gone"}),
        (30, 3, {"whole", "explained", "read again"}, {"whole", "explained", "gone"}),
        (80, 8, {"explained", "read again"}, {"explained", "gone", "read again"}),
        (
            1_000,
            20,
            {"explained", "read again", "active gone, not named"},
            {"explained", "gone", "read again", "active gone, named"},
        ),
    ],
    ids=["for 1 change", "for 10 changes", "for 30 changes", "for 80 changes", "to the end"],
)
def test_an_opened_log_read_later_is_refused_only_when_its_facts_do_not_say_why(
    tmp_path: Path, held: int, shares: int, local: set[str], full: set[str]
) -> None:
    """When a log already opened must be read again, exactly: every other read of it,
    however late, stands.

    A reader opens every segment file it lists, and reads the facts of its last
    segment as it reads that one. So of a file deleted after the opening:

    - the fact is in a segment it reads (no roll in between): the log explains the
      deletion, and the read is whole;
    - the fact is in a segment begun since, and the file is of a segment closed at the
      opening: this reader's manifest still names it. A local read, which looks only at
      whether the file is there, refuses. A full one has read it through the open file,
      and says it is `gone`;
    - the same, but the file is of the segment active at the opening: no manifest names
      that one. A local read stands and says nothing of it, having read it whole up to
      where it ended; a full one says it is `gone`;
    - the file is a `.col` the reader opens late, for it stood beside its `.seg`, or
      was committed since: nothing was read of it, and both modes refuse.

    Each refusal is one of the two errors `verify` and `query` read again on, and a
    log opened at that same moment is read whole: the test above, at every call.

    A file deleted before the reader opened it, between its listing and its open, is
    not met here: the opening itself then raises FileNotFoundError. For `verify` that is
    test_verify_retries_when_a_segment_goes_under_it (tests/test_verify.py), for `query`
    test_a_segment_retention_deletes_as_the_active_one_is_opened_is_read_again
    (tests/test_chart_reads.py).

    A log held open costs a descriptor for each of its files, up to 5,000 at once with
    one opened at every change and held to the end, and 1,024 is a common limit. So the
    script runs `shares` times, and each run opens the log at its share of the changes:
    together, at every one. Options were raising the process's limit, which would raise
    it for every test after this one, or fewer changes."""
    outcomes: Counter[str] = Counter()
    for share in range(shares):
        _hold_a_share(tmp_path / str(share), held, share, shares, outcomes)
    needed = {*(f"local: {o}" for o in local), *(f"full: {o}" for o in full)}
    assert needed <= set(outcomes), outcomes


def _hold_a_share(root: Path, held: int, share: int, shares: int, outcomes: Counter[str]) -> None:
    root.mkdir()
    script = Script(root)
    waiting: list[tuple[int, Opened, list[int], int]] = []

    def read(opened: Opened, segments: list[int], before: int) -> str:
        active = segments[-1]
        deleted = script.ops.deleted[before:]
        names = {name for name, _ in deleted}
        told = {name for name, fact in deleted if fact is not None and fact <= active}
        untold = {name for name, fact in deleted if fact is not None and fact > active}
        past = {s for s in segments if {_seg(s), _col(s)} & untold}
        # A `.col` read only when asked for: listed beside its `.seg`, or named by a
        # compaction's fact that this reader reads.
        late = {
            s
            for s in segments
            if _seg(s) in opened.names
            and _col(s) in names - script.ops.present()
            and (_col(s) in opened.names or _seg(s) in told)
        }
        # The segment active at the opening is in no manifest: a local read misses only
        # the others.
        if late or (past - {active} and not opened.full_read):
            with pytest.raises((WALCorrupted, FileNotFoundError)):
                opened.read()
            return "read again"
        replayed = segments if opened.full_read else segments[-2:]
        assert opened.read() == [x for start in replayed for x in script.written(start)]
        assert opened.log.gone().keys() == (past if opened.full_read else set())
        if active in past:
            return "active gone, named" if opened.full_read else "active gone, not named"
        return "gone" if past else "explained" if opened.names & told else "whole"

    def read_those_opened_by(change: int) -> None:
        while waiting and waiting[0][0] <= change:
            at, opened, segments, before = waiting.pop(0)
            with (
                _noted(f"{opened.mode} read of a log opened at change {at}, share {share}"),
                contextlib.closing(opened),
            ):
                outcomes[f"{opened.mode}: {read(opened, segments, before)}"] += 1

    def look() -> None:
        now = script.ops.changes
        read_those_opened_by(now - held)
        if now % shares == share and (segments := script.ops.segments()):
            for full_read in (False, True):
                opened = Opened(root, full_read=full_read)
                waiting.append((now, opened, segments, len(script.ops.deleted)))

    script.ops.look = look
    try:
        script.run()
        read_those_opened_by(script.ops.changes)
    finally:
        for _, opened, _, _ in waiting:
            opened.close()
