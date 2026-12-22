"""The crash model's damage seams: `MemoryMedium.content`, `replace`, `TORN`.

On disk a test damages a file through the file system; the model has none,
so these are how a test reads a file's records and puts damaged ones back,
beside `crash`, `tear` and `fail_after` (ADR 0023, ADR 0024).
"""

from collections.abc import Iterator

import pytest

from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium, SimulatedCrash, Torn
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted

NAME = "wal/x.seg"


def _written(base: int = 0) -> MemoryMedium:
    m = MemoryMedium()
    file = m.open(NAME, base)
    list(file.recover())
    file.append(1, b"one")
    file.append(2, b"two")
    file.close()
    return m


def test_content_is_the_file_s_records_as_appended() -> None:
    m = _written(base=100)
    assert m.content(NAME) == [(100, 1, b"one"), (100 + HEADER_SIZE + 3, 2, b"two")]


def test_content_shows_a_torn_tail_as_torn() -> None:
    m = _written()
    m.tear(NAME)
    *_, last = m.content(NAME)
    assert last is TORN
    assert isinstance(last, Torn)


def test_content_is_a_copy() -> None:
    m = _written()
    m.content(NAME).clear()
    assert len(m.content(NAME)) == 2


def test_content_of_a_missing_file_is_a_key_error_as_size() -> None:
    with pytest.raises(KeyError):
        MemoryMedium().content(NAME)


def test_content_and_replace_round_trip() -> None:
    m = _written(base=100)
    entries = m.content(NAME)
    m.replace(NAME, entries, 100)
    assert m.content(NAME) == entries
    file = m.open(NAME, 100)
    assert list(file.recover(strict=True)) == entries


def test_replace_creates_a_missing_file_with_its_base() -> None:
    m, source = MemoryMedium(), _written(base=100)
    m.replace(NAME, source.content(NAME), 100)
    assert m.names() == [NAME]
    assert m.size(NAME) == source.size(NAME)
    file = m.open(NAME, 100)
    assert list(file.recover(strict=True)) == source.content(NAME)
    # Written to from its end on, as any file.
    assert file.append(3, b"") == 100 + source.size(NAME)


def test_replace_base_defaults_to_zero() -> None:
    m = MemoryMedium()
    m.replace(NAME, [])
    with pytest.raises(ValueError, match="starts at 0"):
        m.open(NAME, 5)


def test_replace_puts_damage_where_recovery_finds_it() -> None:
    # A torn record in the middle: what a flipped byte is to a reader.
    m = _written()
    first, second = m.content(NAME)
    m.replace(NAME, [first, TORN, second])
    with pytest.raises(WALCorrupted):
        list(m.open(NAME).recover())


def test_a_torn_tail_put_back_as_another_torn_and_torn_again_is_one_torn_tail() -> None:
    # Any Torn is a torn record, not only TORN: the class is public.
    m = _written()
    whole = m.content(NAME)
    m.replace(NAME, [*whole, Torn()])
    m.tear(NAME)
    assert sum(isinstance(e, Torn) for e in m.content(NAME)) == 1
    assert list(m.open(NAME).recover()) == whole
    assert m.content(NAME) == whole  # the tail is cut


def test_replace_refuses_another_base_than_the_file_s_and_changes_nothing() -> None:
    m = _written(base=100)
    before = m.content(NAME)
    with pytest.raises(ValueError, match=f"{NAME} starts at 100, not 0"):
        m.replace(NAME, [])
    assert m.content(NAME) == before
    assert m.names() == [NAME]


def test_a_dead_medium_refuses_content_and_replace_and_changes_nothing() -> None:
    m = _written()
    before = m.content(NAME)
    after = m.crash()
    with pytest.raises(RuntimeError, match="crashed"):
        m.content(NAME)
    with pytest.raises(RuntimeError, match="crashed"):
        m.replace(NAME, [])
    with pytest.raises(RuntimeError, match="crashed"):
        m.replace("other", [])
    # What a restart sees is what the medium held when it died.
    assert after.names() == [NAME]
    assert after.content(NAME) == before


def test_a_medium_dead_from_a_simulated_crash_refuses_replace() -> None:
    m = _written()
    m.fail_after(1)
    file = m.open(NAME)
    list(file.recover())
    with pytest.raises(SimulatedCrash):
        file.append(3, b"three")
    with pytest.raises(RuntimeError, match="crashed"):
        m.replace(NAME, [])
    assert len(m.crash().content(NAME)) == 2


def test_replace_does_not_count_against_fail_after() -> None:
    # Damage is the test's, not a write of the process: the armed failure
    # still falls on the process's own n-th append.
    m = _written()
    m.fail_after(2)
    m.replace(NAME, m.content(NAME)[:1])
    m.replace("other", [])
    assert m.failure_pending
    file = m.open(NAME)
    list(file.recover())
    file.append(3, b"three")  # the first
    assert m.failure_pending
    with pytest.raises(SimulatedCrash):
        file.append(4, b"four")  # the second
    assert not m.failure_pending


def test_a_handle_open_before_replace_sees_the_new_content() -> None:
    # The file is rewritten in place, as damage on disk is (a flipped byte,
    # a cut, a file copied over another), not swapped for a new one as a
    # rename(2) over it would: a handle the process already holds reads the
    # damaged records, and a handle opened afterwards reads the same.
    m = _written()
    held = m.open(NAME)
    first, second = list(held.recover())
    m.replace(NAME, [first, TORN, second])
    with pytest.raises(WALCorrupted):
        list(held.recover())
    with pytest.raises(WALCorrupted):
        list(m.open(NAME).recover())


def test_a_handle_open_before_replace_reads_a_shortened_file_to_its_new_end() -> None:
    m = _written()
    held = m.open(NAME)
    first, _ = list(held.recover())
    m.replace(NAME, [first])
    assert list(held.recover()) == [first]
    assert held.end == first[0] + HEADER_SIZE + len(first[2])


_End = HEADER_SIZE + 3  # of each of `_written`'s two records


@pytest.mark.parametrize(
    "records",
    [
        [(0, 1, b"one"), (_End, 2, b"two"), (2 * _End, 3, b"three")],
        [(0, 1, b"one")],
        [],
        [(0, 1, b"one"), (_End, 2, b"two"), TORN],
        [(0, 1, b"one"), Torn()],
    ],
    ids=["longer", "shorter", "emptied", "torn tail", "last record torn"],
)
def test_a_handle_open_before_replace_appends_only_where_it_ends(
    records: list[tuple[int, int, bytes] | Torn],
) -> None:
    # As a file changed on disk under a live log refuses its next append.
    # Refused before the write: an armed failure still waits for one.
    m = _written()
    held = m.open(NAME)
    list(held.recover())
    m.replace(NAME, records)
    m.fail_after(1)
    with pytest.raises(OSError, match="the file does not end at the log's end"):
        held.append(4, b"four")
    assert m.content(NAME) == records
    assert m.failure_pending
    list(held.recover())
    with pytest.raises(SimulatedCrash):
        held.append(4, b"four")


def test_replace_keeps_its_own_copy_of_the_entries() -> None:
    # The file holds what was passed at the call: a list changed afterwards
    # by its caller changes nothing, and entries given once (a generator)
    # are there at every read.
    m = _written()
    entries = m.content(NAME)
    m.replace(NAME, entries)
    entries.clear()
    assert len(m.content(NAME)) == 2
    m.replace("other", (e for e in m.content(NAME)))
    assert m.content("other") == m.content("other") == m.content(NAME)


def test_replace_with_entries_that_fail_half_way_changes_nothing() -> None:
    m = _written()
    before = m.content(NAME)

    def failing() -> Iterator[tuple[int, int, bytes] | Torn]:
        yield before[0]
        raise OSError("half-way")

    for name in (NAME, "missing"):
        with pytest.raises(OSError, match="half-way"):
            m.replace(name, failing())
    assert m.names() == [NAME]
    assert m.content(NAME) == before


def test_a_torn_failure_through_a_deleted_file_s_handle_leaves_the_new_file_alone() -> None:
    # A handle keeps the file it was opened on, as an fd keeps an unlinked
    # file on disk: its torn write lands there, not in a file created
    # under the same name since.
    m = _written()
    held = m.open(NAME)
    list(held.recover())
    m.delete(NAME)
    created = m.open(NAME)
    list(created.recover())
    created.append(1, b"new")
    m.fail_after(1, torn=True)
    with pytest.raises(SimulatedCrash):
        held.append(2, b"late")
    assert m.crash().content(NAME) == [(0, 1, b"new")]
