"""A data directory of an older format is refused by its number, as found.

`tests/fixtures/snapshot-v5/` was written by the real writer of the
revision before decisions were recorded (15b95dd, snapshot version 5, an
audit header holding the log id alone), run from an export of that
revision:

    check = Check("hot", {"__name__": "cpu"}, 50.0,
                           debounce=Samples(2), independent_by=["host"])
    with open_disk_store(d, [check], None, lambda: 1000) as s:
        for t, v in [(1, 10.0), (2, 99.0), (3, 99.0), (4, 10.0)]:
            s.append_batch([({"__name__": "cpu", "host": "a"}, t, v)])
        known_a = os.path.getsize(catalog)
        s.append_batch([({"__name__": "cpu", "host": "b"}, 5, 99.0)])
    os.truncate(catalog, known_a)                  # the catalog lags the WAL
    with open(segment, "ab") as f:                 # half a record after the last
        f.write(bytes([40, 0, 0, 0, 1, 2, 3]))

So it holds an alert fired and resolved (a transition with no phase entry
before it, which this format calls damage), a lagging catalog and a torn
tail: a start of that revision repairs both. This one must repair nothing,
and say why by the format's number, not as damage.

`tests/fixtures/snapshot-v9/` was written by c19f98bd, with the snapshot version 9 and the
audit format 5, in the steps that tests/fixtures/before-deliver-reported/README.md has. Its one definition is a record of its own
(type 29), and lies in a segment that no start reads. So a start reads nothing there that it
does not know but for the two numbers: before they were raised, it went on in this directory.
"""

import shutil
import struct
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check, Samples
from gregoreo.facts.infrastructure.audit_codec import decode_audit_header, encode_audit_header
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import Config, load_config
from gregoreo.verify import verify_log
from tests import restart_tools
from tests.stores import open_disk_store, whole_records

FIXTURE = Path(__file__).parent / "fixtures" / "snapshot-v5"
CPU = {"__name__": "cpu"}
# Refused by a number: the snapshot's, or the audit's, whichever is read
# first. Never "an alert transition ... without its phase entry".
BY_NUMBER = r"unknown snapshot version 5|audit format version"


def _tree(root: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()
    }


def _copy(tmp_path: Path) -> Path:
    data = tmp_path / "data"
    shutil.copytree(FIXTURE, data)
    assert _tree(data) == _tree(FIXTURE)
    return data


def _hot() -> Check:
    return Check("hot", CPU, 50.0, debounce=Samples(2), independent_by=["host"])


def test_a_directory_from_before_decisions_is_refused_by_its_number(tmp_path: Path) -> None:
    data = _copy(tmp_path)
    with pytest.raises(WALCorrupted, match=BY_NUMBER):
        open_disk_store(data, [_hot()], None, lambda: 1000)
    assert _tree(data) == _tree(FIXTURE)  # the torn tail and the catalog as found


def test_verify_refuses_a_directory_from_before_decisions_by_its_number(tmp_path: Path) -> None:
    data = _copy(tmp_path)
    with (
        DiskMedium(data, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=BY_NUMBER),
    ):
        verify_log(medium)
    assert _tree(data) == _tree(FIXTURE)


def test_the_audit_follower_alone_refuses_an_old_audit_by_its_number(tmp_path: Path) -> None:
    # `query` reads audit.log alone: the audit's own number is all it has.
    data = _copy(tmp_path)
    follower = AuditFollower(DiskMedium(data, read_only=True))
    assert follower.poll() == []
    assert follower.poll() == []
    assert follower.problem is not None
    assert "audit format version" in follower.problem
    assert _tree(data) == _tree(FIXTURE)


# --- from before a snapshot said what was replaced and what ended ------------------


V9 = Path(__file__).parent / "fixtures" / "snapshot-v9"
V9_AT = 1_798_243_200_000 + 40 * 15_000  # after its 40 requests
V9_BY_NUMBER = r"unknown snapshot version 9$|unknown audit format version 5$"


def _v9(tmp_path: Path) -> tuple[Path, Config]:
    shutil.copytree(V9, tmp_path, dirs_exist_ok=True)
    return tmp_path / "data", load_config(tmp_path / "config")


def test_a_directory_whose_snapshots_do_not_say_what_ended_is_refused_as_found(
    tmp_path: Path,
) -> None:
    data, config = _v9(tmp_path)
    with (
        DiskMedium(data, base_of) as medium,
        pytest.raises(WALCorrupted, match=V9_BY_NUMBER),
        open_store(medium, config, lambda: V9_AT) as store,
    ):
        # What a start that went on would add, for the tree to tell.
        store.append({"__name__": "temp", "host": "b"}, V9_AT, 0.5)
    assert _tree(data) == _tree(V9 / "data")


def test_verify_refuses_a_directory_whose_snapshots_do_not_say_what_ended(tmp_path: Path) -> None:
    data, _ = _v9(tmp_path)
    with (
        DiskMedium(data, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=V9_BY_NUMBER),
    ):
        verify_log(medium)
    assert _tree(data) == _tree(V9 / "data")


def test_a_follower_refuses_the_audit_whose_definitions_do_not_say_what_they_replaced(
    tmp_path: Path,
) -> None:
    data, _ = _v9(tmp_path)
    with DiskMedium(data, base_of, read_only=True) as medium:
        follower = AuditFollower(medium)
        assert follower.poll() == []
        assert follower.problem is not None
        assert "unknown audit format version 5" in follower.problem
    assert _tree(data) == _tree(V9 / "data")


# --- the audit's format number -----------------------------------------------------


def test_the_audit_header_carries_its_format_version() -> None:
    # AUDIT_HEADER: FORMAT_VERSION u8 | LOG_ID, as a `.col` begins with its
    # own: what a reader of the audit alone refuses an unknown format by.
    from gregoreo.facts.infrastructure.audit_codec import AUDIT_FORMAT_VERSION

    # 2 since a `Delivered` names each notification: an entry of 1 has another layout.
    # 3 since a check's definition has an entry: a reader of 2 knows no such kind.
    # 4 since a check's removal has its time: a body of 3 begins with the name instead.
    # 5 since no config has an entry: a reader of 4 knows a kind that nothing writes.
    # 6 since a definition says which one it replaced: an entry of 5 lost it.
    # 7 since no decision has a definition as its cause: a reader of 6 takes its code.
    assert AUDIT_FORMAT_VERSION == 7
    assert (
        encode_audit_header(restart_tools.LOG_A)
        == struct.pack("<B", AUDIT_FORMAT_VERSION) + restart_tools.LOG_A
    )
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, []) as s:
        s.append(CPU, 1, 1.0)
    first = whole_records(m, AUDIT)[0]
    assert first[1:] == (
        RecordType.AUDIT_HEADER,
        struct.pack("<B", AUDIT_FORMAT_VERSION) + restart_tools.LOG_A,
    )
    assert decode_audit_header(first[1], first[2]) == restart_tools.LOG_A


def test_an_audit_of_an_unknown_format_version_is_refused() -> None:

    # Below, the six before, just above and at the top of the byte: only the one version
    # this code writes is read, an older number as much as a newer one.
    unknown = (0, 1, 2, 3, 4, 5, 6, 8, 255)
    for version in unknown:
        with pytest.raises(WALCorrupted, match=f"unknown audit format version {version}$"):
            decode_audit_header(
                RecordType.AUDIT_HEADER, struct.pack("<B", version) + restart_tools.LOG_A
            )
    # An audit from before the number: its header is the log id alone.
    with pytest.raises(WALCorrupted, match="audit format version"):
        decode_audit_header(RecordType.AUDIT_HEADER, restart_tools.LOG_A)
    # At a start, as found: refused, the medium byte for byte as it was.
    for version in unknown:
        m = MemoryMedium()
        with restart_tools.open_restarted_store(m, [_hot()]) as s:
            s.append({**CPU, "host": "a"}, 1, 99.0)
        m = m.crash()
        entries = m.content(AUDIT)
        entries[0] = (0, RecordType.AUDIT_HEADER, struct.pack("<B", version) + restart_tools.LOG_A)
        m.replace(AUDIT, entries)
        restart_tools.refuses(m, f"unknown audit format version {version}", checks=[_hot()])
