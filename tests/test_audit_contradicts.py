"""An audit whose bytes decode and whose facts contradict each other is damaged.

`Owed` refuses a decision older than the last one, and one that is owed already. The order of
the audit rules both out before anything is folded: an entry's LSN never goes down, and at one
LSN no two decisions have one name. So `deliver` hears of such an audit from its follower, as
of any damage, and exits with 65 and the audit's name.
"""

import itertools
import os
import threading
from dataclasses import replace
from pathlib import Path

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import DropReason, Labels, SeriesId
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
    DropCause,
    OperatorDropEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.owed import Owed, audited
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.verify import verify_log
from tests.answering_port import AnsweringPort, Said, ack
from tests.audit_entries import DB, V2, WEB, defined, firing, phase, removed, resolved, running
from tests.check_facts import AT, CPU_80, CPU_80_IDENTITY, CPU_90, CPU_90_IDENTITY, UP, UP_IDENTITY
from tests.check_lives import MINUTE, Shard
from tests.definitions_kept import Kept, cpu, up
from tests.deliver_runs import NEWS, arguments, assert_journaled, config_in, written
from tests.explain_store import WALL, Receipts
from tests.log_tools import verify_refuses
from tests.medium_tools import files, segments
from tests.owed_tools import in_store
from tests.port_client import socket_directory
from tests.stores import (
    audit_writes,
    disk_events,
    holds,
    open_disk_store,
    open_test_store,
    whole_records,
)


@pytest.mark.parametrize("again", [-1, -2], ids=["a decision twice", "an older one after it"])
def test_deliver_blames_the_audit_and_exits_65(
    again: int, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config, data, journal = config_in(tmp_path), tmp_path / "data", tmp_path / "journal.jsonl"
    data.mkdir()
    fired, resolved = written(config, data)
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        # The bytes that the store wrote for a decision, once more.
        file.append(RecordType.AUDIT, [payload for _, _, payload in file.recover()][again])
        file.close()
    # The follower looks twice before it believes damage.
    waits = iter(range(10))
    monkeypatch.setattr(threading.Event, "wait", lambda *_: next(waits) < 0)
    with (
        socket_directory() as directory,
        AnsweringPort(directory / "port", Said(NEWS, ack(2))) as peer,
    ):
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        given = arguments(data, journal, directory / "port")
        assert main(given, on_signal=lambda *_: None) == 65
    err = capsys.readouterr().err
    assert err.startswith(f"data directory {data}: audit.log can't be followed: ")
    assert err.count("\n") == 1
    assert_journaled(journal, config, fired, resolved)  # all before it was told


def test_what_the_order_of_the_audit_allows_contradicts_nothing() -> None:
    """A removal decides, whether it is a fact or a closing: in an audit of either, `Owed`
    hears of a decision."""
    entries: list[AuditEntry] = []
    for n in (1, 2):
        entries += [
            running(n),
            removed(n, version=V2),
            removed(n),
            phase(n),
            firing(n),
            firing(n, cause=Cause.CHECK_DEFINED),
        ]
    accepted = 0
    for some in itertools.product(entries, repeat=4):
        [payload] = write_records(some)
        try:
            read = AuditScanner().feed(100, RecordType.AUDIT, payload)
        except WALCorrupted:
            continue
        accepted += 1
        owed = Owed[AuditEntry]()
        for entry in read:
            audited(owed, entry, lambda told: told)  # a ValueError for a contradiction
        assert len(owed) > 0
    assert accepted > 0


# --- a removal: the fact itself, or the closing of the fact before it -----------------------


def _read(*entries: AuditEntry) -> list[AuditEntry]:
    [payload] = write_records(entries)
    return AuditScanner().feed(100, RecordType.AUDIT, payload)


def _at(lsn: int, identity: str) -> AuditEntry:
    name, _, version = identity.rpartition("@")
    return removed(lsn, name, version)


def _announced(lsn: int, identity: str) -> AuditEntry:
    name, _, version = identity.rpartition("@")
    return firing(lsn, name, version, cause=Cause.CHECK_DEFINED)


def test_a_removal_alone_at_its_lsn_is_a_fact_and_one_after_a_definition_is_its_closing(
    tmp_path: Path,
) -> None:
    """One entry says both: which one it is, is said by what stands before it at its LSN."""
    alone: list[AuditEntry] = [defined(1, CPU_90), _at(2, CPU_90_IDENTITY)]
    assert _read(*alone) == alone
    first = [_at(0, CPU_90_IDENTITY)]  # of a definition that is no longer in the audit
    assert _read(*first) == first
    closing: list[AuditEntry] = [
        defined(1, CPU_90),
        defined(2, CPU_80, replaces=1),
        _at(2, CPU_90_IDENTITY),
        _announced(2, CPU_80_IDENTITY),
    ]
    assert _read(*closing) == closing

    # And as the log's own writer gives them to its audit.
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    shard.define("hot", 0.8)
    shard.remove("hot")
    read = [entry for write in audit_writes(shard.data).values() for entry in write]
    kinds = [(type(entry).__name__, entry.lsn) for entry in read]
    [first_at, second_at] = [lsn for _, lsn, _ in shard.written()]
    removed_at = kinds[-2][1]
    assert [kind for kind in kinds if kind[0] != "DeliveredEntry"] == [
        ("CheckDefinedEntry", first_at),
        ("CheckDefinedEntry", second_at),
        ("CheckRemovedEntry", second_at),
        ("CheckRemovedEntry", removed_at),
    ]
    assert removed_at > second_at


def _caused() -> dict[AuditEntry | None, list[AuditEntry]]:
    """The model: what each fact may decide at its LSN, in the audit's order. None is a sample,
    which the audit does not hold. The versions of `cpu_high` sort 80 before 90, and both before
    `up`; of one version, the hosts sort db before web."""
    old, runs = (name.rpartition("@")[2] for name in (CPU_90_IDENTITY, CPU_80_IDENTITY))
    up = UP_IDENTITY.rpartition("@")[2]
    closings = [_at(1, identity) for identity in (CPU_80_IDENTITY, CPU_90_IDENTITY, UP_IDENTITY)]
    of_80: list[AuditEntry] = [
        firing(1, "cpu_high", runs, DB, Cause.CHECK_DEFINED),
        _announced(1, CPU_80_IDENTITY),
    ]
    of_90, of_up = _announced(1, CPU_90_IDENTITY), _announced(1, UP_IDENTITY)

    def _drops(reason: DropReason) -> list[AuditEntry]:
        operator = resolved(1, "cpu_high", old, cause=Cause.SERIES_DROPPED)
        cause = DropCause(reason, "gone" if reason is DropReason.OPERATOR else "", WEB)
        return [phase(1, "cpu_high", old, dropped=reason), replace(operator, drop=cause)]

    return {
        None: [
            phase(1, "cpu_high", old),
            firing(1, "cpu_high", old),
            phase(1, "up", up),
            firing(1, "up", up),
        ],
        defined(1, CPU_80, replaces=0): [closings[1], *of_80],
        defined(1, CPU_90, replaces=0): [closings[0], of_90],
        # A name's first ended nothing. An alert may still go on under it: its state is kept
        # by the check's name.
        defined(1, CPU_80): of_80,
        defined(1, UP): [of_up],
        OperatorDropEntry(1, 10, "gone", (WEB,)): _drops(DropReason.OPERATOR),
        OperatorDropEntry(1, 10, "", (WEB,)): [],
        TTLDropEntry(1, 10, 1, SeriesId(4), SeriesId(4)): _drops(DropReason.TTL),
        **{removal: [] for removal in closings},
    }


def test_the_order_of_the_audit_is_the_one_of_a_small_model() -> None:
    """Every sequence of up to three entries at one LSN: the scanner takes a fact with some of
    what it may decide, in order, and refuses the rest. An alert that a sample moved comes right
    after its series' phase."""
    caused = _caused()
    allowed: set[tuple[AuditEntry, ...]] = set()
    for fact, decided in caused.items():
        head = () if fact is None else (fact,)
        for count in range(4 - len(head)):
            for some in itertools.combinations(decided, count):
                moved = [i for i, entry in enumerate(some) if isinstance(entry, TransitionEntry)]
                if fact is None and any(
                    i == 0 or some[i - 1] is not decided[decided.index(some[i]) - 1] for i in moved
                ):
                    continue
                allowed.add(head + some)
    allowed.remove(())

    entries = list({entry: None for of in caused.values() for entry in of} | dict.fromkeys(caused))
    given = [entry for entry in entries if entry is not None]
    assert len(given) == 22
    taken: set[tuple[AuditEntry, ...]] = set()
    for count in (1, 2, 3):
        for some in itertools.product(given, repeat=count):
            try:
                read = _read(*some)
            except WALCorrupted:
                continue
            assert tuple(read) == some
            taken.add(some)
    assert taken - allowed == set()
    assert allowed - taken == set()


@pytest.mark.parametrize(
    "entries",
    [
        pytest.param(
            [defined(1, CPU_80, replaces=0), _at(1, UP_IDENTITY)], id="closes another check"
        ),
        pytest.param(
            [defined(1, CPU_80, replaces=0), _at(1, CPU_80_IDENTITY)], id="closes what it defines"
        ),
        pytest.param(
            [defined(1, CPU_80), _at(1, CPU_90_IDENTITY)], id="a name's first closes a version"
        ),
        pytest.param(
            [defined(1, CPU_80), _announced(1, CPU_90_IDENTITY)], id="announces another version"
        ),
        pytest.param(
            [defined(1, CPU_80), _announced(1, UP_IDENTITY)], id="announces another check"
        ),
        pytest.param([defined(1, CPU_80), firing(1)], id="a definition decides no sample"),
        pytest.param([_at(1, CPU_90_IDENTITY), _at(1, UP_IDENTITY)], id="two removals"),
        pytest.param([_at(1, CPU_90_IDENTITY), _at(1, CPU_90_IDENTITY)], id="a removal twice"),
        pytest.param(
            [_at(1, CPU_90_IDENTITY), _announced(1, CPU_90_IDENTITY)], id="a removal announces"
        ),
        pytest.param([_at(1, CPU_90_IDENTITY), phase(1, "cpu_high")], id="a removal decides none"),
        pytest.param([_at(1, CPU_90_IDENTITY), defined(1, CPU_80)], id="a closing before its fact"),
        pytest.param([defined(1, CPU_90), defined(1, CPU_80)], id="two definitions"),
    ],
)
def test_a_removal_or_a_definition_with_what_it_did_not_decide_is_damage(
    entries: list[AuditEntry],
) -> None:
    with pytest.raises(WALCorrupted, match="audit"):
        _read(*entries)


def test_a_definition_that_replaced_nothing_beside_what_it_ended_is_damage_to_every_reader() -> (
    None
):
    """Whole records, so no CRC tells: only the definition's entry, stored as a name's first,
    contradicts the closing beside it."""
    m = MemoryMedium()
    for threshold in (90.0, 80.0):
        open_test_store(m, [cpu(threshold)]).close()
    entries, whole = m.content(AUDIT), whole_records(m, AUDIT)
    lsn, kind, payload = whole[-1]
    first, closing = AuditScanner().feed(lsn, kind, payload)
    assert isinstance(first, CheckDefinedEntry)
    assert first.context != ()
    assert isinstance(closing, CheckRemovedEntry)
    assert (closing.lsn, f"{closing.check}@{closing.version}") == (first.lsn, CPU_90_IDENTITY)
    [lied] = write_records([replace(first, context=()), closing])
    assert len(lied) == len(payload) - 8  # the LSN it cited, and all else as it was
    m.replace(AUDIT, [*entries[:-1], (lsn, kind, lied)])

    said = f"audit decision at LSN {first.lsn} without the record that caused it"
    before = files(m)
    with pytest.raises(WALCorrupted, match=said):
        open_test_store(m, [cpu(80.0)])
    assert files(m) == before
    verify_refuses(m, said)
    follower = AuditFollower(m)
    for _ in range(2):  # it looks twice before it believes damage
        assert [entry.lsn for entry in follower.poll() if entry.lsn >= first.lsn] == []
    assert follower.problem is not None
    assert said in follower.problem
    assert files(m) == before


@pytest.mark.parametrize("delivered", [True, False], ids=["delivered", "owed"])
def test_a_start_takes_an_audit_that_lost_the_end_of_a_version_it_replaced(
    *, delivered: bool
) -> None:
    """The audit lost its last writes, and with them the definition of `up` at 0.6 and the
    closing of `up` at 0.5 beside it. The next start gives it the definition again. The closing
    it takes from the newest snapshot, which has what is owed: one delivered before that
    snapshot is nowhere any more.

    That the audit then never says how the version at 0.5 ended is a known gap, and no wish of
    this test. What it pins is that the shard starts: an audit with a definition that replaced
    another and no end beside it is one that a start writes, so to refuse it as damage would
    stop every start after (docs/adr/0087)."""
    m, old, new = MemoryMedium(), up(), Check("up", {"__name__": "up"}, 0.6)
    with open_test_store(m, [old], None, lambda: AT) as store:
        fired = store.append({"__name__": "up"}, 1, 0.55)  # over 0.5 and not over 0.6
        assert fired is not None
        alert = NotificationName("up", old.version, Labels.of({}), fired)
        assert store.report_delivered([ReportedDelivery(alert, AT, ())]) == []
    with open_test_store(m, [new], None, lambda: AT + 1, segment_size=1) as store:
        first, second = Kept.of(m).facts
        assert holds(first, CheckDefined)
        assert holds(second, CheckDefined)
        assert (first.event.at, second.event.at, second.context) == (AT, AT + 1, (first.lsn,))
        closing = NotificationName("up", old.version, None, second.lsn)
        assert in_store(store) == [closing]
        if delivered:
            assert store.report_delivered([ReportedDelivery(closing, AT + 1, ())]) == []
        store.append({"__name__": "up"}, 2, 0.1)  # the segment is full, so it rolls
    assert len(segments(m)) == 2
    ended = CheckRemovedEntry(second.lsn, "up", old.version, AT + 1)
    assert ended in Kept.of(m).audit

    m.replace(AUDIT, m.content(AUDIT)[:2])  # its header and its first entry
    assert Kept.of(m).audit == [CheckDefinedEntry(first.lsn, first.event)]

    with open_test_store(m, [new], None, lambda: AT + 3) as store:
        assert in_store(store) == ([] if delivered else [closing])
    audit = Kept.of(m).audit
    begun = CheckDefinedEntry(second.lsn, second.event, (first.lsn,))
    assert [entry for entry in audit if entry.lsn == second.lsn] == (
        [begun] if delivered else [begun, ended]
    )
    verify_log(m, None)
    with open_test_store(m, [new], None, lambda: AT + 4) as store:
        assert in_store(store) == ([] if delivered else [closing])
        again = store.append({"__name__": "up"}, 3, 0.7)
        assert again is not None
    verify_log(m, None)
    # It added what the sample decided, and changed nothing before it.
    after = Kept.of(m).audit
    assert after[: len(audit)] == audit
    assert {entry.lsn for entry in after[len(audit) :]} == {again}


def test_a_directory_whose_log_holds_a_removal_starts_twice(tmp_path: Path) -> None:
    """The first start reads the removal that the log's writer gave the audit, and so does the
    second, which reads what the first has kept."""
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.remove("hot")

    def removals() -> list[tuple[int, int]]:
        return [
            (entry.lsn, entry.at)
            for write in audit_writes(shard.data).values()
            for entry in write
            if isinstance(entry, CheckRemovedEntry)
        ]

    [(at, wall)] = removals()
    assert wall == WALL + 2 * MINUTE
    events = [(e.lsn, e.event) for e in disk_events(shard.data)]
    assert [lsn for lsn, event in events if isinstance(event, CheckRemoved)] == [at]
    kept = []
    for _ in range(2):
        with open_disk_store(shard.data, [], Receipts(), lambda: WALL + 10 * MINUTE):
            pass
        assert removals()[0] == (at, wall)
        kept.append((shard.data / AUDIT).read_bytes())
    assert kept[0] == kept[1]


def test_a_removal_that_a_crash_kept_from_the_audit_is_given_to_it_by_the_next_start(
    tmp_path: Path,
) -> None:
    """The log has the removal, the audit was cut before it: the start writes it as a fact."""
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    size = (shard.data / AUDIT).stat().st_size
    shard.remove("hot")
    whole = [entry for write in audit_writes(shard.data).values() for entry in write]
    os.truncate(shard.data / AUDIT, size)
    with open_disk_store(shard.data, [], Receipts(), lambda: WALL + 10 * MINUTE):
        pass
    after = [entry for write in audit_writes(shard.data).values() for entry in write]
    assert after[: len(whole)] == whole
