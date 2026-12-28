"""A release raises `EVALUATION_SEMANTICS` (docs/adr/0056) over a shard whose checks run.

It runs none of the definitions in force, and no start defines a check. So each check is out
from its definition on, and that is said wherever a problem is, until a client defines it anew.
Until then an alert that was open stays open: nobody can say that it ended.
"""

from contextlib import suppress
from pathlib import Path

import pytest

from gregoreo.facts.domain import CheckQuarantined, Labels
from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckQuarantinedEntry
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.verify import verify_log
from tests.check_facts import (
    AT,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_60_SEMANTICS_2,
    HOT_60_SEMANTICS_2_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept
from tests.faults import for_each_failure
from tests.medium_tools import files, segments
from tests.owed_tools import handed_on, in_audit, in_store
from tests.port_serving import gateway_status
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import copied, holds, leave_in_force

TEMP = {"__name__": "temp"}
OUT = [HOT_60_IDENTITY, NEW_IDENTITY, UP_IDENTITY]  # by name, as they were defined


def _open(medium: Medium, at: int, size: int = 64 << 20) -> TimeSeriesStore:
    return open_store(medium, Config(Retention(1 << 50), size), lambda: at)


def _before(medium: Medium, size: int = 64 << 20) -> int:
    """`hot` and `new` fire and somebody was told of `hot`; `up` has no series. The LSN of the
    sample that opened them."""
    with _open(medium, AT, size) as store:
        leave_in_force(store, {"hot": HOT_60, "new": NEW, "up": UP})
        fired = store.append(TEMP, AT, 99.0)
        assert fired is not None
        [told, _] = in_store(store)
        assert told == NotificationName(
            "hot", HOT_60_IDENTITY.partition("@")[2], Labels.of({}), fired
        )
        assert store.report_delivered([ReportedDelivery(told, AT, ())]) == []
        store.append({"__name__": "other"}, AT + 1, 1.0)
        store.roll_and_retain()
        store.append({"__name__": "other"}, AT + 2, 1.0)
        assert [one.check for one in in_store(store)] == ["new"]  # nobody was told of it yet
    return fired


def _raised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_module, "EVALUATION_SEMANTICS", 2)


@pytest.mark.parametrize("size", [64 << 20, 1], ids=["replayed", "from a snapshot"])
def test_every_check_is_out_until_a_client_defines_it_anew(
    monkeypatch: pytest.MonkeyPatch, size: int
) -> None:
    medium = MemoryMedium()
    _before(medium, size)
    assert (len(segments(medium)) > 1) == (size == 1)
    before = Kept.of(medium)
    defined = [entry.lsn for entry in before.facts] or [
        entry.lsn for entry in before.first.definitions.values()
    ]
    _raised(monkeypatch)
    with _open(medium, AT + 10) as store:
        # What each decided goes with it, and no closing stands in for it.
        assert list(store.owed) == []
        assert [(q.identity, q.lsn) for q in store.quarantined] == list(
            zip(OUT, defined, strict=True)
        )
        told = store.status_view()
        assert [(p.kind, p.subject) for p in told.problems] == [
            ("check_quarantined", identity) for identity in OUT
        ]
        # The alert that somebody was told of is open.
        assert told.quarantined_alerts[HOT_60_IDENTITY] == 1
        assert told.quarantined_alerts[UP_IDENTITY] == 0
        if size > 1:
            # The one that nobody was told of went with what was owed, and counts for none.
            assert told.quarantined_alerts[NEW_IDENTITY] == 0
        # `/status`, as a gateway answers over the port.
        status, answer = gateway_status(store)
        assert (status, answer["status"]) == (503, "degraded")
        assert [row["subject"] for row in answer["problems"]] == OUT
        assert all(row["error"].startswith("InvalidDefinition: ") for row in answer["problems"])
        assert answer["problems"][0]["impact"] == "the check is blind; 1 open alert quarantined"
        # A sample that would end them decides nothing.
        store.append(TEMP, AT + 3, 0.0)
        assert list(store.owed) == []
    kept = Kept.of(medium)
    out = [entry for entry in kept.events if holds(entry, CheckQuarantined)]
    assert [(e.event.identity, e.event.failed_lsn) for e in out] == list(
        zip(OUT, defined, strict=True)
    )
    assert {(e.event.error.type, e.event.at) for e in out} == {("InvalidDefinition", AT + 10)}
    assert kept.facts == before.facts
    audited = kept.audit[len(before.audit) :]
    assert audited == [CheckQuarantinedEntry(e.lsn, e.event) for e in out]
    assert in_audit(medium) == handed_on(medium) == []

    settled = files(medium)
    with _open(medium, AT + 11) as store:
        assert [p.subject for p in store.problems()] == OUT
    assert files(medium) == settled

    # A client brings `hot` alone. The alert that somebody was told of ends with its check.
    with _open(medium, AT + 12) as store:
        leave_in_force(store, {"hot": HOT_60_SEMANTICS_2, "new": NEW, "up": UP})
        [closing] = in_store(store)
        [anew, *_] = store.defined()
        assert (closing.check, closing.version, closing.group, closing.lsn) == (
            *HOT_60_IDENTITY.split("@"),
            None,
            anew.lsn,
        )
        assert [p.subject for p in store.problems()] == OUT[1:]
        store.append(TEMP, AT + 4, 99.0)
        [_, firing] = in_store(store)
        assert f"{firing.check}@{firing.version}" == HOT_60_SEMANTICS_2_IDENTITY
    verify_log(medium)


def test_the_page_says_that_each_check_is_out_and_keeps_its_alert(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    with DiskMedium(tmp_path, base_of) as medium:
        fired = _before(medium)
        _raised(monkeypatch)
        _open(medium, AT + 10).close()
    with query_of(tmp_path) as live:
        caught_up(live)
        shard = answer_of(live, "/api/shard")
        assert shard["checks"] == {"live": [], "quarantined": ["hot", "new", "up"], "removed": []}
        assert [problem["subject"] for problem in shard["problems"]] == OUT
        assert [(alert["check"], alert["opened"]["lsn"]) for alert in shard["open_alerts"]] == [
            ("hot", fired),
            ("new", fired),
        ]
        page = page_of(live, "/")
        assert all(identity in page for identity in OUT)


def test_a_start_cut_at_any_write_after_a_crash_at_any_says_each_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The crash is of the release before, so its audit may lack the end of the log. Then each
    start of this one is cut too. No cut leaves a definition that this start gave the audit with
    no fact that the check is out, and the start after it leaves what one that met no cut does."""
    met: set[tuple[int, int]] = set()

    def _defined(kept: Kept) -> set[str]:
        return {e.defined.identity for e in kept.audit if isinstance(e, CheckDefinedEntry)}

    def _out(kept: Kept) -> list[tuple[int, str, int]]:
        return [
            (e.lsn, e.event.identity, e.event.failed_lsn)
            for e in kept.events
            if holds(e, CheckQuarantined)
        ]

    def _quarantined(kept: Kept) -> list[CheckQuarantinedEntry]:
        return [entry for entry in kept.audit if isinstance(entry, CheckQuarantinedEntry)]

    def check(crashed: MemoryMedium) -> None:
        with monkeypatch.context() as release:
            release.setattr(check_module, "EVALUATION_SEMANTICS", 2)
            whole = copied(crashed)
            _open(whole, AT + 10).close()
            known, kept = _defined(Kept.of(copied(crashed))), Kept.of(whole)
            assert [(identity, lsn) for _, identity, lsn in _out(kept)] == [
                (e.event.identity, e.lsn) for e in kept.facts
            ]
            assert [(e.lsn, e.fact.identity, e.fact.failed_lsn) for e in _quarantined(kept)] == (
                _out(kept)
            )
            lacked = len(_defined(kept) - known)

            def scenario(medium: MemoryMedium) -> None:
                _open(medium, AT + 10).close()

            write, cut = 0, True
            while cut:
                write += 1
                for torn in (False, True):
                    medium = copied(crashed)
                    medium.fail_after(write, torn=torn)
                    with suppress(SimulatedCrash):
                        scenario(medium)
                    cut = not medium.failure_pending
                    medium = medium.crash()
                    now = Kept.of(copied(medium))
                    gained = _defined(now) - known
                    assert gained <= {identity for _, identity, _ in _out(now)}, write
                    scenario(medium)
                    then = Kept.of(medium)
                    assert (then.events, then.audit) == (kept.events, kept.audit), write
                    met.add((lacked, len(_out(now))))

    assert for_each_failure(_before, check) > 4
    # Of three checks: the audit lacked all or none, and a cut came between two quarantines.
    assert {(3, 0), (3, 1), (3, 3), (0, 0), (0, 1), (0, 3)} <= met
