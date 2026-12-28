"""What `gregoreo checks` reads of the audit before it reports a bundle: the LSN it has read up
to, what is in force, and what is new about some checks since (gregoreo/facts/docs/port.md,
"Where a client reads LOG_ID, READ_UP_TO and REPLACES").

The audits are written by real stores. The LSNs expected are those the store answered with.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.define.in_force import following, read
from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.checks import Alert
from gregoreo.ingest.application import TimeSeriesStore
from tests.bundling import change
from tests.check_facts import HOT_60, HOT_60_IDENTITY, HOT_70, HOT_70_IDENTITY, NEW, UP
from tests.port_serving import AT
from tests.stores import audit_writes, open_disk_store

TEMP = {"__name__": "temp"}


@pytest.fixture
def store(tmp_path: Path) -> Iterator[TimeSeriesStore]:
    with open_disk_store(tmp_path, clock=lambda: AT) as opened:
        yield opened


def _held(data: Path) -> dict[str, tuple[str, int]]:
    return {name: (one.event.identity, one.lsn) for name, one in read(data).in_force.items()}


def test_an_audit_with_no_entries_is_read_up_to_0(store: TimeSeriesStore, tmp_path: Path) -> None:
    del store  # it made the log, and wrote nothing
    found = read(tmp_path)
    assert (found.up_to, dict(found.in_force)) == (0, {})


def test_what_is_in_force_after_a_definition_a_redefinition_and_a_removal(
    store: TimeSeriesStore, tmp_path: Path
) -> None:
    hot, new = change(store, {"hot": HOT_60, "new": NEW})
    assert _held(tmp_path)["hot"] == (HOT_60_IDENTITY, hot)
    assert read(tmp_path).in_force["new"].event.definition == NEW
    # The end of the version before is in the audit too, at the LSN of the new one.
    [again] = change(store, {"hot": HOT_70})
    assert _held(tmp_path)["hot"] == (HOT_70_IDENTITY, again)
    assert _held(tmp_path)["new"][1] == new
    change(store, {"hot": None})
    assert _held(tmp_path).keys() == {"new"}
    [back] = change(store, {"hot": HOT_60})
    assert _held(tmp_path)["hot"] == (HOT_60_IDENTITY, back)


def test_it_has_read_up_to_the_last_entry_of_any_kind(
    store: TimeSeriesStore, tmp_path: Path
) -> None:
    [defined] = change(store, {"hot": HOT_60})
    assert read(tmp_path).up_to == defined
    store.append(TEMP, 1_000, 50.0)  # decides nothing, so no entry
    assert read(tmp_path).up_to == defined
    fired = store.append(TEMP, 2_000, 95.0)
    assert fired is not None
    assert fired > defined
    [alert] = [one for one in store.audit() if getattr(one, "to_state", None) is Alert.State.FIRING]
    assert read(tmp_path).up_to == alert.lsn >= fired
    [removed] = change(store, {"hot": None})
    assert read(tmp_path).up_to == removed


def test_the_news_are_the_definitions_and_removals_of_the_checks_asked_about(
    store: TimeSeriesStore, tmp_path: Path
) -> None:
    [hot] = change(store, {"hot": HOT_60})
    store.append(TEMP, 1_000, 95.0)  # an alert of `hot`: no decision of a person
    [new] = change(store, {"new": NEW})
    [gone] = change(store, {"new": None})
    [again] = change(store, {"hot": HOT_70})
    found = read(tmp_path)

    def news(since: int, *checks: str) -> list[tuple[type, int]]:
        return [(type(entry), entry.lsn) for entry in found.news(since, set(checks))]

    of_new = [(CheckDefinedEntry, new), (CheckRemovedEntry, gone)]
    assert news(hot, "new") == of_new
    assert news(new - 1, "new") == of_new
    assert news(new, "new") == of_new[1:]  # above, not from
    assert news(gone, "new") == []
    assert {lsn for _, lsn in news(hot, "hot")} == {again}
    assert {lsn for _, lsn in news(hot, "hot", "new")} == {new, gone, again}
    assert news(0, "another") == []


def test_a_reading_stays_as_it_was_when_the_next_is_made(
    store: TimeSeriesStore, tmp_path: Path
) -> None:
    [hot] = change(store, {"hot": HOT_60})
    with following(tmp_path) as reading:
        first = reading()
        [again] = change(store, {"hot": HOT_70})
        second = reading()
    assert (first.up_to, first.in_force["hot"].lsn, dict(first.replaced)) == (hot, hot, {})
    assert [entry.lsn for entry in first.news(0, {"hot"})] == [hot]
    assert (second.up_to, second.in_force["hot"].lsn) == (again, again)
    assert dict(second.replaced) == {again: HOT_60_IDENTITY}
    assert {entry.lsn for entry in second.news(0, {"hot"})} == {hot, again}


def test_an_audit_cut_inside_the_entries_of_a_bundle_reads_to_the_last_whole_write(
    store: TimeSeriesStore, tmp_path: Path
) -> None:
    # What a reader finds while `ingest` writes them, at each byte.
    [hot] = change(store, {"hot": HOT_60})
    three = change(store, {"hot": HOT_70, "new": NEW, "up": UP})
    whole, last = (tmp_path / "audit.log").read_bytes(), max(audit_writes(tmp_path))
    assert _held(tmp_path) == {
        "hot": (HOT_70_IDENTITY, three[0]),
        "new": ("new@48bcbc1c83bafadc", three[1]),
        "up": ("up@e1b2d5cd41b197ca", three[2]),
    }
    cut = tmp_path / "cut"
    cut.mkdir()
    for size in range(last, len(whole)):
        (cut / "audit.log").write_bytes(whole[:size])
        assert (read(cut).up_to, _held(cut)) == (hot, {"hot": (HOT_60_IDENTITY, hot)}), size
