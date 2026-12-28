"""A shard runs the checks its log defines, and a start changes none of them.

A check comes, changes and goes through the port alone (docs/adr/0089). So a fresh shard runs
none, a config directory that holds some is refused before the data directory is touched, and
what a restart, a replay of the whole log or a start after a crash runs is what the log says,
whatever the config. The stores here are opened as `ingest` opens them: with no check of the
test's, unless a test says that its opener reports some.
"""

import dataclasses
import inspect
import json
from collections.abc import Callable
from functools import partial
from pathlib import Path

import pytest

import gregoreo.ingest
from gregoreo.__main__ import main
from gregoreo.facts.domain import SeriesDefined
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.events import SampleAppended
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store, open_store_over
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, load_config
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests import stores
from tests.bundling import on_disk
from tests.check_facts import AT, CPU_90, HOT_60, HOT_60_IDENTITY, HOT_65, NEW, UP
from tests.definitions_kept import Kept, records, up
from tests.faults import for_each_failure
from tests.medium_tools import files
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.reported_kinds import define, remove
from tests.stores import copied, leave_in_force, locked_reader
from tests.test_config import CHECKS_ENTRIES, checks_refused
from tests.test_main import ingest_argv, refused, tree

TEMP = {"__name__": "temp"}


def _config(directory: Path, **settings: object) -> Config:
    """What `ingest` reads of a config directory with these settings."""
    (directory / "shard.json").write_text(json.dumps({"retention": "36500d"} | settings))
    return load_config(directory)


@pytest.fixture
def plain(tmp_path: Path) -> Config:
    return _config(tmp_path)


def _open(medium: Medium, config: Config, at: int = AT) -> TimeSeriesStore:
    """As `ingest` opens it."""
    return open_store(medium, config, lambda: at)


def _definitions(medium: MemoryMedium) -> dict[str, tuple[int, bytes]]:
    """What the log has in force, folded without a store."""
    return {name: (one.lsn, one.event.definition) for name, one in Kept.of(medium).in_force.items()}


def _running(store: TimeSeriesStore) -> dict[str, tuple[int, bytes]]:
    return {one.event.check: (one.lsn, one.event.definition) for one in store.defined()}


# --- no check -------------------------------------------------------------------------------


def test_a_fresh_shard_runs_no_check_and_writes_no_fact_about_one(tmp_path: Path) -> None:
    """With an empty config directory: no check, and samples are taken all the same."""
    config = load_config(tmp_path)
    medium = MemoryMedium()
    for start in range(3):
        with _open(medium, config, AT + start) as store:
            assert list(store.defined()) == []
            assert store.append(TEMP, AT + start, 99.0) is not None
            assert [*store.owed, *store.quarantined, *store.problems()] == []
            assert list(store.audit()) == []
    kept = Kept.of(medium)
    assert [type(entry.event) for entry in kept.events] == [SeriesDefined, *[SampleAppended] * 3]
    assert kept.audit == []
    assert records(medium) == []
    verify_log(medium)


def test_the_first_check_of_a_shard_judges_nothing_from_before_it(plain: Config) -> None:
    medium = MemoryMedium()
    with _open(medium, plain) as store:
        store.append(TEMP, AT, 99.0)
        leave_in_force(store, {"hot": HOT_60})
        [(hot, _)] = _running(store).values()
        assert list(store.owed) == []
    with _open(medium, plain) as store:  # nor does a start, which reads the sample again
        assert _running(store) == {"hot": (hot, HOT_60)}
        assert list(store.owed) == []
        fired = store.append(TEMP, AT + 1, 99.0)
        [owed] = store.owed
        assert (f"{owed.check}@{owed.version}", owed.lsn) == (HOT_60_IDENTITY, fired)


def test_the_page_of_a_shard_with_no_check_says_so(tmp_path: Path, plain: Config) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with DiskMedium(data, base_of) as medium, _open(medium, plain) as store:
        store.append(TEMP, AT, 99.0)
    with query_of(data) as live:
        caught_up(live)
        its = answer_of(live, "/api/shard")["checks"]
        assert its == {"live": [], "quarantined": [], "removed": []}
        assert "no checks yet" in page_of(live, "/")


# --- a config directory with checks ----------------------------------------------------------


def _fresh(data: Path, _: Config) -> None:
    """A directory that no `ingest` has had."""
    data.mkdir()


def _cut(data: Path, config: Config) -> None:
    """What a crash left: a start that went on would cut the end of the log."""
    data.mkdir()
    with DiskMedium(data, base_of) as medium, _open(medium, config) as store:
        leave_in_force(store, {"hot": HOT_60})
        store.append(TEMP, AT, 99.0)
    [segment] = (data / "wal").iterdir()
    segment.write_bytes(segment.read_bytes()[:-3])


@pytest.mark.parametrize("there", [_fresh, _cut])
@pytest.mark.parametrize("make", CHECKS_ENTRIES.values(), ids=CHECKS_ENTRIES.keys())
def test_a_config_with_a_checks_directory_is_refused_and_nothing_is_written(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    make: Callable[[Path], None],
    there: Callable[[Path, Config], None],
) -> None:
    """Or with anything else by that name."""
    config, data = tmp_path / "config", tmp_path / "data"
    config.mkdir()
    there(data, load_config(config))
    make(config / "checks")
    before, listed = on_disk(data), tree(tmp_path)
    for _ in range(2):  # tried again, as by a supervisor
        said = refused(capsys, ingest_argv(config, data, tmp_path / "port"))
        assert said == f"config directory {config}: {checks_refused(config)}\n"
        assert (on_disk(data), tree(tmp_path)) == (before, listed)


@pytest.mark.parametrize("command", [["deliver"], ["gateway"]], ids=["deliver", "gateway"])
def test_no_process_but_ingest_takes_a_config(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, command: list[str]
) -> None:
    """`query` and `explain`: tests/test_definitions_from_the_log.py. `verify`:
    tests/test_main.py."""
    given = {
        "deliver": ["--data", str(tmp_path), "--journal", str(tmp_path / "journal")],
        "gateway": ["--port", "0"],
    }[command[0]]
    socket = ["--socket", str(tmp_path / "port")]
    with pytest.raises(SystemExit) as exited:
        main([*command, *given, *socket, "--config", str(tmp_path)])
    assert exited.value.code == 2
    assert "unrecognized arguments: --config" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


# --- what the log says is what runs ----------------------------------------------------------


def _with_a_past(medium: MemoryMedium, config: Config) -> None:
    """`hot` in its second version and firing, `up` in its first, `new` defined and removed."""
    with _open(medium, config) as store:
        leave_in_force(store, {"hot": HOT_60, "new": NEW, "up": UP})
        store.append(TEMP, AT, 63.0)
        leave_in_force(store, {"hot": HOT_65, "up": UP})
        store.append(TEMP, AT + 1, 99.0)


SETTINGS: dict[str, dict[str, object]] = {
    "the same": {},
    "another retention": {"retention": "18000d", "future_margin": "1s"},
    "another segment size": {"segment_size": 1 << 20},
}


@pytest.mark.parametrize("settings", SETTINGS.values(), ids=SETTINGS.keys())
def test_a_restart_changes_no_check_whatever_the_config(
    tmp_path: Path, plain: Config, settings: dict[str, object]
) -> None:
    medium = MemoryMedium()
    _with_a_past(medium, plain)
    before, said = files(medium), _definitions(medium)
    assert {name: definition for name, (_, definition) in said.items()} == {
        "hot": HOT_65,
        "up": UP,
    }
    config = _config(tmp_path, **settings)
    for start in range(3):
        with _open(medium, config, AT + 2 + start) as store:
            assert _running(store) == said
        assert files(medium) == before


def test_a_start_with_other_scrapers_writes_that_alone(tmp_path: Path, plain: Config) -> None:
    """The one thing of a config that a start does write."""
    medium = MemoryMedium()
    _with_a_past(medium, plain)
    before = Kept.of(medium)
    with _open(medium, _config(tmp_path, scrapers={})) as store:
        assert _running(store) == _definitions(medium)
    kept = Kept.of(medium)
    assert kept.facts == before.facts
    assert len(kept.events) == len(before.events) + 1


def test_the_command_changes_no_check_of_a_log(tmp_path: Path) -> None:
    config, data = tmp_path / "config", tmp_path / "data"
    config.mkdir()
    data.mkdir()
    with DiskMedium(data, base_of) as medium, _open(medium, _config(config)) as store:
        leave_in_force(store, {"hot": HOT_60, "up": UP})
        store.append(TEMP, AT, 99.0)
    before = on_disk(data)
    argv = ingest_argv(config, data, tmp_path / "port")
    assert main(argv, on_signal=lambda number, handler: handler(number, None)) == 0
    assert on_disk(data) == before


def _full_read(medium: MemoryMedium, config: Config) -> TimeSeriesStore:
    """A start that replays every retained segment."""
    log = LogWriter(medium, new_reader=locked_reader(full_read=True))
    return open_store_over(
        log, (), lambda: AT + 9, retention=config.retention, scrapers=None, check_of=check_of
    )


@pytest.mark.parametrize("size", [64 << 20, 1], ids=["one segment", "a segment a batch"])
def test_a_crash_at_any_write_leaves_the_checks_its_log_says(tmp_path: Path, size: int) -> None:
    """The crash is in a bundle, between two, in a sample or in a roll. The start after it, and a
    replay of all there is, run what the log then says, and write no fact about a check."""
    config = _config(tmp_path, segment_size=size)
    met: set[tuple[str, ...]] = set()

    def scenario(medium: MemoryMedium) -> None:
        with _open(medium, config) as store:
            leave_in_force(store, {"hot": HOT_60, "up": UP})
            store.append(TEMP, AT, 63.0)
            store.roll_and_retain()
            leave_in_force(store, {"hot": HOT_65, "cpu_high": CPU_90})
            store.append(TEMP, AT + 1, 99.0)
            store.roll_and_retain()
            leave_in_force(store, {"cpu_high": CPU_90})

    def check(medium: MemoryMedium) -> None:
        said, facts = _definitions(medium), Kept.of(medium).facts
        for opened in (partial(_open, medium, config, AT + 5), partial(_full_read, medium, config)):
            with opened() as store:
                assert _running(store) == said
            assert Kept.of(medium).facts == facts
        settled = files(medium)
        _open(medium, config, AT + 6).close()
        assert files(medium) == settled
        verify_log(medium)
        met.add(tuple(sorted(said)))

    assert for_each_failure(scenario, check, deletes=True) > 6
    assert met == {(), ("hot", "up"), ("cpu_high", "hot"), ("cpu_high",)}


def test_a_check_goes_on_over_a_restart_where_it_was(plain: Config) -> None:
    """`hot` fired before the restart: what is owed is what was, and it does not fire again."""
    medium = MemoryMedium()
    _with_a_past(medium, plain)
    whole = copied(medium)
    with _open(medium, plain) as store:
        owed = store.owed
        assert store.append(TEMP, AT + 3, 99.0) is not None
        assert store.owed == owed
    with _full_read(whole, plain) as store:
        assert store.owed == owed


# --- no way in but a bundle ------------------------------------------------------------------


def test_nothing_that_opens_a_store_takes_a_definition() -> None:
    """Neither do the tests have a private door: their openers' checks are reported."""
    openers = [
        TimeSeriesStore,
        *(getattr(gregoreo.ingest, name) for name in gregoreo.ingest.__all__),
        *(one for name, one in vars(stores).items() if name.startswith("open_")),
        stores.store_over,
    ]
    assert len(openers) > 8
    opener: Callable[..., object]
    for opener in openers:
        assert "definitions" not in inspect.signature(opener).parameters, opener
    assert [field.name for field in dataclasses.fields(Config)] == [
        "retention",
        "segment_size",
        "scrapers",
    ]


def test_the_checks_of_the_tests_come_through_a_bundle(plain: Config) -> None:
    """What an opener of the tests is given is in the log as a client's bundle would have it, and
    nothing else is there about a check."""
    medium = MemoryMedium()
    with stores.open_test_store(medium, [up()], None, lambda: AT) as store:
        assert [one.event.definition for one in store.defined()] == [UP]
    with stores.open_test_store(medium, [up()], None, lambda: AT + 1):
        pass  # no news
    with stores.open_test_store(medium, [], None, lambda: AT + 2) as store:
        assert store.defined() == ()
    by_hand = MemoryMedium()
    with _open(by_hand, plain) as store:
        [up_at] = store.report_bundle(Bundle(store.log_id, 0, (define(UP),)))
        assert isinstance(up_at, int)
    with _open(by_hand, plain, AT + 2) as store:
        store.report_bundle(Bundle(store.log_id, up_at, (remove("up", up_at),)))
    assert len(records(medium)) == 2
    assert records(medium) == records(by_hand)
    told = [fact.lsn for _, _, facts in records(medium) for fact in facts]
    assert [entry.lsn for entry in Kept.of(medium).events] == told
