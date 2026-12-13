"""`python -m gregoreo explain`: one alert explained from its facts, in the terminal.

The command is a thin client of `Explorer` and the evidence contract: its
`--json` must be exactly what `gregoreo/application/evidence.py` builds, and
its text must say nothing the JSON doesn't. Every test runs `main(argv)` in
this process over a store a test wrote in `tmp_path`.
"""

import errno
import json
import math
import os
from pathlib import Path

import pytest

from gregoreo import open_explorer
from gregoreo.__main__ import main
from gregoreo.application.evidence import check, evidence
from gregoreo.config import load_config
from gregoreo.domain import Labels
from gregoreo.domain.episodes import group_key
from gregoreo.domain.ha import HaConfig
from gregoreo.explain_cli import delivery_line, parse_group_key
from gregoreo.infrastructure.audit_log import AUDIT
from tests.explain_store import WALL, A, NanBuggy, Receipts, Switch, hot
from tests.stores import open_disk_store

KEY_A = group_key(Labels.of({"host": "a"}))
CHECK = {
    "type": "threshold",
    "name": "hot",
    "matcher": {"__name__": "temp"},
    "threshold": 0.9,
    "independent_by": ["host"],
}


@pytest.fixture
def config(tmp_path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


@pytest.fixture
def data(tmp_path) -> Path:
    """Two episodes of hot{host="a"} (the first closed, the second open), the
    second fired by +Inf."""
    directory = tmp_path / "data"
    with open_disk_store(directory, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        store.append(A, 3_000, math.inf)
    return directory


def run(capsys, *argv: str) -> tuple[int, str, str]:
    code = main(["explain", *argv])
    out, err = capsys.readouterr()
    return code, out, err


def tree(path: Path) -> list[tuple[str, int, int, int]]:
    """Every entry under `path`, with size, mode and modification time: what a
    reader must leave exactly as it found it."""
    return sorted(
        (str(p.relative_to(path)), s.st_size, s.st_mode, s.st_mtime_ns)
        for p in path.rglob("*")
        for s in [p.lstat()]
    )


def episodes(data: Path):
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        return explorer.view.episodes("hot")


# Listing.


def test_without_group_it_lists_the_checks_episodes_newest_first(capsys, data):
    first, second = episodes(data)
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, err) == (0, "")
    lines = out.splitlines()
    assert lines[0].startswith("check hot (live), audit read to LSN ")
    assert lines[1:] == [
        f'{KEY_A}  {{host="a"}}  opened at LSN {second.opening_lsn} by sample, open',
        f'{KEY_A}  {{host="a"}}  opened at LSN {first.opening_lsn} by sample,'
        f" closed at LSN {first.closing_lsn} by sample",
    ]


def test_a_check_with_no_episode_says_so(capsys, tmp_path):
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    code, out, _ = run(capsys, "hot", "--data", str(data))
    assert code == 0
    assert out.splitlines()[1:] == ["no episodes"]


def test_the_listing_as_json_is_the_check_answer(capsys, data, config):
    code, out, _ = run(capsys, "hot", "--data", str(data), "--config", str(config), "--json")
    assert code == 0
    with open_explorer(data, load_config(config)) as explorer:
        explorer.refresh()
        expected = check(explorer.view, "hot", explorer.definition)
    assert json.loads(out) == expected
    assert expected is not None and expected["definition"] == hot().definition()


# One episode.


def test_with_group_it_explains_the_newest_episode_of_that_group_as_text(capsys, data, config):
    _, second = episodes(data)
    code, out, err = run(
        capsys, "hot", "--group", KEY_A, "--data", str(data), "--config", str(config)
    )
    assert (code, err) == (0, "")
    lines = out.splitlines()
    assert lines[0] == f'alert hot{{host="a"}}, opened at LSN {second.opening_lsn}, open'
    assert f"identity    hot@{hot().version}" in lines
    assert f"group key   {KEY_A}" in lines
    assert any(line.startswith('definition  {"type": "threshold"') for line in lines)
    assert (
        f"opened      LSN {second.opening_lsn}, data time 1970-01-01T00:00:03.000Z,"
        f' by sample temp{{host="a"}} = +Inf'
    ) in lines
    assert "closed      not yet" in lines
    assert "facts" in lines
    assert any(
        line.startswith(f"  LSN {second.opening_lsn}  transition (cause)  data time ")
        and "deciding_sample=" in line
        and '"value": "+Inf"' in line
        for line in lines
    )
    assert "deliveries" in lines
    assert any(
        "alice via slack to #ops" in line and f"ref-{second.opening_lsn}" in line for line in lines
    )
    assert lines[-1] == "pending     recorded from the next release"


def test_opened_picks_an_older_episode_of_the_group(capsys, data):
    first, _ = episodes(data)
    code, out, _ = run(
        capsys, "hot", "--group", KEY_A, "--opened", str(first.opening_lsn), "--data", str(data)
    )
    assert code == 0
    assert out.splitlines()[0] == (
        f'alert hot{{host="a"}}, opened at LSN {first.opening_lsn},'
        f" closed at LSN {first.closing_lsn} by sample"
    )
    assert (
        f"closed      LSN {first.closing_lsn}, data time 1970-01-01T00:00:02.000Z,"
        ' by sample temp{host="a"} = 0.1'
    ) in out.splitlines()
    assert any(line.startswith("definition  not recorded: ") for line in out.splitlines())


def test_the_json_round_trips_to_the_evidence(capsys, data, config):
    _, second = episodes(data)
    code, out, _ = run(
        capsys, "hot", "--group", KEY_A, "--data", str(data), "--config", str(config), "--json"
    )
    assert code == 0
    with open_explorer(data, load_config(config)) as explorer:
        explorer.refresh()
        expected = evidence(explorer.view, "hot", KEY_A, second.opening_lsn, explorer.definition)
    assert json.loads(out) == expected
    # JSON any parser takes: the infinity is a string, not a bare Infinity.
    assert "Infinity" not in out and '"+Inf"' in out
    assert out.endswith("}\n")


def test_the_text_marks_derived_claims_and_context(capsys, tmp_path):
    """A frozen, blocked alert with an HA leader change inside it: each derived
    line names the fact it rests on, the context row is marked."""
    data = tmp_path / "data"
    cluster = {"gregoreo_cluster": "eu"}
    with open_disk_store(data, [NanBuggy()], Switch(), lambda: WALL, ha=HaConfig()) as store:
        opened = store.append({**A, **cluster, "__replica__": "x"}, 1_000, 0.95)
        failed = store.append({**A, **cluster, "__replica__": "y"}, 40_000, math.nan)
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes("nanny")
        found = evidence(explorer.view, "nanny", episode.group_key, opened, explorer.definition)
    assert found is not None
    code, out, _ = run(capsys, "nanny", "--group", episode.group_key, "--data", str(data))
    assert code == 0
    lines = out.splitlines()
    frozen, blocked = found["frozen_since"], found["blocked_by"]
    assert (
        f"frozen      since LSN {failed} (derived from the fact at LSN {frozen['fact']})" in lines
    )
    assert (
        f"blocked     decisions at LSN {opened} wait behind problem {blocked['problem']}"
        f" (derived from the fact at LSN {blocked['fact']})"
    ) in lines
    assert any(" ha_leader_changed (context) " in line and '"NaN"' in line for line in lines)
    assert "deliveries  none" in lines


def test_a_repeated_delivery_shows_where_it_was_repeated():
    """At least once: the text says a delivery was repeated, as also_at does."""
    row = {
        "lsn": 7,
        "at": WALL,
        "clock": "wall",
        "position": {"offset": 1, "index": 0},
        "also_at": [9, 12],
        "decision_lsn": 5,
        "version": "v",
        "state": "firing",
        "recipient": "alice",
        "channel": "slack",
        "target": "#ops",
        "reference": "",
    }
    line = delivery_line(row)
    assert line == (
        "  LSN 7  wall time 2025-12-06T05:46:40.000Z  alice via slack to #ops"
        " for the decision at LSN 5 (firing); also at LSN 9, 12"
    )


# Refusals and exit codes.


def test_an_unknown_check_exits_1_with_one_line_on_stderr(capsys, data):
    code, out, err = run(capsys, "cold", "--data", str(data))
    assert (code, out) == (1, "")
    assert err.count("\n") == 1
    assert err.startswith(f"no check named 'cold' in the audit of {data} (read to LSN ")


def test_an_unknown_group_exits_1(capsys, data):
    code, out, err = run(capsys, "hot", "--group", "0" * 16, "--data", str(data))
    assert (code, out) == (1, "")
    assert err == f"check 'hot' has no episode of group {'0' * 16} in the audit of {data}\n"


def test_an_unknown_opening_lsn_exits_1(capsys, data):
    code, out, err = run(capsys, "hot", "--group", KEY_A, "--opened", "1", "--data", str(data))
    assert (code, out) == (1, "")
    assert err == (
        f"check 'hot' has no episode of group {KEY_A} opened at LSN 1 in the audit of {data}\n"
    )


@pytest.mark.parametrize(
    "key", ["", "abc", "0" * 15, "0" * 17, "A" * 16, "g" * 16, " " + "0" * 15, "0" * 15 + "\n"]
)
def test_a_malformed_group_key_exits_2(capsys, data, key):
    code, out, err = run(capsys, "hot", "--group", key, "--data", str(data))
    assert (code, out) == (2, "")
    assert err == (
        f"--group {key!r} is not a group key: 16 lowercase hex characters, as the listing shows\n"
    )


def test_opened_without_group_exits_2(capsys, data):
    code, out, err = run(capsys, "hot", "--opened", "5", "--data", str(data))
    assert (code, out, err) == (
        2,
        "",
        "--opened needs --group: it picks one of a group's episodes\n",
    )


def test_a_missing_data_directory_exits_2(capsys, tmp_path):
    before = tree(tmp_path)
    code, out, err = run(capsys, "hot", "--data", str(tmp_path / "nowhere"))
    assert (code, out) == (2, "")
    assert (
        err
        == f"data directory {tmp_path / 'nowhere'}: No such file or directory: {tmp_path / 'nowhere'}\n"
    )
    assert tree(tmp_path) == before


def test_data_that_is_a_file_exits_2(capsys, tmp_path):
    path = tmp_path / "file"
    path.write_text("")
    code, _, err = run(capsys, "hot", "--data", str(path))
    assert code == 2
    assert err.startswith(f"data directory {path}: Not a directory")


def test_a_bad_config_exits_2(capsys, data, tmp_path):
    code, out, err = run(capsys, "hot", "--data", str(data), "--config", str(tmp_path / "nope"))
    assert (code, out) == (2, "")
    assert err == f"config directory {tmp_path / 'nope'}: No such file or directory\n"


def test_an_io_error_opening_the_data_exits_70(capsys, data, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr("gregoreo.__main__.open_explorer", fail)
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, out, err) == (70, "", f"data directory {data}: Input/output error\n")


def test_an_audit_that_cannot_be_followed_exits_65(capsys, data):
    """Damage before the tail: the second read confirms it (the follower's rule),
    and nothing is printed from a prefix that may be missing its closings."""
    path = data / AUDIT
    raw = bytearray(path.read_bytes())
    raw[200] ^= 0xFF  # inside an early write; valid records follow it
    path.write_bytes(bytes(raw))
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, out) == (65, "")
    assert err.startswith(f"data directory {data}: audit.log can't be followed: ")
    assert err.count("\n") == 1


def test_an_empty_data_directory_knows_no_check(capsys, tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    code, _, err = run(capsys, "hot", "--data", str(data))
    assert code == 1
    assert err == f"no check named 'hot' in the audit of {data} (read to LSN -1)\n"


# Read-only: no byte written, no lock taken.


def test_explain_writes_nothing_and_runs_beside_a_writer_holding_the_lock(capsys, tmp_path):
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        before = tree(tmp_path)
        # The store's medium holds the directory's flock for this whole block.
        for argv in (
            ["hot"],
            ["hot", "--json"],
            ["hot", "--group", KEY_A],
            ["hot", "--group", KEY_A, "--json"],
        ):
            code, out, _ = run(capsys, *argv, "--data", str(data))
            assert code == 0 and out
        assert tree(tmp_path) == before
        store.append(A, 2_000, 0.1)  # and the writer writes on
    assert os.listdir(data)


# The group key argument.


def test_a_group_key_is_16_lowercase_hex_characters():
    assert parse_group_key(KEY_A) == KEY_A
    for bad in ("", "x" * 16, KEY_A.upper(), KEY_A + "0", "０" * 16):
        with pytest.raises(ValueError, match="is not a group key"):
            parse_group_key(bad)


# The text of the rarer shapes.


def test_a_drop_closing_reads_with_its_reason_and_note(capsys, tmp_path):
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.drop_series({"host": "a"}, "decommissioned")
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    [closed] = [line for line in out.splitlines() if line.startswith("closed ")]
    assert closed.endswith(
        ', wall time 2025-12-06T05:46:40.000Z, by drop (operator: "decommissioned")'
    )


def test_a_fact_with_no_fields_of_its_own_is_its_header_alone(capsys, tmp_path):
    """A DeliveryRestored says when, and nothing else: its row is the header."""
    data = tmp_path / "data"
    notifier = Switch(up=False)
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        notifier.up = True
        store.append({"__name__": "temp", "host": "b"}, 1_000, 0.1)
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    [restored] = [line for line in out.splitlines() if "delivery_restored" in line]
    assert restored.endswith("delivery_restored (cause)  wall time 2025-12-06T05:46:40.000Z")


def test_a_time_no_calendar_can_show_is_its_milliseconds():
    row = {
        "lsn": 7,
        "at": 2**62,
        "clock": "wall",
        "also_at": [],
        "decision_lsn": 5,
        "state": "ok",
        "recipient": "alice",
        "channel": "slack",
        "target": "#ops",
        "reference": "r",
    }
    assert f"wall time {2**62} ms  alice via slack to #ops (ref r)" in delivery_line(row)


def test_a_time_is_exact_to_the_millisecond():
    row = {
        "lsn": 7,
        "at": 1_765_000_000_999,
        "clock": "data",
        "also_at": [],
        "decision_lsn": 5,
        "state": "ok",
        "recipient": "a",
        "channel": "b",
        "target": "c",
        "reference": "",
    }
    assert "data time 2025-12-06T05:46:40.999Z" in delivery_line(row)


def test_a_removal_row_has_no_time_of_its_own(capsys, tmp_path):
    """A version change: the old identity's removal carries no time (its config,
    the row before it, does), and the text says so rather than inventing one."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    moved = hot(0.8)
    with open_disk_store(data, [moved], Receipts(), lambda: WALL):
        pass
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    [removal] = [line for line in out.splitlines() if " check_removed " in line]
    assert removal.endswith(f'check_removed (cause)  no time  version="{hot().version}"')
