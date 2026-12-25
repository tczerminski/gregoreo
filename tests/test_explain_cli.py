"""`python -m gregoreo explain`: one alert explained from its facts, in the terminal.

The command is a thin client of `Explorer` and the evidence contract: its
`--json` must be exactly what `gregoreo/query/application/evidence.py` builds, and
its text must say nothing the JSON doesn't. Every test runs `main(argv)` in
this process over a store a test wrote in `tmp_path`.
"""

import errno
import json
import math
import os
import re
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.ingest.application.config import load_config
from gregoreo.query import open_explorer
from gregoreo.query.adapters.cli.explain_cli import changed_line, delivery_line, parse_group
from gregoreo.query.application.evidence import EpisodeDelivery, check, evidence
from gregoreo.query.domain.episodes import Episode, group_key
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
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


@pytest.fixture
def data(tmp_path: Path) -> Path:
    """Two episodes of hot{host="a"} (the first closed, the second open), the
    second fired by +Inf."""
    directory = tmp_path / "data"
    with open_disk_store(directory, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        store.append(A, 3_000, math.inf)
    return directory


def run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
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


def episodes(data: Path) -> list[Episode]:
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        return explorer.view.episodes("hot")


# Listing.


def test_without_group_it_lists_the_checks_episodes_newest_first(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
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


def test_a_check_with_no_episode_says_so(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    code, out, _ = run(capsys, "hot", "--data", str(data))
    assert code == 0
    assert out.splitlines()[1:] == ["no episodes"]


def test_the_listing_as_json_is_the_check_answer(
    capsys: pytest.CaptureFixture[str], data: Path, config: Path
) -> None:
    code, out, _ = run(capsys, "hot", "--data", str(data), "--config", str(config), "--json")
    assert code == 0
    with open_explorer(data, load_config(config)) as explorer:
        explorer.refresh()
        expected = check(explorer.view, "hot", explorer.definition)
    assert json.loads(out) == expected
    assert expected is not None
    assert expected["definitions"][f"hot@{hot().version}"]["definition"] == hot().definition()


# One episode.


def test_with_group_it_explains_the_newest_episode_of_that_group_as_text(
    capsys: pytest.CaptureFixture[str], data: Path, config: Path
) -> None:
    _, second = episodes(data)
    code, out, err = run(
        capsys, "hot", "--group", KEY_A, "--data", str(data), "--config", str(config)
    )
    assert (code, err) == (0, "")
    lines = out.splitlines()
    assert lines[0] == f'alert hot{{host="a"}}, opened at LSN {second.opening_lsn}, open'
    assert f"identity    hot@{hot().version}" in lines
    assert f"group key   {KEY_A}" in lines
    opened = lines.index(
        f"opened      LSN {second.opening_lsn}, data time 1970-01-01T00:00:03.000Z,"
        f' by sample temp{{host="a"}} = +Inf'
    )
    # The definition right under the decision it explains.
    assert lines[opened + 1].startswith(
        f'            under hot@{hot().version}: {{"type": "threshold"'
    )
    assert "closed      not yet" in lines
    assert "facts" in lines
    assert any(
        line.startswith(f"  LSN {second.opening_lsn}  transition (cause)  data time ")
        and "inputs=[" in line
        and '"value": "+Inf"' in line
        for line in lines
    )
    assert "deliveries" in lines
    assert any(
        "alice via slack to #ops" in line and f"ref-{second.opening_lsn}" in line for line in lines
    )
    assert lines[-1] == "pending     recorded from the next release"


def test_opened_picks_an_older_episode_of_the_group(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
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
    assert (
        f"            under hot@{hot().version}: definition not recorded: no config given here"
        in out
    )


def test_the_json_round_trips_to_the_evidence(
    capsys: pytest.CaptureFixture[str], data: Path, config: Path
) -> None:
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
    assert "Infinity" not in out
    assert '"+Inf"' in out
    assert out.endswith("}\n")


def test_the_text_marks_derived_claims_and_context(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A quarantined, blocked alert with a scraping leader change inside it: each
    derived line names the fact it rests on, the context row is marked. The
    quarantine is said with the domain's word, in the text and the JSON."""
    data = tmp_path / "data"
    cluster = {"gregoreo_cluster": "eu"}
    with open_disk_store(
        data, [NanBuggy()], Switch(), lambda: WALL, scrapers=ScrapersConfig()
    ) as store:
        opened = store.append({**A, **cluster, "__replica__": "x"}, 1_000, 0.95)
        failed = store.append({**A, **cluster, "__replica__": "y"}, 40_000, math.nan)
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes("nanny")
        assert opened is not None
        found = evidence(explorer.view, "nanny", episode.group_key, opened, explorer.definition)
    assert found is not None
    code, out, _ = run(capsys, "nanny", "--group", episode.group_key, "--data", str(data))
    assert code == 0
    lines = out.splitlines()
    held, blocked = found["quarantined_since"], found["blocked_by"]
    assert held is not None
    assert blocked is not None
    assert f"quarantined since LSN {failed} (derived from the fact at LSN {held['fact']})" in lines
    assert (
        f"blocked     decisions at LSN {opened} wait behind the failing delivery"
        f" (derived from the fact at LSN {blocked['fact']})"
    ) in lines
    assert any(" scraping_leader_changed (context) " in line and '"NaN"' in line for line in lines)
    assert "deliveries  none" in lines
    assert "frozen" not in out.lower(), out
    code, out, _ = run(capsys, "nanny", "--group", episode.group_key, "--data", str(data), "--json")
    assert code == 0, out
    assert "frozen" not in out.lower(), out
    assert json.loads(out)["quarantined_since"]["fact"] == held["fact"]


# A delivery as an episode answer holds it; each test changes what it is about.
_DELIVERY: EpisodeDelivery = {
    "lsn": 7,
    "at": WALL,
    "clock": "wall",
    "position": {"offset": 1, "index": 0},
    "also_at": [],
    "decision_lsn": 5,
    "identity": "hot@v",
    "state": "ok",
    "recipient": "alice",
    "channel": "slack",
    "target": "#ops",
    "reference": "",
}


def test_a_repeated_delivery_shows_where_it_was_repeated() -> None:
    """At least once: the text says a delivery was repeated, as also_at does."""
    row: EpisodeDelivery = {
        "lsn": 7,
        "at": WALL,
        "clock": "wall",
        "position": {"offset": 1, "index": 0},
        "also_at": [{"offset": 900, "index": 0}, {"offset": 1200, "index": 2}],
        "decision_lsn": 5,
        "identity": "hot@v",
        "state": "firing",
        "recipient": "alice",
        "channel": "slack",
        "target": "#ops",
        "reference": "",
    }
    line = delivery_line(row)
    assert line == (
        "  LSN 7  wall time 2025-12-06T05:46:40.000Z  alice via slack to #ops"
        " for the decision at LSN 5 (firing); also at offset 900 entry 0, offset 1200 entry 2"
    )


# Refusals and exit codes.


def test_an_unknown_check_exits_1_with_one_line_on_stderr(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
    code, out, err = run(capsys, "cold", "--data", str(data))
    assert (code, out) == (1, "")
    assert err.count("\n") == 1
    assert err.startswith(f"no check named 'cold' in the audit of {data} (read to LSN ")


def test_an_unknown_group_exits_1(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    code, out, err = run(capsys, "hot", "--group", "0" * 16, "--data", str(data))
    assert (code, out) == (1, "")
    assert err == f"check 'hot' has no episode of group {'0' * 16} in the audit of {data}\n"


def test_an_unknown_opening_lsn_exits_1(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    code, out, err = run(capsys, "hot", "--group", KEY_A, "--opened", "1", "--data", str(data))
    assert (code, out) == (1, "")
    assert err == (
        f"check 'hot' has no episode of group {KEY_A} opened at LSN 1 in the audit of {data}\n"
    )


@pytest.mark.parametrize(
    "key", ["", "abc", "0" * 15, "0" * 17, "A" * 16, "g" * 16, " " + "0" * 15, "0" * 15 + "\n"]
)
def test_a_malformed_group_key_exits_2(
    capsys: pytest.CaptureFixture[str], data: Path, key: str
) -> None:
    code, out, err = run(capsys, "hot", "--group", key, "--data", str(data))
    assert (code, out) == (2, "")
    assert err == (
        f"--group {key!r} is neither a group key (16 lowercase hex characters, as the listing"
        ' shows) nor a label set (host=a,job=api or {host="a"})\n'
    )


def test_opened_without_group_exits_2(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    code, out, err = run(capsys, "hot", "--opened", "5", "--data", str(data))
    assert (code, out, err) == (
        2,
        "",
        "--opened needs --group: it picks one of a group's episodes\n",
    )


def test_a_missing_data_directory_exits_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    before = tree(tmp_path)
    code, out, err = run(capsys, "hot", "--data", str(tmp_path / "nowhere"))
    assert (code, out) == (2, "")
    assert (
        err
        == f"data directory {tmp_path / 'nowhere'}: No such file or directory: {tmp_path / 'nowhere'}\n"
    )
    assert tree(tmp_path) == before


def test_data_that_is_a_file_exits_2(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_text("")
    code, _, err = run(capsys, "hot", "--data", str(path))
    assert code == 2
    assert err.startswith(f"data directory {path}: Not a directory")


def test_a_bad_config_exits_2(
    capsys: pytest.CaptureFixture[str], data: Path, tmp_path: Path
) -> None:
    code, out, err = run(capsys, "hot", "--data", str(data), "--config", str(tmp_path / "nope"))
    assert (code, out) == (2, "")
    assert err == f"config directory {tmp_path / 'nope'}: No such file or directory\n"


def test_an_io_error_opening_the_data_exits_70(
    capsys: pytest.CaptureFixture[str], data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_args: object, **_kwargs: object) -> NoReturn:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr("gregoreo.__main__.open_explorer", fail)
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, out, err) == (70, "", f"data directory {data}: Input/output error\n")


def test_an_audit_that_cannot_be_followed_exits_65(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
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


def test_a_data_directory_with_no_audit_says_it_has_no_facts_yet(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    data.mkdir()
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, out) == (1, "")
    assert err == f"the audit holds no facts yet (no audit.log in {data})\n"


def test_an_audit_with_no_facts_yet_says_so(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """audit.log is there with its header and nothing after it: a log created,
    nothing decided."""
    data = tmp_path / "data"
    data.mkdir()
    with DiskMedium(data) as medium:
        audit = AuditLog(medium.open(AUDIT))
        audit.recover(bytes(16))
        audit.finish(bytes(16))
        audit.close()
    code, out, err = run(capsys, "hot", "--data", str(data))
    assert (code, out) == (1, "")
    assert err == f"the audit holds no facts yet (audit.log in {data} holds none)\n"


# Read-only: no byte written, no lock taken.


def test_explain_writes_nothing_and_runs_beside_a_writer_holding_the_lock(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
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
            assert code == 0
            assert out
        assert tree(tmp_path) == before
        store.append(A, 2_000, 0.1)  # and the writer writes on
    assert os.listdir(data)


# The group argument: a key, or the group's labels.


def test_a_group_key_is_16_lowercase_hex_characters() -> None:
    assert parse_group(KEY_A) == (KEY_A, None)
    for bad in ("", "x" * 16, KEY_A.upper(), KEY_A + "0", "\uff10" * 16):
        with pytest.raises(ValueError, match="is neither a group key"):
            parse_group(bad)


HOST_A = Labels.of({"host": "a"})


@pytest.mark.parametrize(
    ("text", "labels"),
    [
        ("host=a", {"host": "a"}),
        ("host=a,job=api", {"host": "a", "job": "api"}),
        ("job=api,host=a", {"host": "a", "job": "api"}),
        ('{host="a"}', {"host": "a"}),
        ('{host="a", job="api"}', {"host": "a", "job": "api"}),
        ('{ host = "a" , }', {"host": "a"}),
        ("{}", {}),
        ("{ }", {}),
        ("host=", {"host": ""}),
        ('{host=""}', {"host": ""}),
        ("path=/a?b=c", {"path": "/a?b=c"}),
        ('{path="a,b"}', {"path": "a,b"}),
        ('{q="say \\"hi\\"\\n\\\\"}', {"q": 'say "hi"\n\\'}),
        ("host=žółw", {"host": "žółw"}),
    ],
)
def test_a_label_set_names_its_group(text: str, labels: dict[str, str]) -> None:
    expected = Labels.of(labels)
    assert parse_group(text) == (group_key(expected), expected)


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("host", "neither a group key"),
        ("=a", "'' is not a label name"),
        ("1host=a", "'1host' is not a label name"),
        ("host=a,,job=b", "'' is not name=value"),
        ("host=a,", "'' is not name=value"),
        ("host=a,host=b", "label 'host' is given twice"),
        ("{host=a}", 'expected name="value"'),
        ('{host="a"', 'expected name="value"'),
        ('{host="a}', 'expected name="value"'),
        ('{host="a" job="b"}', 'expected name="value"'),
        ('{host="a\\x"}', "unknown escape \\x"),
        ('{host="a",host="b"}', "label 'host' is given twice"),
        ('host="a"}', "'host=\"a\"}' is not a label set"),
    ],
)
def test_a_malformed_label_set_is_refused_saying_why(text: str, reason: str) -> None:
    with pytest.raises(ValueError, match=re.escape(reason)) as refused:
        parse_group(text)
    assert reason in str(refused.value)
    assert repr(text) in str(refused.value)


def test_group_by_labels_explains_that_groups_newest_episode(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
    _, second = episodes(data)
    for text in ("host=a", '{host="a"}'):
        code, out, _ = run(capsys, "hot", "--group", text, "--data", str(data), "--json")
        assert code == 0
        assert json.loads(out)["opened"]["lsn"] == second.opening_lsn


def test_a_label_set_with_no_episode_exits_1_naming_the_labels_a_group_needs(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
    code, out, err = run(capsys, "hot", "--group", "job=a", "--data", str(data))
    assert (code, out) == (1, "")
    assert err == (
        f"check 'hot' has no episode of group {{job=\"a\"}} in the audit of {data};"
        " a group gives every label the check groups by (host), name= for one a series lacks\n"
    )


def test_a_series_without_a_grouping_label_is_found_by_name_equals_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """The check groups by host; a series with no host is the group whose host
    is "", which `host=` names."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append({"__name__": "temp"}, 1_000, 0.95)
    code, out, _ = run(capsys, "hot", "--group", "host=", "--data", str(data), "--json")
    assert code == 0
    found = json.loads(out)
    assert (found["opened"]["lsn"], found["group"]) == (opened, {"host": ""})


def test_a_check_grouping_by_no_label_has_one_group_and_says_so(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    alone = Check("hot", {"__name__": "temp"}, 0.9)
    with open_disk_store(data, [alone], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    code, _, err = run(capsys, "hot", "--group", "host=a", "--data", str(data))
    assert code == 1
    assert err.endswith(
        "; a group gives every label the check groups by (none: its one group is {}),"
        " name= for one a series lacks\n"
    )
    code, out, _ = run(capsys, "hot", "--group", "{}", "--data", str(data), "--json")
    assert (code, json.loads(out)["group"]) == (0, {})


def test_versions_that_group_differently_are_each_named(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    by_job = Check("hot", {"__name__": "temp"}, 0.9, independent_by=["host", "job"])
    with open_disk_store(data, [by_job], Receipts(), lambda: WALL) as store:
        store.append(A, 3_000, 0.95)
    code, _, err = run(capsys, "hot", "--group", "host=b", "--data", str(data))
    assert code == 1
    assert "check groups by (host or host, job)," in err


def test_a_label_set_for_a_check_with_no_episode_names_no_labels(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A check that never fired has no group to learn its labels from."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    code, _, err = run(capsys, "hot", "--group", "host=a", "--data", str(data))
    assert code == 1
    assert err == f"check 'hot' has no episode of group {{host=\"a\"}} in the audit of {data}\n"


def test_a_malformed_label_set_exits_2(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    code, out, err = run(capsys, "hot", "--group", "host=a,host=b", "--data", str(data))
    assert (code, out) == (2, "")
    assert err == "--group 'host=a,host=b' is not a label set: label 'host' is given twice\n"


# The text of the rarer shapes.


def test_a_drop_closing_reads_with_its_reason_and_note(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.drop_series({"host": "a"}, "decommissioned")
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    [closed] = [line for line in out.splitlines() if line.startswith("closed ")]
    assert closed.endswith(
        ', wall time 2025-12-06T05:46:40.000Z, by series_dropped (operator: "decommissioned")'
    )


def test_a_fact_with_no_fields_of_its_own_is_its_header_alone(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A DeliveryRestored says when, and nothing else: its row is the header."""
    data = tmp_path / "data"
    receiver = Switch(up=False)
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        receiver.up = True
        store.append({"__name__": "temp", "host": "b"}, 1_000, 0.1)
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    [restored] = [line for line in out.splitlines() if "delivery_restored" in line]
    assert restored.endswith("delivery_restored (cause)  wall time 2025-12-06T05:46:40.000Z")


def test_a_time_no_calendar_can_show_is_its_milliseconds() -> None:
    row = _DELIVERY | {"at": 2**62, "state": "ok", "reference": "r"}
    assert f"wall time {2**62} ms  alice via slack to #ops (ref r)" in delivery_line(row)


def test_a_time_is_exact_to_the_millisecond() -> None:
    row = _DELIVERY | {"at": 1_765_000_000_999, "recipient": "a", "channel": "b", "target": "c"}
    assert "wall time 2025-12-06T05:46:40.999Z" in delivery_line(row)


def test_the_removal_a_config_made_is_a_sub_line_of_its_step(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """A version change the alert goes on through: the old identity's removal is
    the config's own effect, so it reads inside the change step, indented
    under it, with no time of its own (the config's line has it), and the
    announcement under the new identity follows as a row of its own."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    moved = hot(0.8)
    with open_disk_store(data, [moved], Receipts(), lambda: WALL):
        pass
    code, out, _ = run(capsys, "hot", "--group", KEY_A, "--data", str(data))
    assert code == 0
    lines = out.splitlines()
    rows = lines[lines.index("facts") + 1 : lines.index("deliveries")]
    old, new = f"hot@{hot().version}", f"hot@{moved.version}"
    assert f"config changed {old} -> {new} (cause)" in rows[1]
    assert rows[2] == f"      closed the alert under {old} (check_removed)"
    assert f'identity="{new}"' in rows[3]
    assert 'cause="config"' in rows[3]
    assert " check_removed (" not in out  # never a row of its own


def test_a_config_change_is_a_step_between_the_rows_it_separates(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """hot(0.5) fires on 0.6; a config moves hot to 0.9, under which 0.6 fires
    nothing. The text reads in order: the opening under hot@old, then the
    change (saying the old definition is not recorded) with the removal it
    made inside it, as its indented sub-line.
    The 0.9 definition shows only under hot@new, in the change's line."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(0.5)], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.6)
    with open_disk_store(data, [hot(0.9)], Receipts(), lambda: WALL):
        pass
    config = tmp_path / "config"
    (config / "checks").mkdir(parents=True)
    (config / "checks" / "hot.json").write_text(json.dumps(CHECK))  # threshold 0.9
    old, new = f"hot@{hot(0.5).version}", f"hot@{hot(0.9).version}"
    code, out, _ = run(
        capsys, "hot", "--group", "host=a", "--data", str(data), "--config", str(config)
    )
    assert code == 0
    lines = out.splitlines()
    rows = lines[lines.index("facts") + 1 : lines.index("deliveries")]
    # The audit's order, which is the truth: the removal is the change's own
    # effect, under `from`, so it reads inside the step, not after it.
    assert [row.split("  ")[2] for row in rows[:2]] == [
        "transition (cause)",
        f"config changed {old} -> {new} (cause)",
    ]
    assert rows[0].startswith(f"  LSN {opened}  ")
    assert f'identity="{old}"' in rows[0]
    assert rows[1].endswith(f"definition before: not recorded ({old})")
    assert rows[2:] == [f"      closed the alert under {old} (check_removed)"]
    under = [line for line in lines if line.startswith("            under ")]
    assert under == [
        f"            under {old}: definition not recorded: no config given here defines {old}"
        " (none was given, or it has drifted)",
        f"            under {old}: definition not recorded: no config given here defines {old}"
        " (none was given, or it has drifted)",
    ]
    # Every identity of the episode with its definition, once, in its own block.
    block = lines[lines.index("definitions") + 1 : lines.index("facts")]
    assert block == [
        f"  {old}  definition not recorded: no config given here defines {old}"
        " (none was given, or it has drifted)",
        f"  {new}  " + json.dumps(hot(0.9).definition(), separators=(", ", ": ")),
    ]
    assert "0.9" not in "\n".join(line for line in lines if old in line and "->" not in line)


def test_the_text_of_a_change_says_what_changed_and_of_a_removal_to_nothing() -> None:
    from_text = changed_line(
        {
            "kind": "config_applied",
            "lsn": 300,
            "at": WALL,
            "clock": "wall",
            "role": "cause",
            "position": {"offset": 0, "index": 0},
            "sha": "",
            "identities": [],
            "change": {
                "from": "hot@a",
                "to": "hot@b",
                "difference": [
                    {"key": "threshold", "before": 0.5, "after": 0.9, "absent": None},
                    {"key": "max_gap", "before": None, "after": 60_000, "absent": None},
                    {
                        "key": "independent_by",
                        "before": None,
                        "after": ["host"],
                        "absent": "before",
                    },
                    {"key": "debounce", "before": 3, "after": None, "absent": "after"},
                ],
                "note": None,
            },
        }
    )
    assert from_text == (
        "  LSN 300  config changed hot@a -> hot@b (cause)  wall time 2025-12-06T05:46:40.000Z"
        '  threshold 0.5 -> 0.9, max_gap null -> 60000, independent_by absent -> ["host"],'
        " debounce 3 -> absent"
    )
    gone = changed_line(
        {
            "kind": "config_applied",
            "lsn": 300,
            "at": WALL,
            "clock": "wall",
            "role": "cause",
            "position": {"offset": 0, "index": 0},
            "sha": "",
            "identities": [],
            "change": {"from": "hot@a", "to": None, "difference": None, "note": None},
        }
    )
    assert gone == "  LSN 300  config removed hot@a (cause)  wall time 2025-12-06T05:46:40.000Z"


def test_a_quarantined_alert_that_closed_reads_quarantined_from_to(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [NanBuggy()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failed = store.append(A, 2_000, math.nan)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes("nanny")
        found = evidence(
            explorer.view, "nanny", episode.group_key, episode.opening_lsn, explorer.definition
        )
    assert found is not None
    code, out, _ = run(capsys, "nanny", "--group", "host=a", "--data", str(data))
    assert code == 0
    held = found["quarantined_since"]
    assert held is not None
    assert (
        f"quarantined from LSN {failed} to LSN {episode.closing_lsn}"
        f" (derived from the fact at LSN {held['fact']})"
    ) in out.splitlines()
    assert "frozen" not in out.lower(), out
