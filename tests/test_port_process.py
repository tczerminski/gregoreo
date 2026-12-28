"""The port of a real `ingest`: a client on its socket, from another process.

What only a process can show: that a sample sent by it becomes a notification in
`deliver`'s journal, that a killed `ingest` loses nothing it acknowledged and starts
again on the socket it left, and the exit codes. Every wait is bounded.
"""

import contextlib
import http.client
import json
import random
import socket
import struct
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.domain.bundle import Accepted
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.port import (
    Block,
    LabelledSamples,
    LabelledSeries,
    RefusalCode,
    Samples,
)
from gregoreo.gateway.adapters.http.http_gateway import WRITE_PATH
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.ingest.application.config import load_config
from tests.bundling import Read
from tests.check_facts import HOT_60, HOT_65
from tests.ingest_process import GREGOREO, Gateway, IngestProcess, run_ingest
from tests.port_client import PortClient, Reporter, StreamOver, labelled, socket_directory
from tests.proc import other_sockets, sockets, until
from tests.reported_kinds import define, remove
from tests.rw_reference import encode_write_request
from tests.stores import disk_events
from tests.test_end_to_end import (
    CHECK,
    DEADLINE,
    SERIES,
    expected,
    killed,
    start_deliver,
    terminate,
    transition,
    wait_for_lines,
)
from tests.test_one_thread import BROKEN, BROKEN_INGEST

pytestmark = pytest.mark.process


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


def _data(tmp_path: Path, name: str = "data") -> Path:
    directory = tmp_path / name
    directory.mkdir(exist_ok=True)
    return directory


def _now() -> int:
    """A minute ago, ms: a sample older than the retention is refused, and a refused
    one is acknowledged with nothing written."""
    return int(time.time() * 1000) - 60_000


def _values(data: Path) -> list[float]:
    """The samples in the log, in its order."""
    return [e.event.sample.value for e in disk_events(data) if isinstance(e.event, SampleAppended)]


def test_a_sample_sent_to_the_port_is_journaled_by_deliver(
    tmp_path: Path, config: Path, path: Path
) -> None:
    [check] = load_config(config).checks
    data, journal = _data(tmp_path), tmp_path / "journal.jsonl"
    ingest = IngestProcess(config, data, path)
    deliver = start_deliver(data, journal, path)
    try:
        t = _now()
        with PortClient.connected(path) as client:
            reporter = Reporter(client)
            assert reporter.report(t, [(SERIES, 0.95)]) == []  # by its labels
            assert reporter.report(t + 15_000, [(SERIES, 0.5)]) == []  # by its id
            fired, resolved = map(transition, wait_for_lines(journal, 2, deliver))
            assert fired.pop("lsn") < resolved.pop("lsn")
            assert fired == expected(check.version, ("ok", "firing"), t, 0.95)
            assert resolved == expected(check.version, ("firing", "ok"), t + 15_000, 0.5)
            assert terminate(deliver)[0] == 0
            # A stop ends the stream without a word, and the client that is still there.
            assert ingest.terminate() == 0
            assert client.read() is None
    finally:
        killed(deliver, ingest)


def test_a_killed_ingest_starts_again_on_its_socket_and_a_resend_repeats_nothing(
    tmp_path: Path, config: Path, path: Path
) -> None:
    data = _data(tmp_path)
    t = _now()
    frames = [labelled(t + n, "a", value=float(n)) for n in range(200)]
    first = IngestProcess(config, data, path)
    second = None
    try:
        with PortClient.connected(path) as client:
            for frame in frames[:100]:
                client.send(frame)
            for _ in range(20):
                client.acknowledged()
            first.kill9()  # with frames in flight, some written and not acknowledged
            told = client.settled + len(client.rest())
        assert path.is_socket()
        second = IngestProcess(config, data, path)
        with PortClient.connected(path) as client:
            for frame in frames[20:]:
                assert client.report(frame).refused == ()
        assert second.terminate() == 0
    finally:
        killed(first, *([] if second is None else [second]))
    assert told >= 20
    assert _values(data) == [float(n) for n in range(200)]


def test_the_gateway_and_another_client_write_the_same_series_and_kills_repeat_and_lose_nothing(
    tmp_path: Path, config: Path, gateway: Gateway
) -> None:
    # Two senders of the same samples: one over HTTP to the gateway, which lives through the
    # kills, and one that is a client of the port itself. A seed chooses how much each has in
    # flight and how many of the port's answers are read before each kill. How far `ingest`
    # got with the rest is its own affair, so the log is held to what is true wherever a kill
    # lands.
    (config / "shard.json").write_text(json.dumps({"segment_size": 4096}))
    data, start, chosen = _data(tmp_path), _now(), random.Random(79)
    hosts, kills, last = [f"h{n}" for n in range(5)], 12, 200
    ids: dict[str, int] = {}
    http_next = port_next = 0  # the first step each has to send, or to send again

    def value(step: int) -> float:
        return 0.95 if step % 7 == 0 else step / 1000  # an alert fires and resolves

    def by_labels(steps: range) -> LabelledSamples:
        samples = tuple((start + step, value(step)) for step in steps)
        return LabelledSamples(
            tuple(LabelledSeries(tuple({**SERIES, "host": h}.items()), samples) for h in hosts)
        )

    def by_id(steps: range) -> Samples:
        known = tuple(ids[h] for h in hosts)
        return Samples(
            tuple(Block(start + step, 0, (value(step),) * len(known), known) for step in steps)
        )

    def acknowledged(client: PortClient, steps: range) -> None:
        nonlocal port_next
        ack = client.acknowledged()
        # "Out of order" can mean "already written", by the other sender.
        assert {refusal.code for refusal in ack.refused} <= {RefusalCode.OUT_OF_ORDER}
        for host, (series, _) in zip(hosts, ack.series, strict=False):
            assert ids.setdefault(host, series) == series
        port_next = steps.stop

    def requested(steps: range) -> http.client.HTTPConnection:
        """A request sent, its answer not waited for."""
        connection = http.client.HTTPConnection(gateway.listening(), timeout=DEADLINE)
        samples = tuple((start + step, value(step)) for step in steps)
        body = encode_write_request(
            [TimeSeries(tuple({**SERIES, "host": h}.items()), samples, 0) for h in hosts]
        )
        connection.request("POST", WRITE_PATH, body, {"Content-Encoding": "snappy"})
        return connection

    def answered(connection: http.client.HTTPConnection, steps: range, *, dying: bool) -> None:
        """Its answer: a 400 says that some were written before, a 503, which only a kill
        brings, that nobody knows."""
        nonlocal http_next
        with contextlib.closing(connection):
            status = connection.getresponse().status
        assert status in ((204, 400, 503) if dying else (204, 400))
        if status != 503:
            http_next = steps.stop

    def life(turns: int, *, killed_at_the_end: bool) -> int:
        """`ingest` from its start: `turns` with both ways in at once. Its exit code, or
        how many of the last turn's frames no answer was read for."""
        ingest = IngestProcess(config, data, gateway.path)
        try:
            with PortClient.connected(gateway.path) as client:
                for turn in range(turns):
                    sent: list[range] = []
                    for _ in range(chosen.randint(1, 4)):
                        first = sent[-1].stop if sent else port_next
                        steps = range(first, first + chosen.randint(1, 3))
                        # Labels until the ids are told, which they are again in each stream.
                        fresh = turn == 0 or chosen.random() < 0.1
                        client.send(by_labels(steps) if fresh else by_id(steps))
                        sent.append(steps)
                    more = range(http_next, http_next + chosen.randint(1, 6))
                    connection = requested(more)
                    dying = killed_at_the_end and turn == turns - 1
                    read = chosen.randrange(len(sent)) if dying else len(sent)
                    for steps in sent[:read]:
                        acknowledged(client, steps)
                    if dying:
                        ingest.kill9()
                        for steps in sent[read:]:  # what it still said before it died
                            with contextlib.suppress(StreamOver):
                                acknowledged(client, steps)
                    answered(connection, more, dying=dying)
                    if dying:
                        return len(sent) - read
                return ingest.terminate()
        finally:
            killed(ingest)

    unread = [life(chosen.randint(1, 6), killed_at_the_end=True) for _ in range(kills)]
    assert min(unread) >= 1, "a kill with nothing in flight"
    while min(http_next, port_next) < last:
        assert life(10, killed_at_the_end=False) == 0

    found: dict[int, list[tuple[int, float]]] = {}
    defined: dict[str, int] = {}
    for entry in disk_events(data):
        match entry.event:
            case SeriesDefined(series, labels):
                assert defined.setdefault(dict(labels.pairs)["host"], series) == series
            case SampleAppended(series, sample):
                found.setdefault(series, []).append((sample.timestamp, sample.value))
            case _:
                pass
    assert defined == ids
    written = max(http_next, port_next)
    expected_samples = [(start + step, value(step)) for step in range(written)]
    assert found == {ids[host]: expected_samples for host in hosts}
    assert max(int(p.stem) for p in (data / "wal").glob("*.seg")) > 0, "the log never rolled"


def test_ingest_holds_no_socket_but_the_port_s(tmp_path: Path, config: Path) -> None:
    # Asked as it takes samples and compacts, not only once it has started: a socket may be
    # opened late. The gateway has one of TCP, which the same question must find.
    (config / "shard.json").write_text(json.dumps({"segment_size": 1024}))
    data, t = _data(tmp_path), _now()
    with Gateway() as gateway:
        assert gateway.listening()
        ingest = IngestProcess(config, data, gateway.path)
        try:
            with PortClient.connected(gateway.path) as client:
                for n in range(100):
                    assert client.report(labelled(t + n, "a", value=float(n))).refused == ()
                    assert other_sockets(ingest.proc.pid) == set()
                until(lambda: list((data / "wal").glob("*.col")), "a segment compacted")
                assert other_sockets(ingest.proc.pid) == set()
                assert sockets(ingest.proc.pid) == 2  # the listener, and this client
            assert other_sockets(gateway.proc.pid) != set()
            assert ingest.address == str(gateway.path)
            assert ingest.terminate() == 0
        finally:
            killed(ingest)


def test_a_flood_of_connections_leaves_the_log_its_descriptors(
    tmp_path: Path, config: Path, path: Path
) -> None:
    # Clients that only connect, more of them than `ingest` may open files, while another
    # reports: the log goes on to its next segments, each a file more to open.
    (config / "shard.json").write_text(json.dumps({"segment_size": 1024}))
    data, t = _data(tmp_path), _now()
    limited = ["sh", "-c", 'ulimit -n 128 && exec "$@"', "sh", *GREGOREO, "ingest"]
    ingest = IngestProcess(config, data, path, command=limited)
    flood: list[socket.socket] = []
    wait = struct.pack("ll", int(DEADLINE), 0)  # a timeval: seconds, microseconds
    try:
        with PortClient.connected(path) as client:
            assert client.report(labelled(t, "a")).refused == ()
            for _ in range(200):
                flood.append(socket.socket(socket.AF_UNIX))
                # These connects come faster than `ingest` accepts, so its backlog (128) fills.
                # The kernel's own timeout waits for room then, and an `ingest` that never
                # makes any fails the test. `settimeout` makes the socket non-blocking, and
                # such a connect fails at once (EAGAIN).
                flood[-1].setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, wait)
                flood[-1].connect(str(path))
            for n in range(1, 200):
                assert client.report(labelled(t + n, "a", value=float(n))).refused == ()
        for one in flood:
            one.close()
        with PortClient.connected(path) as late:
            assert late.report(labelled(t + 200, "a", value=200.0)).refused == ()
        assert ingest.terminate() == 0
    finally:
        for one in flood:
            one.close()
        killed(ingest)
    assert _values(data)[-200:] == [float(n) for n in range(1, 201)]
    assert max(int(p.stem) for p in (data / "wal").glob("*.seg")) > 0, "the log never rolled"


@pytest.mark.parametrize("other", ["data", "other"])
def test_a_second_ingest_exits_2_and_the_first_keeps_its_socket(
    tmp_path: Path, config: Path, path: Path, other: str
) -> None:
    first = IngestProcess(config, _data(tmp_path), path)
    try:
        with PortClient.connected(path) as client:
            second = run_ingest(config, _data(tmp_path, other), path)
            assert (second.returncode, second.stderr.count("\n")) == (2, 1), second.stderr
            assert "in use" in second.stderr
            assert client.report(labelled(_now(), "a")).refused == ()
        with PortClient.connected(path) as late:
            assert late.report(labelled(_now(), "b")).refused == ()
        assert first.terminate() == 0
    finally:
        killed(first)


def test_a_sync_that_fails_exits_70_and_its_frame_is_not_acknowledged(
    tmp_path: Path, config: Path, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken, data = tmp_path / "broken", _data(tmp_path)
    monkeypatch.setenv(BROKEN, str(broken))
    ingest = IngestProcess(config, data, path, command=BROKEN_INGEST)
    try:
        with PortClient.connected(path) as client:
            t = _now()
            assert client.report(labelled(t, "a")).refused == ()
            broken.touch()
            client.send(labelled(t + 1, "a"))
            with pytest.raises(StreamOver) as over:
                client.acknowledged()
            assert over.value.ended is None  # not a word
        assert ingest.proc.wait(DEADLINE) == 70
    finally:
        killed(ingest)


def test_a_check_defined_replaced_and_removed_through_the_port_of_a_process(
    tmp_path: Path, config: Path, path: Path
) -> None:
    """While it runs, by a client that has the socket and the audit and nothing else."""
    data, journal, t = _data(tmp_path), tmp_path / "journal.jsonl", _now()
    ingest = IngestProcess(config, data, path)
    deliver = start_deliver(data, journal, path)

    def said(answer: object) -> int:
        assert isinstance(answer, Accepted), answer
        return answer.lsns[0]

    try:
        with PortClient.connected(path) as operator, PortClient.connected(path) as sender:

            def temp(after: int, value: float) -> None:
                assert Reporter(sender).report(t + after, [(OTHER, value)]) == []

            temp(0, 66.0)
            first = said(operator.report_bundle(Read.of(data).bundle(define(OTHER_60))))
            read = Read.of(data)
            assert (read.in_force["other"], read.read_up_to) == (first, first)
            temp(1_000, 66.0)
            wait_for_lines(journal, 1, deliver)  # or its closing would take its place
            second = said(operator.report_bundle(read.bundle(define(OTHER_65, first))))
            temp(2_000, 64.0)
            temp(3_000, 66.0)
            wait_for_lines(journal, 3, deliver)
            third = said(operator.report_bundle(Read.of(data).bundle(remove("other", second))))
            temp(4_000, 99.0)
            # A fired, its version closed; B fired, its version closed; and no more.
            lines = [json.loads(line) for line in wait_for_lines(journal, 4, deliver)]
        told = [(one["check"], one["lsn"]) for one in lines]
        assert [check for check, _ in told] == ["other"] * 4
        fired, closed, again, ended = (lsn for _, lsn in told)
        assert first < fired < closed == second < again < ended == third
        assert terminate(deliver)[0] == 0
        assert ingest.terminate() == 0
        assert len(journal.read_text().splitlines()) == 4
    finally:
        killed(deliver, ingest)


OTHER = {"__name__": "other"}
OTHER_60, OTHER_65 = (
    HOT.replace(b'"temp"', b'"other"').replace(b'"hot"', b'"other"') for HOT in (HOT_60, HOT_65)
)


def _definitions_of_other(data: Path) -> list[int]:
    return [
        one.lsn
        for one in disk_events(data)
        if isinstance(one.event, CheckDefined) and one.event.check == "other"
    ]


def test_a_sync_that_fails_under_a_bundle_exits_70_and_the_repeat_is_accepted(
    tmp_path: Path, config: Path, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The client hears nothing, so it cannot tell whether its bundle passed. It reports the
    very same again to the next `ingest`: the definition is there, and is not written twice.

    The config has the check too by then. While checks come from a config as well, a start ends
    what is not in it."""
    broken, data = tmp_path / "broken", _data(tmp_path)
    monkeypatch.setenv(BROKEN, str(broken))
    ingest = IngestProcess(config, data, path, command=BROKEN_INGEST)
    try:
        with PortClient.connected(path) as client:
            assert client.report(labelled(_now(), "a")).refused == ()
            bundle = Read.of(data).bundle(define(OTHER_60))
            broken.touch()
            client.send(bundle)
            with pytest.raises(StreamOver) as over:
                client.answered()
            assert over.value.ended is None  # not a word
        assert ingest.proc.wait(DEADLINE) == 70
        assert "other" not in Read.of(data).in_force  # the audit is written after the sync
        # The write had passed, and what it holds outlived the process. Not the start's own
        # definition, which would hide that it was lost.
        [lsn] = _definitions_of_other(data)
        # The same check as a config's file says it: what is not there is left out.
        in_config = {k: v for k, v in json.loads(OTHER_60).items() if v and k != "semantics"}
        (config / "checks" / "other.json").write_text(json.dumps(in_config))
        broken.unlink()
        ingest = IngestProcess(config, data, path)
        for _ in range(2):
            with PortClient.connected(path) as client:
                assert client.report_bundle(bundle) == Accepted(1, (lsn,))
        assert ingest.terminate() == 0
        assert _definitions_of_other(data) == [lsn]
    finally:
        killed(ingest)
