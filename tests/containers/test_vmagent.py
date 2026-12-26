"""A real vmagent writing to gregoreo (docs/adr/0024, Real senders; ADR 0033).

vmagent has no query API to serve as an oracle, so the target's counter is:
one more per scrape, so its values in the WAL must be consecutive integers
at strictly increasing timestamps. What vmagent sends, and how, is read
from the request log (`Gregoreo.requests`), which records each request's
Content-Encoding and gregoreo's answer.

What these pin about vmagent's protocol, against the real thing (ADR 0033,
"vmagent's protocol is zstd", which Tasks 4 and 5 read from its source):
- v1.158 asks nothing: its first write is zstd, and on a 204 it stays zstd;
- on a 415 to zstd it resends as snappy and stays on snappy;
- v1.115 asks `?get_vm_proto_version=1` first, and gregoreo's `1` makes it zstd;
- with more than one queue, a block retried after a 503 can arrive after a
  newer one of the same series (see `test_vmagent_retries_are_idempotent`).
"""

from collections.abc import Callable
from email.message import Message

import pytest

from tests.containers.conftest import (
    VMAGENT_PROBING_IMAGE,
    Gregoreo,
    Sender,
    assert_acked_are_in_the_wal,
    assert_counter_has_no_gap_and_no_repeat,
    assert_events,
    eventually,
)
from tests.containers.targets import COUNTER, MetricsTarget

pytestmark = pytest.mark.containers

DROPPED = "vmagent_remotewrite_packets_dropped_total"
RETRIES = "vmagent_remotewrite_retries_count_total"


def _acked_counter(gregoreo: Gregoreo) -> int:
    return int(max(gregoreo.acked_values(COUNTER), default=0))


def _writes(gregoreo: Gregoreo) -> list[tuple[str | None, int]]:
    """(Content-Encoding, status) of every write, probes left out."""
    return [(r.content_encoding, r.status) for r in gregoreo.requests if not r.query]


@pytest.mark.parametrize(
    ("flags", "encoding"),
    [((), "zstd"), (("-remoteWrite.forcePromProto",), "snappy")],
    ids=["zstd", "forcePromProto"],
)
def test_wal_counter_has_no_gap_and_no_repeat(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
    flags: tuple[()] | tuple[str],
    encoding: str,
) -> None:
    gregoreo = gregoreo_server()
    # queues=1, as the README requires (ADR 0033, decided 2026-12-11): with
    # vmagent's default queues a block delayed past the next one reorders the
    # counter, the older block gets 400 and is dropped. That loss is the xfail
    # below, not what this test is about.
    sender = vmagent(metrics_target, gregoreo, "-remoteWrite.queues=1", *flags)
    eventually(lambda: _acked_counter(gregoreo) >= 8, what="8 scrapes acknowledged")
    assert {e for e, _ in _writes(gregoreo)} == {encoding}

    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert len(assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)) >= 8
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert sender.metric(DROPPED) == 0


def test_vmagent_stays_on_zstd(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
) -> None:
    # The current vmagent (v1.116 and later) asks nothing: its first block is
    # zstd, and it keeps sending zstd for as long as it hears no 415 or 400.
    gregoreo = gregoreo_server()
    vmagent(metrics_target, gregoreo, "-remoteWrite.queues=1")  # see the test above
    eventually(lambda: _acked_counter(gregoreo) >= 8, what="8 scrapes acknowledged")

    assert not [r for r in gregoreo.requests if r.query], "a current vmagent sent a probe"
    writes = _writes(gregoreo)
    assert writes
    assert set(writes) == {("zstd", 204)}
    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})


def test_vmagent_falls_back_to_remote_write(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
) -> None:
    # gregoreo plays a receiver that reads only Prometheus' remote write, as it
    # did before it read zstd: 415 to zstd (a test override of its answer).
    # vmagent resends as snappy, stays on it, and loses nothing.
    def refuse_zstd(headers: Message, _path: str) -> tuple[int, bytes] | None:
        if headers.get("Content-Encoding") == "zstd":
            return 415, b"zstd is not read here\n"
        return None

    gregoreo = gregoreo_server(answer=refuse_zstd)
    sender = vmagent(metrics_target, gregoreo, "-remoteWrite.queues=1")  # see the first test
    eventually(lambda: _acked_counter(gregoreo) >= 8, what="8 scrapes acknowledged")

    writes = _writes(gregoreo)
    first_snappy = writes.index(("snappy", 204))
    assert set(writes[:first_snappy]) == {("zstd", 415)}, writes
    assert set(writes[first_snappy:]) == {("snappy", 204)}, "back to zstd after falling back"
    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert sender.metric(DROPPED) == 0


def test_probing_vmagent_is_switched_to_zstd_by_the_probe(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
) -> None:
    # vmagent up to v1.115 asks first; gregoreo's 200 and `1` make it send zstd.
    gregoreo = gregoreo_server()
    vmagent(metrics_target, gregoreo, "-remoteWrite.queues=1", image=VMAGENT_PROBING_IMAGE)
    eventually(lambda: _acked_counter(gregoreo) >= 5, what="5 scrapes acknowledged")

    probe, *writes = gregoreo.requests
    assert (probe.query, probe.body_size, probe.status) == ("get_vm_proto_version=1", 0, 200)
    assert {(r.content_encoding, r.status) for r in writes} == {("zstd", 204)}
    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})


def test_vmagent_retries_are_idempotent(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
) -> None:
    # One queue: what gregoreo needs of a vmagent (README, ADR 0033). With
    # several (its default is 2 per CPU), the blocks held back by the 503s
    # are retried by several workers at once, so a newer block of a series
    # can land before an older one. gregoreo refuses the older as out of
    # order (400, series only grow in time), vmagent drops it ("skipping the
    # block"), and a 400 also makes it give up zstd for good. Seen in this
    # test with the default: counter values 4 to 6 missing from the WAL.
    gregoreo = gregoreo_server()
    sender = vmagent(metrics_target, gregoreo, "-remoteWrite.queues=1")
    eventually(lambda: _acked_counter(gregoreo) >= 3, what="3 scrapes acknowledged")

    gregoreo.unavailable_for(4.0)
    held_at = metrics_target.scrapes
    eventually(lambda: any(r.status == 503 for r in gregoreo.requests), what="a 503")
    eventually(lambda: _acked_counter(gregoreo) >= held_at + 6, what="caught up after the 503s")

    assert {e for e, _ in _writes(gregoreo)} == {"zstd"}
    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert set(range(held_at, held_at + 6)) <= set(values)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert sender.metric(DROPPED) == 0
    assert sender.metric(RETRIES) > 0


@pytest.mark.xfail(
    strict=False,
    reason=(
        "decided known limitation (ADR 0033, 'What the real senders do'): "
        "each series stays in strict time order, so vmagent needs "
        "-remoteWrite.queues=1; a fix shows as XPASS"
    ),
)
def test_vmagent_with_its_default_queues_loses_nothing_after_503s(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    vmagent: Callable[..., Sender],
) -> None:
    """The loss `-remoteWrite.queues=1` avoids, kept as an expected failure.

    What happens today (vmagent v1.158, default queues, 4 s of 503s): the
    held blocks are retried by several workers at once, a newer block of a
    series lands first, gregoreo answers the older one 400 ("sample at X is
    not after Y"), vmagent drops it ("rejected (skipping the block)") and,
    on the 400, switches from zstd to snappy for good. The counter then has
    a gap in the WAL (values 4 to 6 in the runs of 2026-12-11). Non-strict:
    the reorder depends on timing. If gregoreo comes to accept it (or
    vmagent stops reordering), this passes and shows as XPASS.
    """
    gregoreo = gregoreo_server()
    vmagent(metrics_target, gregoreo)
    eventually(lambda: _acked_counter(gregoreo) >= 3, what="3 scrapes acknowledged")

    gregoreo.unavailable_for(4.0)
    held_at = metrics_target.scrapes
    eventually(lambda: any(r.status == 503 for r in gregoreo.requests), what="a 503")
    eventually(lambda: _acked_counter(gregoreo) >= held_at + 6, what="caught up after the 503s")

    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert set(range(held_at, held_at + 6)) <= set(values)
