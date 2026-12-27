"""The two clients of tests/test_two_clients_on_disk_machine.py, each on a stream of the port.

Every step, every kill and all that holds after each is of that machine. Here a bundle and a
batch of samples go through a socket: a client sends its frame, `ingest` serves it, and the
client takes the answer as the page (gregoreo/facts/docs/port.md) asks it to. A kill ends both
streams, and a client that heard nothing reports again on a new one. What a client is told of
the state beside its answer is what the store owes then.

One step more: both clients have a bundle about the same check on the way when `ingest` looks.
"""

from collections.abc import Sequence
from pathlib import Path
from typing import override

from hypothesis import settings
from hypothesis import strategies as st

from gregoreo.facts.domain.bundle import Accepted, Bundle, BundleRefusal, Refused
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import LabelledSamples, LabelledSeries
from gregoreo.facts.infrastructure.disk_medium import FileOps
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.port_client import PortClient, socket_directory
from tests.port_serving import Loop
from tests.shard_starts import Shard
from tests.test_two_clients_on_disk_machine import (
    NAMES,
    REACHED,
    THRESHOLDS,
    Row,
    TwoClientsOnDisk,
    walked,
)

BOTH = {
    "both in flight: the second refused with the LSN of the first",
    "both in flight: they ask for the same",
}


class TwoClientsAtThePort(TwoClientsOnDisk):
    def __init__(self) -> None:
        self._sockets = socket_directory()
        self._port = self._sockets.__enter__() / "port"
        self._loop: Loop | None = None
        # While the loop serves both at once, the store is asked and checked as it judges.
        self._judging = False
        super().__init__()

    @override
    def _start(self, data: Path, ops: FileOps) -> Shard:
        shard = super()._start(data, ops)
        if ops is self.ops:  # not a copy that is only looked at
            if self._loop is not None:
                self._loop.__exit__()
            self._loop = Loop(shard.store, self._port)
            self.streams: tuple[PortClient, ...] = (self._loop.client(), self._loop.client())
        return shard

    @override
    def told_of(self, client: int, bundle: Bundle) -> Sequence[int | BundleRefusal]:
        if self._judging:
            return super().told_of(client, bundle)
        self.streams[client].send(bundle)
        return self._heard(client)

    def _heard(self, client: int) -> Sequence[int | BundleRefusal]:
        stream = self.streams[client]
        answer = stream.answered()
        owed = self.shard.store.owed
        assert stream.owed == Owed.Summary(len(owed), min((one.lsn for one in owed), default=0))
        assert stream.problems == {}
        if isinstance(answer, Accepted):
            return answer.lsns
        assert isinstance(answer, Refused)
        return answer.refusals

    @override
    def sampled(self, rows: Sequence[Row]) -> None:
        # Of the client that did not send the last bundle, as likely as not.
        stream = self.streams[self.now % 2]
        frame = LabelledSamples(
            tuple(LabelledSeries(tuple(labels.items()), ((t, v),)) for labels, t, v in rows)
        )
        assert stream.report(frame).refused == ()

    @rule(
        name=st.sampled_from(NAMES),
        wanted=st.tuples(*[st.sampled_from([*THRESHOLDS, None])] * 2),
    )
    def both_at_once(self, name: str, wanted: tuple[float | None, float | None]) -> None:
        """Neither knows of the other. `ingest` takes one frame after the other, in an order of
        its own, and each client is told what the store said to its bundle."""
        both = [self.reports(n, 0, {name: one}, arrives=False) for n, one in enumerate(wanted)]
        assert self._loop is not None
        store, said = self.shard.store, list[tuple[Bundle, Sequence[int | BundleRefusal]]]()
        report_bundle = store.report_bundle

        def judged(bundle: Bundle) -> Sequence[int | BundleRefusal]:
            # The model is asked at the moment the store is, in the order it is.
            [one, *_] = [one for one in both if one.bundle == bundle and not one.arrived]
            vars(store)["report_bundle"], self._judging = report_bundle, True
            answer = self._arrives(one)
            vars(store)["report_bundle"], self._judging = judged, False
            said.append((bundle, answer))
            return answer

        vars(store)["report_bundle"] = judged
        for client, one in enumerate(both):
            self.streams[client].send(one.bundle)
        self._loop.settle()
        del vars(store)["report_bundle"]
        assert len(said) == 2
        told = [(one.bundle, tuple(self._heard_of(n))) for n, one in enumerate(both)]
        assert sorted(told, key=repr) == sorted(((b, tuple(a)) for b, a in said), key=repr)
        [first], [second] = said[0][1], said[1][1]
        if both[0].bundle == both[1].bundle:
            self._reach("both in flight: they ask for the same")
        elif isinstance(first, int) and isinstance(second, BundleRefusal) and second.lsn == first:
            self._reach("both in flight: the second refused with the LSN of the first")

    def _heard_of(self, client: int) -> Sequence[int | BundleRefusal]:
        """Its answer, without the state: that was told as the frame was taken."""
        answer = self.streams[client].answered()
        return answer.lsns if isinstance(answer, Accepted) else answer.refusals

    @override
    def teardown(self) -> None:
        # Each, whatever the others raise: after a failed step the loop may.
        try:
            if self._loop is not None:
                self._loop.__exit__()
        finally:
            try:
                super().teardown()
            finally:
                self._sockets.__exit__(None, None, None)


TwoClientsAtThePort.TestCase.settings = settings(
    max_examples=examples(12), stateful_step_count=25, deadline=None
)
test_two_clients_of_the_port_and_a_store_that_is_killed = TwoClientsAtThePort.TestCase


def test_a_walk_goes_through_every_moment_at_the_port_too() -> None:
    walk = TwoClientsAtThePort()
    assert (
        walked(
            walk,
            lambda: walk.reports(0, 0, {"up": None}),
            lambda: walk.reports(0, 0, {"up": 0.5}),
            lambda: walk.both_at_once("up", (1.5, 2.5)),
            lambda: walk.both_at_once("up", (None, None)),
        )
        == REACHED | BOTH
    )
