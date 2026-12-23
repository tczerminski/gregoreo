"""Stores with something to explain: the checks, notifiers and clock that
tests/test_evidence.py and tests/test_explain_cli.py drive a real store with.

Checks are stateful (each keeps its series' states): every function here
returns a fresh one, for one store or one config.
"""

import math
from typing import override

from gregoreo.facts.domain import Labels, SampleAppended
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.delivery import Notifier, NotifierUnavailable

WALL = 1_765_000_000_000  # the store's wall clock in these tests, ms
TEMP = {"__name__": "temp"}
A = {"__name__": "temp", "host": "a"}
B = {"__name__": "temp", "host": "b"}
GROUP_A = Labels.of({"host": "a"})
GROUP_B = Labels.of({"host": "b"})


def hot(threshold: float = 0.9) -> Check:
    """A fresh check (checks are stateful: one per store, one per config)."""
    return Check("hot", TEMP, threshold, independent_by=["host"])


def warm() -> Check:
    return Check("warm", TEMP, 0.5, independent_by=["host"])


def shard_config(*checks: Check) -> Config:
    return Config(Retention(15 * 86_400_000), 64 << 20, checks)


class Receipts:
    """A notifier that tells alice on Slack, with a reference per decision."""

    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        return (Receipt("alice", "slack", "#ops", f"ref-{notification.lsn}"),)


class Nobody(Notifier):
    """A notifier that sends each decision to nobody: delivered, with no receipt."""

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        return ()


class Switch(Receipts):
    """Receipts while `up`, and NotifierUnavailable while not."""

    def __init__(self, *, up: bool = False) -> None:
        self.up = up

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        if not self.up:
            raise NotifierUnavailable("the pager is down")
        return super().notify(notification)


class NanBuggy(Check):
    """A check with a bug: it raises on a NaN sample (a staleness marker), so its
    quarantine's cause carries a NaN value. Its definition is `nanny`'s."""

    def __init__(self) -> None:
        super().__init__("nanny", TEMP, 0.9, independent_by=["host"])

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        event = entry.event
        if isinstance(event, SampleAppended) and math.isnan(event.sample.value):
            raise ZeroDivisionError("bug in nanny")
        super().apply(entry)


def nanny() -> Check:
    """The definition NanBuggy runs: the same identity, without the bug."""
    return Check("nanny", TEMP, 0.9, independent_by=["host"])
