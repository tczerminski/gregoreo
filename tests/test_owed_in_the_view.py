"""What `query` says is owed: `ShardView.owed` and `owed_decisions`, and `blocked_by`.

The view folds the audit into `Owed`, the machine `ingest` keeps what it owes in. So the two
count the same, whether delivery works or not: a notification is owed from its decision until
a `Delivered` names it whole, or a closing or a quarantine of its check supersedes it. The
expected numbers are written out here from the entries. That real stores and random histories
count the same is tests/test_owed_in_the_audit_machine.py's.

An open delivery problem adds one thing. `blocked_by` then names the decisions of an episode
that wait, which are those of its notifications that are owed.
"""

import dataclasses
import re

import pytest

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored, Labels
from gregoreo.facts.domain.audit import (
    AuditEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.query.application.evidence import blocked_by, evidence
from gregoreo.query.domain.shard_view import Episode, ShardView, group_key
from tests.audit_entries import (
    DB,
    DOWN,
    WEB,
    config,
    delivered,
    delivery,
    firing,
    fold,
    owed_episodes,
    quarantined,
    removed,
    resolved,
)
from tests.board_tools import one, tree
from tests.test_fragments import folded, page_of

OK = Alert.State.OK
CONFIG = config(3, "cpu@v1", "mem@v1")


def failed(lsn: int, of: int, group: Labels | None = WEB, check: str = "cpu") -> AuditEntry:
    return DeliveryFailedEntry(lsn, DeliveryFailed(check, "v1", group, of, DOWN, 3_000))


def restored(lsn: int) -> AuditEntry:
    return DeliveryRestoredEntry(lsn, DeliveryRestored(3_000))


def waiting(view: ShardView, episode: Episode) -> list[int] | None:
    """The decisions of `episode` that wait behind the open delivery problem."""
    blocked = blocked_by(view, episode)
    return None if blocked is None else blocked["decisions"]


# --- with no delivery problem ---------------------------------------------------------------


def test_a_view_of_nothing_owes_nothing() -> None:
    assert ShardView().owed() == 0
    assert owed_episodes(ShardView(), "cpu") == set()


def test_what_was_decided_is_owed_while_delivery_works() -> None:
    fired = (CONFIG, firing(7), resolved(9), firing(9, "mem", group=DB))
    view = fold(*fired)
    assert view.outage() is None
    assert view.owed() == 3
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}
    assert owed_episodes(view, "mem") == {(group_key(DB), 9)}
    assert owed_episodes(view, "disk") == set()
    # Each leaves by its own name: the later one first, and not the other check's of its LSN.
    view = fold(*fired, delivered(10, delivery(9, state=OK)))
    assert view.owed() == 2
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}
    view = fold(*fired, delivered(10, delivery(9, state=OK), delivery(7)))
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == set()


def test_nothing_waits_behind_a_problem_there_is_not() -> None:
    view = fold(CONFIG, firing(7))
    [episode] = view.episodes("cpu")
    assert view.owed() == 1
    assert waiting(view, episode) is None


def test_a_closing_leaves_itself_owed_and_tells_of_all_it_closed() -> None:
    alerts = (CONFIG, firing(7), firing(8, group=DB), resolved(9))
    assert fold(*alerts).owed() == 3
    gone = (config(12, "mem@v1"), removed(12))
    view = fold(*alerts, *gone)
    assert view.owed() == 1
    # What it superseded no longer tells of the episode it did not close.
    assert owed_episodes(view, "cpu") == {(group_key(DB), 8)}
    closing = delivery(12, group=None, state=OK)
    assert fold(*alerts, *gone, delivered(13, closing)).owed() == 0


def test_a_closing_that_closed_nothing_is_owed_and_tells_of_no_episode() -> None:
    view = fold(CONFIG, config(12, "mem@v1"), removed(12))
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == set()


def test_a_closing_supersedes_an_earlier_closing_of_its_identity() -> None:
    closed_twice = (
        CONFIG,
        config(12, "mem@v1"),
        removed(12),
        config(13, "cpu@v1", "mem@v1"),
        firing(14),
        config(15, "mem@v1"),
        removed(15),
    )
    assert fold(*closed_twice).owed() == 1


def test_a_changed_version_is_owed_as_a_closing_and_an_announcement() -> None:
    changed = (config(12, "cpu@v2"), removed(12), firing(12, version="v2", cause=Cause.CONFIG))
    view = fold(config(3, "cpu@v1"), firing(7), *changed)
    assert view.owed() == 2
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}
    [episode] = view.episodes("cpu")
    view = fold(config(3, "cpu@v1"), firing(7), *changed, failed(13, 12, None))
    assert waiting(view, episode) == [12]  # two notifications of one LSN


def test_an_announcement_of_an_alert_the_audit_never_saw_firing_is_owed() -> None:
    # A check added while the store ran fired and was told of; then a config lists it, and
    # its alert is OK by then. `ingest` owes that, and no episode holds it.
    told = delivered(8, delivery(7, "probe"))
    applied = config(9, "probe@v1")
    view = fold(told, applied, resolved(9, "probe", cause=Cause.CONFIG))
    assert view.owed() == 1
    assert owed_episodes(view, "probe") == set()


def test_a_delivery_to_nobody_is_a_delivery() -> None:
    nobody = delivery(7, to=())
    assert fold(CONFIG, firing(7), delivered(8, nobody)).owed() == 0
    view = fold(CONFIG, firing(7), firing(8, group=DB), failed(9, 8, DB), delivered(10, nobody))
    [web, db] = view.episodes("cpu")
    assert (waiting(view, web), waiting(view, db)) == (None, [8])


def test_one_closing_is_owed_of_every_episode_it_closed() -> None:
    view = fold(CONFIG, firing(7), firing(8, group=DB), config(9, "mem@v1"), removed(9))
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7), (group_key(DB), 8)}
    [web, db] = view.episodes("cpu")
    assert (view.owed_decisions(web), view.owed_decisions(db)) == ([9], [9])


def test_a_delivery_of_what_the_audit_never_decided_is_passed_over() -> None:
    view = fold(CONFIG, firing(7), delivered(8, delivery(7, "probe"), delivery(6)))
    assert view.owed() == 1


@pytest.mark.parametrize("to", [("alice",), ("alice", "bob"), ()], ids=["one", "two", "nobody"])
def test_the_leading_part_of_a_delivery_leaves_its_notification_owed(to: tuple[str, ...]) -> None:
    # Cut by a crash between its two records: `ingest` still owes it and sends it again.
    whole = delivery(7, to=to)
    part = dataclasses.replace(whole, last=False)
    view = fold(CONFIG, firing(7), delivered(8, part))
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}
    view = fold(CONFIG, firing(7), failed(8, 7), delivered(9, part))
    [episode] = view.episodes("cpu")
    assert waiting(view, episode) == [7]
    # Who was told by then is on the episode all the same.
    assert len(episode.deliveries) == max(len(to), 1)
    view = fold(CONFIG, firing(7), failed(8, 7), delivered(9, part), delivered(10, whole))
    [episode] = view.episodes("cpu")
    assert (view.owed(), waiting(view, episode)) == (0, None)


# --- a quarantine ---------------------------------------------------------------------------


def test_a_quarantine_takes_the_alerts_from_its_failed_lsn_on() -> None:
    alerts = (CONFIG, firing(7), resolved(8), firing(9, group=DB), firing(9, "mem"))
    view = fold(*alerts, quarantined(10, failed_lsn=8))
    assert view.owed() == 2
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}
    # Nor do they wait: `ingest` will never send them.
    view = fold(*alerts, quarantined(10, failed_lsn=8), failed(11, 7))
    [web, db] = view.episodes("cpu")
    assert (waiting(view, web), waiting(view, db)) == ([7], None)


def test_a_quarantine_leaves_a_closing_owed() -> None:
    # The check came back, and failed at a sample from before its removal.
    gone = (config(12, "mem@v1"), removed(12), config(13, "cpu@v1", "mem@v1"))
    view = fold(CONFIG, firing(7), *gone, quarantined(14, failed_lsn=7))
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == {(group_key(WEB), 7)}


# --- not sent -------------------------------------------------------------------------------


def test_what_was_not_sent_is_in_the_order_of_lsns_each_once() -> None:
    view = fold(CONFIG, firing(7), resolved(9))
    [episode] = view.episodes("cpu")
    assert view.unsent(episode) == [7, 9]


def test_what_is_owed_does_not_hide_a_latest_decision_nobody_was_told_of() -> None:
    # The quarantine took the resolving alone: the opening is owed, and will still go out.
    view = fold(CONFIG, firing(7), resolved(8), quarantined(9, failed_lsn=8))
    [episode] = view.episodes("cpu")
    assert view.owed_decisions(episode) == [7]
    assert view.unsent(episode) == [7, 8]


def test_a_delivered_closing_does_not_send_the_announcement_of_its_lsn() -> None:
    # The new version's check raised on the config that announced its alert, so nobody will
    # be told of it. Both notifications are of LSN 12: the name tells which one was sent.
    changed = (config(12, "cpu@v2"), removed(12), firing(12, version="v2", cause=Cause.CONFIG))
    failed_there = quarantined(13, "cpu@v2", failed_lsn=12, sampled=False)
    closing = delivery(12, group=None, state=OK)
    view = fold(config(3, "cpu@v1"), firing(7), *changed, failed_there, delivered(14, closing))
    [episode] = view.episodes("cpu")
    assert view.owed() == 0
    assert view.unsent(episode) == [12]


# --- while delivery fails -------------------------------------------------------------------


def test_an_outage_neither_adds_to_what_is_owed_nor_takes_from_it() -> None:
    entries: list[AuditEntry] = [CONFIG, firing(7), firing(8, group=DB)]
    for more in (failed(9, 8, DB), resolved(10), failed(11, 7), restored(12), firing(13)):
        entries.append(more)
        decided = sum(1 for entry in entries if not isinstance(entry, type(CONFIG)))
        problems = sum(
            isinstance(entry, DeliveryFailedEntry | DeliveryRestoredEntry) for entry in entries
        )
        assert fold(*entries).owed() == decided - problems


def test_what_was_decided_before_the_failing_one_waits_too() -> None:
    # Whoever sends says which one failed, and it need not be the oldest.
    view = fold(CONFIG, firing(7), firing(8, group=DB), failed(9, 8, DB))
    [web, db] = view.episodes("cpu")
    assert view.owed() == 2
    assert (waiting(view, web), waiting(view, db)) == ([7], [8])
    found = evidence(view, "cpu", group_key(WEB), 7, lambda _: None)
    assert found is not None
    assert found["blocked_by"] == {"derived": True, "fact": 9, "decisions": [7]}


def test_what_a_closing_superseded_waits_no_more() -> None:
    gone = (config(12, "mem@v1"), removed(12))
    view = fold(CONFIG, firing(7), firing(8, group=DB), failed(9, 7), resolved(10), *gone)
    [web, db] = view.episodes("cpu")
    # The closing tells of the alert it closed. The other had resolved, and nobody will be
    # told of that: whoever hears the closing closes every alert of the check.
    assert view.owed() == 1
    assert (waiting(view, web), waiting(view, db)) == (None, [12])


def test_a_problem_that_closed_leaves_owed_what_is_owed() -> None:
    entries = (CONFIG, firing(7), firing(8, group=DB), failed(9, 7), delivered(10, delivery(7)))
    view = fold(*entries, restored(11))
    [_, db] = view.episodes("cpu")
    assert view.owed() == 1
    assert owed_episodes(view, "cpu") == {(group_key(DB), 8)}
    assert waiting(view, db) is None
    # And the next problem finds it, though it failed at another one.
    view = fold(*entries, restored(11), firing(12, "mem"), failed(13, 12, check="mem"))
    assert view.owed() == 2
    assert waiting(view, db) == [8]


def test_the_banner_counts_all_that_is_owed() -> None:
    view, _ = folded(
        CONFIG, firing(7), firing(8, group=DB), resolved(9), failed(10, 9), firing(11, "mem")
    )
    banner = one(tree(page_of(view)).having("data-problem", "delivery_failed"), "banners")
    assert banner.attrs["data-owed"] == "4"
    assert re.search(r"\b4 notifications owed\b", banner.text()), banner.text()
