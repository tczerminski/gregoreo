"""ShardView: the shard's checks, alert episodes, deliveries, problems and timeline,
folded from audit entries alone.

Every claim the view makes is a fact it was given: these tests feed it
entries as `audit.log` holds them (in the order the audit scanner accepts:
SOURCE_LSN never goes down, at one LSN the fact first, then its closings,
then its announcements) and read back what it says.
"""

import ast
import dataclasses
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import (
    DeliveryFailed,
    DeliveryRestored,
    Labels,
    Receipt,
    RetentionForced,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    SegmentCompactedEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.query.domain.shard_view import CheckSummary, Episode, Position, ShardView, group_key
from tests.audit_entries import (
    BOOM,
    DB,
    DOWN,
    WEB,
    CheckedView,
    config,
    defined,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    owed_episodes,
    quarantined,
    removed,
    resolved,
    writes,
)
from tests.check_facts import AT, CPU_80, CPU_80_IDENTITY, CPU_90, CPU_90_IDENTITY, UP_IDENTITY


def told(episode: Episode) -> list[tuple[int, NotificationName, str]]:
    """Whom an episode's deliveries told of what, in order: the LSN of each fact, the
    notification's name and the recipient."""
    return [
        (entry.lsn, one.name, receipt.recipient)
        for entry in episode.deliveries
        for one in entry.delivered.deliveries
        for receipt in one.receipts
    ]


def everything(view: ShardView) -> tuple[Any, ...]:
    """All the view answers, as one comparable value."""
    checks = view.checks()
    return (
        view.lsn,
        view.offset,
        dict(checks),
        {name: view.episodes(name) for name in checks},
        {name: view.check_facts(name) for name in checks},
        {name: view.check_positions(name) for name in checks},
        view.open_alerts(),
        view.problems(),
        view.timeline(None, 10_000),
        view.timeline_positions(None, 10_000),
        view.outage(),
        view.owed(),
        {name: owed_episodes(view, name) for name in checks},
    )


# An empty view.


def test_an_empty_view_holds_nothing_and_is_before_the_first_lsn() -> None:
    view = ShardView()
    assert view.lsn == -1
    assert view.offset == -1
    assert view.position == (-1, -1)
    assert view.checks() == {}
    assert view.episodes("cpu") == []
    assert view.check_facts("cpu") == ()
    assert view.check_positions("cpu") == ()
    assert view.episode("cpu", group_key(WEB), 1) is None
    assert view.open_alerts() == []
    assert view.problems() == ()
    assert view.timeline(None, 10) == []


def test_lsn_and_offset_are_the_last_entry_applied() -> None:
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    view.apply(firing(7), 41)
    assert (view.lsn, view.offset) == (7, 41)


def test_the_position_is_the_last_entry_applied_its_write_and_its_place_in_it() -> None:
    """(offset, index): what `query`'s live stream names an event by, unique per
    entry where an LSN and an offset each are not (a write holds several
    entries, and one LSN several of them)."""
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    assert view.position == (40, 0)
    view.apply(firing(7), 41)
    view.apply(DeliveryRestoredEntry(8, DeliveryRestored(1)), 41)
    assert view.position == (41, 1)
    view.apply(DeliveryRestoredEntry(9, DeliveryRestored(2)), 60)
    assert view.position == (60, 0)


# group_key.


def test_group_key_is_16_lowercase_hex_and_stable() -> None:
    key = group_key(WEB)
    assert len(key) == 16
    assert set(key) <= set("0123456789abcdef")
    # Pinned: a key in a bookmarked URL must mean the same group after an upgrade.
    assert key == group_key(Labels.of({"instance": "web-1"}))
    assert group_key(Labels.of({})) != group_key(WEB)


def test_group_key_tells_apart_labels_that_concatenate_alike() -> None:
    # "ab"+"c" and "a"+"bc": an encoding without lengths would hash them alike.
    one = Labels.of({"ab": "c"})
    two = Labels.of({"a": "bc"})
    assert group_key(one) != group_key(two)
    assert group_key(Labels.of({"a": "b", "c": "d"})) != group_key(Labels.of({"a": "bcd"}))


def test_group_key_never_raises_on_a_lone_surrogate() -> None:
    assert len(group_key(Labels.of({"path": "\udcff"}))) == 16


# Checks: live -> removed -> live, by a definition or by a config that lists the identity.


def test_a_config_makes_its_checks_live_from_its_lsn_and_is_no_fact_of_theirs() -> None:
    # What a config lists runs, also where no definition of it is recorded.
    view = fold(config(3, "cpu@v1", "disk@v9"))
    assert view.checks() == {
        "cpu": CheckSummary("cpu", "live", ("cpu@v1",), "cpu@v1", ((3, None),)),
        "disk": CheckSummary("disk", "live", ("disk@v9",), "disk@v9", ((3, None),)),
    }
    assert view.check_facts("cpu") == ()
    assert view.timeline(None, 10) == []


def test_checks_are_listed_by_name() -> None:
    view = fold(config(3, "zeta@v1", "alpha@v1"))
    assert list(view.checks()) == ["alpha", "zeta"]


def test_a_removed_and_re_added_name_is_one_check_with_a_gap() -> None:
    entries = (
        config(3, "cpu@v1"),
        config(9),
        removed(9),
        config(20, "cpu@v2"),
    )
    view = fold(*entries)
    assert view.checks()["cpu"] == CheckSummary(
        "cpu", "live", ("cpu@v1", "cpu@v2"), "cpu@v2", ((3, 9), (20, None))
    )
    assert view.check_facts("cpu") == (removed(9),)


def test_a_check_no_config_lists_any_more_is_removed() -> None:
    view = fold(config(3, "cpu@v1"), config(9), removed(9))
    assert view.checks()["cpu"] == CheckSummary("cpu", "removed", ("cpu@v1",), None, ((3, 9),))


def test_a_version_change_keeps_the_check_live_in_one_period() -> None:
    view = fold(config(3, "cpu@v1"), config(9, "cpu@v2"), removed(9))
    assert view.checks()["cpu"] == CheckSummary(
        "cpu", "live", ("cpu@v1", "cpu@v2"), "cpu@v2", ((3, None),)
    )


def test_a_config_that_changes_no_check_is_no_fact_of_anything() -> None:
    # Written again with the same set to close an identity no config lists
    # but with an alert known open (a subscribed check's, docs/adr/0028):
    # no check's live identity moves. The orphan's closing is a removal: no version of
    # its check runs, before or after.
    first = config(3, "cpu@v1")
    again = config(9, "cpu@v1")
    orphan = removed(9, check="probe")
    view = fold(first, again, orphan)
    assert view.check_facts("cpu") == ()
    assert view.check_facts("probe") == (orphan,)
    assert view.checks()["probe"].section == "removed"
    assert view.timeline(None, 10) == []


def test_a_definition_and_the_config_that_lists_it_are_one_fact_of_the_check() -> None:
    view = fold(defined(1), config(2, UP_IDENTITY))
    assert view.timeline(None, 10) == []
    assert view.check_facts("up") == (defined(1),)
    assert view.checks()["up"].periods == ((1, None),)
    assert view.lsn == 2
    assert view.position == (101, 0)  # the second write


def test_a_definition_alone_makes_its_check_live() -> None:
    view = fold(defined(1))
    assert (view.lsn, view.position) == (1, (100, 0))
    assert view.checks() == {
        "up": CheckSummary("up", "live", (UP_IDENTITY,), UP_IDENTITY, ((1, None),))
    }
    assert view.check_facts("up") == (defined(1),)
    assert view.timeline(None, 10) == []


def test_an_empty_first_config_moves_the_position_and_nothing_else() -> None:
    view = fold(config(1))
    assert (view.lsn, view.position) == (1, (100, 0))
    assert view.checks() == {}
    assert view.timeline(None, 10) == []


# Checks: quarantine, through Problems.


def test_a_quarantine_puts_its_check_in_the_quarantined_section_and_opens_a_problem() -> None:
    q = quarantined(11)
    view = fold(config(3, "cpu@v1"), q)
    assert view.checks()["cpu"].section == "quarantined"
    assert view.checks()["cpu"].live_identity == "cpu@v1"
    assert view.check_facts("cpu") == (q,)
    assert view.problems() == (
        Problem(11, "check_quarantined", "cpu@v1", 11, q.fact.at, BOOM, q.fact.cause),
    )
    assert view.timeline(None, 10) == []


def test_a_quarantine_closes_on_a_config_that_leaves_the_identity_out() -> None:
    view = fold(config(3, "cpu@v1"), quarantined(11), config(20, "cpu@v2"), removed(20))
    assert view.checks()["cpu"].section == "live"
    assert view.problems() == ()


def test_a_quarantine_stays_open_on_a_config_that_keeps_the_identity() -> None:
    view = fold(config(3, "cpu@v1", "disk@v1"), quarantined(11), config(20, "cpu@v1"))
    assert view.checks()["cpu"].section == "quarantined"
    assert view.checks()["disk"].section == "removed"


def test_a_second_quarantine_with_an_earlier_failed_lsn_follows_status() -> None:
    # /status's rule (Problems): since from the first fact, cause from the earliest.
    first = quarantined(11, failed_lsn=10)
    earlier = quarantined(15, failed_lsn=6)
    view = fold(config(3, "cpu@v1"), first, earlier)
    (problem,) = view.problems()
    assert (problem.id, problem.since_lsn, problem.cause) == (11, 11, earlier.fact.cause)


def test_a_quarantine_of_an_identity_no_config_named_makes_a_check() -> None:
    # A subscribed check is in no ConfigApplied; its quarantine still names it.
    view = fold(quarantined(11, "probe@v1"))
    assert view.checks()["probe"] == CheckSummary("probe", "quarantined", ("probe@v1",), None, ())


# Delivery problems.


def test_delivery_failed_and_restored_open_and_close_the_problem_of_deliver() -> None:
    failing = DeliveryFailedEntry(12, DeliveryFailed("cpu", "v1", WEB, 9, DOWN, 3_000))
    restored = DeliveryRestoredEntry(14, DeliveryRestored(4_000))
    view = fold(failing)
    assert view.problems() == (Problem(12, "delivery_failed", "deliver", 12, 3_000, DOWN, None),)
    view.apply(restored, 200)
    assert view.problems() == ()
    # About the receiver, the shard's one: no check's, no alert's.
    assert view.timeline(None, 10) == [restored, failing]
    assert view.checks() == {}


# Episodes: opened by a FIRING, closed by each cause.


def test_a_firing_opens_an_episode() -> None:
    view = fold(config(3, "cpu@v1"), firing(7))
    (episode,) = view.open_alerts()
    assert episode == Episode(
        "cpu",
        "v1",
        WEB,
        group_key(WEB),
        firing(7),
        None,
        (firing(7),),
        (Position(101, 0),),
        (),
        (),
    )
    assert view.episodes("cpu") == [episode]
    assert view.episode("cpu", group_key(WEB), 7) == episode


def test_an_episode_closed_by_a_sample() -> None:
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12))
    (episode,) = view.episodes("cpu")
    assert (episode.closing_lsn, episode.closed_by) == (12, "sample")
    assert episode.facts == (firing(7), resolved(12))
    assert view.open_alerts() == []


def test_an_episode_closed_by_a_drop() -> None:
    drop = OperatorDropEntry(12, 9_000, "gone", (WEB,))
    closing = resolved(12, cause=Cause.SERIES_DROPPED)
    view = fold(config(3, "cpu@v1"), firing(7), drop, closing)
    (episode,) = view.episodes("cpu")
    assert (episode.closing_lsn, episode.closed_by) == (12, "drop")
    assert episode.facts == (firing(7), closing)
    # The drop itself is the shard's: on the timeline, read with its closing.
    assert view.timeline(None, 10) == [drop]


def test_an_episode_closed_by_its_check_being_removed() -> None:
    view = fold(config(3, "cpu@v1"), firing(7), firing(8, group=DB), config(12), removed(12))
    episodes = view.episodes("cpu")
    assert [(e.group, e.closing_lsn, e.closed_by) for e in episodes] == [
        (WEB, 12, "removed"),
        (DB, 12, "removed"),
    ]
    # The removal is what closed each, and the last of its facts.
    assert [e.facts for e in episodes] == [
        (firing(7), removed(12)),
        (firing(8, group=DB), removed(12)),
    ]
    assert view.open_alerts() == []


def test_a_config_announcing_ok_with_no_episode_open_is_on_the_check() -> None:
    # A subscribed check's FIRING went out (Delivered) but its decision was
    # never audited; the config that lists it announces OK at its LSN.
    told = delivered(6, delivery(5, check="probe"))
    announced = resolved(9, check="probe", cause=Cause.CONFIG)
    view = fold(config(3, "cpu@v1"), told, config(9, "cpu@v1", "probe@v1"), announced)
    assert view.episodes("probe") == []
    assert view.check_facts("probe")[-1] == announced
    # The config and its announcement: one write, the announcement second.
    assert view.check_positions("probe")[-1] == Position(102, 1)


def test_a_removal_closes_only_its_own_identitys_episodes() -> None:
    view = fold(
        config(3, "cpu@v1", "disk@v1"),
        firing(7),
        firing(8, check="disk"),
        config(12, "disk@v1"),
        removed(12),
    )
    assert [(e.check, e.closed_by) for e in view.open_alerts()] == [("disk", None)]


def test_a_removal_with_nothing_open_is_on_the_check_only() -> None:
    view = fold(config(3, "cpu@v1"), config(9), removed(9))
    assert view.episodes("cpu") == []
    assert view.check_facts("cpu")[-1] == removed(9)


def test_a_resolve_with_no_episode_open_is_on_the_check() -> None:
    # A subscribed check told receivers of a FIRING the audit never held;
    # the config that lists it announces OK.
    announced = resolved(9, check="probe", cause=Cause.CONFIG)
    view = fold(config(9, "probe@v1"), announced)
    assert view.episodes("probe") == []
    assert view.check_facts("probe") == (announced,)


def test_a_new_firing_after_a_close_is_a_new_episode() -> None:
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12), firing(15))
    assert [(e.opening_lsn, e.closing_lsn) for e in view.episodes("cpu")] == [(7, 12), (15, None)]
    first, second = view.episode("cpu", group_key(WEB), 7), view.episode("cpu", group_key(WEB), 15)
    assert first is not None
    assert first.closed_by == "sample"
    assert second is not None
    assert second.closed_by is None
    assert view.episode("cpu", group_key(WEB), 8) is None


def test_groups_are_separate_episodes_and_open_alerts_come_oldest_first() -> None:
    view = fold(
        config(3, "cpu@v1", "disk@v1"), firing(7, check="disk"), firing(8), firing(9, group=DB)
    )
    assert [(e.check, e.group, e.opening_lsn) for e in view.open_alerts()] == [
        ("disk", WEB, 7),
        ("cpu", WEB, 8),
        ("cpu", DB, 9),
    ]


def test_a_refire_of_an_alert_held_open_continues_its_episode() -> None:
    # After a restart, a check warmed from the hot tail has forgotten the
    # FIRING it decided before (or a resolve the audit never got), and fires
    # the same group again at the same version: the alert never closed in
    # the audit, so it is the same episode, never a second one open.
    refire = firing(20)
    view = fold(config(3, "cpu@v1"), firing(7), refire, delivered(21, delivery(20)))
    (episode,) = view.episodes("cpu")
    assert (episode.opening_lsn, episode.closing_lsn) == (7, None)
    assert episode.facts == (firing(7), refire)
    assert episode.deliveries == (delivered(21, delivery(20)),)
    # Still held under its identity: its removal closes it.
    view.apply(config(30), 300)
    view.apply(removed(30), 300)
    assert view.episodes("cpu")[0].closed_by == "removed"


# A version change inside an episode.


def test_a_version_change_continues_the_episode() -> None:
    entries = (
        config(3, "cpu@v1"),
        firing(7),
        config(12, "cpu@v2"),
        removed(12),
        firing(12, version="v2", cause=Cause.CONFIG),
    )
    view = fold(*entries)
    (episode,) = view.episodes("cpu")
    assert episode == Episode(
        "cpu",
        "v2",
        WEB,
        group_key(WEB),
        firing(7),
        None,
        (
            firing(7),
            removed(12),
            firing(12, version="v2", cause=Cause.CONFIG),
        ),
        # The config, which is no fact of it, its closing and its announcement: one write.
        (Position(101, 0), Position(102, 1), Position(102, 2)),
        (),
        (),
    )
    assert view.open_alerts() == [episode]
    # And it closes under its new identity.
    view.apply(config(20, "cpu@v3"), 300)
    view.apply(removed(20, version="v2"), 300)
    [closed] = view.episodes("cpu")
    # The check goes on under another version, so nothing was removed.
    assert closed.closed_by == "defined"
    assert closed.facts[-1:] == (removed(20, version="v2"),)
    assert len(closed.facts) == 4


def test_a_firing_at_another_lsn_than_the_removal_is_a_new_episode() -> None:
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        config(12, "cpu@v2"),
        removed(12),
        firing(15, version="v2"),
    )
    assert [(e.opening_lsn, e.closed_by) for e in view.episodes("cpu")] == [
        (7, "defined"),
        (15, None),
    ]


def test_a_firing_at_a_removals_lsn_after_a_sample_close_is_a_new_episode() -> None:
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        resolved(12),
        config(14, "cpu@v2"),
        removed(14),
        firing(14, version="v2", cause=Cause.CONFIG),
    )
    assert [(e.opening_lsn, e.closed_by) for e in view.episodes("cpu")] == [
        (7, "sample"),
        (14, None),
    ]


# Deliveries: matched exactly, duplicates folded.


def test_a_delivery_lands_on_the_episode_of_its_decision() -> None:
    sent = delivery(7)
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, sent))
    (episode,) = view.episodes("cpu")
    assert episode.deliveries == (delivered(8, sent),)
    assert view.check_facts("cpu") == ()


def test_each_delivery_of_one_report_is_kept_on_its_own() -> None:
    # A report's Delivered holds the deliveries of many decisions, each with who was
    # told: each episode gets its own, in entries of that report (its LSN and position).
    both, db = delivery(7, to=("alice", "bob")), delivery(8, group=DB)
    view = fold(config(3, "cpu@v1"), firing(7), firing(8, group=DB), delivered(9, both, db))
    web_episode, db_episode = view.episodes("cpu")
    assert told(web_episode) == [(9, both.name, "alice"), (9, both.name, "bob")]
    assert told(db_episode) == [(9, db.name, "alice")]


def test_a_receipt_told_before_is_folded_and_a_new_one_of_the_same_delivery_is_kept() -> None:
    # Sent again after a crash, this time to one person more.
    again = delivery(7, to=("alice", "bob"))
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, delivery(7)), delivered(9, again))
    (episode,) = view.episodes("cpu")
    assert told(episode) == [(8, again.name, "alice"), (9, again.name, "bob")]


def test_a_delivery_to_nobody_is_on_its_episode_with_no_receipt() -> None:
    nobody = delivery(7, to=())
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, nobody), delivered(9, nobody))
    (episode,) = view.episodes("cpu")
    [entry] = episode.deliveries
    assert (entry.lsn, entry.delivered.deliveries) == (8, (nobody,))
    assert episode.delivery_positions == (Position(102, 0, also_at=((103, 0),)),)


def test_duplicate_deliveries_are_folded_by_their_identity() -> None:
    # At least once: a crash before the Delivered is durable sends again.
    first = delivery(7, reference="a")
    again = delivery(7, reference="b")  # the same (check, version, group, lsn, who, how, where)
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, first), delivered(9, again))
    (episode,) = view.episodes("cpu")
    assert episode.deliveries == (delivered(8, first),)
    # Folded, not dropped: where the repeat is in the file stays, so "paged
    # twice" shows, and the repeat can be read back (its write, its index).
    assert episode.delivery_positions == (Position(102, 0, also_at=((103, 0),)),)


def test_a_duplicate_of_a_delivery_held_on_its_check_is_kept_there_too() -> None:
    orphan = delivery(7, check="probe")
    view = fold(delivered(8, orphan), delivered(12, orphan), delivered(15, orphan))
    assert view.check_facts("probe") == (delivered(8, orphan),)
    assert view.check_positions("probe") == (Position(100, 0, also_at=((101, 0), (102, 0))),)


def test_a_repeat_inside_a_write_of_many_is_found_by_its_index() -> None:
    # The repeat is the second entry of its write: (offset, 1), not (offset, 0).
    # A report too big for one record is several Delivered records, one write.
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 100)
    view.apply(firing(7), 101)
    view.apply(delivered(8, delivery(7)), 102)
    view.apply(delivered(9, delivery(5, check="probe")), 103)
    view.apply(delivered(10, delivery(7)), 103)
    [episode] = view.episodes("cpu")
    assert episode.delivery_positions == (Position(102, 0, also_at=((103, 1),)),)


def test_deliveries_differing_in_any_part_of_their_identity_are_kept() -> None:
    base = delivery(7)
    others = (
        Receipt("bob", "slack", "#ops"),
        Receipt("alice", "pager", "#ops"),
        Receipt("alice", "slack", "#sre"),
    )
    all_told = dataclasses.replace(base, receipts=(*base.receipts, *others))
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, all_told))
    assert len(told(view.episodes("cpu")[0])) == 4


def test_a_delivery_inside_an_outage_is_owed_no_more_before_the_outage_ends() -> None:
    # A crash can come after the Delivered and before the DeliveryRestored: the audit then
    # has the one without the other, for as long as delivery goes on failing.
    failure = DeliveryFailed("cpu", "v1", WEB, 7, DOWN, 3_000)
    entries = (
        config(3, "cpu@v1", "mem@v1"),
        firing(7),
        DeliveryFailedEntry(8, failure),
        firing(9, group=DB),
        firing(9, "mem", group=DB),
    )
    assert fold(*entries).owed() == 3
    assert fold(*entries, delivered(10, delivery(7))).owed() == 2
    told = (delivery(7), delivery(9, group=DB))  # not the other check's, of the same LSN
    assert fold(*entries, delivered(10, *told)).owed() == 1
    assert fold(*entries, delivered(10, *told, delivery(9, "mem", group=DB))).owed() == 0


def test_a_delivery_of_the_closing_transition_lands_on_its_episode() -> None:
    closing = delivery(12, state=Alert.State.OK)
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12), delivered(13, closing))
    assert view.episodes("cpu")[0].deliveries == (delivered(13, closing),)


def test_a_removal_delivery_lands_on_every_episode_it_closed() -> None:
    closing = delivery(12, group=None, state=Alert.State.OK)
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        firing(8, group=DB),
        config(12),
        removed(12),
        delivered(13, closing),
    )
    assert [e.deliveries for e in view.episodes("cpu")] == [
        (delivered(13, closing),),
        (delivered(13, closing),),
    ]


def test_a_removal_delivery_lands_on_the_episode_a_version_change_continued() -> None:
    closing = delivery(12, group=None, state=Alert.State.OK)
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        config(12, "cpu@v2"),
        removed(12),
        firing(12, version="v2", cause=Cause.CONFIG),
        delivered(13, closing),
    )
    assert view.episodes("cpu")[0].deliveries == (delivered(13, closing),)


def test_a_delivery_with_no_transition_shows_on_the_check() -> None:
    # A subscribed check's decisions are not audited; its deliveries are.
    orphan = delivery(7, check="probe")
    removal = delivery(9, group=None, state=Alert.State.OK)  # nothing was open
    view = fold(config(3, "cpu@v1"), config(9), removed(9), delivered(10, orphan, removal))
    assert view.check_facts("probe") == (delivered(10, orphan),)
    assert view.check_facts("cpu")[-1] == delivered(10, removal)
    assert view.checks()["probe"] == CheckSummary("probe", "removed", ("probe@v1",), None, ())
    assert view.episodes("probe") == []


def test_a_delivered_with_no_deliveries_is_on_the_timeline() -> None:
    # No store writes one; the format can hold it.
    nobody = delivered(8)
    view = fold(config(3, "cpu@v1"), firing(7), nobody)
    assert view.timeline(None, 10) == [nobody]
    assert view.episodes("cpu")[0].deliveries == ()


# The shard timeline.


def test_the_timeline_holds_only_facts_of_no_check_and_no_alert() -> None:
    shard_facts = (
        OperatorDropEntry(4, 9_000, "decommissioned", (DB,)),
        TTLDropEntry(5, 9_100, 2, SeriesId(3), SeriesId(4)),
        RetentionEntry(6, RetentionForced(0, 100, "ttl", 9_200)),
        SegmentCompactedEntry(10, SegmentCompacted(100, 200, b"\x01" * 32, 512)),
        ScrapersConfigEntry(11, ScrapersConfigApplied(None, 9_300)),
        leader(13),
    )
    check_facts = (config(3, "cpu@v1"), firing(7), delivered(8, delivery(7)), quarantined(12))
    facts: list[AuditEntry] = sorted((*shard_facts, *check_facts), key=lambda e: e.lsn)
    view = fold(*facts)
    assert view.timeline(None, 100) == list(reversed(shard_facts))


def test_the_timeline_pages_newest_first_by_lsn() -> None:
    facts = [RetentionEntry(lsn, RetentionForced(lsn, lsn + 1, "ttl", lsn)) for lsn in range(10)]
    view = fold(*facts)
    assert view.timeline(None, 3) == [facts[9], facts[8], facts[7]]
    assert view.timeline(7, 3) == [facts[6], facts[5], facts[4]]
    assert view.timeline(2, 3) == [facts[1], facts[0]]
    assert view.timeline(0, 3) == []
    assert view.timeline(None, 0) == []
    # A cursor between LSNs: everything strictly before it.
    sparse = fold(*facts[::3])  # LSNs 0, 3, 6, 9
    assert sparse.timeline(5, 10) == [facts[3], facts[0]]


def test_the_timeline_keeps_each_entrys_place_in_the_audit() -> None:
    # (offset, index): the write's offset and the entry's place in it, so a
    # page can be read back from the file instead of held.
    view = CheckedView()
    view.apply(RetentionEntry(1, RetentionForced(0, 1, "ttl", 1)), 40)
    view.apply(config(2, "cpu@v1"), 41)  # same write as the next: not on the timeline
    view.apply(SegmentCompactedEntry(3, SegmentCompacted(1, 2, b"\x01" * 32, 9)), 41)
    view.apply(leader(4), 41)
    view.apply(leader(5, "a", "b"), 44)
    assert view.timeline_positions(None, 10) == [(44, 0), (41, 2), (41, 1), (40, 0)]
    assert view.timeline_positions(4, 2) == [(41, 1), (40, 0)]


def test_a_scraping_leader_change_inside_an_episode_is_also_in_its_facts() -> None:
    change = leader(10)
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        firing(8, group=DB),
        resolved(9, group=DB),
        change,
        resolved(11),
        leader(15, "a", "b"),
    )
    web, db = view.episodes("cpu")
    assert web.facts == (firing(7), change, resolved(11))
    # Outside its window: closed before the change.
    assert db.facts == (firing(8, group=DB), resolved(9, group=DB))
    assert view.timeline(None, 10) == [leader(15, "a", "b"), change]


# Live equals restart.


def test_applying_in_any_split_gives_the_same_view() -> None:
    entries = (
        config(3, "cpu@v1", "disk@v1"),
        firing(7),
        delivered(8, delivery(7)),
        leader(9),
        quarantined(10, "disk@v1"),
        config(12, "cpu@v2"),
        removed(12),
        removed(12, check="disk"),
        firing(12, version="v2", cause=Cause.CONFIG),
        delivered(13, delivery(12, version="v2"), delivery(7)),
        resolved(14, version="v2"),
        RetentionEntry(15, RetentionForced(0, 5, "ttl", 1)),
    )
    placed = writes(entries)
    whole = fold(*entries)
    # Cut only between writes: the follower hands out whole writes.
    cuts = [
        i
        for i in range(len(placed) + 1)
        if i in (0, len(placed)) or placed[i - 1][0] != placed[i][0]
    ]
    assert len(cuts) == 10  # 9 writes (the config's LSN 12 is one of 4 entries), 10 cuts
    for cut in cuts:
        live = fold(*entries[:cut])
        restarted = fold(*entries[:cut])
        assert everything(live) == everything(restarted)
        for offset, entry in placed[cut:]:
            live.apply(entry, offset)
        assert everything(live) == everything(whole)


def test_answers_are_values_not_views_of_the_fold() -> None:
    view = fold(config(3, "cpu@v1"), firing(7))
    before = everything(view)
    view.apply(delivered(8, delivery(7)), 200)
    view.apply(resolved(9), 201)
    assert before[3]["cpu"][0].closing_lsn is None
    assert before[3]["cpu"][0].deliveries == ()


# Purity: the fold is domain code.


def test_the_fold_imports_only_pure_modules() -> None:
    domain = Path(__file__).resolve().parent.parent / "gregoreo" / "query" / "domain"
    allowed = {"bisect", "collections.abc", "dataclasses", "hashlib", "typing"}
    trees = [ast.parse((domain / name).read_text()) for name in ("shard_view.py", "episodes.py")]
    for node in (node for tree in trees for node in ast.walk(tree)):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [node.module or ""]
        else:
            continue
        for name in names:
            assert name in allowed or name.startswith(
                ("gregoreo.query.domain.", "gregoreo.facts.domain.")
            ), name


# Evidence: the facts that explain an episode are in it.


def test_a_quarantine_is_in_every_episode_of_its_identity_open_then() -> None:
    # Its alerts are frozen from there on: the check is blind.
    q = quarantined(11)
    view = fold(
        config(3, "cpu@v1", "disk@v1"),
        firing(7),
        firing(8, group=DB),
        resolved(9, group=DB),
        firing(10, check="disk"),
        q,
    )
    web, db = view.episodes("cpu")
    assert web.facts[-1] == q
    assert web.positions[-1] == Position(105, 0)
    assert db.facts == (firing(8, group=DB), resolved(9, group=DB))
    assert view.episodes("disk")[0].facts == (firing(10, check="disk"),)
    assert view.check_facts("cpu")[-1] == q


def test_delivery_failed_and_restored_are_in_the_episode_whose_delivery_failed() -> None:
    # Two outages, as the store's two states write them: failing, restored,
    # failing, restored. Each restored ends only the failing before it.
    failing = DeliveryFailedEntry(8, DeliveryFailed("cpu", "v1", WEB, 7, DOWN, 3_000))
    restored = DeliveryRestoredEntry(10, DeliveryRestored(4_000))
    failing_again = DeliveryFailedEntry(11, DeliveryFailed("cpu", "v1", DB, 9, DOWN, 5_000))
    restored_again = DeliveryRestoredEntry(12, DeliveryRestored(6_000))
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        failing,
        firing(9, group=DB),
        restored,
        failing_again,
        restored_again,
    )
    web, db = view.episodes("cpu")
    assert web.facts == (firing(7), failing, restored)
    assert web.positions == (Position(101, 0), Position(102, 0), Position(104, 0))
    assert db.facts == (firing(9, group=DB), failing_again, restored_again)
    assert view.timeline(None, 10) == [restored_again, failing_again, restored, failing]
    assert view.problems() == ()


def test_a_failing_removal_delivery_is_in_every_episode_the_removal_closed() -> None:
    failing = DeliveryFailedEntry(13, DeliveryFailed("cpu", "v1", None, 12, DOWN, 3_000))
    view = fold(
        config(3, "cpu@v1"), firing(7), firing(8, group=DB), config(12), removed(12), failing
    )
    assert [e.facts[-1] for e in view.episodes("cpu")] == [failing, failing]


def test_a_failing_delivery_of_no_audited_decision_is_on_the_timeline_only() -> None:
    failing = DeliveryFailedEntry(8, DeliveryFailed("probe", "v1", WEB, 7, DOWN, 3_000))
    view = fold(failing)
    assert view.checks() == {}
    assert view.timeline(None, 10) == [failing]


def test_every_check_fact_and_delivery_carries_its_place_in_the_audit() -> None:
    # Entries are held in RAM; their (offset, index) lets a page of them be
    # read back from audit.log instead.
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    # Two samples of one batch, one write: each its own index in it.
    view.apply(firing(7, group=DB), 41)
    view.apply(firing(8), 41)
    view.apply(delivered(9, delivery(8), delivery(7, group=DB)), 45)
    view.apply(config(10), 46)
    view.apply(removed(10), 46)
    # The removing config, then its removal: one write, indexes 0 and 1.
    assert view.check_positions("cpu") == (Position(46, 1),)
    db, web = view.episodes("cpu")
    assert db.positions == (Position(41, 0), Position(46, 1))
    assert web.positions == (Position(41, 1), Position(46, 1))
    # Each delivery is one of its report's entry: the report's place.
    assert web.delivery_positions == db.delivery_positions == (Position(45, 0),)


def test_a_version_change_in_a_write_of_several_lsns_keeps_each_place() -> None:
    # A store write can hold several LSNs (a batch: a sample, then the config
    # applied after it); the config, its closing and its announcement are
    # one LSN and so always one write, whose places the episode keeps.
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 50)
    view.apply(firing(7), 51)
    view.apply(leader(11), 60)
    view.apply(config(12, "cpu@v2"), 60)
    view.apply(removed(12), 60)
    view.apply(firing(12, version="v2", cause=Cause.CONFIG), 60)
    view.apply(delivered(13, delivery(12, group=None, state=Alert.State.OK)), 64)
    (episode,) = view.episodes("cpu")
    assert episode.facts == (
        firing(7),
        leader(11),
        removed(12),
        firing(12, version="v2", cause=Cause.CONFIG),
    )
    assert episode.positions == (
        Position(51, 0),
        Position(60, 0),
        Position(60, 2),
        Position(60, 3),
    )
    assert episode.delivery_positions == (Position(64, 0),)


def test_the_guard_refuses_what_the_scanner_refuses() -> None:
    # Decisions of one LSN out of group order, a fact twice at one LSN, and
    # an LSN over two writes: shapes no audit holds, so no test may build one.
    with pytest.raises(WALCorrupted):
        fold(config(3, "cpu@v1"), firing(7), firing(7, group=DB))
    with pytest.raises(WALCorrupted):
        fold(leader(4), RetentionEntry(4, RetentionForced(0, 1, "ttl", 1)))
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    with pytest.raises(AssertionError, match="split over two writes"):
        view.apply(removed(3, check="probe"), 41)


def test_a_removal_alone_at_its_lsn_ends_its_check_and_closes_its_alerts() -> None:
    view = fold(config(3, "cpu@v1", "disk@v1"), firing(7), firing(8, check="disk"), removed(9))
    assert view.checks()["cpu"] == CheckSummary("cpu", "removed", ("cpu@v1",), None, ((3, 9),))
    assert view.check_facts("cpu") == (removed(9),)
    [episode] = view.episodes("cpu")
    assert (episode.closing_lsn, episode.closed_by) == (9, "removed")
    assert episode.facts == (firing(7), removed(9))
    assert [e.check for e in view.open_alerts()] == ["disk"]


def test_a_definition_closes_the_version_before_it_and_continues_its_alert() -> None:
    """No config anywhere: the definition is the first fact at its LSN, then the closing it
    makes, then the alert that is still on under it."""
    before, after = defined(3, CPU_90), defined(12, CPU_80)
    old, new = (i.rpartition("@")[2] for i in (CPU_90_IDENTITY, CPU_80_IDENTITY))
    cpu = "cpu_high"
    entries = (
        before,
        firing(7, cpu, old),
        firing(8, cpu, old, DB),
        after,
        removed(12, cpu, old),
        firing(12, cpu, new, cause=Cause.CONFIG),
    )
    view = fold(*entries)
    assert view.checks()["cpu_high"] == CheckSummary(
        "cpu_high", "live", (CPU_90_IDENTITY, CPU_80_IDENTITY), CPU_80_IDENTITY, ((3, None),)
    )
    # The closing is what the definition did, and no fact of the check beside it.
    assert view.check_facts("cpu_high") == (before, after)
    web, db = view.episodes("cpu_high")
    assert (web.version, web.closed_by) == (new, None)
    assert web.facts == (entries[1], *entries[3:])
    assert (db.version, db.closing_lsn, db.closed_by) == (old, 12, "defined")
    assert db.facts == (entries[2], after, entries[4])


def test_a_version_whose_definition_is_missing_is_not_given_the_one_before_it() -> None:
    """The config says that another version runs, and no definition of it is in the audit. The
    alert goes on under it, and holds no definition as the reason."""
    old, new = (i.rpartition("@")[2] for i in (CPU_90_IDENTITY, CPU_80_IDENTITY))
    cpu = "cpu_high"
    view = fold(
        defined(1, CPU_90),
        config(2, CPU_90_IDENTITY),
        firing(3, cpu, old),
        firing(4, cpu, old, DB),
        config(5, CPU_80_IDENTITY),
        removed(5, cpu, old),
        firing(5, cpu, new, cause=Cause.CONFIG),
    )
    web, db = view.episodes(cpu)
    assert (web.version, web.closed_by) == (new, None)
    assert db.closed_by == "defined"
    for episode in (web, db):
        assert not [fact for fact in episode.facts if isinstance(fact, CheckDefinedEntry)]


def test_a_definition_of_before_a_removal_opens_no_alert_after_it() -> None:
    """A config lists the check again, and the audit has no definition of its new life."""
    version = CPU_90_IDENTITY.rpartition("@")[2]
    view = fold(
        defined(1, CPU_90),
        removed(2, "cpu_high", version),
        config(3, CPU_90_IDENTITY),
        opening := firing(3, "cpu_high", version, cause=Cause.CONFIG),
    )
    [episode] = view.episodes("cpu_high")
    assert episode.facts == (opening,)


def test_a_definition_ends_the_quarantine_of_the_version_before_it() -> None:
    old = CPU_90_IDENTITY.rpartition("@")[2]
    view = fold(
        defined(3, CPU_90),
        quarantined(5, CPU_90_IDENTITY),
        defined(12, CPU_80),
        removed(12, "cpu_high", old),
    )
    assert view.problems() == ()
    assert view.checks()["cpu_high"].section == "live"


def test_a_removal_ends_the_quarantine_of_its_check() -> None:
    view = fold(config(3, "cpu@v1", "disk@v1"), quarantined(5), quarantined(6, "disk@v1"))
    view.apply(removed(9), 300)
    assert [problem.subject for problem in view.problems()] == ["disk@v1"]
    assert view.checks()["cpu"].section == "removed"


def test_a_removal_of_what_was_never_named_is_a_fact_and_no_life() -> None:
    """No definition of it and no config that lists it, in this audit: it was removed, and
    since when it was live is not known here."""
    view = fold(config(3, "cpu@v1"), removed(9, "gone", "v7"))
    assert view.checks()["gone"] == CheckSummary("gone", "removed", ("gone@v7",), None, ())
    assert view.check_facts("gone") == (removed(9, "gone", "v7"),)
    assert view.checks()["cpu"].section == "live"


def test_a_removal_of_another_version_leaves_the_one_that_runs() -> None:
    view = fold(config(3, "cpu@v2"), firing(7, version="v2"), removed(9))
    assert view.checks()["cpu"] == CheckSummary(
        "cpu", "live", ("cpu@v2", "cpu@v1"), "cpu@v2", ((3, None),)
    )
    assert [episode.version for episode in view.open_alerts()] == ["v2"]


OLD, RUNS = (identity.rpartition("@")[2] for identity in (CPU_90_IDENTITY, CPU_80_IDENTITY))


def test_a_removal_of_the_version_before_closes_the_alert_that_was_still_its_own() -> None:
    """No closing of it is in the audit beside the definition of the version that runs, so what
    ended its alert is the removal, and not the definition before."""
    view = fold(
        defined(3, CPU_90),
        firing(7, "cpu_high", OLD),
        defined(12, CPU_80),
        firing(13, "cpu_high", RUNS, DB),
        removed(15, "cpu_high", OLD),
    )
    [other, episode] = sorted(view.episodes("cpu_high"), key=lambda one: -one.opening_lsn)
    assert (episode.closing_lsn, episode.closed_by) == (15, "removed")
    # Nor does the definition of the version that runs explain it.
    assert list(episode.facts) == [firing(7, "cpu_high", OLD), removed(15, "cpu_high", OLD)]
    assert (other.closing_lsn, other.closed_by) == (None, None)
    assert view.open_alerts() == [other]
    assert view.check_facts("cpu_high") == (
        defined(3, CPU_90),
        defined(12, CPU_80),
        removed(15, "cpu_high", OLD),
    )
    assert view.checks()["cpu_high"].periods == ((3, None),)


def test_a_removal_of_the_version_before_leaves_what_a_definition_closed() -> None:
    view = fold(
        defined(3, CPU_90),
        firing(7, "cpu_high", OLD),
        defined(12, CPU_80),
        removed(12, "cpu_high", OLD),
        removed(15, "cpu_high", OLD),
    )
    [episode] = view.episodes("cpu_high")
    assert (episode.closing_lsn, episode.closed_by) == (12, "defined")
    assert removed(15, "cpu_high", OLD) not in episode.facts
    # The closing is no fact of the check, and the removal is one.
    assert view.check_facts("cpu_high")[-1] == removed(15, "cpu_high", OLD)
    summary = view.checks()["cpu_high"]
    assert (summary.section, summary.live_identity) == ("live", CPU_80_IDENTITY)


@pytest.mark.parametrize("closed", [True, False], ids=["closed before", "never closed"])
def test_a_removal_of_the_version_before_leaves_the_quarantine_of_the_one_that_runs(
    *, closed: bool
) -> None:
    closing = [removed(12, "cpu_high", OLD)] if closed else []
    view = fold(
        defined(3, CPU_90),
        defined(12, CPU_80),
        *closing,
        firing(13, "cpu_high", RUNS),
        quarantined(14, CPU_80_IDENTITY),
        removed(15, "cpu_high", OLD),
    )
    assert [problem.subject for problem in view.problems()] == [CPU_80_IDENTITY]
    summary = view.checks()["cpu_high"]
    assert (summary.section, summary.live_identity) == ("quarantined", CPU_80_IDENTITY)
    assert [episode.version for episode in view.open_alerts()] == [RUNS]
    assert view.check_facts("cpu_high")[-1] == removed(15, "cpu_high", OLD)


def test_a_definition_written_again_while_its_check_runs_is_no_second_fact() -> None:
    view = fold(defined(1), config(2, UP_IDENTITY), defined(5, at=AT + 9), config(6, UP_IDENTITY))
    assert view.check_facts("up") == (defined(1),)
    assert view.checks()["up"].periods == ((1, None),)


def test_a_definition_recorded_after_its_config_is_the_check_s_first_fact() -> None:
    """A log from before definitions were facts: the config made the check live, and the
    definition that a later start wrote is no other life of it."""
    view = fold(config(2, UP_IDENTITY), defined(5))
    assert view.check_facts("up") == (defined(5),)
    assert view.checks()["up"].periods == ((2, None),)
