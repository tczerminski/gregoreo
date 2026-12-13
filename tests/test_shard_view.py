"""ShardView: the shard's checks, alert episodes, deliveries, problems and timeline,
folded from audit entries alone.

Every claim the view makes is a fact it was given: these tests feed it
entries as `audit.log` holds them (in the order the audit scanner accepts:
SOURCE_LSN never goes down, at one LSN the fact first, then its closings,
then its announcements) and read back what it says.
"""

import ast
from collections.abc import Sequence
from pathlib import Path

import pytest

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailing,
    DeliveryRestored,
    DropReason,
    ErrorValue,
    HaConfigApplied,
    HaLeaderChanged,
    Labels,
    QuarantineCause,
    RetentionForced,
    SegmentCompacted,
    SeriesId,
)
from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    DropCause,
    HaConfigEntry,
    HaLeaderEntry,
    OperatorDropEntry,
    RetentionEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TtlDropEntry,
)
from gregoreo.domain.checks.base import Cause, CheckState
from gregoreo.domain.problems import Problem
from gregoreo.domain.shard_view import CheckSummary, Episode, Position, ShardView, group_key
from gregoreo.infrastructure.audit_log import AuditScanner
from gregoreo.infrastructure.wal import WalCorrupted

WEB = Labels.of({"instance": "web-1"})
DB = Labels.of({"instance": "db-1"})
BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
DOWN = ErrorValue("RuntimeError", "notifier is down")


# Builders: one per entry kind, with the values a test doesn't care about fixed.


def config(lsn: int, *identities: str) -> ConfigEntry:
    return ConfigEntry(lsn, ConfigApplied("", tuple(sorted(identities)), 1_000 + lsn))


def firing(
    lsn: int, check: str = "cpu", version: str = "v1", group: Labels = WEB, cause=Cause.SAMPLE
) -> TransitionEntry:
    sample = DecidingSample(group, 0.97) if cause is Cause.SAMPLE else None
    return TransitionEntry(
        lsn, check, version, group, CheckState.OK, CheckState.FIRING, lsn * 10, cause, sample, None
    )


def resolved(
    lsn: int, check: str = "cpu", version: str = "v1", group: Labels = WEB, cause=Cause.SAMPLE
) -> TransitionEntry:
    sample = DecidingSample(group, 0.12) if cause is Cause.SAMPLE else None
    drop = DropCause(DropReason.OPERATOR, "gone", group) if cause is Cause.SERIES_DROPPED else None
    return TransitionEntry(
        lsn, check, version, group, CheckState.FIRING, CheckState.OK, lsn * 10, cause, sample, drop
    )


def removed(lsn: int, check: str = "cpu", version: str = "v1") -> CheckRemovedEntry:
    return CheckRemovedEntry(lsn, check, version)


def delivery(
    lsn: int,
    check: str = "cpu",
    version: str = "v1",
    group: Labels | None = WEB,
    recipient: str = "alice",
    state: CheckState = CheckState.FIRING,
    reference: str = "",
) -> Delivery:
    return Delivery(
        check, version, group, lsn, state, recipient, "slack", "#ops", reference, 5_000 + lsn
    )


def delivered(lsn: int, *deliveries: Delivery, up_to: int | None = None) -> DeliveredEntry:
    return DeliveredEntry(lsn, Delivered(lsn - 1 if up_to is None else up_to, deliveries))


def quarantined(lsn: int, identity: str = "cpu@v1", failed_lsn: int | None = None):
    failed = lsn - 1 if failed_lsn is None else failed_lsn
    cause = QuarantineCause(WEB, 70, 0.5, failed)
    return CheckQuarantinedEntry(lsn, CheckQuarantined(identity, failed, cause, BOOM, 2_000 + lsn))


def leader(lsn: int, new: str = "b", previous: str | None = "a") -> HaLeaderEntry:
    change = HaLeaderChanged("eu", previous, new, lsn * 10)
    return HaLeaderEntry(lsn, change, DecidingSample(Labels.of({"gregoreo_cluster": "eu"}), 1.0))


class CheckedView(ShardView):
    """A ShardView fed only what a real audit can hold: every entry goes through
    AuditScanner's own ordering rule first (SOURCE_LSN never goes down, at one
    LSN at most one fact, then only the decisions it caused, closings before
    announcements, by identity, then group), and one SOURCE_LSN never spans two
    writes (AuditLog.append: no two writes share one). So a shape the store
    can't write fails the test that builds it, at once.

    `_order` is the scanner's private rule, called directly: the public path
    (`feed`) takes encoded records, and the rule is what this guards, not the
    codec, which tests/test_audit_log.py covers.
    """

    def __init__(self) -> None:
        super().__init__()
        self._scanner = AuditScanner()
        self._write_of: dict[int, int] = {}

    def apply(self, entry: AuditEntry, offset: int) -> None:
        self._scanner._order(entry)
        assert offset >= self.offset, "writes come in file order"
        assert self._write_of.setdefault(entry.lsn, offset) == offset, (
            f"SOURCE_LSN {entry.lsn} split over two writes"
        )
        super().apply(entry, offset)


def writes(entries: Sequence[AuditEntry], first: int = 100) -> list[tuple[int, AuditEntry]]:
    """Each entry with the offset of its write: one write per SOURCE_LSN, as the
    store writes one per store write and never splits an LSN. Offsets count up
    from `first`; their values only need to be distinct and increasing."""
    placed: list[tuple[int, AuditEntry]] = []
    offset = first - 1
    for entry in entries:
        if not placed or placed[-1][1].lsn != entry.lsn:
            offset += 1
        placed.append((offset, entry))
    return placed


def fold(*entries: AuditEntry) -> ShardView:
    view = CheckedView()
    for offset, entry in writes(entries):
        view.apply(entry, offset)
    return view


def everything(view: ShardView) -> tuple:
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
    )


# An empty view.


def test_an_empty_view_holds_nothing_and_is_before_the_first_lsn():
    view = ShardView()
    assert view.lsn == -1
    assert view.offset == -1
    assert view.checks() == {}
    assert view.episodes("cpu") == []
    assert view.check_facts("cpu") == ()
    assert view.check_positions("cpu") == ()
    assert view.episode("cpu", group_key(WEB), 1) is None
    assert view.open_alerts() == []
    assert view.problems() == ()
    assert view.timeline(None, 10) == []


def test_lsn_and_offset_are_the_last_entry_applied():
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    view.apply(firing(7), 41)
    assert (view.lsn, view.offset) == (7, 41)


# group_key.


def test_group_key_is_16_lowercase_hex_and_stable():
    key = group_key(WEB)
    assert len(key) == 16
    assert set(key) <= set("0123456789abcdef")
    # Pinned: a key in a bookmarked URL must mean the same group after an upgrade.
    assert key == group_key(Labels.of({"instance": "web-1"}))
    assert group_key(Labels.of({})) != group_key(WEB)


def test_group_key_tells_apart_labels_that_concatenate_alike():
    # "ab"+"c" and "a"+"bc": an encoding without lengths would hash them alike.
    one = Labels.of({"ab": "c"})
    two = Labels.of({"a": "bc"})
    assert group_key(one) != group_key(two)
    assert group_key(Labels.of({"a": "b", "c": "d"})) != group_key(Labels.of({"a": "bcd"}))


def test_group_key_never_raises_on_a_lone_surrogate():
    assert len(group_key(Labels.of({"path": "\udcff"}))) == 16


# Checks: ConfigEntry, and live -> dead -> live.


def test_a_config_makes_its_checks_live_from_its_lsn():
    view = fold(config(3, "cpu@v1", "disk@v9"))
    assert view.checks() == {
        "cpu": CheckSummary("cpu", "live", ("cpu@v1",), "cpu@v1", ((3, None),)),
        "disk": CheckSummary("disk", "live", ("disk@v9",), "disk@v9", ((3, None),)),
    }
    assert view.check_facts("cpu") == (config(3, "cpu@v1", "disk@v9"),)


def test_checks_are_listed_by_name():
    view = fold(config(3, "zeta@v1", "alpha@v1"))
    assert list(view.checks()) == ["alpha", "zeta"]


def test_a_removed_and_re_added_name_is_one_check_with_a_gap():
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
    assert view.check_facts("cpu") == entries


def test_a_check_no_config_lists_any_more_is_dead():
    view = fold(config(3, "cpu@v1"), config(9), removed(9))
    assert view.checks()["cpu"] == CheckSummary("cpu", "dead", ("cpu@v1",), None, ((3, 9),))


def test_a_version_change_keeps_the_check_live_in_one_period():
    view = fold(config(3, "cpu@v1"), config(9, "cpu@v2"), removed(9))
    assert view.checks()["cpu"] == CheckSummary(
        "cpu", "live", ("cpu@v1", "cpu@v2"), "cpu@v2", ((3, None),)
    )


def test_a_config_that_changes_no_check_is_on_the_timeline():
    # Written again with the same set to close an identity no config lists
    # but with an alert known open (a subscribed check's, docs/adr/0028):
    # no check's live identity moves; the orphan's closing is its own check's.
    first = config(3, "cpu@v1")
    again = config(9, "cpu@v1")
    orphan = removed(9, check="probe")
    view = fold(first, again, orphan)
    assert view.check_facts("cpu") == (first,)
    assert view.check_facts("probe") == (orphan,)
    assert view.timeline(None, 10) == [again]


def test_an_empty_first_config_is_on_the_timeline():
    view = fold(config(1))
    assert view.checks() == {}
    assert view.timeline(None, 10) == [config(1)]


# Checks: quarantine, through Problems.


def test_a_quarantine_puts_its_check_in_the_quarantined_section_and_opens_a_problem():
    q = quarantined(11)
    view = fold(config(3, "cpu@v1"), q)
    assert view.checks()["cpu"].section == "quarantined"
    assert view.checks()["cpu"].live_identity == "cpu@v1"
    assert view.check_facts("cpu") == (config(3, "cpu@v1"), q)
    assert view.problems() == (
        Problem(11, "check_quarantined", "cpu@v1", 11, q.fact.at, BOOM, q.fact.cause),
    )
    assert view.timeline(None, 10) == []


def test_a_quarantine_closes_on_a_config_that_leaves_the_identity_out():
    view = fold(config(3, "cpu@v1"), quarantined(11), config(20, "cpu@v2"), removed(20))
    assert view.checks()["cpu"].section == "live"
    assert view.problems() == ()


def test_a_quarantine_stays_open_on_a_config_that_keeps_the_identity():
    view = fold(config(3, "cpu@v1", "disk@v1"), quarantined(11), config(20, "cpu@v1"))
    assert view.checks()["cpu"].section == "quarantined"
    assert view.checks()["disk"].section == "dead"


def test_a_second_quarantine_with_an_earlier_failed_lsn_follows_status():
    # /status's rule (Problems): since from the first fact, cause from the earliest.
    first = quarantined(11, failed_lsn=10)
    earlier = quarantined(15, failed_lsn=6)
    view = fold(config(3, "cpu@v1"), first, earlier)
    (problem,) = view.problems()
    assert (problem.id, problem.since_lsn, problem.cause) == (11, 11, earlier.fact.cause)


def test_a_quarantine_of_an_identity_no_config_named_makes_a_check():
    # A subscribed check is in no ConfigApplied; its quarantine still names it.
    view = fold(quarantined(11, "probe@v1"))
    assert view.checks()["probe"] == CheckSummary("probe", "quarantined", ("probe@v1",), None, ())


# Delivery problems.


def test_delivery_failing_and_restored_open_and_close_the_notifier_problem():
    failing = DeliveryFailingEntry(12, DeliveryFailing("cpu", "v1", WEB, 9, DOWN, 3_000))
    restored = DeliveryRestoredEntry(14, DeliveryRestored(4_000))
    view = fold(failing)
    assert view.problems() == (Problem(12, "delivery_failing", "notifier", 12, 3_000, DOWN, None),)
    view.apply(restored, 200)
    assert view.problems() == ()
    # About the notifier, the shard's one: no check's, no alert's.
    assert view.timeline(None, 10) == [restored, failing]
    assert view.checks() == {}


# Episodes: opened by a FIRING, closed by each cause.


def test_a_firing_opens_an_episode():
    view = fold(config(3, "cpu@v1"), firing(7))
    (episode,) = view.open_alerts()
    assert episode == Episode(
        "cpu", "v1", WEB, group_key(WEB), 7, None, None, (firing(7),), (Position(101, 0),), (), ()
    )
    assert view.episodes("cpu") == [episode]
    assert view.episode("cpu", group_key(WEB), 7) == episode


def test_an_episode_closed_by_a_sample():
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12))
    (episode,) = view.episodes("cpu")
    assert (episode.closing_lsn, episode.closed_by) == (12, "sample")
    assert episode.facts == (firing(7), resolved(12))
    assert view.open_alerts() == []


def test_an_episode_closed_by_a_drop():
    drop = OperatorDropEntry(12, 9_000, "gone", (WEB,))
    closing = resolved(12, cause=Cause.SERIES_DROPPED)
    view = fold(config(3, "cpu@v1"), firing(7), drop, closing)
    (episode,) = view.episodes("cpu")
    assert (episode.closing_lsn, episode.closed_by) == (12, "drop")
    assert episode.facts == (firing(7), closing)
    # The drop itself is the shard's: on the timeline, read with its closing.
    assert view.timeline(None, 10) == [drop]


def test_an_episode_closed_by_its_check_being_removed():
    view = fold(config(3, "cpu@v1"), firing(7), firing(8, group=DB), config(12), removed(12))
    episodes = view.episodes("cpu")
    assert [(e.group, e.closing_lsn, e.closed_by) for e in episodes] == [
        (WEB, 12, "removed"),
        (DB, 12, "removed"),
    ]
    assert all(e.facts[-1] == removed(12) for e in episodes)
    assert view.open_alerts() == []


def test_a_config_announcing_ok_with_no_episode_open_is_on_the_check():
    # A subscribed check's FIRING went out (Delivered) but its decision was
    # never audited; the config that lists it announces OK at its LSN.
    told = delivered(6, delivery(5, check="probe"))
    announced = resolved(9, check="probe", cause=Cause.CONFIG)
    view = fold(config(3, "cpu@v1"), told, config(9, "cpu@v1", "probe@v1"), announced)
    assert view.episodes("probe") == []
    assert view.check_facts("probe")[-1] == announced
    # The config and its announcement: one write, the announcement second.
    assert view.check_positions("probe")[-1] == Position(102, 1)


def test_a_removal_closes_only_its_own_identitys_episodes():
    view = fold(
        config(3, "cpu@v1", "disk@v1"),
        firing(7),
        firing(8, check="disk"),
        config(12, "disk@v1"),
        removed(12),
    )
    assert [(e.check, e.closed_by) for e in view.open_alerts()] == [("disk", None)]


def test_a_removal_with_nothing_open_is_on_the_check_only():
    view = fold(config(3, "cpu@v1"), config(9), removed(9))
    assert view.episodes("cpu") == []
    assert view.check_facts("cpu")[-1] == removed(9)


def test_a_resolve_with_no_episode_open_is_on_the_check():
    # A subscribed check told receivers of a FIRING the audit never held;
    # the config that lists it announces OK.
    announced = resolved(9, check="probe", cause=Cause.CONFIG)
    view = fold(config(9, "probe@v1"), announced)
    assert view.episodes("probe") == []
    assert view.check_facts("probe") == (config(9, "probe@v1"), announced)


def test_a_new_firing_after_a_close_is_a_new_episode():
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12), firing(15))
    assert [(e.opening_lsn, e.closing_lsn) for e in view.episodes("cpu")] == [(7, 12), (15, None)]
    assert view.episode("cpu", group_key(WEB), 7).closed_by == "sample"
    assert view.episode("cpu", group_key(WEB), 15).closed_by is None
    assert view.episode("cpu", group_key(WEB), 8) is None


def test_groups_are_separate_episodes_and_open_alerts_come_oldest_first():
    view = fold(
        config(3, "cpu@v1", "disk@v1"), firing(7, check="disk"), firing(8), firing(9, group=DB)
    )
    assert [(e.check, e.group, e.opening_lsn) for e in view.open_alerts()] == [
        ("disk", WEB, 7),
        ("cpu", WEB, 8),
        ("cpu", DB, 9),
    ]


def test_a_refire_of_an_alert_held_open_continues_its_episode():
    # After a restart, a check warmed from the hot tail has forgotten the
    # FIRING it decided before (or a resolve the audit never got), and fires
    # the same group again at the same version: the alert never closed in
    # the audit, so it is the same episode, never a second one open.
    refire = firing(20)
    view = fold(config(3, "cpu@v1"), firing(7), refire, delivered(21, delivery(20)))
    (episode,) = view.episodes("cpu")
    assert (episode.opening_lsn, episode.closing_lsn) == (7, None)
    assert episode.facts == (firing(7), refire)
    assert episode.deliveries == (delivered(21, delivery(20), up_to=20),)
    # Still held under its identity: its removal closes it.
    view.apply(config(30), 300)
    view.apply(removed(30), 300)
    assert view.episodes("cpu")[0].closed_by == "removed"


# A version change inside an episode.


def test_a_version_change_continues_the_episode():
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
        7,
        None,
        None,
        (
            firing(7),
            config(12, "cpu@v2"),
            removed(12),
            firing(12, version="v2", cause=Cause.CONFIG),
        ),
        # The config, its closing and its announcement: one write.
        (Position(101, 0), Position(102, 0), Position(102, 1), Position(102, 2)),
        (),
        (),
    )
    assert view.open_alerts() == [episode]
    # And it closes under its new identity.
    view.apply(config(20, "cpu@v3"), 300)
    view.apply(removed(20, version="v2"), 300)
    assert view.episodes("cpu")[0].closed_by == "removed"


def test_a_firing_at_another_lsn_than_the_removal_is_a_new_episode():
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        config(12, "cpu@v2"),
        removed(12),
        firing(15, version="v2"),
    )
    assert [(e.opening_lsn, e.closed_by) for e in view.episodes("cpu")] == [
        (7, "removed"),
        (15, None),
    ]


def test_a_firing_at_a_removals_lsn_after_a_sample_close_is_a_new_episode():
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


def test_a_delivery_lands_on_the_episode_of_its_decision():
    sent = delivery(7)
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, sent))
    (episode,) = view.episodes("cpu")
    assert episode.deliveries == (delivered(8, sent, up_to=7),)
    assert view.check_facts("cpu") == (config(3, "cpu@v1"),)


def test_each_delivery_of_one_round_is_kept_on_its_own():
    # A round's Delivered holds the deliveries of many decisions: each
    # episode gets its own, in an entry of that round (its LSN and position).
    alice, bob, db = delivery(7), delivery(7, recipient="bob"), delivery(8, group=DB)
    view = fold(config(3, "cpu@v1"), firing(7), firing(8, group=DB), delivered(9, alice, bob, db))
    web_episode, db_episode = view.episodes("cpu")
    assert web_episode.deliveries == (
        DeliveredEntry(9, Delivered(8, (alice,))),
        DeliveredEntry(9, Delivered(8, (bob,))),
    )
    assert db_episode.deliveries == (DeliveredEntry(9, Delivered(8, (db,))),)


def test_duplicate_deliveries_are_folded_by_their_identity():
    # At least once: a crash before the Delivered is durable sends again.
    first = delivery(7, reference="a")
    again = delivery(7, reference="b")  # the same (check, version, group, lsn, who, how, where)
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, first), delivered(9, again))
    (episode,) = view.episodes("cpu")
    assert episode.deliveries == (delivered(8, first, up_to=7),)
    # Folded, not dropped: the repeat's LSN stays, so "paged twice" shows.
    assert episode.delivery_positions == (Position(102, 0, also_at=(9,)),)


def test_a_duplicate_of_a_delivery_held_on_its_check_is_kept_there_too():
    orphan = delivery(7, check="probe")
    view = fold(delivered(8, orphan), delivered(12, orphan), delivered(15, orphan))
    assert view.check_facts("probe") == (delivered(8, orphan, up_to=7),)
    assert view.check_positions("probe") == (Position(100, 0, also_at=(12, 15)),)


def test_deliveries_differing_in_any_part_of_their_identity_are_kept():
    base = delivery(7)
    others = (
        delivery(7, recipient="bob"),
        Delivery("cpu", "v1", WEB, 7, CheckState.FIRING, "alice", "pager", "#ops", "", 1),
        Delivery("cpu", "v1", WEB, 7, CheckState.FIRING, "alice", "slack", "#sre", "", 1),
    )
    view = fold(config(3, "cpu@v1"), firing(7), delivered(8, base, *others))
    assert len(view.episodes("cpu")[0].deliveries) == 4


def test_a_delivery_of_the_closing_transition_lands_on_its_episode():
    closing = delivery(12, state=CheckState.OK)
    view = fold(config(3, "cpu@v1"), firing(7), resolved(12), delivered(13, closing))
    assert view.episodes("cpu")[0].deliveries == (delivered(13, closing, up_to=12),)


def test_a_removal_delivery_lands_on_every_episode_it_closed():
    closing = delivery(12, group=None, state=CheckState.OK)
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        firing(8, group=DB),
        config(12),
        removed(12),
        delivered(13, closing),
    )
    assert [e.deliveries for e in view.episodes("cpu")] == [
        (delivered(13, closing, up_to=12),),
        (delivered(13, closing, up_to=12),),
    ]


def test_a_removal_delivery_lands_on_the_episode_a_version_change_continued():
    closing = delivery(12, group=None, state=CheckState.OK)
    view = fold(
        config(3, "cpu@v1"),
        firing(7),
        config(12, "cpu@v2"),
        removed(12),
        firing(12, version="v2", cause=Cause.CONFIG),
        delivered(13, closing),
    )
    assert view.episodes("cpu")[0].deliveries == (delivered(13, closing, up_to=12),)


def test_a_delivery_with_no_transition_shows_on_the_check():
    # A subscribed check's decisions are not audited; its deliveries are.
    orphan = delivery(7, check="probe")
    removal = delivery(9, group=None, state=CheckState.OK)  # nothing was open
    view = fold(config(3, "cpu@v1"), config(9), removed(9), delivered(10, orphan, removal))
    assert view.check_facts("probe") == (delivered(10, orphan, up_to=9),)
    assert view.check_facts("cpu")[-1] == delivered(10, removal, up_to=9)
    assert view.checks()["probe"] == CheckSummary("probe", "dead", ("probe@v1",), None, ())
    assert view.episodes("probe") == []


def test_a_delivered_with_no_deliveries_is_on_the_timeline():
    # A round whose notifications nobody was to be told of: only a position.
    nobody = delivered(8)
    view = fold(config(3, "cpu@v1"), firing(7), nobody)
    assert view.timeline(None, 10) == [nobody]
    assert view.episodes("cpu")[0].deliveries == ()


# The shard timeline.


def test_the_timeline_holds_only_facts_of_no_check_and_no_alert():
    shard_facts = (
        OperatorDropEntry(4, 9_000, "decommissioned", (DB,)),
        TtlDropEntry(5, 9_100, 2, SeriesId(3), SeriesId(4)),
        RetentionEntry(6, RetentionForced(0, 100, "ttl", 9_200)),
        SegmentCompactedEntry(10, SegmentCompacted(100, 200, b"\x01" * 32, 512)),
        HaConfigEntry(11, HaConfigApplied(None, 9_300)),
        leader(13),
    )
    check_facts = (config(3, "cpu@v1"), firing(7), delivered(8, delivery(7)), quarantined(12))
    view = fold(*sorted((*shard_facts, *check_facts), key=lambda e: e.lsn))
    assert view.timeline(None, 100) == list(reversed(shard_facts))


def test_the_timeline_pages_newest_first_by_lsn():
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


def test_the_timeline_keeps_each_entrys_place_in_the_audit():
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


def test_an_ha_leader_change_inside_an_episode_is_also_in_its_facts():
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


def test_applying_in_any_split_gives_the_same_view():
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


def test_answers_are_values_not_views_of_the_fold():
    view = fold(config(3, "cpu@v1"), firing(7))
    before = everything(view)
    view.apply(delivered(8, delivery(7)), 200)
    view.apply(resolved(9), 201)
    assert before[3]["cpu"][0].closing_lsn is None
    assert before[3]["cpu"][0].deliveries == ()


# Purity: the fold is domain code.


def test_the_fold_imports_only_pure_modules():
    domain = Path(__file__).resolve().parent.parent / "gregoreo" / "domain"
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
            assert name in allowed or name.startswith("gregoreo.domain."), name


# Evidence: the facts that explain an episode are in it.


def test_a_quarantine_is_in_every_episode_of_its_identity_open_then():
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


def test_delivery_failing_and_restored_are_in_the_episode_whose_delivery_failed():
    # Two outages, as the store's two states write them: failing, restored,
    # failing, restored. Each restored ends only the failing before it.
    failing = DeliveryFailingEntry(8, DeliveryFailing("cpu", "v1", WEB, 7, DOWN, 3_000))
    restored = DeliveryRestoredEntry(10, DeliveryRestored(4_000))
    failing_again = DeliveryFailingEntry(11, DeliveryFailing("cpu", "v1", DB, 9, DOWN, 5_000))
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


def test_a_failing_removal_delivery_is_in_every_episode_the_removal_closed():
    failing = DeliveryFailingEntry(13, DeliveryFailing("cpu", "v1", None, 12, DOWN, 3_000))
    view = fold(
        config(3, "cpu@v1"), firing(7), firing(8, group=DB), config(12), removed(12), failing
    )
    assert [e.facts[-1] for e in view.episodes("cpu")] == [failing, failing]


def test_a_failing_delivery_of_no_audited_decision_is_on_the_timeline_only():
    failing = DeliveryFailingEntry(8, DeliveryFailing("probe", "v1", WEB, 7, DOWN, 3_000))
    view = fold(failing)
    assert view.checks() == {}
    assert view.timeline(None, 10) == [failing]


def test_every_check_fact_and_delivery_carries_its_place_in_the_audit():
    # Entries are held in RAM; their (offset, index) lets a page of them be
    # read back from audit.log instead.
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    # One sample, two groups: decisions at one LSN go by group (AuditScanner).
    view.apply(firing(7, group=DB), 41)
    view.apply(firing(7), 41)
    view.apply(delivered(8, delivery(7), delivery(7, group=DB)), 45)
    view.apply(config(9), 46)
    view.apply(removed(9), 46)
    assert view.check_positions("cpu") == (Position(40, 0), Position(46, 0), Position(46, 1))
    db, web = view.episodes("cpu")
    assert db.positions == (Position(41, 0), Position(46, 1))
    assert web.positions == (Position(41, 1), Position(46, 1))
    # Each delivery is one of its round's entry: the round's place.
    assert web.delivery_positions == db.delivery_positions == (Position(45, 0),)


def test_a_version_change_in_a_write_of_several_lsns_keeps_each_place():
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
    view.apply(delivered(13, delivery(12, group=None, state=CheckState.OK)), 64)
    (episode,) = view.episodes("cpu")
    assert episode.facts == (
        firing(7),
        leader(11),
        config(12, "cpu@v2"),
        removed(12),
        firing(12, version="v2", cause=Cause.CONFIG),
    )
    assert episode.positions == (
        Position(51, 0),
        Position(60, 0),
        Position(60, 1),
        Position(60, 2),
        Position(60, 3),
    )
    assert episode.delivery_positions == (Position(64, 0),)


def test_the_guard_refuses_what_the_scanner_refuses():
    # Decisions of one LSN out of group order, a fact twice at one LSN, and
    # an LSN over two writes: shapes no audit holds, so no test may build one.
    with pytest.raises(WalCorrupted):
        fold(config(3, "cpu@v1"), firing(7), firing(7, group=DB))
    with pytest.raises(WalCorrupted):
        fold(leader(4), RetentionEntry(4, RetentionForced(0, 1, "ttl", 1)))
    view = CheckedView()
    view.apply(config(3, "cpu@v1"), 40)
    with pytest.raises(AssertionError, match="split over two writes"):
        view.apply(removed(3, check="probe"), 41)
