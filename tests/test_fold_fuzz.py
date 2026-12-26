"""Every audit the scanner accepts folds, and every answer over the fold is made.

Random audits, built write by write as ingest writes them (a sample's phase
entry and transition, a config with its removals and a version change's
announcements, a definition with the closing and the announcements it makes, a removal,
a drop with its closings, quarantines, deliveries, an
outage and its end, leader changes) with hostile shapes mixed in: a removal
at a config's LSN that closes nothing, the same config written again with a
removal of an identity no config lists, a version change of a firing alert,
a second DeliveryFailed inside an outage, a notification delivered twice.
Each write first passes AuditScanner (one definition of a valid audit: a
generator that writes an invalid one fails here, not silently), then is
folded by a plain ShardView. After every write, every answer builder runs
over the fold: the shard, each check, each episode's summary, evidence,
blocked_by and quarantined_since, and every timeline page. None raises,
the open outage is the open delivery problem's, and what is owed is what `Owed` makes of
the same entries.

This is the proof that what the fold builds is all the answers need: a
refusal in an answer builder of a shape no accepted audit gives is dead
code. `event()` counts the rare arms, so a run says it reached them.
"""

import dataclasses
from dataclasses import dataclass, field

from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    DeliveryFailed,
    DeliveryRestored,
    Labels,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    PhaseEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import Owed, audited
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.query.application.board import board_alerts
from gregoreo.query.application.evidence import (
    blocked_by,
    check,
    episode_summary,
    evidence,
    quarantined_since,
    shard,
    timeline,
)
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DB,
    DOWN,
    WEB,
    config,
    decided_in,
    defined,
    delivered,
    delivery,
    firing,
    leader,
    name_of,
    owed_episodes,
    phase,
    quarantined,
    removed,
    resolved,
)
from tests.check_facts import CPU_80, CPU_80_IDENTITY, CPU_90, CPU_90_IDENTITY
from tests.hypothesis_profiles import examples

# The definitions that a fact may hold, by identity; the other checks are known by a config.
DEFINITIONS = {CPU_90_IDENTITY: CPU_90, CPU_80_IDENTITY: CPU_80}
DEFINED = "cpu_high"
VERSIONS = {
    "cpu": ["v1", "v2"],
    "mem": ["m1"],
    DEFINED: [identity.rpartition("@")[2] for identity in DEFINITIONS],
}
GROUPS = [WEB, DB]
GROUPS_IN_ORDER = sorted(GROUPS, key=lambda group: group.pairs)
# Weighted by repetition: samples and configs most, so alerts fire before a
# config changes their version, a drop closes them, or delivery fails.
KINDS = [
    "sample",
    "sample",
    "sample",
    "sample",
    "config",
    "config",
    "config_again",
    "define",
    "define",
    "remove",
    "drop",
    "ttl_drop",
    "quarantine",
    "failed",
    "restored",
    "delivered",
    "leader",
]


def _no_definition(_identity: str) -> None:
    return None


@dataclass
class Audit:
    """The audit as written so far, and what the writer knows of it."""

    lsn: int = 0
    live: dict[str, str] = field(default_factory=dict)  # check name -> version
    firing: set[tuple[str, str, Labels]] = field(default_factory=set)
    # Each decision a delivery or a failure may name: (check, version, group, LSN, to state).
    decisions: list[tuple[str, str, Labels | None, int, Alert.State]] = field(default_factory=list)
    outage: bool = False


def _resolving_phase(lsn: int, check_name: str, version: str, group: Labels) -> PhaseEntry:
    """A sample's FIRING -> OK of the series `group` names, with no wait."""
    return PhaseEntry(
        lsn,
        check_name,
        version,
        group,
        SeriesPhase.FIRING,
        SeriesPhase.OK,
        lsn * 10,
        Window(lsn * 10, 1),
        Cause.SAMPLE,
        DecidingSample(group, 0.12),
        None,
    )


def _write(audit: Audit, kind: str, data: st.DataObject) -> list[AuditEntry]:
    """The entries of one write of `kind` at the next LSN; [] when it can't be written."""
    audit.lsn += 1
    lsn = audit.lsn
    match kind:
        case "sample":
            if not audit.live:
                return []
            name = data.draw(st.sampled_from(sorted(audit.live)))
            version, group = audit.live[name], data.draw(st.sampled_from(GROUPS))
            alert = (name, version, group)
            audit.decisions.append((name, version, group, lsn, Alert.State.FIRING))
            if alert in audit.firing:
                audit.firing.discard(alert)
                audit.decisions[-1] = (name, version, group, lsn, Alert.State.OK)
                return [
                    _resolving_phase(lsn, name, version, group),
                    resolved(lsn, name, version, group),
                ]
            audit.firing.add(alert)
            return [phase(lsn, name, version, group), firing(lsn, name, version, group)]
        case "config":
            chosen = {
                name: drawn
                for name, versions in VERSIONS.items()
                if (drawn := data.draw(st.sampled_from([None, *versions, *versions]))) is not None
            }
            before, audit.live = audit.live, chosen
            gone = sorted(f"{n}@{v}" for n, v in before.items() if chosen.get(n) != v)
            entries: list[AuditEntry] = [config(lsn, *(f"{n}@{v}" for n, v in chosen.items()))]
            announced: list[TransitionEntry] = []
            for identity in gone:
                name, _, version = identity.partition("@")
                entries.append(removed(lsn, name, version))
                audit.decisions.append((name, version, None, lsn, Alert.State.OK))
                closed = sorted(
                    (a for a in audit.firing if a[:2] == (name, version)),
                    key=lambda a: a[2].pairs,
                )
                if not closed:
                    event("a removal at a config's LSN that closes nothing")
                for alert in closed:
                    audit.firing.discard(alert)
                    if (new := chosen.get(name)) is not None:
                        # A version change of a firing alert: the new identity
                        # announces FIRING at the config's LSN, continuing it.
                        event("a version change of a firing alert")
                        audit.firing.add((name, new, alert[2]))
                        announced.append(firing(lsn, name, new, alert[2], cause=Cause.CONFIG))
                        audit.decisions.append((name, new, alert[2], lsn, Alert.State.FIRING))
            announced.sort(key=lambda e: (f"{e.check}@{e.version}", e.group.pairs))
            return [*entries, *announced]
        case "config_again":
            # The same set again, closing an identity no config lists.
            listed = {f"{n}@{v}" for n, v in audit.live.items()}
            unlisted = sorted(
                f"{n}@{v}" for n, vs in VERSIONS.items() for v in vs if f"{n}@{v}" not in listed
            )
            identity = data.draw(st.sampled_from(unlisted))
            name, _, version = identity.partition("@")
            event("a config written again with a removal of an identity no config lists")
            audit.decisions.append((name, version, None, lsn, Alert.State.OK))
            return [config(lsn, *sorted(listed)), removed(lsn, name, version)]
        case "define":
            # No config: the definition, the closing of the version before it, and the alerts
            # that go on under it.
            version = data.draw(st.sampled_from(VERSIONS[DEFINED]))
            was = audit.live.get(DEFINED)
            audit.live[DEFINED] = version
            entries = [defined(lsn, DEFINITIONS[f"{DEFINED}@{version}"])]
            if was == version:
                event("a definition of what runs already")
                return entries
            if was is None:
                return entries
            entries.append(removed(lsn, DEFINED, was))
            audit.decisions.append((DEFINED, was, None, lsn, Alert.State.OK))
            for group in GROUPS_IN_ORDER:
                if (DEFINED, was, group) not in audit.firing:
                    continue
                audit.firing.discard((DEFINED, was, group))
                if data.draw(st.booleans()):
                    event("an alert that goes on under a definition")
                    audit.firing.add((DEFINED, version, group))
                    entries.append(firing(lsn, DEFINED, version, group, cause=Cause.CONFIG))
                    audit.decisions.append((DEFINED, version, group, lsn, Alert.State.FIRING))
                else:
                    event("an alert closed by a definition")
            return entries
        case "remove":
            known = [(name, version) for name, versions in VERSIONS.items() for version in versions]
            name, version = data.draw(st.sampled_from([*sorted(audit.live.items()), *known]))
            if audit.live.get(name) != version:
                event("a removal of what does not run")
            else:
                del audit.live[name]
                audit.firing = {alert for alert in audit.firing if alert[0] != name}
            audit.decisions.append((name, version, None, lsn, Alert.State.OK))
            return [removed(lsn, name, version)]
        case "drop":
            groups = data.draw(st.sets(st.sampled_from(GROUPS), min_size=1))
            labels = tuple(sorted(groups, key=lambda g: g.pairs))
            closings = sorted(
                (a for a in audit.firing if a[2] in groups),
                key=lambda a: (f"{a[0]}@{a[1]}", a[2].pairs),
            )
            entries = [OperatorDropEntry(lsn, 1_000 + lsn, "gone", labels)]
            for name, version, group in closings:
                audit.firing.discard((name, version, group))
                audit.decisions.append((name, version, group, lsn, Alert.State.OK))
                entries.append(resolved(lsn, name, version, group, cause=Cause.SERIES_DROPPED))
            return entries
        case "ttl_drop":
            return [TTLDropEntry(lsn, 1_000 + lsn, 1, SeriesId(1), SeriesId(1))]
        case "quarantine":
            if not audit.live:
                return []
            name = data.draw(st.sampled_from(sorted(audit.live)))
            failed = data.draw(st.integers(0, lsn - 1))
            return [quarantined(lsn, f"{name}@{audit.live[name]}", failed_lsn=failed)]
        case "failed":
            if not audit.decisions:
                return []
            if audit.outage:
                event("a second DeliveryFailed inside an outage")
            name, version, named, at, _ = data.draw(st.sampled_from(audit.decisions))
            audit.outage = True
            fact = DeliveryFailed(name, version, named, at, DOWN, 90 + lsn)
            return [DeliveryFailedEntry(lsn, fact)]
        case "restored":
            if not audit.outage:
                return []
            audit.outage = False
            return [DeliveryRestoredEntry(lsn, DeliveryRestored(90 + lsn))]
        case "delivered":
            if not audit.decisions:
                return []
            # With no regard to what is owed: a name may come twice, also in one fact.
            told = data.draw(st.lists(st.sampled_from(audit.decisions), min_size=1, max_size=3))
            if len(set(told)) < len(told):
                event("a notification twice in one Delivered")
            deliveries = []
            for name, version, named, at, state in told:
                to = data.draw(st.sampled_from([(), ("alice",), ("alice", "bob")]))
                if not to:
                    event("a delivery to nobody")
                one = delivery(at, name, version, group=named, to=to, state=state)
                part = data.draw(st.booleans())
                if part:
                    event("a leading part of a delivery")
                deliveries.append(dataclasses.replace(one, last=not part))
            return [delivered(lsn, *deliveries)]
        case _:
            return [leader(lsn)]


def _answers(view: ShardView, owed: Owed[None], whole: set[NotificationName]) -> None:
    """Every answer builder over `view`, and the open outage against the open
    problems: the view holds it twice (the problem, and the DeliveryFailed
    `outage` answers with), so after every write the two must agree.
    `owed`: the same entries folded by `audited` alone. The view owes as much, and an
    episode waits exactly for those of its decisions that are owed. `whole`: the names
    delivered whole. An open alert is sent if nothing of it is owed and its latest decision
    is one of them. One that is not sent is told as "owed" on a board that says so
    (`waiting`), and only if a decision of it is."""
    failing = [p for p in view.problems() if p.kind == "delivery_failed"]
    outage = view.outage()
    assert (outage is None) == (not failing)
    if outage is not None:
        assert [p.id for p in failing] == [outage.lsn]
    alerts = board_alerts(view, shard(view), _no_definition, waiting=False)
    kinds = TransitionEntry | CheckRemovedEntry
    latest = [
        name_of(next(fact for fact in reversed(episode.facts) if isinstance(fact, kinds)))
        for episode in view.open_alerts()
    ]
    waiting = {name for name, _ in owed}
    sent = [
        name in whole and not decided_in(episode) & waiting
        for name, episode in zip(latest, view.open_alerts(), strict=True)
    ]
    assert [alert["sent"] for alert in alerts] == sent
    assert [alert["told"] for alert in alerts] == ["sent" if one else "not sent" for one in sent]
    said = [
        "sent" if one else "owed" if decided_in(episode) & waiting else "not sent"
        for one, episode in zip(sent, view.open_alerts(), strict=True)
    ]
    alerts = board_alerts(view, shard(view), _no_definition, waiting=True)
    assert [alert["told"] for alert in alerts] == said
    assert view.owed() == len(waiting)
    if any(name not in whole and name not in waiting for name in latest):
        event("an open alert superseded and not delivered")
    if waiting and outage is None:
        event("something owed and no outage")
    before = None
    while True:
        page = timeline(view, before, 5)
        if (before := page["next"]) is None:
            break
    for name in view.checks():
        assert check(view, name, _no_definition) is not None
        for episode in view.episodes(name):
            episode_summary(episode)
            quarantined_since(episode)
            here = decided_in(episode) & waiting
            address = (episode.group_key, episode.opening_lsn)
            assert (address in owed_episodes(view, name)) == bool(here)
            blocked = blocked_by(view, episode)
            if outage is None or not here:
                assert blocked is None
            else:
                event("an episode blocked by an open delivery problem")
                lsns = sorted({decision.lsn for decision in here})
                assert blocked == {"derived": True, "fact": outage.lsn, "decisions": lsns}
                if lsns[0] < outage.fact.lsn:
                    event("a decision from before the failing one is blocked")
            if episode.closed_by is not None:
                event(f"an episode closed by {episode.closed_by}")
            found = evidence(view, name, episode.group_key, episode.opening_lsn, _no_definition)
            assert found is not None


@settings(max_examples=examples(150), deadline=None)
@given(data=st.data(), kinds=st.lists(st.sampled_from(KINDS), min_size=5, max_size=40))
def test_every_accepted_audit_folds_into_answers_that_are_all_made(
    data: st.DataObject, kinds: list[str]
) -> None:
    audit = Audit()
    scanner = AuditScanner()
    view = ShardView()
    owed = Owed[None]()
    whole: set[NotificationName] = set()
    for offset, kind in enumerate(kinds):
        entries = _write(audit, kind, data)
        if not entries:
            continue
        for payload in write_records(entries):
            scanner.feed(audit.lsn, RecordType.AUDIT, payload)
        for entry in entries:
            view.apply(entry, offset)
            audited(owed, entry, lambda _: None)
            if isinstance(entry, DeliveredEntry):
                whole |= {one.name for one in entry.delivered.deliveries if one.last}
        _answers(view, owed, whole)
