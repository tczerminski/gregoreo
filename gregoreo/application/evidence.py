"""The evidence contract: an alert episode explained from its facts, as JSON-ready
dicts, and the check, shard and timeline answers built the same way.

`gregoreo explain`, `query`'s API and its page, and later the MCP server are
thin clients of these functions: they all show the same dicts, so a page and
an agent can never disagree about why an alert fired. This shape is the
contract every check operator must meet: whatever decides an alert must
leave facts that read as these rows.

Every claim is a fact or names one. A row in `facts` is an audit entry
(gregoreo/application/facts.py says how each reads: times with their clock,
NaN as a string, labels as objects, every key always there), with its LSN
and `position` (offset of its write, index in it) in audit.log. A claim
computed from facts (`frozen_since`, `blocked_by`) is an object with
`"derived": true` and `"fact"`, the LSN of the fact it rests on, so a reader
can check it.

An episode's evidence, for an alert a sample opened and closed (values cut):

    {
      "lsn": 487,
      "check": "hot",
      "version": "7f64dff54d058d02",
      "identity": "hot@7f64dff54d058d02",
      "definition": {
        "type": "threshold",
        "threshold": 0.9
      },
      "definition_note": null,
      "group": {
        "host": "a"
      },
      "group_key": "1a2b3c4d5e6f7a8b",
      "opened": {
        "lsn": 313,
        "at": 2000,
        "clock": "data",
        "cause": "sample",
        "deciding_sample": {
          "labels": {
            "__name__": "temp",
            "host": "a"
          },
          "value": 0.95,
          "timestamp": 2000
        }
      },
      "closed": null,
      "frozen_since": null,
      "blocked_by": null,
      "facts": [
        {
          "kind": "transition",
          "lsn": 313,
          "at": 2000,
          "clock": "data",
          "role": "cause",
          "position": {
            "offset": 100,
            "index": 0
          },
          "version": "7f64dff54d058d02",
          "from": "ok",
          "to": "firing",
          "cause": "sample"
        }
      ],
      "deliveries": [
        {
          "lsn": 338,
          "at": 1765000000000,
          "clock": "wall",
          "position": {
            "offset": 215,
            "index": 0
          },
          "also_at": [],
          "decision_lsn": 313,
          "version": "7f64dff54d058d02",
          "state": "firing",
          "recipient": "alice",
          "channel": "slack",
          "target": "#ops",
          "reference": "ref-313"
        }
      ],
      "pending": "recorded from the next release"
    }

`role`, on an episode's facts, is one of two, and says why the fold joined
the fact to this episode:

- `"cause"`: because of this alert. It names it (its transitions, its
  removal, the config of its version change, a quarantine of its identity,
  a DeliveryFailing naming one of its decisions) or ends a problem that
  named it (the DeliveryRestored after that DeliveryFailing).
- `"context"`: because it happened while the alert was open. An HA leader
  change joins every open episode of the shard; it is often why an alert
  closed, but it is about none of them.

Options were no role (an agent would read a leader change as something this
alert did), one role per kind (a vocabulary that grows with every kind,
which a reader must learn to know which rows are about the alert) or two
roles from the reason for joining (this): a new fact kind picks one of two.
"""

from collections.abc import Callable, Mapping

from gregoreo.application.facts import (
    Json,
    deciding_sample,
    drop_object,
    error_text,
    fact,
    labels_object,
    number,
    position_object,
    transition_clock,
)
from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    HaLeaderEntry,
    TransitionEntry,
)
from gregoreo.domain.episodes import Episode, Position
from gregoreo.domain.problems import Problem
from gregoreo.domain.shard_view import ShardView

PENDING = "recorded from the next release"
"""What `pending` says, in every answer: no fact records a series that is over
its threshold and waiting for its debounce, so nothing is shown and nothing
is guessed from samples (the pending facts come with the next release)."""

type Definitions = Callable[[str], Mapping[str, object] | None]
"""An identity (name@version) to its check's `definition()`, None when unknown
(Explorer.definition)."""


def evidence(
    view: ShardView,
    check: str,
    group_key: str,
    opening_lsn: int,
    definitions: Definitions,
) -> Json | None:
    """The episode (check, group_key, opening_lsn) explained; None when the view
    holds no such episode. See the module docstring for the shape."""
    episode = view.episode(check, group_key, opening_lsn)
    if episode is None:
        return None
    identity = f"{episode.check}@{episode.version}"
    definition, note = _definition(view, check, identity, definitions)
    return {
        "lsn": view.lsn,
        "check": episode.check,
        "version": episode.version,
        "identity": identity,
        "definition": definition,
        "definition_note": note,
        "group": labels_object(episode.group),
        "group_key": episode.group_key,
        "opened": _opened(episode),
        "closed": _closed(episode),
        "frozen_since": _frozen_since(episode, identity),
        "blocked_by": _blocked_by(view, episode),
        "facts": [
            fact(entry, position, _role(entry))
            for entry, position in zip(episode.facts, episode.positions, strict=True)
        ],
        "deliveries": [
            _delivery(entry, position)
            for entry, position in zip(episode.deliveries, episode.delivery_positions, strict=True)
        ],
        "pending": PENDING,
    }


def _definition(
    view: ShardView, check: str, identity: str, definitions: Definitions
) -> tuple[Mapping[str, object] | None, str | None]:
    """The definition that decides `identity` now, and None as the note; or None
    and the reason there is none.

    Only for the identity the newest config runs, and only from a config that
    hashes to it (Explorer.definition looks it up by identity, and the
    identity is the hash of the definition). The audit holds no definition
    yet, only name@version, so a config given to the reader is the only
    source, and it is right only when it is what runs. Options were the
    config's check of the same name (a config edited since would show a
    threshold that decided nothing of this) or this: no definition rather
    than a wrong one, and a note that says why.
    """
    summary = view.checks().get(check)
    if summary is None or summary.live_identity != identity:
        return None, (
            f"definition not recorded: {identity} is not what the newest config runs,"
            " and the audit does not hold definitions yet"
        )
    found = definitions(identity)
    if found is None:
        return None, (
            f"definition not recorded: no config given here defines {identity}"
            " (none was given, or it has drifted from what runs)"
        )
    return found, None


def _opened(episode: Episode) -> Json:
    # The opening transition is the episode's first fact: an episode is made
    # by the FIRING that opens it (ShardView._transition), and every fact
    # after it is appended or inserted behind it.
    first = episode.facts[0]
    assert isinstance(first, TransitionEntry) and first.lsn == episode.opening_lsn
    return {
        "lsn": first.lsn,
        "at": first.timestamp,
        "clock": transition_clock(first),
        "cause": first.cause.value,
        "deciding_sample": deciding_sample(first),
    }


def _closed(episode: Episode) -> Json | None:
    if episode.closing_lsn is None:
        return None
    # The closing fact: the transition or removal at the closing LSN. Not
    # simply the last fact: a closed episode still takes the DeliveryFailing
    # that names its closing decision, and the DeliveryRestored after it.
    # Searched from the end, where it is; a removal and a transition never
    # share a closing LSN (a version change at a removal's LSN reopens it).
    last = next(
        entry
        for entry in reversed(episode.facts)
        if isinstance(entry, TransitionEntry | CheckRemovedEntry)
        and entry.lsn == episode.closing_lsn
    )
    if isinstance(last, TransitionEntry):
        at, clock = last.timestamp, transition_clock(last)
        deciding, drop = deciding_sample(last), drop_object(last.drop)
    else:
        # A removal carries no time of its own (see the module docstring).
        at = clock = deciding = drop = None
    return {
        "lsn": episode.closing_lsn,
        "by": episode.closed_by,
        "at": at,
        "clock": clock,
        "deciding_sample": deciding,
        "drop": drop,
    }


def _role(entry: AuditEntry) -> str:
    return "context" if isinstance(entry, HaLeaderEntry) else "cause"


def _delivery(entry: DeliveredEntry, position: Position) -> Json:
    # The fold holds each delivery in an entry of its own round (ShardView._deliver).
    [delivery] = entry.delivered.deliveries
    return {
        "lsn": entry.lsn,
        "at": delivery.at,
        "clock": "wall",
        "position": position_object(position),
        # At least once: the LSNs of the rounds that sent it again ("paged twice").
        "also_at": list(position.also_at),
        "decision_lsn": delivery.lsn,
        "version": delivery.version,
        "state": delivery.state.value,
        "recipient": delivery.recipient,
        "channel": delivery.channel,
        "target": delivery.target,
        "reference": delivery.reference,
    }


def _frozen_since(episode: Episode, identity: str) -> Json | None:
    """Derived: from the failed LSN of a quarantine of the identity the episode is
    held under, nothing evaluates it (the check is blind), so its state is
    where the quarantine left it.

    Only that identity's: a version change after the quarantine continues the
    alert under a new identity, which decides again. With two quarantines of
    one identity, the earliest failed LSN, as /status takes the cause from
    the earliest. The claim names its fact, the quarantine it rests on.
    """
    failures = [
        entry
        for entry in episode.facts
        if isinstance(entry, CheckQuarantinedEntry) and entry.fact.identity == identity
    ]
    if not failures:
        return None
    earliest = min(failures, key=lambda entry: entry.fact.failed_lsn)
    return {"derived": True, "lsn": earliest.fact.failed_lsn, "fact": earliest.lsn}


def _blocked_by(view: ShardView, episode: Episode) -> Json | None:
    """Derived: the episode's decisions that wait behind the open delivery problem.

    Delivery is in LSN order and stops at the first failure (ADR 0006), so
    while the problem is open every notification from the failing one's LSN
    on is still owed: a decision of this episode at or after it with no
    delivery recorded is blocked. Below it, it went out, possibly to nobody
    (a round that sends to nobody records no Delivery), so "no delivery" alone
    would be no evidence. The failing notification may be another alert's:
    the claim then names a fact this episode does not hold, which is why it
    names it.

    What it can't tell: after the failure, a round may send the failing one
    and stop at a later one without a new fact (only the start of a failure
    is one); a decision sent to nobody in such a round still reads as
    blocked here. `Delivered.up_to` would tell, and the fold doesn't fold
    it, for the same reason `/status`'s impact (frozen, pending counts) is
    not reproduced in these answers: those are the store's numbers now,
    computed from its pending queue, which no fact the view keeps holds.
    """
    failing = next((p for p in view.problems() if p.kind == "delivery_failing"), None)
    if failing is None:
        return None
    # The problem's own fact is on the timeline, at its LSN (ShardView.apply).
    [entry] = view.timeline(failing.since_lsn + 1, 1)
    assert isinstance(entry, DeliveryFailingEntry)
    from_lsn = entry.fact.lsn
    delivered = {(d.version, d.lsn) for e in episode.deliveries for d in e.delivered.deliveries}
    owed = [
        decision.lsn
        for decision in episode.facts
        if isinstance(decision, TransitionEntry | CheckRemovedEntry)
        and decision.lsn >= from_lsn
        and (decision.version, decision.lsn) not in delivered
    ]
    if not owed:
        return None
    return {
        "derived": True,
        "problem": failing.id,
        "fact": failing.since_lsn,
        "decisions": sorted(set(owed)),
    }


# A check, the shard, the timeline.


def episode_summary(episode: Episode) -> Json:
    """An episode in a list: where it is (group_key and opening LSN address it),
    what opened and closed it."""
    return {
        "group_key": episode.group_key,
        "group": labels_object(episode.group),
        "version": episode.version,
        "opened": _opened(episode),
        "closed": _closed(episode),
    }


def check(view: ShardView, name: str, definitions: Definitions) -> Json | None:
    """The check `name` as the audit tells it, None when no fact names it.

    `episodes` newest first (the one a reader looks for is usually the last);
    `facts` its own facts in audit order, with no role: all of them are the
    check's own (ShardView.check_facts).
    """
    summary = view.checks().get(name)
    if summary is None:
        return None
    if summary.live_identity is None:
        definition, note = (
            None,
            (
                "definition not recorded: the check is not live, and the audit does not hold"
                " definitions yet"
            ),
        )
    else:
        definition, note = _definition(view, name, summary.live_identity, definitions)
    return {
        "lsn": view.lsn,
        "name": name,
        "section": summary.section,
        "identities": list(summary.identities),
        "live_identity": summary.live_identity,
        "periods": [{"from": start, "to": end} for start, end in summary.periods],
        "definition": definition,
        "definition_note": note,
        "episodes": [episode_summary(e) for e in reversed(view.episodes(name))],
        "facts": [
            fact(entry, position)
            for entry, position in zip(
                view.check_facts(name), view.check_positions(name), strict=True
            )
        ],
        "pending": PENDING,
    }


def shard(view: ShardView) -> Json:
    """What burns and what is broken: the checks by section, the open alerts
    (oldest first: the first is often the cause), the open problems."""
    sections: dict[str, list[str]] = {"live": [], "quarantined": [], "dead": []}
    for name, summary in view.checks().items():
        sections[summary.section].append(name)
    return {
        "lsn": view.lsn,
        "checks": sections,
        "open_alerts": [
            {"check": episode.check, **episode_summary(episode)} for episode in view.open_alerts()
        ],
        "problems": [_problem(problem) for problem in view.problems()],
        "pending": PENDING,
    }


def _problem(problem: Problem) -> Json:
    """A problem as its opening fact says it. No `impact` and no `remedy`, which
    `/status` adds: those are computed from the store's state now (frozen
    alerts, pending notifications), which the fold does not hold (see
    `_blocked_by`); the fact, and the alerts it blocks or froze, are what
    the audit can show."""
    cause = problem.cause
    return {
        "id": problem.id,
        "kind": problem.kind,
        "subject": problem.subject,
        "since": {"lsn": problem.since_lsn, "at": problem.since_at, "clock": "wall"},
        "cause": None
        if cause is None
        else {
            "lsn": cause.lsn,
            "labels": labels_object(cause.labels),
            "timestamp": cause.timestamp,
            "value": number(cause.value),
        },
        "error": error_text(problem.error),
    }


def timeline(view: ShardView, before: int | None, limit: int) -> Json:
    """A page of the timeline, newest first, below LSN `before` (all with None).

    `next` is the `before` of the next (older) page: the oldest LSN on this
    one, or null when this page is the last.
    """
    entries = view.timeline(before, limit)
    positions = view.timeline_positions(before, limit)
    rows = [
        fact(entry, Position(offset, index))
        for entry, (offset, index) in zip(entries, positions, strict=True)
    ]
    older = bool(entries) and bool(view.timeline(entries[-1].lsn, 1))
    return {"lsn": view.lsn, "facts": rows, "next": entries[-1].lsn if older else None}
