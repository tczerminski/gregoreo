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

An episode's evidence, whole, as a real store's audit gives it (the store
of tests/explain_store.py: `hot` over `temp` at 0.9, a notifier that tells
alice on Slack): 0.95 fired it, 0.5 resolved it two minutes of data time
later, each decision delivered once; read with the config that defines
that very version. docs/adr/0045 shows one whose version a config changed
while it was open (two identities, the config's row, `"definition": null`
for a version no config given defines).

    {
      "lsn": 450,
      "check": "hot",
      "version": "7f64dff54d058d02",
      "identity": "hot@7f64dff54d058d02",
      "definitions": {
        "hot@7f64dff54d058d02": {
          "definition": {
            "type": "threshold",
            "name": "hot",
            "matcher": {
              "__name__": "temp"
            },
            "threshold": 0.9,
            "debounce": null,
            "resolve_debounce": null,
            "max_gap": null,
            "independent_by": [
              "host"
            ]
          },
          "source": "config",
          "note": null
        }
      },
      "group": {
        "host": "a"
      },
      "group_key": "a636c0d9d02440df",
      "opened": {
        "lsn": 271,
        "at": 1765000000000,
        "clock": "data",
        "cause": "sample",
        "identity": "hot@7f64dff54d058d02",
        "inputs": [
          {
            "labels": {
              "__name__": "temp",
              "host": "a"
            },
            "value": 0.95,
            "timestamp": 1765000000000
          }
        ]
      },
      "closed": {
        "lsn": 425,
        "at": 1765000120000,
        "clock": "data",
        "cause": "sample",
        "identity": "hot@7f64dff54d058d02",
        "inputs": [
          {
            "labels": {
              "__name__": "temp",
              "host": "a"
            },
            "value": 0.5,
            "timestamp": 1765000120000
          }
        ],
        "drop": null
      },
      "frozen_since": null,
      "blocked_by": null,
      "facts": [
        {
          "kind": "transition",
          "lsn": 271,
          "at": 1765000000000,
          "clock": "data",
          "role": "cause",
          "position": {
            "offset": 100,
            "index": 0
          },
          "identity": "hot@7f64dff54d058d02",
          "from": "ok",
          "to": "firing",
          "cause": "sample",
          "inputs": [
            {
              "labels": {
                "__name__": "temp",
                "host": "a"
              },
              "value": 0.95,
              "timestamp": 1765000000000
            }
          ],
          "drop": null
        },
        {
          "kind": "transition",
          "lsn": 425,
          "at": 1765000120000,
          "clock": "data",
          "role": "cause",
          "position": {
            "offset": 341,
            "index": 0
          },
          "identity": "hot@7f64dff54d058d02",
          "from": "firing",
          "to": "ok",
          "cause": "sample",
          "inputs": [
            {
              "labels": {
                "__name__": "temp",
                "host": "a"
              },
              "value": 0.5,
              "timestamp": 1765000120000
            }
          ],
          "drop": null
        }
      ],
      "deliveries": [
        {
          "lsn": 296,
          "at": 1765000000000,
          "clock": "wall",
          "position": {
            "offset": 215,
            "index": 0
          },
          "also_at": [],
          "decision_lsn": 271,
          "identity": "hot@7f64dff54d058d02",
          "state": "firing",
          "recipient": "alice",
          "channel": "slack",
          "target": "#ops",
          "reference": "ref-271"
        },
        {
          "lsn": 450,
          "at": 1765000060000,
          "clock": "wall",
          "position": {
            "offset": 456,
            "index": 0
          },
          "also_at": [],
          "decision_lsn": 425,
          "identity": "hot@7f64dff54d058d02",
          "state": "ok",
          "recipient": "alice",
          "channel": "slack",
          "target": "#ops",
          "reference": "ref-425"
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

from collections.abc import Callable, Iterable, Mapping

from gregoreo.application.facts import (
    Json,
    cause_of,
    cause_of_closing,
    drop_object,
    fact,
    inputs,
    labels_object,
    position_object,
    transition_clock,
)
from gregoreo.application.facts import identity as identity_of
from gregoreo.application.status_json import problem_object
from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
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
    rows = [
        fact(entry, position, _role(entry))
        for entry, position in zip(episode.facts, episode.positions, strict=True)
    ]
    for entry, row in zip(episode.facts, rows, strict=True):
        if isinstance(entry, ConfigEntry):
            row["change"] = _change(episode, entry, definitions)
    return {
        "lsn": view.lsn,
        "check": episode.check,
        "version": episode.version,
        "identity": identity_of(episode.check, episode.version),
        "definitions": _definitions(_identities(episode), definitions),
        "group": labels_object(episode.group),
        "group_key": episode.group_key,
        "opened": _opened(episode),
        "closed": _closed(episode),
        "frozen_since": _frozen_since(episode),
        "blocked_by": _blocked_by(view, episode),
        "facts": rows,
        "deliveries": [
            _delivery(entry, position)
            for entry, position in zip(episode.deliveries, episode.delivery_positions, strict=True)
        ],
        "pending": PENDING,
    }


def _identities(episode: Episode) -> list[str]:
    """Every identity the episode names, in the order it first does: those that
    decided (transitions, removals) and those a config moved it to."""
    found: dict[str, None] = {}
    for entry in episode.facts:
        if isinstance(entry, TransitionEntry | CheckRemovedEntry):
            found.setdefault(identity_of(entry.check, entry.version))
        elif isinstance(entry, ConfigEntry) and (to := _moved_to(episode, entry)) is not None:
            found.setdefault(to)
    return list(found)


def _definitions(identities: Iterable[str], definitions: Definitions) -> Json:
    """Each identity to its definition, where that came from, and why there is
    none when there is none.

    By identity, so each decision reads beside the definition that made it:
    an alert opened under hot@old and continued under hot@new shows both,
    each under its own name. Options were one `definition` for the episode
    (the newest: an opening decided under 0.5 would read beside the 0.9 that
    came later, which never judged it) or this map. A definition comes only
    from a config that hashes to the identity (Explorer.definition); the
    identity is the hash of the definition, so a match is exact even for an
    identity that no longer runs, and a config that drifted (the same name,
    another definition) matches nothing. The audit holds no definitions yet,
    so `source` is "config" or null; the fact that will hold them adds a
    source of its own.
    """
    answer: Json = {}
    for identity in identities:
        found = definitions(identity)
        if found is None:
            note = (
                f"definition not recorded: no config given here defines {identity}"
                " (none was given, or it has drifted)"
            )
            answer[identity] = {"definition": None, "source": None, "note": note}
        else:
            answer[identity] = {"definition": found, "source": "config", "note": None}
    return answer


def _moved_to(episode: Episode, config: ConfigEntry) -> str | None:
    """The identity of the episode's check that `config` runs, None if none."""
    prefix = f"{episode.check}@"
    return next((i for i in config.config.identities if i.startswith(prefix)), None)


def _change(episode: Episode, config: ConfigEntry, definitions: Definitions) -> Json:
    """What a config in the episode changed for it: a step of its chronology,
    from the identity it removed to the one it runs, or to none.

    A config is in an episode only with the removal it made at its LSN, right
    after it (ShardView._removed), and the facts keep the audit's order,
    which is the truth. So: rows before the change read under `from`; the
    removal the change makes names `from` (it is the change's own effect,
    closing the alert under the old identity); rows after it read under
    `to`. The text shows that removal inside the step (explain_cli).

    `difference` lists the definition's keys whose values differ, when both
    definitions are known: `{key, before, after, absent}`, `absent` naming
    the side ("before" or "after") that has no such key, whose value then
    reads null, or null when both have it. An absent key is not an explicit
    null (a check grouping by no label omits `independent_by`; the hashes
    differ), and a bare null would say they are the same. Options were
    leaving the absent side's key out (a key that is sometimes there) or a
    marker string in the value (a string a definition could hold);
    `absent` beside them keeps both values one shape. `note` says which
    definition is not recorded when one isn't.
    """
    removal = next(
        entry
        for entry in episode.facts
        if isinstance(entry, CheckRemovedEntry) and entry.lsn == config.lsn
    )
    before_id = identity_of(removal.check, removal.version)
    after_id = _moved_to(episode, config)
    difference = note = None
    if after_id is not None:
        before, after = definitions(before_id), definitions(after_id)
        if before is not None and after is not None:
            difference = [
                _differs(key, before.get(key, _ABSENT), after.get(key, _ABSENT))
                for key in sorted(before.keys() | after.keys())
                if before.get(key, _ABSENT) != after.get(key, _ABSENT)
            ]
        elif before is None and after is None:
            note = f"definitions before and after: not recorded ({before_id}, {after_id})"
        elif before is None:
            note = f"definition before: not recorded ({before_id})"
        else:
            note = f"definition after: not recorded ({after_id})"
    return {"from": before_id, "to": after_id, "difference": difference, "note": note}


_ABSENT = object()
"""A key a definition doesn't have: unequal to every value, null included."""


def _differs(key: str, before: object, after: object) -> Json:
    # Both absent never differ, so at most one side is.
    absent = "before" if before is _ABSENT else "after" if after is _ABSENT else None
    return {
        "key": key,
        "before": None if before is _ABSENT else before,
        "after": None if after is _ABSENT else after,
        "absent": absent,
    }


def _opened(episode: Episode) -> Json:
    # The opening transition is the episode's first fact: an episode is made
    # by the FIRING that opens it (ShardView._transition), and every fact
    # after it is appended behind it.
    first = episode.facts[0]
    assert isinstance(first, TransitionEntry) and first.lsn == episode.opening_lsn
    return {
        "lsn": first.lsn,
        "at": first.timestamp,
        "clock": transition_clock(first),
        "cause": cause_of(first),
        "identity": identity_of(first.check, first.version),
        "inputs": inputs(first),
    }


def _closed(episode: Episode) -> Json | None:
    if episode.closed_by is None:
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
        samples, drop = inputs(last), drop_object(last.drop)
    else:
        # A removal carries no time of its own (facts.py).
        at = clock = drop = None
        samples = []
    return {
        "lsn": last.lsn,
        "at": at,
        "clock": clock,
        "cause": cause_of_closing(episode.closed_by),
        "identity": identity_of(last.check, last.version),
        "inputs": samples,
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
        # At least once: where each round that sent it again is ("paged
        # twice"), read back from the file like any position.
        "also_at": [{"offset": offset, "index": index} for offset, index in position.also_at],
        "decision_lsn": delivery.lsn,
        "identity": identity_of(delivery.check, delivery.version),
        "state": delivery.state.value,
        "recipient": delivery.recipient,
        "channel": delivery.channel,
        "target": delivery.target,
        "reference": delivery.reference,
    }


def _frozen_since(episode: Episode) -> Json | None:
    """Derived: from the failed LSN of a quarantine of the identity the episode is
    held under, nothing evaluates it (the check is blind), so its state is
    where the quarantine left it, `until` the closing (null: frozen now).

    Only that identity's: a version change after the quarantine continues the
    alert under a new identity, which decides again. With two quarantines of
    one identity, the earliest failed LSN, as /status takes the cause from
    the earliest. The claim names its fact, the quarantine it rests on.
    """
    identity = identity_of(episode.check, episode.version)
    failures = [
        entry
        for entry in episode.facts
        if isinstance(entry, CheckQuarantinedEntry) and entry.fact.identity == identity
    ]
    if not failures:
        return None
    earliest = min(failures, key=lambda entry: entry.fact.failed_lsn)
    return {
        "derived": True,
        "failed_lsn": earliest.fact.failed_lsn,
        "until": episode.closing_lsn,
        "fact": earliest.lsn,
    }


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

    `fact` is the DeliveryFailing's LSN, which is also the problem's id
    (Problem.id is its opening fact's LSN), so one key names both. Options
    were a `problem` key beside it (always equal to `fact`: two keys a reader
    must check agree) or one.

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
    assert isinstance(entry, DeliveryFailingEntry) and entry.lsn == failing.id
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
    return {"derived": True, "fact": entry.lsn, "decisions": sorted(set(owed))}


# A check, the shard, the timeline.


def episode_summary(episode: Episode) -> Json:
    """An episode in a list: where it is (group_key and opening LSN address it),
    under which identity it is held now, what opened and closed it."""
    return {
        "group_key": episode.group_key,
        "group": labels_object(episode.group),
        "identity": identity_of(episode.check, episode.version),
        "opened": _opened(episode),
        "closed": _closed(episode),
    }


def check(view: ShardView, name: str, definitions: Definitions) -> Json | None:
    """The check `name` as the audit tells it, None when no fact names it.

    `definitions` for every identity it ever had (its versions), as an
    episode's are. `episodes` newest first (the one a reader looks for is
    usually the last); `facts` its own facts in audit order, with no role:
    all of them are the check's own (ShardView.check_facts).
    """
    summary = view.checks().get(name)
    if summary is None:
        return None
    return {
        "lsn": view.lsn,
        "name": name,
        "section": summary.section,
        "identities": list(summary.identities),
        "live_identity": summary.live_identity,
        "periods": [{"from": start, "to": end} for start, end in summary.periods],
        "definitions": _definitions(summary.identities, definitions),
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
    """A problem as `/status` shows it, by `/status`'s own serializer (status_json):
    one problem, one shape, `cause` included. Without `impact` and `remedy`,
    which `/status` appends: those are computed from the store's state now
    (frozen alerts, pending notifications), which the fold does not hold (see
    `_blocked_by`); the fact, and the alerts it blocks or froze, are what the
    audit can show. Options were deriving them from the audit (a second
    reading of the store's pending queue, which a restart filters and a live
    store does not: two answers for one problem) or leaving them out (this)."""
    return problem_object(problem)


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
