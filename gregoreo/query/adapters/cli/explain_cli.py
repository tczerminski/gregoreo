"""`gregoreo explain` as text: the evidence and check answers
(gregoreo/query/application/evidence.py) rendered for a terminal, and the command's
one argument parser of its own, the group (a key or its labels).

Rendered from the answers' dicts, never from the view: the text can then say
nothing the JSON (`--json`) doesn't, and a fact kind added to the contract
shows here as a row with its fields, without a change to this file. Options
were a renderer per fact kind (prettier, and every new kind silently missing
from the text until someone writes its renderer) or one generic row with
the kind's fields as `key=value` (this), with hand-written lines only for
what every episode has (opened, closed, the derived claims, deliveries).
"""

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Literal

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import series_text
from gregoreo.query.application.evidence import (
    BlockedBy,
    CheckAnswer,
    Closed,
    DefinitionEntry,
    EpisodeConfigRow,
    EpisodeDelivery,
    EpisodeFact,
    EvidenceAnswer,
    Opened,
    QuarantinedSince,
)
from gregoreo.query.application.facts import Difference, LabelsObject
from gregoreo.query.domain.episodes import group_key

_GROUP_KEY = re.compile(r"[0-9a-f]{16}")

# Keys every fact row has, shown in its header; the rest are the kind's own.
_HEADER = ("kind", "lsn", "at", "clock", "role", "position")


def parse_group(text: str) -> tuple[str, Labels | None]:
    """The group `--group` names: (its key, its labels or None when given as a key).

    Either a group key, 16 lowercase hex characters as the listing shows, or
    the group's labels: `host=a`, `host=a,job=api`, or Prometheus' braces,
    `{host="a", job="api"}` (values quoted; a backslash, a quote and a
    newline escaped with a backslash, as the text format writes them).
    Labels name the group exactly as the check groups (its `independent_by`
    labels, a missing one as ""), so `host=` is the group
    whose host is "". Text with an `=` or starting with `{` is a label set,
    since a key has neither; anything else is a key.

    Refused with ValueError, saying why, before anything is read: a group
    that can't exist is a typo, and a usage error (2) says so, where "no such
    episode" (1) would send the reader looking for an alert. Options for the
    labels were braces only (exact, and a shell needs quotes around it),
    the bare form only (no commas in values) or both (this), the bare form
    refusing quotes and braces in a value, which only a half-typed brace
    form would put there.
    """

    def _unescape(match: re.Match[str]) -> str:
        if match[1] not in _ESCAPES:
            raise ValueError(f"unknown escape \\{match[1]}")
        return _ESCAPES[match[1]]

    def _bare() -> list[tuple[str, str]]:
        pairs = []
        for part in text.split(","):
            if "=" not in part:
                raise ValueError(f"{part!r} is not name=value")
            name, _, value = part.partition("=")
            if not _NAME.fullmatch(name):
                raise ValueError(f"{name!r} is not a label name")
            if any(c in value for c in '"{}'):
                raise ValueError(f'a bare value has no quotes or braces; write {{{name}="..."}}')
            pairs.append((name, value))
        return pairs

    def _braced() -> list[tuple[str, str]]:
        if not text.endswith("}") or len(text) < 2:
            raise ValueError('expected name="value" pairs between { and }')
        body, pos, pairs = text[1:-1], 0, []
        while body[pos:].strip():
            match = _PAIR.match(body, pos)
            if match is None:
                raise ValueError('expected name="value" pairs between { and }')
            pairs.append((match[1], re.sub(r"\\(.)", _unescape, match[2], flags=re.DOTALL)))
            pos = match.end()
        return pairs

    if "=" not in text and not text.startswith("{"):
        if not _GROUP_KEY.fullmatch(text):
            raise ValueError(
                f"--group {text!r} is neither a group key (16 lowercase hex characters, as the"
                ' listing shows) nor a label set (host=a,job=api or {host="a"})'
            )
        return text, None
    try:
        pairs = _braced() if text.startswith("{") else _bare()
    except ValueError as error:
        raise ValueError(f"--group {text!r} is not a label set: {error}") from None
    seen: dict[str, str] = {}
    for name, value in pairs:
        if name in seen:
            raise ValueError(f"--group {text!r} is not a label set: label {name!r} is given twice")
        seen[name] = value
    labels = Labels.of(seen)
    return group_key(labels), labels


_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PAIR = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*(?:,|\Z)', re.DOTALL)
_ESCAPES = {"\\": "\\", '"': '"', "n": "\n"}


def as_json(answer: CheckAnswer | EvidenceAnswer) -> str:
    """The answer as `--json` prints it: pretty, keys in the contract's order.

    `allow_nan=False`: the answers carry NaN and the infinities as strings
    (facts.number); a bare one that slipped past would be an error here, not
    output a JSON parser refuses.
    """
    return json.dumps(answer, indent=2, ensure_ascii=False, allow_nan=False)


def listing(answer: CheckAnswer) -> str:
    """A check and its episodes, newest first, one line each."""
    lines = [f"check {answer['name']} ({answer['section']}), audit read to LSN {answer['lsn']}"]
    for episode in answer["episodes"]:
        opened, closed = episode["opened"], episode["closed"]
        line = (
            f"{episode['group_key']}  {_group(episode['group'])}"
            f"  opened at LSN {opened['lsn']} by {opened['cause']}, {_state(closed)}"
        )
        lines.append(line)
    if not answer["episodes"]:
        lines.append("no episodes")
    return "\n".join(lines)


def episode(answer: EvidenceAnswer) -> str:
    """One episode's evidence, a line per field, then its facts and deliveries."""

    def _decision(side: Opened | Closed) -> str:
        """How an episode opened or closed: LSN, time, and what decided."""
        text = f"LSN {side['lsn']}, {_time(side['at'], side['clock'])}, by {side['cause']}"
        samples = (f"{series_text(Labels.of(s['labels']))} = {s['value']}" for s in side["inputs"])
        if side["inputs"]:
            text += " " + ", ".join(samples)
        if "drop" in side and (drop := side["drop"]) is not None:
            text += f" ({drop['reason']}: {_inline(drop['note'])})"
        return text

    def _field(name: str, value: str) -> str:
        return f"{name:<11} {value}"

    def _definition_text(entry: DefinitionEntry) -> str:
        # A note alone says why there is no definition; beside one, why it is not
        # interpreted (evidence.py).
        definition, note = entry["definition"], entry["note"]
        said = [] if definition is None else [_inline(definition)]
        return "  ".join(said if note is None else [*said, note])

    def _under(identity: str) -> str:
        return _field("", f"under {identity}: {_definition_text(definitions[identity])}")

    def _derived(claim: QuarantinedSince | BlockedBy) -> str:
        return f" (derived from the fact at LSN {claim['fact']})"

    def _row(row: EpisodeFact) -> str:
        """A fact of an episode as a line of its chronology.

        A removal is in an episode only as the effect of the config right above
        it (ShardView.apply's case for a removal puts the two together, in the audit's
        order), so
        it reads as that step's indented sub-line, closing the alert under the
        step's `from`, rather than as a row of an old identity after the change.
        Options were moving it above the config (out of the audit's order, which
        is the truth), a row of its own (one step read as two, the second under
        the old identity after the change), or the sub-line (this). It keeps its
        kind, so the JSON row it shows is named; it has no time of its own."""
        if "change" in row:
            return changed_line(row)
        if row["kind"] == "check_removed":
            return f"      closed the alert under {row['identity']} (check_removed)"
        return _fact_line(row)

    def _fact_line(row: EpisodeFact) -> str:
        rest = " ".join(
            f"{key}={_inline(value)}" for key, value in row.items() if key not in _HEADER
        )
        head = (
            f"  LSN {row['lsn']}  {row['kind']} ({row['role']})  {_time(row['at'], row['clock'])}"
        )
        return f"{head}  {rest}" if rest else head

    opened, closed = answer["opened"], answer["closed"]
    alert = f"{answer['check']}{_group(answer['group'])}"
    lines = [
        f"alert {alert}, opened at LSN {opened['lsn']}, {_state(closed)}",
        _field("identity", answer["identity"]),
        _field("group key", answer["group_key"]),
        _field("audit", f"read to LSN {answer['lsn']}"),
    ]
    definitions = answer["definitions"]
    # Each decision with the definition that made it, right under it.
    lines.append(_field("opened", _decision(opened)))
    lines.append(_under(opened["identity"]))
    if closed is None:
        lines.append(_field("closed", "not yet"))
    else:
        lines.append(_field("closed", _decision(closed)))
        lines.append(_under(closed["identity"]))
    if (held := answer["quarantined_since"]) is not None:
        if held["until"] is None:
            text = f"since LSN {held['failed_lsn']}"
        else:
            text = f"from LSN {held['failed_lsn']} to LSN {held['until']}"
        lines.append(_field("quarantined", text + _derived(held)))
    if (blocked := answer["blocked_by"]) is not None:
        decisions = ", ".join(str(lsn) for lsn in blocked["decisions"])
        text = f"decisions at LSN {decisions} wait behind the failing delivery"
        lines.append(_field("blocked", text + _derived(blocked)))
    lines.append("definitions")
    lines += [f"  {identity}  {_definition_text(entry)}" for identity, entry in definitions.items()]
    lines.append("facts")
    lines += [_row(row) for row in answer["facts"]]
    if answer["deliveries"]:
        lines.append("deliveries")
        lines += [delivery_line(row) for row in answer["deliveries"]]
    else:
        lines.append(_field("deliveries", "none"))
    lines.append(_field("pending", answer["pending"]))
    return "\n".join(lines)


def delivery_line(row: EpisodeDelivery) -> str:
    """One delivery: when, to whom, for which decision, and its repeats."""
    # Only the fields the receipt has.
    fields = (
        ("{}", row["recipient"]),
        ("via {}", row["channel"]),
        ("to {}", row["target"]),
        ("(ref {})", row["reference"]),
    )
    receiver = " ".join(words.format(field) for words, field in fields if field) or "nobody"
    line = (
        f"  LSN {row['lsn']}  {_time(row['at'], row['clock'])}"
        f"  {receiver}"
        f" for the decision at LSN {row['decision_lsn']} ({row['state']})"
    )
    if row["also_at"]:
        places = (f"offset {p['offset']} entry {p['index']}" for p in row["also_at"])
        line += "; also at " + ", ".join(places)
    return line


def changed_line(row: EpisodeConfigRow) -> str:
    """A config that moved the episode to another identity, or removed it: a step
    of the chronology, with what changed (or which definition isn't known),
    `absent` for a key one definition doesn't have. Rows above it read under
    its `from`; the removal it made, its sub-line below it, names `from`;
    rows after that read under its `to`."""

    def _side(difference: Difference, side: Literal["before", "after"]) -> str:
        return "absent" if difference["absent"] == side else _inline(difference[side])

    change = row["change"]
    if change["to"] is None:
        step = f"config removed {change['from']}"
    else:
        step = f"config changed {change['from']} -> {change['to']}"
    line = f"  LSN {row['lsn']}  {step} ({row['role']})  {_time(row['at'], row['clock'])}"
    if change["difference"]:
        moves = (
            f"{d['key']} {_side(d, 'before')} -> {_side(d, 'after')}" for d in change["difference"]
        )
        line += "  " + ", ".join(moves)
    elif change["note"] is not None:
        line += "  " + change["note"]
    return line


def _state(closed: Closed | None) -> str:
    return "open" if closed is None else f"closed at LSN {closed['lsn']} by {closed['cause']}"


def _group(group: LabelsObject) -> str:
    """The group's labels as Prometheus writes a series without a name: {k="v"}."""
    return series_text(Labels.of(group))


def _time(at: int | None, clock: str | None) -> str:
    """ "data time 2026-12-13T10:00:00.000Z": ISO 8601, UTC, to the millisecond,
    with the clock it is on; "no time" for a fact that carries none. A time
    datetime can't show (a broken clock's) is the ms as the fact holds it,
    as `/status` does."""
    if at is None:
        return "no time"
    try:
        # Whole seconds, then the ms added exactly: at / 1000 as a float
        # rounds, and could show a time a millisecond off the fact's.
        moment = datetime.fromtimestamp(at // 1000, UTC) + timedelta(milliseconds=at % 1000)
        iso = moment.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    except OverflowError, ValueError, OSError:
        iso = f"{at} ms"
    return f"{clock} time {iso}"


def _inline(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(", ", ": "))
