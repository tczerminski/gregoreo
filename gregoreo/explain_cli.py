"""`gregoreo explain` as text: the evidence and check answers
(gregoreo/application/evidence.py) rendered for a terminal, and the command's
one argument parser of its own, the group key.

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

from gregoreo.domain.labels import Labels
from gregoreo.infrastructure.status import series_text

_GROUP_KEY = re.compile(r"[0-9a-f]{16}")

# Keys every fact row has, shown in its header; the rest are the kind's own.
_HEADER = ("kind", "lsn", "at", "clock", "role", "position")


def parse_group_key(text: str) -> str:
    """`text` if it is a group key (16 lowercase hex characters, as
    `group_key` makes them and the listing shows), else ValueError.

    Checked before anything is read: a key that can't exist is a typo, and a
    usage error (2) says so, where "no such episode" (1) would send the
    reader looking for an alert. `fullmatch` with an explicit class, not
    `str.isalnum` or `int(text, 16)`: those accept non-ASCII digits, signs,
    underscores and surrounding whitespace.
    """
    if not _GROUP_KEY.fullmatch(text):
        raise ValueError(
            f"--group {text!r} is not a group key: 16 lowercase hex characters, "
            "as the listing shows"
        )
    return text


def as_json(answer: dict) -> str:
    """The answer as `--json` prints it: pretty, keys in the contract's order.

    `allow_nan=False`: the answers carry NaN and the infinities as strings
    (facts.number); a bare one that slipped past would be an error here, not
    output a JSON parser refuses.
    """
    return json.dumps(answer, indent=2, ensure_ascii=False, allow_nan=False)


def listing(answer: dict) -> str:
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


def episode(answer: dict) -> str:
    """One episode's evidence, a line per field, then its facts and deliveries."""
    opened, closed = answer["opened"], answer["closed"]
    alert = f"{answer['check']}{_group(answer['group'])}"
    lines = [
        f"alert {alert}, opened at LSN {opened['lsn']}, {_state(closed)}",
        _field("identity", answer["identity"]),
        _field("group key", answer["group_key"]),
        _field("audit", f"read to LSN {answer['lsn']}"),
    ]
    definition = answer["definition"]
    if definition is None:
        note = answer["definition_note"].removeprefix("definition ")
        lines.append(_field("definition", note))
    else:
        lines.append(_field("definition", _inline(definition)))
    lines.append(_field("opened", _decision(opened)))
    lines.append(_field("closed", "not yet" if closed is None else _decision(closed)))
    if (frozen := answer["frozen_since"]) is not None:
        lines.append(_field("frozen", f"since LSN {frozen['lsn']}{_derived(frozen)}"))
    if (blocked := answer["blocked_by"]) is not None:
        decisions = ", ".join(str(lsn) for lsn in blocked["decisions"])
        text = f"decisions at LSN {decisions} wait behind problem {blocked['problem']}"
        lines.append(_field("blocked", text + _derived(blocked)))
    lines.append("facts")
    lines += [_fact_line(row) for row in answer["facts"]]
    if answer["deliveries"]:
        lines.append("deliveries")
        lines += [delivery_line(row) for row in answer["deliveries"]]
    else:
        lines.append(_field("deliveries", "none"))
    lines.append(_field("pending", answer["pending"]))
    return "\n".join(lines)


def delivery_line(row: dict) -> str:
    """One delivery: when, to whom, for which decision, and its repeats."""
    reference = f" (ref {row['reference']})" if row["reference"] else ""
    line = (
        f"  LSN {row['lsn']}  {_time(row['at'], row['clock'])}"
        f"  {row['recipient']} via {row['channel']} to {row['target']}{reference}"
        f" for the decision at LSN {row['decision_lsn']} ({row['state']})"
    )
    if row["also_at"]:
        line += "; also at LSN " + ", ".join(str(lsn) for lsn in row["also_at"])
    return line


def _fact_line(row: dict) -> str:
    rest = " ".join(f"{key}={_inline(value)}" for key, value in row.items() if key not in _HEADER)
    head = f"  LSN {row['lsn']}  {row['kind']} ({row['role']})  {_time(row['at'], row['clock'])}"
    return f"{head}  {rest}" if rest else head


def _decision(side: dict) -> str:
    """How an episode opened or closed: LSN, time, and what decided."""
    text = f"LSN {side['lsn']}, {_time(side['at'], side['clock'])}, by "
    text += side.get("by", side.get("cause"))
    if (sample := side["deciding_sample"]) is not None:
        labels = Labels.of(sample["labels"])
        text += f" {series_text(labels)} = {sample['value']}"
    if (drop := side.get("drop")) is not None:
        text += f" ({drop['reason']}: {_inline(drop['note'])})"
    return text


def _derived(claim: dict) -> str:
    return f" (derived from the fact at LSN {claim['fact']})"


def _state(closed: dict | None) -> str:
    return "open" if closed is None else f"closed at LSN {closed['lsn']} by {closed['by']}"


def _group(group: dict) -> str:
    """The group's labels as Prometheus writes a series without a name: {k="v"}."""
    return series_text(Labels.of(group))


def _field(name: str, value: str) -> str:
    return f"{name:<11} {value}"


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
