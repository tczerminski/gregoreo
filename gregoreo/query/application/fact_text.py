"""A fact row (facts.py) as one line of the page: its glyph, its colour class, and
its words. Used by every list the page shows (the timeline, an episode's
facts, a check's audit), so a fact reads the same wherever it is.

Text only, unescaped: the caller escapes (fragments.py, svg.esc). Every
kind has its words, proved by the type checker (`parts` matches each kind
of `Row`): the rows come from this release's facts.py, in this process, so
a kind not known here never reaches a page. It once fell back to its kind
and LSN, for a fact a later release adds; a later release adds its words
with the kind, in the same change.
"""

import json

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.evidence import (
    DeliveryRow,
    EpisodeDelivery,
    Opened,
)
from gregoreo.query.application.facts import (
    CheckDefinedRow,
    CheckQuarantinedRow,
    DeliveredReceipt,
    DeliveredRow,
    DeliveryFailedRow,
    FactRow,
    LabelsObject,
    ScrapersConfigAppliedRow,
    TransitionRow,
)
from gregoreo.query.application.svg import STATE_GLYPHS

type Row = FactRow | DeliveryRow
"""What a line of the page words: a fact row, or one of an episode's deliveries."""

GLYPHS: dict[str, tuple[str, str]] = {
    "transition": ("◆", "state"),
    "check_defined": ("▲", "plain"),
    "check_removed": ("×", "plain"),
    "operator_drop": ("✂", "plain"),
    "ttl_drop": ("✂", "plain"),
    "retention_forced": ("⌛", "plain"),
    "segment_compacted": ("▣", "muted"),
    "delivered": ("✉", "plain"),
    "scraping_leader_changed": ("⇄", "muted"),
    "scrapers_config_applied": ("⇄", "muted"),
    "check_quarantined": ("◐", "st-quarantined"),
    "delivery_failed": ("⚠", "problem"),
    "delivery_restored": ("↺", "plain"),
    "delivery": ("✉", "plain"),
}
"""Each kind's glyph, and the class its colour comes from (shard.css): "state"
is the decision's own state colour, "st-quarantined" the check axis'
quarantined state's (as its badge's), "problem" the problems' colour."""


def glyph(row: Row) -> tuple[str, str]:
    """(glyph, colour class) of a row; a transition's glyph and colour are its `to`
    state's, the same as its badge's and its strip segment's (svg.STATE_GLYPHS)."""
    if row["kind"] == "transition":
        return STATE_GLYPHS.get(row["to"], "•"), f"st-{row['to']}"
    return GLYPHS[row["kind"]]


CLOCKS: dict[str, str] = {
    "data": "data clock: the sample's own time",
    "wall": "wall clock: the writer's time when it wrote the fact",
}
"""What each clock stands for: the page's `title` on a time."""


def series_text(labels: LabelsObject) -> str:
    """Labels as a selector reads them: name{a="1",b="2"}."""
    name = labels.get("__name__", "")
    rest = ",".join(f'{key}="{value}"' for key, value in labels.items() if key != "__name__")
    return f"{name}{{{rest}}}"


def receiver_words(row: DeliveredReceipt | EpisodeDelivery) -> list[str]:
    """Whom the delivery told, by the fields its receipt has: a sender may name nobody
    but a webhook, and a word for a field left empty would read as a hole ("to  via").
    "to" leads to whom, or with nobody and no channel named, to where. The reference is
    not in it, as each caller has its own place for that; a receipt that has nothing
    else gives no words, and one that has not even that is to nobody (facts.py,
    `NOBODY`)."""
    said = [f"to {row['recipient']}"] if row["recipient"] else []
    if row["channel"]:
        said.append(f"via {row['channel']}")
    if row["target"]:
        said.append(row["target"] if said else f"to {row['target']}")
    return said if said or row["reference"] else ["to nobody"]


def value_text(value: object) -> str:
    """A definition's value as JSON, in one line: what the definition holds. A Python value's
    own text says None for null, and does not tell "5" from 5."""
    return json.dumps(value, ensure_ascii=False)


def changes(row: CheckDefinedRow) -> list[str]:
    """What a definition changed, a key each, or that it defined the check again. A key is
    in words: on a page `resolve_debounce` reads as code."""
    said = []
    change = row["change"]
    for diff in (None if change is None else change["difference"]) or ():
        key = diff["key"].replace("_", " ")
        text = f"{key} {value_text(diff['before'])} → {value_text(diff['after'])}"
        said.append(text if diff["absent"] is None else f"{text} (absent {diff['absent']})")
    return [*said, "defined again"] if row["again"] else said


def parts(row: Row) -> list[str]:
    """What the fact says, in parts: a part ends at the fact's own separator
    (`:` or `;`), never at one inside a value, so a page can set each part
    apart (page_parts.py, `screen_parts`) and still give every fact of a kind
    the same structure, whatever its values say. One case per kind, matched
    on `kind`: the type checker proves every kind has its words."""

    # One closure per kind with more than a phrase to say. Each takes the row
    # as its case narrowed it: the narrowing of `row` in `_said` doesn't reach
    # a closure, so the narrowed row is passed.
    def _then(parts: list[str], separator: str, more: list[str]) -> list[str]:
        """`parts` with `separator` ending its last part, then `more`."""
        return [*parts[:-1], parts[-1] + separator, *more]

    def _transition(row: TransitionRow) -> list[str]:
        def _inputs() -> list[str]:
            said = [f"{series_text(s['labels'])} = {s['value']}" for s in row["inputs"]]
            return [part + ";" for part in said[:-1]] + said[-1:]

        # The identity a part of its own: a version cut short on screen may read
        # as a word ("a2aa…"), and beside the decision's words, as a sentence.
        parts = [row["identity"], f"{row['from']} → {row['to']} ({row['cause']})"]
        if row["inputs"]:
            parts = _then(parts, ":", _inputs())
        if row["drop"] is not None:
            drop = row["drop"]
            dropped = f"{series_text(drop['series'])} dropped ({drop['reason']}: {drop['note']})"
            parts = _then(parts, ":", [dropped])
        return parts

    def _defined(row: CheckDefinedRow) -> list[str]:
        # The identity a part of its own, as a transition's.
        said = ["check defined", row["identity"]]
        change = row["change"]
        for more in changes(row):
            said = _then(said, ";", [more])
        if change is not None and change["note"] is not None:
            said = _then(said, ";", [change["note"]])
        return said

    def _told(row: DeliveredReceipt | DeliveryRow) -> str:
        """Who was told of which decision, or that nobody was."""
        said = " ".join([row["state"], row["identity"], *receiver_words(row)])
        reference = f", ref {row['reference']}" if row["reference"] else ""
        return f"{said} (decision LSN {row['decision_lsn']}{reference})"

    def _delivered(row: DeliveredRow) -> list[str]:
        said = [_told(d) for d in row["deliveries"]]
        listed = [part + ";" for part in said[:-1]] + said[-1:]
        return ["delivered:", *(listed or ["nothing"])]

    def _delivery(row: DeliveryRow) -> str:
        """One delivery of an episode (evidence.py's `deliveries`, given the kind
        "delivery" by the page): where it went, and how often."""
        text = _told(row)
        if row["also_at"]:
            text += f", sent {1 + len(row['also_at'])} times"
        return text

    def _quarantined(row: CheckQuarantinedRow) -> list[str]:
        parts = [f"quarantined {row['identity']} from LSN {row['failed_lsn']}:", str(row["error"])]
        failure = row["failure"]
        if failure is not None:
            parts = _then(parts, ";", [f"on {series_text(failure['labels'])} = {failure['value']}"])
        return parts

    def _failed(row: DeliveryFailedRow) -> list[str]:
        notification = row["notification"]
        return [
            f"delivery failed at {notification['identity']} decision LSN {notification['lsn']}:",
            str(row["error"]),
        ]

    def _scrapers_config(row: ScrapersConfigAppliedRow) -> list[str]:
        config = row["config"]
        if config is None:
            return ["scrapers' config:", "off"]
        return [
            "scrapers' config:",
            f"cluster label {config['cluster_label']}, replica label {config['replica_label']},"
            f" failover after {config['failover_timeout_ms']} ms",
        ]

    def _said() -> str | list[str]:
        match row["kind"]:
            case "transition":
                return _transition(row)
            case "check_removed":
                return ["check removed", row["identity"]]
            case "check_defined":
                return _defined(row)
            case "operator_drop":
                return [f"operator drop of {len(row['series'])} series:", row["note"]]
            case "ttl_drop":
                return (
                    f"TTL drop of {row['count']} series (IDs {row['lowest']} to {row['highest']})"
                )
            case "retention_forced":
                return [f"retention deleted LSN [{row['start']}, {row['end']}):", row["reason"]]
            case "segment_compacted":
                return f"segment LSN [{row['start']}, {row['end']}) compacted, {row['size']} bytes"
            case "delivered":
                return _delivered(row)
            case "scraping_leader_changed":
                return [
                    f"scraping cluster {row['cluster']}:",
                    f"leader {row['previous']} → {row['leader']}",
                ]
            case "scrapers_config_applied":
                return _scrapers_config(row)
            case "check_quarantined":
                return _quarantined(row)
            case "delivery_failed":
                return _failed(row)
            case "delivery_restored":
                return "delivery restored"
            case "delivery":  # pragma: no branch (every kind is a case)
                return _delivery(row)

    said = _said()
    return [said] if isinstance(said, str) else said


def words(row: Row) -> str:
    """What the fact says, in one line."""
    return " ".join(parts(row))


def title(row: Row | Opened) -> str:
    """The row's `title`: its LSN, where it is in audit.log, its time and clock."""
    where = ""
    if "position" in row:
        where = f" · audit.log offset {row['position']['offset']} index {row['position']['index']}"
    # The moment as a moment (ISO UTC), never the epoch's milliseconds: a
    # chart marker's title said "data clock, 1734000480000 ms".
    at = row["at"]
    clock = "no time of its own" if at is None else f"{iso_time(at)} {row['clock']} clock"
    return f"LSN {row['lsn']}{where} · {clock}"
