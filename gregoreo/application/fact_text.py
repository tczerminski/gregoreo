"""A fact row (facts.py) as one line of the page: its glyph, its colour class, and
its words. Used by every list the page shows (the timeline, an episode's
facts, a check's audit), so a fact reads the same wherever it is.

Text only, unescaped: the caller escapes (fragments.py, svg.esc). A kind
not known here (a fact a later release adds, PENDING's among them) still
gets a line, its kind and LSN, rather than nothing: a page that hides a fact
it can't word would hide evidence.
"""

from collections.abc import Callable

from gregoreo.application.status_json import iso_time
from gregoreo.application.svg import STATE_GLYPHS

GLYPHS: dict[str, tuple[str, str]] = {
    "transition": ("◆", "state"),
    "check_removed": ("×", "plain"),
    "config_applied": ("▲", "plain"),
    "operator_drop": ("✂", "plain"),
    "ttl_drop": ("✂", "plain"),
    "retention_forced": ("⌛", "plain"),
    "segment_compacted": ("▣", "muted"),
    "delivered": ("✉", "plain"),
    "ha_leader_changed": ("⇄", "muted"),
    "ha_config_applied": ("⇄", "muted"),
    "check_quarantined": ("◐", "frozen"),
    "delivery_failing": ("⚠", "problem"),
    "delivery_restored": ("↺", "plain"),
    "delivery": ("✉", "plain"),
}
"""Each kind's glyph, and the class its colour comes from (shard.css): "state"
is the decision's own state colour, "frozen" and "problem" the quarantine's
and the problems' colours."""


def glyph(row: dict) -> tuple[str, str]:
    """(glyph, colour class) of a row; a transition's glyph and colour are its `to`
    state's, the same as its badge's and its strip segment's (svg.STATE_GLYPHS)."""
    found, tone = GLYPHS.get(row["kind"], ("•", "plain"))
    if tone == "state":
        return STATE_GLYPHS.get(row["to"], "•"), f"st-{row['to']}"
    return found, tone


CLOCKS: dict[str, str] = {
    "data": "data clock: the sample's own time",
    "wall": "wall clock: the writer's time when it wrote the fact",
}
"""What each clock's initial (`time_text`) stands for: the page's `title` on it."""


def time_text(at: int | None, clock: str | None) -> str:
    """A row's time, ISO, with its clock's initial (d: data, w: wall); "—" for none."""
    if at is None:
        return "—"
    return f"{iso_time(at)} {(clock or '?')[0]}"


def series_text(labels: dict) -> str:
    """Labels as a selector reads them: name{a="1",b="2"}."""
    name = labels.get("__name__", "")
    rest = ",".join(f'{key}="{value}"' for key, value in labels.items() if key != "__name__")
    return f"{name}{{{rest}}}"


def _inputs(samples: list[dict]) -> str:
    return "; ".join(f"{series_text(s['labels'])} = {s['value']}" for s in samples)


def _transition(row: dict) -> str:
    text = f"{row['identity']} {row['from'].upper()} -> {row['to'].upper()} ({row['cause']})"
    if row["inputs"]:
        text += f": {_inputs(row['inputs'])}"
    if row["drop"] is not None:
        drop = row["drop"]
        text += f": {series_text(drop['series'])} dropped ({drop['reason']}: {drop['note']})"
    return text


def _config(row: dict) -> str:
    runs = ", ".join(row["identities"]) or "nothing"
    text = f"config applied: runs {runs}"
    change = row.get("change")
    if change is not None:
        text += f"; change {change['from']} -> {change['to'] or 'none'}"
        for diff in change["difference"] or ():
            text += f"; {diff['key']}: {diff['before']} -> {diff['after']}"
            if diff["absent"] is not None:
                text += f" (absent {diff['absent']})"
        if change["note"] is not None:
            text += f"; {change['note']}"
    return text


def _delivered(row: dict) -> str:
    parts = [
        f"{d['state'].upper()} {d['identity']} to {d['recipient']} via {d['channel']}"
        f" {d['target']} (decision LSN {d['decision_lsn']}, ref {d['reference']})"
        for d in row["deliveries"]
    ]
    return f"delivered up to LSN {row['up_to']}: " + ("; ".join(parts) or "to nobody")


def _delivery(row: dict) -> str:
    """One delivery of an episode (evidence.py's `deliveries`, given the kind
    "delivery" by the page): where it went, and how often."""
    text = (
        f"{row['state'].upper()} {row['identity']} to {row['recipient']} via {row['channel']}"
        f" {row['target']} (decision LSN {row['decision_lsn']}, ref {row['reference']})"
    )
    if row["also_at"]:
        text += f", sent {1 + len(row['also_at'])} times"
    return text


def _quarantined(row: dict) -> str:
    text = f"quarantined {row['identity']} from LSN {row['failed_lsn']}: {row['error']}"
    failure = row["failure"]
    if failure is not None:
        text += f"; on {series_text(failure['labels'])} = {failure['value']}"
    return text


def _failing(row: dict) -> str:
    notification = row["notification"]
    return (
        f"delivery failing at {notification['identity']} decision LSN"
        f" {notification['lsn']}: {row['error']}"
    )


def _ha_config(row: dict) -> str:
    policy = row["config"]
    if policy is None:
        return "HA config: off"
    return (
        f"HA config: cluster label {policy['cluster_label']}, replica label"
        f" {policy['replica_label']}, failover after {policy['failover_timeout_ms']} ms"
    )


_WORDS: dict[str, Callable[[dict], str]] = {
    "transition": _transition,
    "check_removed": lambda row: f"removed {row['identity']} ({row['cause']})",
    "config_applied": _config,
    "operator_drop": lambda row: f"operator drop of {len(row['series'])} series: {row['note']}",
    "ttl_drop": lambda row: (
        f"TTL drop of {row['count']} series (IDs {row['lowest']} to {row['highest']})"
    ),
    "retention_forced": lambda row: (
        f"retention deleted LSN [{row['start']}, {row['end']}): {row['reason']}"
    ),
    "segment_compacted": lambda row: (
        f"segment LSN [{row['start']}, {row['end']}) compacted, {row['size']} bytes"
    ),
    "delivered": _delivered,
    "ha_leader_changed": lambda row: (
        f"HA {row['cluster']}: leader {row['previous']} -> {row['leader']}"
    ),
    "ha_config_applied": _ha_config,
    "check_quarantined": _quarantined,
    "delivery_failing": _failing,
    "delivery_restored": lambda row: "delivery restored",
    "delivery": _delivery,
}


def words(row: dict) -> str:
    """What the fact says, in one line."""
    found = _WORDS.get(row["kind"])
    return row["kind"] if found is None else found(row)


def title(row: dict) -> str:
    """The row's `title`: its LSN, where it is in audit.log, its time and clock."""
    where = ""
    if "position" in row:
        where = f" · audit.log offset {row['position']['offset']} index {row['position']['index']}"
    clock = "no time of its own" if row["at"] is None else f"{row['clock']} clock, {row['at']} ms"
    return f"LSN {row['lsn']}{where} · {clock}"
