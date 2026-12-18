"""The two kinds every check decision is told in: where an alert stands
(`CheckState`) and what decided a move (`Cause`), each with its explicit
codes.

A leaf module: it imports nothing from the checks package, so phases.py,
decisions.py and base.py can all use these without importing each other in
a cycle. Options were keeping them in base.py (decisions.py needs them and
base.py builds decisions, so one side had to import lazily or only for
annotations) or this module.
"""

from enum import Enum


class CheckState(Enum):
    OK = "ok"
    PENDING = "pending"
    FIRING = "firing"


# Explicit codes, not the enum's order or values: renaming or reordering a
# state in code must not change what a stored snapshot means. (The log has
# its own table for its records, facts/infrastructure/event_log.py; a snapshot's
# check state is encoded here, in the domain, next to the states it holds.)
STATE_CODE = {CheckState.OK: 0, CheckState.PENDING: 1, CheckState.FIRING: 2}
CODE_STATE = {code: state for state, code in STATE_CODE.items()}


class Cause(Enum):
    """What decided an alert transition: the record at its LSN (docs/adr/0030).

    SAMPLE: a sample moved a series. CONFIG: a config announced where a new
    check's alert stands. SERIES_DROPPED: the last firing series of the
    alert was dropped.
    """

    SAMPLE = "sample"
    CONFIG = "config"
    SERIES_DROPPED = "series_dropped"


# Explicit codes for the same reason as STATE_CODE: a stored pending
# notification must keep its meaning when a member is renamed or reordered.
CAUSE_CODE = {Cause.SAMPLE: 0, Cause.CONFIG: 1, Cause.SERIES_DROPPED: 2}
CODE_CAUSE = {code: cause for cause, code in CAUSE_CODE.items()}
