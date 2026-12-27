"""What decided an alert's move (`Cause`), with its explicit codes. (Where
an alert stands is `Alert.State`, in checks/base.py, nested in the class
whose state it is.)

A leaf module: it imports nothing from the checks package, so phases.py,
decisions.py and base.py can all use it without importing each other in
a cycle. Options were keeping it in base.py (decisions.py needs it and
base.py builds decisions, so one side had to import lazily or only for
annotations) or this module.
"""

from enum import Enum


class Cause(Enum):
    """What decided an alert transition: the record at its LSN (docs/adr/0030).

    SAMPLE: a sample moved a series. CHECK_DEFINED: a definition announced where the
    alert of a check stands; no store decides that any more, as a check judges from its
    definition on (docs/adr/0089). SERIES_DROPPED: the last firing series of the alert was
    dropped.
    """

    SAMPLE = "sample"
    CHECK_DEFINED = "check_defined"
    SERIES_DROPPED = "series_dropped"


# Explicit codes, not the enum's order or values, as for an alert's state
# (STATE_CODE, checks/base.py): a stored notification must keep its
# meaning when a member is renamed or reordered.
CAUSE_CODE = {Cause.SAMPLE: 0, Cause.CHECK_DEFINED: 1, Cause.SERIES_DROPPED: 2}
CODE_CAUSE = {code: cause for cause, code in CAUSE_CODE.items()}
