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

    SAMPLE: a sample moved a series. SERIES_DROPPED: the last firing series of the alert
    was dropped. A definition is no cause: a check judges from its definition on
    (docs/adr/0089).
    """

    SAMPLE = "sample"
    SERIES_DROPPED = "series_dropped"


# Explicit codes, not the enum's order or values, as for an alert's state
# (STATE_CODE, checks/base.py): a stored notification must keep its
# meaning when a member is renamed or reordered. 1 was a definition's
# (docs/adr/0089): refused as any unknown code, and never given to another
# cause, or old bytes would read as a decision nobody made.
CAUSE_CODE = {Cause.SAMPLE: 0, Cause.SERIES_DROPPED: 2}
CODE_CAUSE = {code: cause for cause, code in CAUSE_CODE.items()}
