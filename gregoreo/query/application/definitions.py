"""A check's definition as a reader has it: each one the log holds is shown, and only one of
the semantics implemented here is interpreted (docs/adr/0085).

The audit is never deleted, so it holds the definitions of every release there was, and of a
later one after a step back. Of a definition of another semantics number only the name and
the number are known. Its other keys may look like this release's and mean something else
(a threshold that fires below), so whatever is derived from a definition, a rule, a
threshold beside a value, a chart's line or series, a diagram, is derived from `interpreted`.
Options were to call such a definition "not recorded" (it is recorded, and its text is
evidence), to interpret the keys that look familiar (an alert explained by a rule that may
not have decided it), or this. Cost: a page of an alert from before a raised number has its
facts and samples, and no rule.
"""

import json
from typing import cast

from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.checks.definition import CheckDefined, check_of

type StoredDefinition = Check.Definition | dict[str, object]
"""A definition's keys and values: a check's, or of other semantics, whose keys may hold
anything. `interpreted` tells the two apart."""


def definition_in(defined: CheckDefined) -> StoredDefinition:
    """The definition in the fact: with a check file's order of keys (`Check.definition`)
    when it is interpreted here, else its JSON as it is stored, the keys sorted."""
    members: dict[str, object] = json.loads(defined.definition)
    if why_not_interpreted(members) is not None:
        return members
    return check_of(defined.definition).definition()


def why_not_interpreted(definition: StoredDefinition) -> str | None:
    """Why the definition is shown and not interpreted, in words; None when it is interpreted.

    Every definition in the log has its number. One built by hand may leave it out, and is
    then taken for one of the semantics implemented here."""
    # Read when it runs, as `check_of` does, so the two never answer with different numbers.
    implemented = check_module.EVALUATION_SEMANTICS
    semantics = definition.get("semantics", implemented)
    if semantics == implemented:
        return None
    return (
        f"the definition is of semantics {semantics}, shown as stored and not interpreted"
        f" (semantics {implemented} is implemented here)"
    )


def interpreted(definition: StoredDefinition | None) -> Check.Definition | None:
    """The definition when its keys mean what they mean here; None when they do not, or when
    none is recorded."""
    if definition is None or why_not_interpreted(definition) is not None:
        return None
    # `check_of` took these bytes (`definition_in`), which is what the type says.
    return cast(Check.Definition, definition)
