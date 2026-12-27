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

from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.checks.definition import CheckDefined, check_of


class OtherSemantics(dict[str, object]):
    """A definition of a semantics number that is not implemented here: its keys may hold
    anything.

    A class of its own, so that which of the two a definition is gets decided once, where the
    fact is read (`definition_in`), and the type says it from then on. Options were one type
    for both and a cast once the number was compared (a claim that no checker holds), or
    this. A dict, so it is JSON as a `Check.Definition` is."""


type ParsedDefinition = Check.Definition | OtherSemantics
"""A stored definition, parsed into its keys and values: a check's, or those of other
semantics. The stored definition itself is the bytes in the `CheckDefined`."""


def definition_in(defined: CheckDefined) -> ParsedDefinition:
    """The fact's stored definition, parsed: with a check file's order of keys (`Check.definition`)
    when it is interpreted here, else its JSON as it is stored, the keys sorted."""
    members: dict[str, object] = json.loads(defined.definition)
    # Read when it runs, as `check_of` does, so the two never answer with different numbers.
    if members["semantics"] != check_module.EVALUATION_SEMANTICS:
        return OtherSemantics(members)
    return check_of(defined.definition).definition()


def not_recorded(identity: str) -> str:
    """What a reader is told in the place of a definition that no fact holds."""
    return f"definition not recorded: the audit holds none for {identity}"


def why_not_interpreted(definition: ParsedDefinition) -> str | None:
    """Why the definition is shown and not interpreted, in words; None when it is interpreted."""
    if not isinstance(definition, OtherSemantics):
        return None
    return (
        f"the definition is of semantics {definition['semantics']}, shown as stored and not"
        f" interpreted (semantics {check_module.EVALUATION_SEMANTICS} is implemented here)"
    )


def interpreted(definition: ParsedDefinition | None) -> Check.Definition | None:
    """The definition when its keys mean what they mean here; None when they do not, or when
    none is recorded."""
    return None if isinstance(definition, OtherSemantics) else definition
