"""A check whose alerts have groups that fill a record of the log.

A check groups by 8 labels at most (docs/adr/0085), which come to some 4 KB, so no config
leads to a name or a decision that a record has no room for. The log refuses one all the
same, and what it does then is tested with this check: it groups by every label it is
given, and its definition, which `ingest` records, tells the first 8.
"""

from typing import override

from gregoreo.facts.domain.checks import Check


class WideCheck(Check):
    @override
    def definition(self) -> Check.Definition:
        definition = super().definition()
        definition["independent_by"] = definition["independent_by"][:8]
        return definition
