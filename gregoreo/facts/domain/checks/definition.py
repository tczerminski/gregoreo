"""A check's canonical definition: the bytes `canonical` writes and `check_of` reads back.

A definition is its bytes: those that are written to the log are those that are hashed into
the check's identity. Options were the check's fields as a binary layout (a second canonical
form beside the hashed one, and a new layout for each operator), the bytes of the source file
(the log would hold spellings, and nobody could check an identity with a SHA-256 tool), or
the canonical bytes (chosen, docs/adr/0085). Cost: a JSON parser where the log is replayed,
for each definition, never per sample, and the names of the keys in each one (145 bytes for
the smallest check).

The bytes may come from outside the process and are trusted for good once they are written,
so `check_of` takes one spelling of a definition and refuses every other, and raises
`InvalidDefinition` and nothing else, whatever it is given.

`CheckDefined` is the fact that holds a definition. It may be of semantics that are not
implemented here, so it asks less of one than `check_of` does (`_name_in`). `CheckRemoved`
is the fact that ends one.
"""

import hashlib
import json
import math
from dataclasses import dataclass
from typing import NoReturn, Self, TypeIs

# The module, not its number: `check_of` reads EVALUATION_SEMANTICS when it runs, as
# `Check.definition` does, so the two never answer with different numbers.
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.check import MAX_NAME_BYTES, Check
from gregoreo.facts.domain.checks.debounce import MAX_SAMPLES, Debounce, Duration, Samples

# The limits of the check language standard (gregoreo/facts/docs/check-language.md, Section
# 12.1). Each bounds what a definition from outside may cost: the size a snapshot that holds
# every definition in force, the nesting the parser's stack, `independent_by` the key of
# each alert.
MAX_DEFINITION_BYTES = 16_384
MAX_NESTING = 32
MAX_INDEPENDENT_BY = 8
_MAX_LABEL_NAME_BYTES = 255  # of a label `independent_by` names
_MAX_MS = 2**63 - 1  # a duration is an i64 wherever it is stored

_KEYS = frozenset(
    {
        "type",
        "semantics",
        "name",
        "matcher",
        "threshold",
        "debounce",
        "resolve_debounce",
        "max_gap",
    }
)
_OPTIONAL_KEYS = frozenset({"independent_by"})  # left out when empty (Check.definition)


class InvalidDefinition(ValueError):
    """These bytes are no check's canonical definition; the text says what is wrong."""


def canonical(check: Check) -> bytes:
    """The check's definition as bytes: JSON with its keys sorted, no spaces, all ASCII.

    `Check.version` hashes what it returns. A `Check` may be a little more than a definition
    may (an empty name, `-0.0`): `check_of` of these bytes tells.
    """
    return _spelled(check.definition())


def version_of(definition: bytes) -> str:
    """The version of the check these bytes define: the first 16 hex digits of their SHA-256."""
    return hashlib.sha256(definition).hexdigest()[:16]


def check_of(definition: bytes) -> Check:
    """The check these canonical bytes define; `InvalidDefinition` for any other bytes.

    The order of the refusals is part of what it does, so of two faults the same one is
    always named: the bytes, the JSON, the keys and their types, the limits, the spelling.
    """
    # Never stricter under one semantics number: it also reads the definitions in the log
    # (`_name_in`), and one it stopped accepting would read as damage. A stricter rule is
    # asked at the way in alone (the config, later the port), or it raises
    # EVALUATION_SEMANTICS. Always raising it was the other option: every check would get a
    # new identity, its alerts closed and opened again, for a rule on label names, say.
    # Cost: a rule of the way in stands apart from these (docs/adr/0085).
    return _check_in(_members(definition), definition)


@dataclass(frozen=True, slots=True)
class CheckDefined:
    """A check was defined (docs/adr/0085): its definition, whole.

    `at` is the writer's clock, as evidence: nothing is decided from it. `check` and
    `version` are what `definition` says, or the fact is refused with a ValueError: a name
    that is not its definition's would explain an alert by a rule that did not decide it.
    """

    check: str
    version: str
    definition: bytes
    at: int

    def __post_init__(self) -> None:
        check, version = _name_in(self.definition), version_of(self.definition)
        if (self.check, self.version) != (check, version):
            raise ValueError(f"named {self.identity}, but its definition is {check}@{version}")

    @classmethod
    def of(cls, definition: bytes, at: int) -> Self:
        """The fact that holds these bytes, named by them; `InvalidDefinition` if they are
        no definition. They are parsed here for the name and once more where the fact
        checks itself, as it does however it is made. Options were a way past that check for
        this one caller, or the second parse (this). Cost: about a third of a start with the
        checks in force (8,000 of them: 1.8 to 2.1 s, and 1.2 to 1.4 s parsed once)."""
        return cls(_name_in(definition), version_of(definition), definition, at)

    @property
    def identity(self) -> str:
        return f"{self.check}@{self.version}"


@dataclass(frozen=True, slots=True)
class CheckRemoved:
    """A check was removed (docs/adr/0086): from here on its name has no definition.

    By the whole identity, never the name alone: a removal sent twice would otherwise end
    a check that somebody defined in between. Which definition it ends is its cause, the
    role `defined`: that fact's LSN, in `Recorded.context`, since one identity may be
    defined, removed and defined again. `at` is the writer's clock, as evidence.
    """

    check: str
    version: str
    at: int

    @property
    def identity(self) -> str:
        return f"{self.check}@{self.version}"


@dataclass(frozen=True, slots=True)
class Role[F]:
    """One position of a cause: the name answers give it, and the kind of fact it must cite."""

    name: str
    kind: type[F]


@dataclass(frozen=True, slots=True)
class Signature:
    """One cause a kind of fact may have (docs/adr/0067): its tag, and its roles in the order
    their LSNs have in `Recorded.context`."""

    tag: str
    roles: tuple[Role[object], ...] = ()

    @property
    def role_names(self) -> tuple[str, ...]:
        return tuple(role.name for role in self.roles)


# The signatures of the two facts, declared here once. The transition table takes them
# whole, the log's check of a cited LSN the kind their roles require, and the record's
# codec each role's name and how many roles there are. What the codec writes itself, the
# tag's code (as a drop reason's), follows this by hand.
#
# A definition that takes the place of another has a signature of its own (docs/adr/0087).
# Options were one signature with a role that may be missing (ADR 0067 fixes the roles by the
# signature, so that none can be left out without a word) or this.
CHECK_DEFINED_SIGNATURE = Signature("reported")
REPLACED = Role("replaced", CheckDefined)
CHECK_DEFINED_REPLACING = Signature("replacing", (REPLACED,))
DEFINED = Role("defined", CheckDefined)
CHECK_REMOVED_SIGNATURE = Signature("reported", (DEFINED,))


def _name_in(definition: bytes) -> str:
    """The name of the check a stored definition defines; `InvalidDefinition` if it is none.

    Of the semantics implemented, a definition is exactly what `check_of` accepts. Of any
    other number only the envelope is asked for: the canonical spelling, the limits of the
    bytes, that number and a name. It was sound when it was written, and what its other keys
    mean is that semantics' to say, so booleans and `-0.0` are read as they stand. Options
    were `check_of` alone (a release that raises EVALUATION_SEMANTICS would take every
    definition stored before it for damage, and refuse the log) or the validator of each
    number there ever was. Cost: such a definition can be shown, and never run.
    """
    members = _members(definition)
    semantics = members.get("semantics")
    if not _is_int(semantics) or semantics < 1:
        raise InvalidDefinition("'semantics' must be a whole number from 1")
    if semantics == check_module.EVALUATION_SEMANTICS:
        return _check_in(members, definition).name
    name = members.get("name")
    if not isinstance(name, str) or not 1 <= len(name.encode()) <= MAX_NAME_BYTES:
        raise InvalidDefinition(f"'name' must be a string of 1 to {MAX_NAME_BYTES} bytes of UTF-8")
    _refuse_another_spelling(members, definition)
    return name


def _is_int(value: object) -> TypeIs[int]:
    return isinstance(value, int) and not isinstance(value, bool)  # `true` is no 1


def _spelled(value: object) -> bytes:
    """The one serializer: what `canonical` writes and what every spelling is held to."""
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("ascii")


def _refuse_another_spelling(value: object, definition: bytes) -> None:
    """Written again, a definition is the bytes it came as."""
    if _spelled(value) != definition:
        raise InvalidDefinition("not the canonical spelling of this definition")


def _members(definition: bytes) -> dict[str, object]:
    """The JSON object in these bytes, within the limits of size and nesting; its keys and
    its spelling are still to be checked. The one reading of a definition's bytes."""

    def _nesting() -> int:
        """How deep the brackets go, by the standard's rule: those in a string do not count."""
        depth = deepest = 0
        in_string = False
        rest = iter(definition)
        for byte in rest:
            if in_string:
                if byte == ord("\\"):
                    next(rest, None)  # what it escapes, a quote perhaps
                elif byte == ord('"'):
                    in_string = False
            elif byte == ord('"'):
                in_string = True
            elif byte in b"{[":
                depth += 1
                deepest = max(deepest, depth)
            elif byte in b"}]":
                depth = max(depth - 1, 0)
        return deepest

    def _parsed() -> object:
        """The bytes as JSON. Python's parser takes more than JSON, and the hooks refuse it."""

        def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
            members: dict[str, object] = {}
            for key, value in pairs:
                if key in members:  # the parser would keep the last one without a word
                    raise InvalidDefinition(f"the key {key!r} is there twice")
                members[key] = value
            return members

        def _float(token: str) -> float:
            value = float(token)
            if math.isinf(value):
                raise InvalidDefinition("a number is too large for a float")
            return value

        def _int(token: str) -> int:
            # Past the floats first: int() refuses over 4,300 digits with a ValueError of
            # its own, and Check raises OverflowError on a threshold no float can hold.
            _float(token)
            return int(token)

        def _constant(token: str) -> NoReturn:
            raise InvalidDefinition(f"{token} is no JSON number")

        try:
            text = definition.decode("utf-8")
        except UnicodeDecodeError as e:
            raise InvalidDefinition(f"not UTF-8 ({e.reason} at byte {e.start})") from None
        try:
            value: object = json.loads(
                text,
                object_pairs_hook=_object,
                parse_float=_float,
                parse_int=_int,
                parse_constant=_constant,
            )
        except json.JSONDecodeError as e:
            raise InvalidDefinition(f"not JSON ({e})") from None
        try:
            # Half of a surrogate pair is the one thing a parsed string may hold that UTF-8
            # cannot. Written out at once, every string is asked, keys included.
            json.dumps(value, ensure_ascii=False).encode("utf-8")
        except UnicodeEncodeError:
            raise InvalidDefinition("a string holds a lone surrogate") from None
        return value

    # The bytes, before any parser: its recursion must not be what decides how deep is too
    # deep (RecursionError is no refusal), nor its guess what the encoding is.
    if len(definition) > MAX_DEFINITION_BYTES:
        raise InvalidDefinition(f"longer than {MAX_DEFINITION_BYTES} bytes")
    if _nesting() > MAX_NESTING:
        raise InvalidDefinition(f"nested deeper than {MAX_NESTING}")
    if definition.startswith(b"\xef\xbb\xbf"):
        raise InvalidDefinition("starts with a byte order mark")

    members = _parsed()
    if not isinstance(members, dict):
        raise InvalidDefinition("a definition is a JSON object")
    return members


def _check_in(members: dict[str, object], definition: bytes) -> Check:
    """The check `members`, read from `definition`, define, by every rule `check_of` has past
    the JSON."""

    def _debounce(key: str, value: object) -> tuple[str, int] | None:
        """A debounce's measure and number, before its limits; None for no debounce."""
        if value is None:
            return None
        if isinstance(value, dict) and len(value) == 1:
            ((measure, number),) = value.items()
            if measure in ("ms", "samples") and _is_int(number):
                return measure, number
        raise InvalidDefinition(f'{key!r} must be null, {{"ms": <int>}} or {{"samples": <int>}}')

    def _within(key: str, number: int, most: int) -> int:
        if not 1 <= number <= most:
            raise InvalidDefinition(f"{key!r} must be from 1 to {most}")
        return number

    def _guard(key: str, measured: tuple[str, int] | None) -> Debounce | None:
        if measured is None:
            return None
        measure, number = measured
        if measure == "ms":
            return Duration(_within(key, number, _MAX_MS))
        return Samples(_within(key, number, MAX_SAMPLES))

    # The keys, and the type of each.
    if unknown := sorted(members.keys() - _KEYS - _OPTIONAL_KEYS):
        raise InvalidDefinition(f"unknown key {', '.join(map(repr, unknown))}")
    if missing := sorted(_KEYS - members.keys()):
        raise InvalidDefinition(f"missing {', '.join(map(repr, missing))}")
    if members["type"] != "threshold":
        raise InvalidDefinition("'type' must be \"threshold\"")
    semantics = members["semantics"]
    if not _is_int(semantics) or semantics != check_module.EVALUATION_SEMANTICS:
        raise InvalidDefinition(
            f"'semantics' must be {check_module.EVALUATION_SEMANTICS}, the one implemented here"
        )
    name = members["name"]
    if not isinstance(name, str):
        raise InvalidDefinition("'name' must be a string")
    matcher = members["matcher"]
    if not isinstance(matcher, dict) or not all(isinstance(v, str) for v in matcher.values()):
        raise InvalidDefinition("'matcher' must be an object of strings")
    threshold = members["threshold"]
    if not (_is_int(threshold) or isinstance(threshold, float)):
        raise InvalidDefinition("'threshold' must be a number")
    debounce = _debounce("debounce", members["debounce"])
    resolve_debounce = _debounce("resolve_debounce", members["resolve_debounce"])
    max_gap = members["max_gap"]
    if not (max_gap is None or _is_int(max_gap)):
        raise InvalidDefinition("'max_gap' must be null or an integer")
    independent_by = members.get("independent_by", [])
    if not isinstance(independent_by, list) or not all(isinstance(n, str) for n in independent_by):
        raise InvalidDefinition("'independent_by' must be a list of strings")

    # The limits. Those `Check` has are its own to say: a name too long, a label's name that
    # is empty or listed twice. A new one here makes stored definitions unreadable (`check_of`).
    if not name:
        raise InvalidDefinition("'name' is empty")
    if threshold == 0 and math.copysign(1, threshold) < 0:
        # It decides as 0.0 does and hashes apart: two identities for one check.
        raise InvalidDefinition("'threshold' is a negative zero, write 0.0")
    if "independent_by" in members and not 1 <= len(independent_by) <= MAX_INDEPENDENT_BY:
        raise InvalidDefinition(
            f"'independent_by' must list 1 to {MAX_INDEPENDENT_BY} names, or be left out"
        )
    if any(len(label.encode()) > _MAX_LABEL_NAME_BYTES for label in independent_by):
        raise InvalidDefinition(
            f"a name in 'independent_by' has at most {_MAX_LABEL_NAME_BYTES} bytes of UTF-8"
        )
    try:
        check = Check(
            name,
            matcher,
            threshold,
            debounce=_guard("debounce", debounce),
            resolve_debounce=_guard("resolve_debounce", resolve_debounce),
            max_gap=None if max_gap is None else _within("max_gap", max_gap, _MAX_MS),
            independent_by=independent_by,
        )
    except ValueError as e:
        raise InvalidDefinition(str(e)) from None

    # The spelling, last.
    _refuse_another_spelling(check.definition(), definition)
    return check
