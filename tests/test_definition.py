"""A check's canonical definition: the bytes `canonical` writes and `check_of` accepts.

The bytes `check_of` accepts are written to the log for good and hashed into the check's
identity, and they come from outside the process. So it accepts one spelling of a
definition and nothing else, raises `InvalidDefinition` and nothing else, and is compared
with a judge that shares no code and no method with it (tests/definition_reference.py).
"""

import hashlib
import re
from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import event, given, settings

from bench.rules import make_rules
from bench.workload import Workload
from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check, Debounce, Duration, Samples
from gregoreo.ingest.application.config import load_config
from tests.check_facts import (
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    ESCAPED_IDENTITY,
    EVERY_KEY,
    EVERY_KEY_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definition_reference import Undecided, is_definition, is_stored
from tests.drawn_definitions import (
    ACCEPTED,
    CASES,
    KEYS,
    REFUSED,
    SECOND_SPELLINGS,
    SOUND,
    STRUCTURE,
    TOKENS,
    Drawn,
    hostile_definitions,
    nested,
    up_of_size,
    up_with,
    written,
)
from tests.hypothesis_profiles import examples

FIXTURES = Path(__file__).parent / "fixtures"


def canonical(check: Check) -> bytes:
    from gregoreo.facts.domain.checks.definition import canonical

    return canonical(check)


def check_of(data: bytes) -> Check:
    from gregoreo.facts.domain.checks.definition import check_of

    return check_of(data)


def refusal(data: bytes) -> str:
    """What `check_of` refuses these bytes with. The text is for whoever sent them, so it
    must be one that can be sent: half of a surrogate pair in it could not."""
    from gregoreo.facts.domain.checks.definition import InvalidDefinition

    with pytest.raises(InvalidDefinition) as refused:
        check_of(data)
    assert isinstance(refused.value, ValueError)
    text = str(refused.value)
    text.encode("utf-8")
    return text


def accepted(data: bytes) -> bool:
    """Whether `check_of` takes these bytes. What it takes is written back as it was, and
    its version is the hash of just these bytes."""
    from gregoreo.facts.domain.checks.definition import InvalidDefinition

    try:
        check = check_of(data)
    except InvalidDefinition:
        return False
    assert canonical(check) == data
    assert check.version == hashlib.sha256(data).hexdigest()[:16]
    return True


# --- the bytes ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("check", "data", "size", "identity"),
    [
        (Check("up", {"__name__": "up"}, 0.5), UP, 145, UP_IDENTITY),
        (
            Check("cpu_high", {"job": "api"}, 90, debounce=Duration(10_000)),
            CPU_90,
            156,
            CPU_90_IDENTITY,
        ),
        (
            Check("cpu_high", {"job": "api"}, 80, debounce=Duration(10_000)),
            CPU_80,
            156,
            CPU_80_IDENTITY,
        ),
        (
            Check(
                "cpu_high",
                {"job": "api", "__name__": "cpu"},
                -2.5e-7,
                debounce=Duration(30_000),
                resolve_debounce=Samples(3),
                max_gap=60_000,
                independent_by=("cluster", "az"),
            ),
            EVERY_KEY,
            221,
            EVERY_KEY_IDENTITY,
        ),
        (Check("\u00e9\U0001f600", {"job": '"\\\n\0\x7f'}, 0.5), ESCAPED, 172, ESCAPED_IDENTITY),
    ],
    ids=["up", "cpu 90", "cpu 80", "every key", "escaped"],
)
def test_the_canonical_bytes_are_the_ones_hashed(
    check: Check, data: bytes, size: int, identity: str
) -> None:
    assert canonical(check) == data
    assert len(data) == size
    assert check.identity == identity


def _guard(measured: tuple[str, int] | None) -> Debounce | None:
    if measured is None:
        return None
    measure, number = measured
    return Duration(number) if measure == "ms" else Samples(number)


@settings(max_examples=examples(200))
@given(SOUND)
def test_a_check_is_written_as_the_definition_it_was_built_from(drawn: Drawn) -> None:
    check = Check(
        drawn.name,
        drawn.matcher,
        drawn.threshold,
        debounce=_guard(drawn.debounce),
        resolve_debounce=_guard(drawn.resolve_debounce),
        max_gap=drawn.max_gap,
        independent_by=drawn.independent_by[::-1],
    )
    data = written(drawn.members())
    assert canonical(check) == data
    assert is_definition(data)
    back = check_of(data)
    assert back.identity == check.identity
    assert back.definition() == check.definition()


# --- a definition builds its check ----------------------------------------------------


@pytest.mark.parametrize(
    ("data", "identity"),
    [
        (UP, UP_IDENTITY),
        (CPU_90, CPU_90_IDENTITY),
        (CPU_80, CPU_80_IDENTITY),
        (EVERY_KEY, EVERY_KEY_IDENTITY),
        (ESCAPED, ESCAPED_IDENTITY),
    ],
    ids=["up", "cpu 90", "cpu 80", "every key", "escaped"],
)
def test_a_definition_builds_the_check_it_names(data: bytes, identity: str) -> None:
    check = check_of(data)
    assert check.identity == identity
    assert canonical(check) == data


def test_a_check_has_each_guard_its_definition_gives() -> None:
    up = check_of(UP)
    assert (up.name, up.threshold) == ("up", 0.5)
    assert (up.debounce, up.resolve_debounce, up.max_gap) == (None, None, None)
    assert up.independent_by == ()
    assert up.observes(Labels.of({"__name__": "up"}))
    assert not up.observes(Labels.of({"__name__": "down"}))

    every = check_of(EVERY_KEY)
    assert (every.name, every.threshold) == ("cpu_high", -0.00000025)
    assert every.debounce == Duration(30_000)
    assert every.resolve_debounce == Samples(3)
    assert every.max_gap == 60_000
    assert every.independent_by == ("az", "cluster")
    assert every.observes(Labels.of({"__name__": "cpu", "job": "api", "az": "a"}))
    assert not every.observes(Labels.of({"__name__": "cpu"}))

    escaped = check_of(ESCAPED)
    assert escaped.name == "\u00e9\U0001f600"
    assert escaped.observes(Labels.of({"job": '"\\\n\0\x7f'}))


@pytest.mark.parametrize("case", ACCEPTED)
def test_the_edges_are_definitions(case: str) -> None:
    assert accepted(ACCEPTED[case])


def test_the_limits_are_the_ones_the_edges_stand_at() -> None:
    assert len(ACCEPTED["exactly 16,384 bytes"]) == 16_384
    assert len(REFUSED["16,385 bytes"][0]) == 16_385
    assert len(check_of(ACCEPTED["a name of 255 bytes"]).name.encode()) == 255
    assert len(check_of(ACCEPTED["a name of 255 bytes, in pairs"]).name.encode()) == 255


# --- what is refused, and with what words ---------------------------------------------


@pytest.mark.parametrize("case", REFUSED)
def test_bytes_that_are_no_definition_are_refused(case: str) -> None:
    data, named = REFUSED[case]
    text = refusal(data)
    assert re.search(named, text), text


def test_every_key_too_many_and_every_key_missing_is_named() -> None:
    # Whoever wrote the definition mends it in one go, not one key at a time.
    unknown = refusal(up_with(zone=b"1", abc=b"2", kind=b"3"))
    assert re.search("unknown.*'abc'.*'kind'.*'zone'", unknown), unknown
    missing = refusal(up_with(threshold=None, max_gap=None, name=None))
    assert re.search("missing.*'max_gap'.*'name'.*'threshold'", missing), missing


@pytest.mark.parametrize("case", SECOND_SPELLINGS)
def test_a_second_spelling_is_refused(case: str) -> None:
    assert "canonical" in refusal(SECOND_SPELLINGS[case])


@pytest.mark.parametrize(
    ("data", "named"),
    [
        (b"[" * 16_385, r"16[,_]?384"),
        (b"\xff" * 16_385, r"16[,_]?384"),
        (b"\xef\xbb\xbf" + b"[" * 33, "nested"),
        (b"[" * 33 + b"\xff", "nested"),
        (b"\xef\xbb\xbf\xff", "byte order mark|UTF-8"),
        (up_with(type=b'"n_of_m"', name=b'"a","name":"b"'), "twice"),
        (up_with(type=b'"n_of_m"', name=b"1e999"), "too large"),
        (up_with(semantics=b"2", threshold=b"-0.0"), "semantics"),
        (up_with(semantics=b"2", name=b'""'), "semantics"),
        (up_with(threshold=b'"x"', name=b'""'), "threshold"),
        (up_with(name=b'""') + b"\n", "name"),
        (up_with(threshold=b"-0.0", max_gap=b" null"), "threshold"),
    ],
    ids=[
        "size, then nesting",
        "size, then text",
        "nesting, then a mark",
        "nesting, then text",
        "a mark and no UTF-8",
        "a key twice, then the type",
        "a number, then the type",
        "semantics, then the threshold",
        "semantics, then the name",
        "a type, then a limit",
        "a limit, then the spelling",
        "a negative zero, then the spelling",
    ],
)
def test_of_two_faults_the_first_that_is_looked_for_is_named(data: bytes, named: str) -> None:
    text = refusal(data)
    assert re.search(named, text), text


def test_nesting_is_counted_before_any_parser_meets_it() -> None:
    # 32 levels are for the parser and the keys to judge, 33 are not. Python's parser
    # raises RecursionError on enough of them, which is no refusal.
    assert "nested" not in refusal(nested(32))
    assert "nested" not in refusal(b"[" * 32)
    assert "nested" in refusal(nested(33))
    assert "nested" in refusal(b"[" * 16_384)


def test_the_semantics_a_definition_must_have_are_the_release_s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A release that decides otherwise edits this number, and then writes and takes
    # definitions of its own number alone.
    from gregoreo.facts.domain.checks import check

    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 2)
    assert "semantics" in refusal(UP)
    assert accepted(up_with(semantics=b"2"))


@pytest.mark.parametrize(
    ("check", "named"),
    [
        (Check("", {}, 0.5), "name"),
        (Check("up", {}, -0.0), "threshold"),
        (Check("up", {}, 0.5, independent_by=[f"n{n}" for n in range(9)]), "independent_by"),
        (Check("up", {}, 0.5, independent_by=["n" * 256]), "independent_by"),
        (Check("up", {"job": "\ud800"}, 0.5), "surrogate"),
        (Check("up", {"job": "x" * 16_384}, 0.5), r"16[,_]?384"),
        (Check("up", {}, 0.5, max_gap=2**63), "max_gap"),
        (Check("up", {}, 0.5, debounce=Duration(2**63)), "debounce"),
    ],
    ids=[
        "an empty name",
        "a negative zero",
        "nine names",
        "a long name",
        "half a pair",
        "too long",
        "max_gap 2^63",
        "a debounce of 2^63 ms",
    ],
)
def test_a_check_built_in_code_may_be_no_definition(check: Check, named: str) -> None:
    # `Check` takes a little more than the log may hold. Its bytes tell, before a write.
    text = refusal(canonical(check))
    assert re.search(named, text), text


# --- against the reference ------------------------------------------------------------


@pytest.mark.parametrize("case", CASES)
def test_the_reference_judges_each_case_as_the_tables_do(case: str) -> None:
    # The judge is judged by the tables, written by hand, before it judges anything.
    assert is_definition(CASES[case]) == (case not in REFUSED and case not in SECOND_SPELLINGS)


def _tokens_for_every_key() -> Iterator[bytes]:
    for key in KEYS:
        for token in TOKENS:
            yield up_with(**{key: token})


def _damaged(data: bytes) -> Iterator[bytes]:
    """`data` cut at every byte, with every bit flipped, and with each byte gone, twice,
    or behind one that means something to a parser."""
    for at in range(len(data)):
        yield data[:at]
        yield data[:at] + data[at + 1 :]
        yield data[: at + 1] + data[at:]
        for bit in range(8):
            yield data[:at] + bytes([data[at] ^ 1 << bit]) + data[at + 1 :]
        for more in STRUCTURE:
            yield data[:at] + bytes([more]) + data[at:]


def test_every_token_under_every_key_is_judged_as_the_reference_judges() -> None:
    judged = {data: accepted(data) for data in _tokens_for_every_key()}
    assert [d for d, taken in judged.items() if taken != is_definition(d)] == []
    assert {True, False} == set(judged.values())


@pytest.mark.parametrize("data", [UP, EVERY_KEY, ESCAPED], ids=["up", "every key", "escaped"])
def test_damage_anywhere_is_refused_or_another_definition(data: bytes) -> None:
    judged = {damaged: accepted(damaged) for damaged in _damaged(data) if damaged != data}
    assert [d for d, taken in judged.items() if taken != is_definition(d)] == []
    # Some damage gives another definition (a letter of a name): the sweep sees both.
    assert {True, False} == set(judged.values())


@pytest.mark.parametrize("size", [16_383, 16_384, 16_385, 16_386])
def test_the_size_is_judged_as_the_reference_judges(size: int) -> None:
    data = up_of_size(size)
    assert len(data) == size
    assert accepted(data) == is_definition(data) == (size <= 16_384)


@settings(max_examples=examples(500))
@given(hostile_definitions())
def test_the_validator_agrees_with_the_reference(drawn: tuple[str, bytes]) -> None:
    fault, data = drawn
    taken = accepted(data)
    event(f"{fault}: {'accepted' if taken else 'refused'}")
    assert taken == is_definition(data)


# --- what a config loads --------------------------------------------------------------


def test_what_a_config_loads_ingest_accepts() -> None:
    checks = load_config(FIXTURES / "before-deliver-reported" / "config").checks
    assert [check.name for check in checks] == ["hot"]
    for check in checks:
        assert isinstance(check, Check)
        assert check_of(canonical(check)).identity == check.identity


def test_what_the_benchmarks_run_ingest_accepts() -> None:
    rules = make_rules(Workload.generate("mixed", 1_000, 60, seed=1), 200)
    checks = [rule.check for rule in rules]
    assert len(checks) == 200
    assert [check_of(canonical(check)).identity for check in checks] == [
        check.identity for check in checks
    ]


# --- the judge of a stored definition ---------------------------------------------------


@pytest.mark.parametrize("case", CASES)
def test_the_judge_of_a_stored_one_judges_semantics_1_as_the_tables_do(case: str) -> None:
    data = CASES[case]
    if data == up_with(semantics=b"2"):  # refused on the way in, read where it is stored
        assert is_stored(data)
        return
    try:
        stored = is_stored(data)
    except Undecided:
        stored = False
    assert stored == (case not in REFUSED and case not in SECOND_SPELLINGS)
