"""The Hypothesis profiles of the suite, and which one a run loads (tests/conftest.py).

Three: Hypothesis' default (local runs: random, with the example database);
`ci`, loaded on the CI variable; and `deep`, loaded by `GREGOREO_HYPOTHESIS=deep`,
which the final review, the pre-PR gate and the nightly CI run
(.github/workflows/nightly.yml) use:

    GREGOREO_HYPOTHESIS=deep uv run pytest -q -n logical --dist worksteal

Why a deep profile at all. The fast gate runs every machine at a few dozen
examples so that it stays a gate people run before each commit; a rare
interleaving (a refold that races a compaction, found at 300 examples, not
at 25) can slip past it. The deep run is the same tests with more examples,
paid once per branch and once a night instead of once per commit. Options
were raising every machine's count (a gate nobody waits for), a nightly job
only (a rare failure found a day after the commit that caused it, never
before a merge), or this profile, selected by an environment variable so the
command is the same everywhere: the nightly job sets it too.

Why `examples(n)` besides the profile: a test that sets `max_examples` itself
(most machines do, to keep the fast gate fast) wins over any profile, so the
deep profile alone would leave exactly the machines it is for at their fast
count. A test that wants to deepen says `max_examples=examples(25)`: 25 in
the fast gate, `DEEP_EXAMPLES` or more in the deep run.
"""

import os
from collections.abc import Mapping

from hypothesis import settings

ENV = "GREGOREO_HYPOTHESIS"
"""The variable that names the profile to load; unset or empty: the default rule."""

DEEP = "deep"
DEEP_EXAMPLES = 300
"""Examples per test in the deep run, at least."""

# CI enforces 100% branch coverage (docs/adr/0024), and some branches are
# reached only by inputs Hypothesis has to find. Random, a run could miss
# one and fail the gate on a change that touched nothing near it; so CI
# derandomizes: the same examples on every run, a coverage result that
# only changes when the code or the tests do. Locally the runs stay
# random (the default profile), which is where new inputs are explored,
# and the example database replays any failure found there.
#
# Options were: rely on Hypothesis' built-in "ci" profile, which it loads
# by itself when it recognises a CI environment (implicit, and tied to its
# list of CI variables), pass `--hypothesis-profile` in the workflow (the
# choice then lives far from the tests, and a local `CI=1 pytest` can't
# reproduce it), or register and load the profile here on the CI variable
# every CI service sets (this). No database in CI: a fresh runner has none
# to replay, and derandomized examples need none.
settings.register_profile(
    "ci",
    derandomize=True,
    database=None,
    deadline=None,  # shared runners stall; a slow example isn't a failing one
    print_blob=True,  # a failure in CI can be reproduced locally from the log
)

# Random, not derandomized: the deep run is where new inputs are explored,
# and the example database keeps any failure it finds for the fast gate's
# next runs to replay. Said, not left to the default: on a CI runner
# Hypothesis loads its own derandomized CI profile before this module runs,
# and a profile that does not say `derandomize` inherits it, so the nightly
# deep run repeated the same 300 inputs every night. No deadline: at 300
# examples a machine meets slow steps (a refold, a cold decode) that are not
# failures.
settings.register_profile(
    DEEP,
    derandomize=False,
    max_examples=DEEP_EXAMPLES,
    deadline=None,
    print_blob=True,
)

PROFILES = ("ci", DEEP)


def profile_for(environ: Mapping[str, str]) -> str | None:
    """The profile a run with `environ` loads: the one `GREGOREO_HYPOTHESIS`
    names, else `ci` when `CI` is set, else None (Hypothesis' default).

    An unknown name is refused (ValueError), never ignored: a typo in the
    pre-PR gate's command must not quietly run the fast gate and pass.
    `GREGOREO_HYPOTHESIS` wins over `CI`: it is the explicit choice.
    """
    named = environ.get(ENV, "")
    if named:
        if named not in PROFILES:
            raise ValueError(f"{ENV}={named!r}: not a profile; one of {', '.join(PROFILES)}")
        return named
    return "ci" if environ.get("CI") else None


def load(environ: Mapping[str, str] = os.environ) -> str | None:
    """Load the profile `profile_for(environ)` names, if any; its name."""
    name = profile_for(environ)
    if name is not None:
        settings.load_profile(name)
    return name


def examples(fast: int) -> int:
    """`max_examples` for a test that sets its own: `fast` in the fast gate, and
    at least `DEEP_EXAMPLES` while the deep profile is loaded."""
    if settings.get_current_profile_name() == DEEP:
        return max(fast, DEEP_EXAMPLES)
    return fast
