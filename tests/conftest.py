import os

from hypothesis import settings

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
if os.environ.get("CI"):
    settings.load_profile("ci")
