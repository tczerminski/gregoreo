# The Hypothesis profiles (ci, deep) and the rule for which one a run loads
# live in tests/hypothesis_profiles.py, where tests can import them
# (`examples`) and test them (tests/test_hypothesis_profiles.py).
from tests.hypothesis_profiles import load

load()
