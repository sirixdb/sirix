# Bug: allocation checker omitted key-width identity

- Fix / issue: review R1; the HOT leaf allocation gate's documented `keyBytes=1,9` cohorts.
- Symptom: a valid two-cohort JMH result was rejected as duplicate fixtures, while RAW
  one-byte keys could be compared with ENCODED nine-byte keys and incorrectly pass.
- Trigger: equal benchmark/content pairs with different `keyBytes` parameter values.
- Root cause: the benchmark gained a key-width dimension, but the consumer retained a
  two-field fixture identity. Duplicate detection, arm matching, coverage and labels all
  inherited that incomplete identity.
- Why tests missed it: no executable checker regression covered the documented width matrix.
- Regression test: `bundles/sirix-benchmarks/scripts/test_check_hot_leaf_allocation.py`
  invokes the checker CLI with synthetic JMH JSON. The independent oracle is the gate guide's
  two methods × two contents × two widths contract, with fixed allocation samples. The tests
  require complete matching cohorts, reject missing/mismatched widths and genuine duplicates,
  and identify a packed-only allocation regression without widening the existing noise limit.
  Run `python3 -m unittest discover -s bundles/sirix-benchmarks/scripts -p test_check_hot_leaf_allocation.py`.
- Verification: all seven CLI regression tests passed. The same suite against the original
  checker from HEAD produced 14 failing cases and no test errors, including rejection of
  complete two-width evidence and acceptance of mismatched arms. Original-run evidence is
  `build/review-allocation-cohorts/original-results.txt`. No benchmarks were run.
- Vision check: preserves the engine's allocation-cost contract by comparing equivalent workloads;
  production behavior, defaults and allocation bounds are unchanged.
- Lesson: propagate every benchmark cohort dimension through its result consumer's identity,
  matching, coverage and diagnostics. See the
  [lesson fragment](../lessons.d/hot-leaf-allocation-cohort-identity.md) and [LESSONS.md](../LESSONS.md).
