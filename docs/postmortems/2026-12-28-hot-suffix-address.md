# HOT suffix-address arithmetic rejected by Sonar

- Fix / issue: PR #1730, Sonar rule `java:S2184`.
- Symptom: both Sonar checks failed the new-code reliability gate (rating B).
- Trigger: the general raw-leaf search passed `offset + Short.BYTES` to a long-address load.
- Root cause: Java performed the addition as int before widening the result. Slot offsets
  come from a char directory, so valid pages cannot overflow here; this was a static-analysis
  failure, not a reproduced lookup error. Widen an operand, including sibling suffix-start
  calculations used by candidate checks, comparisons and key readers.
- Why tests missed it: behavior tests cannot distinguish these expressions for valid u16 offsets.
- Verification: existing `HOTNavigationPropertyTest` uses unsigned byte-array ordering as its
  oracle; `HOTLeafPageRoutingIndexWorkTest` bounds search work. These remain applicable to
  both expressions; no failing-before runtime regression is claimed. The Sonar quality gate
  is the consumer that rejected the original expression and must be rerun by CI.
  A local PIT run restricted to the five corrected arithmetic sites killed all five mutants
  with existing lookup, key-word and incremental-insert tests (no survivors or uncovered mutants).
- Lesson: widen an operand before address arithmetic, rather than relying on conversion at
  the memory-access call; see [the lesson fragment](../lessons.d/hot-suffix-address.md).
