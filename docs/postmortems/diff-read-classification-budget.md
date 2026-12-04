# Bug: collapsed diff budgets conflated classification and rendering

- Fix / issue: review R2 and REST-303 / REST-309.3.
- Symptom: the original wording prohibited reads needed to establish complete endpoint
  counts when a cap or group hid edits, or when recorded edits had no net effect.
- Trigger: cap an edited tree at its root, group six edited branches under a budget of
  four, or update a nested value and restore it before the endpoint revision.
- Root cause: response shape was used as a restriction on all reads, conflating the
  work needed to classify endpoints with extra work solely for sizing or serialization.
  The original observation contract could not distinguish these purposes.
- Why tests missed it: the collapsed-subtree work fixture changed a different sibling;
  it never hid real edits or reverted edits beneath the collapsed record.
- Regression test: `DiffReadWorkBudgetTest.cappedAndGroupedEditsKeepClassificationWithinWorkBounds`
  and `netZeroHistoryAllowsOnlyClassificationBelowUnchangedCollapse` derive their
  endpoint totals, lower bounds and work limits from the amended REST-303/304/306/309.
  They exercise real HTTP requests and the observation binding for all three sources,
  both storage backends and every valid hash/count configuration. The existing
  unrelated-subtree, unchanged-size and ordered-pruning assertions remain intact.
  Tests remain behind the existing feature switch until the implementation and real
  observation binding land; no runtime conformance claim is made here.
  Focused compilation succeeded. The test report discovered all six budget methods
  and skipped all six with zero failures or errors; the filtered execution consequently
  reported no tests. Runtime assertions await the feature and observation binding.
- Lesson: distinguish necessary classification from rendering work when the response
  collapses records, and retain an independently checked total-work budget.
  See [LESSONS.md](../LESSONS.md).

## Direct-list correction (REST-303/304/309)

The earlier clarification still omitted necessary immediate-child count recovery and direct
sibling comparisons. The tests always used stored child counts and did not scope a primitive
inside a reordered array or undo structural candidates between nonconsecutive endpoints.
Consequently their zero `P`/`C` examples could not detect the missing allowances or constrain
how those allowances were spent. The original author-supplied spec-only commit was applied
unchanged with `git am` after verifying its supplied SHA-256; tests were derived afterward.

`omittedChildCountsRecoverOnlyDirectLists` enumerates both revisions independently, checks exact
old/new widths (including unequal endpoints), varies deep sizes with direct widths fixed, and
isolates count-recovery work when widths change. `primitiveInWideReorderUsesOnlyNecessaryAncestorLists`
uses REST-302's `[a,b] -> [b,a]` tie oracle at both primitive sides, compares the full read,
and forbids sibling-descendant visits. `undoneStructuralCandidatesDoNotTraverseSiblingSubtrees`
checks identical endpoint lists, zero entries and direct-only order work. All retain backend,
source, stored-count and evidence controls and the revised clause 2/4 formulas. Existing
zero-allowance tests remain and now reject order scans of value-only recorded histories.

The focused baseline exited zero with planned suites skipped: the reproduced defect was absent
specification and conformance coverage, not an observed product failure. The post-change focused
Gradle check compiles and discovers the nine budget methods, all gated, and runs the existing
byte-compatibility check. The deterministic Python harness passes six tests. Commands:

```sh
./gradlew --no-daemon -Pkotlin.compiler.execution.strategy=in-process :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.DiffRead*' --tests 'io.sirix.budget.DiffReadWorkBudgetTest' --tests 'io.sirix.rest.AuthNegativeTest'
python3 -m unittest discover -s bundles/sirix-query/bench/common -p test_diff_read_benchmark.py -v
```

Acceptance is **test-authoring-only**. The feature and rename-specific gates remain; no production
logic changed, so no production mutation target changed. Feature behavior and timed acceptance
remain unverified pending implementation and its real observation adapter. The outer executor
must preserve this acceptance scope in the PR description.

## Vision check

Contract class: restore (the authorized specification clarification).

| Rule of the vision | Verdict | Evidence from the diff |
| --- | --- | --- |
| The advantages to protect | aligns | Only specification and conformance observations change; revision access is unchanged. |
| History is the data model | aligns | Net-zero fixtures compare immutable endpoints, including intermediate edits. |
| Speed is part of correctness | aligns | Clauses 1/2/4, unrelated-subtree and ordered-pruning controls remain; rendering traversal is forbidden. |
| A fast answer is the same answer | aligns | All sources must return the same independently specified counts and shapes. |
| The specification decides behaviour | aligns | The exact authorized specification commit precedes its derived tests; the existing feature switch remains. |
| One format, one route | aligns | No production paths, settings or persisted formats change. |
| A library first | aligns | Changes are confined to conformance tests and documentation. |
| Scope | aligns | Changes address classification versus rendering of collapsed diff records. |
