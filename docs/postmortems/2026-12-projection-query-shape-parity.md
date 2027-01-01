# Bug: projection query shape parity

- Fix / issue: TXN-914 projection query repair.
- Symptom: a sum over an absent root array returned an object field's value; a scalar comparison over an array-valued field returned zero instead of `err:FOTY0012`.
- Trigger: create a `/[]` projection, then import `{"Aa":88}` or `[{"Aa":[]},{"Aa":2}]` and query that revision.
- Root cause: source admission discarded anonymous array steps, admitting a non-array document root. Separately, projection sparse-value gates correctly declined array-valued fields, but the generic vectorized predicate fallback treated those fields as missing, suppressing atomization errors.
- Why tests missed it: persisted row membership was tested across arbitrary shapes, while query parity covered mixed row kinds with scalar fields. Neither checked scalar comparison errors on container-valued fields or aggregation after replacing the source array with an object.
- Regression test: `ProjectionIndexCatalogServingTest.nonArrayAggregateUsesDocumentSemantics` and `unrepresentablePredicatePreservesDocumentError`, through document, automatic and explicit-executor execution. Both reproduce before the repair.
- Lesson: check both source membership and field-value error semantics at optimized route admission; a projection decline must reach an evaluator that preserves the document outcome. See [lesson fragment](../lessons.d/projection-query-shape-parity.md), collected into [LESSONS.md](../LESSONS.md).

## Mixed-array oracle correction

The mixed-array parity regression used `createWithJsonStore` for its expected results,
which automatically selected vectorized execution. Dropped scalar rows or leaked nested
fields could therefore agree on both sides. Both the initial covered-row expectation and
each historical result or error now come from `createWithJsonStoreWithoutAutoWiring`,
while the compared queries retain their explicit executors. The existing TXN-914 fixture
checks emitted values and errors against document execution across the edit boundary,
independently of the descriptor row-count assertion.

## Focused verification

The two new regressions failed before the repair (exit 1): automatic routing returned `88`
instead of `0`, and `0` instead of `err:FOTY0012`. After the repair both passed (exit 0),
including explicit-executor execution. The final focused run passed 28 tests (exit 0): the
three selected catalog-serving tests, `AbsentSourcePathAggregateTest`,
`ProjectionIndexWtxServingTest`, `NotEqualNullGateTest`, `ProjectionQueryWorkBudgetTest` and
`ProjectionLoadPinnedPageBudgetTest`. No work bound was changed.

The regression selector for the standard Gradle test task is:

```sh
./gradlew --no-daemon :sirix-query:test \
  --tests 'io.sirix.query.ProjectionIndexCatalogServingTest.nonArrayAggregateUsesDocumentSemantics' \
  --tests 'io.sirix.query.ProjectionIndexCatalogServingTest.unrepresentablePredicatePreservesDocumentError'
```

Local execution used a disposable isolated Gradle Test task with those selectors and the
standard task's runtime flags; Error Prone was disabled to keep this test phase free of
static analysis. `regionPredicatedAggregateAllocationTest` completed with its single test
skipped by the existing QRY landing gate. No allocation or timing verdict is claimed.
Mutation testing and broad regression remain CI responsibilities; no local PIT job ran.

The repair aligns with the vision's exact-answer and revision-specific derived-state rules:
unsupported scalar atomization reaches document execution, and the root-kind cache is scoped
to one immutable revision. Live writers follow the
[state-scoped root-check contract in TXN-914](../../spec/TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance).
There is no new configuration default or persisted format. Admission adds no per-row allocation.
