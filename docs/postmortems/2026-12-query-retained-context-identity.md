# Bugs: displaced temporal identity and empty snapshot contexts

## Retained temporal items

- Fix / issue: review finding `temporal-range-captures-displaced-cursor`; QRY-801.
- Symptom: navigating a retained object after reading one of its fields followed the field's
  history. Arrays, slices and object key/value views could similarly follow an element.
- Trigger: read an object at revision 1, retain it, read its age field, then navigate the object
  with future or all-times under a revision pin.
- Root cause: bounding prefetch at the axis correctly removed the result filter, but constructing
  the axis bypassed structural items' repositioning methods. The shared positionedTrx helper
  returned a shared reader whose position did not necessarily identify the retained item.
- Correction: reposition that existing reader using the item's stored key in the shared helper,
  before any axis captures it. No reader, guard object or per-result wrapper is added.
- Invariant / scope: every temporal axis captures its source item's identity. Future and all-times
  use this helper for objects, arrays, slices, key/value arrays, scalar values and field names;
  scalar single-step and past paths also use it. Structural single-step and past methods already
  reposition themselves; last opens a new reader and moves it to the stored key. All preserve
  their previous revision bounds and reader ownership.
- Why tests missed it: navigation immediately followed item construction, so the shared reader
  still happened to point at the source. Ownership and view checks did not first displace it.
- Regression: ImplicitRevisionResolverTest.retainedStructuralItemsNavigateTheirOwnHistoryAfterSiblingAccess
  retains five structural representations, performs a real sibling access on the shared reader,
  and checks literal values and view bounds for future, future-or-self, all-times and past-or-self.
  The oracle is the data written in createHistory and QRY-801's stable-node-identity contract;
  following a scalar child or widening a slice is rejected.
- Lesson: [retained identity](../lessons.d/query-retained-temporal-identity.md).

## Empty snapshot context

- Fix / issue: review finding `snapshot-empty-revision-phantom-context`; QRY-801 / REST-403.
- Symptom: a resource created after the snapshot supplied a bootstrap context document at revision
  0, so count($$) answered 1 despite the resource holding no document at the snapshot instant.
- Trigger: obtain a token, create another resource, then query that resource under the token,
  with either default node selection or nodeId=0, for JSON or XML.
- Root cause: collection reads implemented revision-zero absence, while the independent resource
  context binding path materialized the internal root after an unsuccessful move to its first child
  or a successful move to key 0. Revision resolution was correct; binding ignored its empty meaning.
- Correction: the shared binding boundary receives whether this context is an implicitly resolved
  snapshot revision 0. It still validates an explicit node key, then leaves the fresh context unset
  instead of materializing a bootstrap document or deriving its ETag. Query evaluation and the
  existing reader/session ownership scopes remain intact.
- Invariant / scope: implicit snapshot revision 0 supplies no context item, for JSON and XML,
  GET parameter windows and POST body windows, default selection and nodeId=0. Context-independent
  queries still execute; count($$) uses Brackit's ordinary absent-context XPDY0002 query error,
  mapped to HTTP 400. Explicit positive revision and timestamp selections still bind the requested
  context; REST's explicit revision=0 validation still returns its existing range error. An invalid
  explicit node key remains 404 even when the context revision is empty. Gone-target checks and
  authorization continue to precede opening and binding.
- Why tests missed it: empty-revision tests covered collections and document functions, while
  resource-context tests addressed resources already present at the snapshot instant.
- Regression: QueryRevisionPagingTest.anImplicitEmptyRevisionDoesNotBindAContextDocument exercises
  real HTTP tokens and resources across both formats, both window carriers and both node selections.
  Its independent oracles are REST-403's absence rule, the normal XPDY0002 context contract and
  existing REST node/revision validation. It also checks a context-independent document count of 0,
  explicit revision/timestamp counts of 1, no bootstrap ETag and refusal of an invalid node key.
- Lesson: [empty context binding](../lessons.d/query-empty-snapshot-context.md).

## Caller trace and vision check

Future and AllTimes still lazily create a bounded axis, materialize the original structural view
and close pending readers. Positioning now precedes axis construction; it does not open a revision
or change the ceiling. Past/first/previous/next retain their earlier direction and dispatch. Last
continues to open exactly the resolved revision and materialize the original view.

Authenticated GET and POST routes still validate paths, windows and tokens before resolving the
resource revision. The existing pinned revision checks and transaction use scopes remain. The
binding helper validates nodeId before its absence guard. Both format-specific materializers are
skipped only for an implicit snapshot zero. The normal branch still computes ETags and registers
JSON context stores. Both branches evaluate and serialize the query with the original manager and
revision, so revision-zero JSON analytical serving still declines through its existing revision gate.
No alias, branch or helper becomes unreachable.

Contract class: **restore**.

| Vision rule | Verdict | Diff evidence |
| --- | --- | --- |
| The advantages to protect | aligns | Temporal axes capture the retained key and keep their producer-side ceilings. |
| History is the data model | aligns | An empty historical revision no longer manufactures a context document. |
| Speed is part of correctness | aligns | One cursor move per navigation and one request-level binding guard; no per-item guard allocation. |
| A fast answer is the same answer | aligns | Displaced-reader view tests check exact literal values; revision-zero analytical serving still declines. |
| The specification decides behaviour | aligns | QRY-801 and REST-403 were clarified before the implementation edits. |
| One format, one route | aligns | Both corrections use existing shared boundaries; no persisted format changes. |
| A library first | aligns | The cursor correction stays in query navigation, with no REST resolver in core. |
| Scope | aligns | Changes stay within retained JSON navigation and shared REST context binding; the accepted XML temporal-axis gap is unchanged. |

## Verification

The focused selection passed 902 query cases (including 828 existing temporal-navigation cases)
and 208 REST cases. The new tests were then run with only the two production files replaced by
their starting-commit versions: all five retained-view cases failed, and all eight empty-context
cases returned the phantom count 1. Restoring the saved fixes made all 13 pass. The saved source
hashes are checked after restoration. The object fixture uses the child's public revision access
so the displacement premise also holds when ordinary fused-field reads can avoid moving a cursor.

Commands, individual results and source hashes are in `build/review-context-identity/tests.json`;
`focused.log`, `before.log` and `after.log` retain the executions. Direct regression selections are:

```sh
./gradlew :sirix-query:test --tests 'io.sirix.query.ImplicitRevisionResolverTest.retainedStructuralItemsNavigateTheirOwnHistoryAfterSiblingAccess'
./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.QueryRevisionPagingTest.anImplicitEmptyRevisionDoesNotBindAContextDocument'
```

Changed-line mutation uses the repository's exact target discovery and changed-line/generated-code
filters, existing test associations, offline REST tests and the 3 GB minion heap. Per-module
selections, logs, censuses and reports are under `build/review-context-identity/`.
All six changed-line mutants were killed (one query, five REST), with no uncovered mutants and no
changed-line or generated-filter census violations. No dispositions were needed; checked results
are in `verification-results.json`.
The outer executor owns the full test/lint/CI phases and commit-bound evidence manifests.
No complete repository test or lint suite was run in this phase.
