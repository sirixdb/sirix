# Bug: optimizer probes pinned explicit document selections

- Fix / issue: review finding `optimizer-pins-explicit-revision-probes`; QRY-801 / REST-403.
- Symptom: a paged query reading only an explicit revision or instant acquired a snapshot pin;
  replacing the resource before continuation could then produce a spurious 410.
- Trigger: compile a filtered explicit jn:doc selection with no matching CAS index. The metadata
  probe invoked the snapshot resolver before deciding not to rewrite. Timestamp and dynamic
  operands also appeared as revision -1 and were mistaken for implicit head selection. Executor
  auto-wiring also bootstrapped explicit timestamp and bitemporal calls as implicit head reads.
- Root cause: revision -1 represented both an actual head default and a not-yet-resolved explicit
  operand. CAS probing ignored the operand entirely; shared path/name/CAS probing inspected only
  the integer sentinel; VALIDTIME parsing discarded the operand and missed Int32 literals.
- Correction: RevisionData retains the operand and timestamp mode, shares literal revision parsing,
  and distinguishes unresolved explicit selections before a metadata lookup. Known revisions are
  probed directly. Unresolved CAS operands defer the probe to the existing runtime index check;
  unresolved path and VALIDTIME operands decline the probe without resolver side effects.
  CAS index metadata retains the source's known revision, and shared path probing classifies the
  original operand of an existing index expression before interpreting its revision placeholder.
- Invariant / scope: only actual implicit selections invoke the implicit resolver. This covers CAS
  source routing; path, CAS and name walkers sharing AbstractJsonPathWalker; and VALIDTIME metadata
  probes, plus executor auto-wiring for explicit timestamp/bitemporal sources. Omitted revisions, literal -1 and an empty optional revision remain implicit. Dynamic
  operands evaluating to -1 become implicit at execution; timestamps never become implicit merely
  because they are unresolved during compilation. Known historical index and implicit optimized
  paths retain their existing execution and ownership contracts. The XML temporal gap is unchanged.
- Why tests missed it: result comparisons allowed metadata probes to mutate snapshot state silently,
  and did not continue solely explicit reads after resource replacement. Resolver tests mainly
  checked that implicit reads use the pin, not that explicit compiler probes leave it untouched.
- Regression: ImplicitRevisionResolverTest.optimizerProbesResolveOnlyImplicitDocumentSelections
  executes CAS, nested path and VALIDTIME queries with/without indexes against a real history. It
  checks literal historical answers and resolver observations, including explicit bitemporal source
  bootstrap, for omitted, -1, empty, constant, timestamp and dynamic operands. The callback is the public resolver boundary, not a mock store.
  QueryRevisionPagingTest.optimizerProbesDoNotAddExplicitSelectionsToTheToken checks the owned v1
  Sirix-Snapshot wire payload and real HTTP continuations: explicit-only reads add no pins and match
  requests without the token after replacement; implicit reads record the resource and return 410.
  Oracles are QRY-801/REST-403, the literal stored data and the snapshot protocol; probing head for
  an explicit or unresolved operand violates these independently specified effects.
  CASLookupWorkBudgetTest also exercises indexed timestamp lookups inside an unindexed outer loop,
  preserving the same point-lookup and timestamp-memoization budgets when the outer rewrite declines.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

## Caller trace and vision check

All three compiler probes classify the source before opening metadata. Known integer operands
(including the head sentinel) retain their literal meaning. Unresolved CAS operands use the existing
runtime index-availability check and fallback; unresolved path/VALIDTIME probes decline. Executor
auto-wiring distinguishes explicit timestamp/bitemporal bootstrap hints from implicit selections;
provider installation must retain serving without recording a pin, as corrected in the
[bootstrap follow-up](2026-12-query-bootstrap-and-empty-head.md). Abstract path rewrites bind the original operand and fallback as before.
CAS rewrites retain the original operand and use the same known revision for their metadata.
VALIDTIME rewrites still receive the original document function and deferred point, preserving
runtime index checks and fallback. Borrowed stores/sessions remain borrowed. No resolver is added
at execution: Doc, DocByPointInTime and IndexExpr already distinguish implicit revision defaults
from explicit revision/instant operands. Duplicate literal parsing is removed from the walkers.

Contract class: **restore**.

| Vision rule | Verdict | Diff evidence |
| --- | --- | --- |
| The advantages to protect | aligns | Explicit historical metadata uses the named revision, with no incidental head pin. |
| History is the data model | aligns | Replacement remains visible to solely explicit continuations as without a token. |
| Speed is part of correctness | aligns | Classification happens at compilation; no per-row allocation or resolver is added. |
| A fast answer is the same answer | aligns | Historical and implicit data oracles run with indexes present and absent. |
| The specification decides behaviour | aligns | QRY-801 and REST-403 were clarified before implementation. |
| One format, one route | aligns | Existing RevisionData owns classification; no new state or fallback subsystem. |
| A library first | aligns | Query compiler changes use the existing resolver API; no REST coupling. |
| Scope | aligns | Only optimizer metadata selection and its snapshot effects change. |

## Verification

The focused run passed 117 query cases and 214 REST cases (331 total), including the
CAS and VALIDTIME route/work-budget suites. Against starting commit
07379f4e421a47568fdfab920b48343afce75d8e, the two query and six REST regression cases
all failed; all pass with the correction. Final changed-line mutation covers 27 distinct
mutants, all killed, with no survivors or uncovered mutants. Java 25 rejected repeated
redefinition of the RevisionData record in three mutation executions; rerunning the record
methods with PIT's --mutationUnitSize 1 produced seven killed mutants and cleared those
execution errors. Mutation minions retain the 3 GB heap cap.

Commands, test results, failing-before comparison, original/retry mutation reports and the
combined identity-based result are under build/review-explicit-probes,
build/review-explicit-probes-final and build/review-explicit-probes-record. The outer executor
owns full test/lint/CI phases and commit-bound evidence manifests.

## Review follow-up: the request's own explicit context

- Fix / issue: review finding `explicit-resource-context-still-acquires-pin`; REST-402 / REST-403.
- Symptom: a paged resource query naming `revision` or `revision-timestamp` still acquired a pin
  for the resource it addressed. Replacing that resource and continuing with the token answered
  410 Gone, while the identical request without the token succeeded.
- Trigger: `GET /db/res?revision=1&query=$$.items[]` with a result window, replace `res`, then
  continue with the returned token and the same explicit selection.
- Root cause: the invariant above - only an actual implicit selection invokes the implicit resolver
  - was enforced in the optimizer but not at the two request-level sites that resolve a revision
  for their own reasons. `AbstractGetHandler.xquery` resolved the pin before asking whether the
  context was implicit and used the answer only in the implicit arm, so the recording side effect
  ran unconditionally; the revision it returned for an explicit context was discarded.
  `JsonGet.createCompileChain` resolved it to learn which revision an implicit `jn:doc` would open,
  even for a query that names no `jn:doc` at all and so selects nothing implicitly.
- Correction: the context pin is resolved inside the implicit arm only. The serving gate's
  context-item-only proof needs no document revision, so it is tried first; only when it refuses
  does the query provably name `jn:doc('database','resource')` without a revision - a real implicit
  selection, which the stores pin during evaluation anyway - and only then is the revision
  resolved. The context-item-only proof is the stricter one, so whatever it accepts the plain proof
  accepts too and no request loses its executor.
- Why tests missed it: the resource-scoped tests asserted that an explicit revision reads what it
  names, never that it leaves the response token alone, and never continued an explicit selection
  across a replacement. The eligibility probe was invisible on its own, because the handler had
  already recorded the same pin one call earlier.
- Regression: QueryRevisionPagingTest.anExplicitResourceContextRecordsNoPin, over JSON and XML and
  over `revision` and `revision-timestamp`: the first window's token records no resource, and after
  the resource is replaced the continuation answers the new incarnation's revision 1, byte for byte
  what the same request without the token answers. The oracles are REST-402's token content, the
  owned v1 token payload and the stored data; a recorded pin answers 410 instead of either.
- Lesson: the same one, extended - [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

Caller trace: both query routes reach one context-revision decision in `AbstractGetHandler.xquery`,
so JSON and XML, `revision` and `revision-timestamp` are corrected together; the global route passes
no session and never entered it. Implicit contexts still resolve and record their pin, still bind no
context item at an implicitly resolved revision 0, and recorded databases and resources that are
gone still answer 410 before the request opens them. A context at a revision other than the pin
still leaves `jn:doc` to the store's executor at the pin, because the resolver is consulted exactly
when the query names such a source.

Contract class: **restore**.
