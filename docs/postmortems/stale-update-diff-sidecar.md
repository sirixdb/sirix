# Bug: a truncated resource served the destroyed timeline's update diff

- Fix / issue: FMT-218 (new), TXN-404 amendment; found on 26 November 2026 by the durable
  directory-entry work (TXN-616) while enumerating what a truncate leaves behind.
- Symptom: after `truncateTo(r)`, a revision number above r that a later commit reissued was served
  the *old* timeline's update operations as its diff. Observed through
  `JsonNodeReadOnlyTrx.getUpdateOperations()`, and therefore through the REST `/diff` route and
  `jn:diff` as well: with revision 1 holding `["bar","baz"]` and revision 2 updating node 2 to
  `ORIGINAL-TIMELINE`, a truncate to 1 followed by a reissue of revision 2 that set the same node to
  `NEW-TIMELINE` answered `[{"update":{"nodeKey":2,…,"value":"ORIGINAL-TIMELINE"}}]`. The answer was
  not merely stale: it described content that no revision of the resource had ever held at that
  revision number. Diff storage is on by default, so every resource with it enabled was affected.
- Trigger: three things had to coincide, and separating them is what made the diagnosis short.
  - *Initiating trigger*: `truncateTo(r)` removed data, index catalogues and cached pages above r
    and published a fresh incarnation id, but left `update-operations/diffFrom…json` untouched. The
    next commits then reissue the removed revision numbers, which VER-101 permits precisely because
    the incarnation id, not the revision number, carries identity across a truncate.
  - *Masking condition*: a reissued revision whose commit publishes no sidecar of its own. A commit
    that publishes one overwrites the stale file and hides the defect completely, which is why the
    proven path — any resource that was never truncated — looked healthy, and why an ordinary
    reissuing commit is still served correctly. Revisions published while a bulk insertion is active
    write no sidecar, so one public auto-committing `insertSubtreeAsFirstChild` reissues several such
    revision numbers at once; the streaming shredder's import commits do the same.
  - *Visible symptom*: the reader resolved `diffFromRev<r>toRev<r+1>.json`, found the file, and its
    identity check passed, because the envelope named only the resource and the two revision numbers
    and all three still matched.
- Root cause: the sidecar's identity was `(resource name, old revision, new revision)`, and a
  truncate makes that tuple ambiguous. Nothing in the envelope said which incarnation of the
  resource's revision numbering the operations belonged to, and nothing dropped the cache when that
  numbering was reissued. The smallest counterfactual is one removal: on a resource that is never
  truncated the same code is correct, because revision numbers are then issued once.
- Review follow-up: REST also persisted an enriched cache identified only by revision numbers.
  Cleanup missed its filename suffix, and the compact response leaked internal incarnation metadata.
  Truncate also changed the id of retained history without restamping its caches, so existence-only
  tests hid repeated fallback reads. Both forms now share lifecycle maintenance and atomic
  publication, restamps require the ending incarnation, and directory iteration failures are
  best-effort alongside file I/O failures. HTTP regressions exercise truncate/reissue and surviving
  enriched caches; retained-history work counters distinguish reuse from recomputation.
- Publication follow-up: capturing the id was insufficient while truncate exposed a fresh id
  before replacing the old frontier. Diff admission and final validation now share the existing
  commit lock with truncate; computation remains outside it and changed-incarnation results are
  discarded before one recomputation. Cleanup runs last, and cache stamping streams the member
  instead of building a second DOM. A deterministic computation seam crosses truncate/reissue
  before publication, including compact, filtered and missing-pair results.
- Why tests missed it: the sidecar suites all worked on an append-only history, and the truncate
  suites asserted on pages, beacons, catalogues and the incarnation id but never on the diff a later
  reissued revision serves. No test crossed the two. The existing reader *did* validate identity,
  which made the gap easy to overlook: the check was complete for the identity it knew about.
- CI follow-up: the changed-source PIT lane could not select the offline REST regression because
  `DiffCacheIdentityHttpTest` does not match `DiffHandler` by name and the package exceeds the
  bounded fallback. Core analysis completed, but REST was unmapped. An explicit CONV-204
  association now selects that existing behavior suite for every class emitted by `DiffHandler.kt`.
  `AssociationTest.test_diff_handler_selects_the_offline_cache_identity_contract` asserts the
  emitted PIT test scope against that FMT-218 contract. Run it with `python3 -B -m unittest
  discover -s .github/scripts/tests -p 'test_pr_mutation_dispositions.py' -k
  test_diff_handler_selects_the_offline_cache_identity_contract`: it fails without the association
  and passes with it. The first complete REST PIT report then exposed missing FMT-218 assertions:
  filtered cache eligibility and fallback, separate concurrent filters, bounded retry, readable
  revision admission, cross-thread writer progress and reader release before session retirement.
  These now run in the same offline suite; its no-Dewey subtree work bound uses the existing
  replay diagnostics, enabled in the REST test forks. The retention-refusal case injects the
  engine's documented exception at the session boundary while retaining the real cache and handler.
  Run `./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.DiffCacheIdentityHttpTest`.
  The optional filtered-fallback warning was removed; fallback still returns the computed diff.
  Nine remaining compiler-generated null assertions have exact CONV-201 dispositions naming their
  non-null JDK or engine producers, rather than tests for impossible null results.
- Regression test: `io.sirix.diff.JsonDiffSidecarIdentityTest` (14 cases),
  `io.sirix.budget.JsonDiffSidecarIdentityWorkBudgetTest` and
  `io.sirix.diff.JsonDiffSidecarIdentityAllocationBudgetTest`; the review follow-ups above are
  covered by `io.sirix.diff.JsonDiffSidecarRemovalTest`,
  `io.sirix.diff.JsonDiffSidecarPublicationTest` (the atomic publication a restamp depends on) and
  `io.sirix.diff.JsonDiffSidecarReadValidationTest` (what a read refuses besides a foreign
  identity). Run with
  `./gradlew :sirix-core:test --tests 'io.sirix.diff.JsonDiffSidecarIdentity*' --tests
  'io.sirix.budget.JsonDiffSidecarIdentityWorkBudgetTest'`.
  Counterfactual arms, built from the fixed sources with one behaviour removed and every seam kept:
  with the reader check, the sidecar stamp and both removals reverted, 15 of the 16 cases fail and
  the reissued revision answers `ORIGINAL-TIMELINE`; with only the truncate removal reverted, 14 of
  16 pass, so the reader check alone already keeps the wrong diff out and the removal is cache
  hygiene; with only the reader check reverted, 9 fail, including the surviving-sidecar case, so the
  check is what covers the crash window the removal cannot.
- Lesson: a cache file whose name is derived from reissuable identifiers must carry the identity of
  the epoch that produced it; see [LESSONS.md](../LESSONS.md).
