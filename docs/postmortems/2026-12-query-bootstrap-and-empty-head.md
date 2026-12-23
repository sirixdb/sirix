# Bug: explicit serving bootstrap and empty temporal heads

- Fix / issue: review findings `explicit-source-bootstrap-loses-projection-serving` and
  `pinned-last-materializes-empty-bootstrap-document`; QRY-801 / REST-403.
- Symptom: timestamp-only sources stopped serving grouped projection queries, and a late resource's
  explicit node key 0 produced one item from pinned `jn:last` instead of none.
- Trigger: compile a store-only grouped query over `jn:open` or `jn:open-bitemporal`; separately,
  obtain a snapshot before resource creation and navigate its explicitly selected document root.
- Root cause: eliminating explicit-source bootstrap hints conflated provider installation with
  implicit revision selection. The provider was needed even though its hint must never pin a read.
  Temporal materialization also treated successful `moveTo(0)` in the internal empty revision as
  evidence of a document, bypassing the resource's absence at the resolved instant.
- Correction: DocumentSource records whether it is a bootstrap hint. Only hints bind against the
  physical head without the implicit resolver; ordinary sources and runtime SourceRefs retain
  their existing resolution. Actual timestamp serving resolves its selected revision at execution.
  Temporal last, first/last-existing and item-history refuse an implicit empty revision before
  opening it; deletion checks answer true. Ordinary node-zero history lookup exposed raw casts in
  first/last-existing; both now use RecordRevisionsLookup's existing kind/config guards. Its page
  reader overload preserves the existing page-reader lifetime and adds no node transaction.
  No explicit revision read or backward axis changes.
- Why tests missed it: explicit-selection tests checked values and pin side effects but omitted the
  existing masked group-serving budget. Empty-revision tests covered collections and resource
  contexts, but not forward temporal navigation from an explicitly selected root. Mutation also
  exposed test contamination: BoundDocumentHint intentionally persists across compilations, so a
  prior test's unrelated binding could install a provider when a literal bootstrap hint was absent.
  The two store-only regressions now execute on fresh threads to establish the required no-binding
  precondition, without changing their result or work assertions.
- Regression: IndexRoutedGroupWorkBudgetTest keeps its original one-group, two-pruned-leaf,
  four-segment and zero-object bounds for the bitemporal source, and adds a historical timestamp
  source feeding the public valid-time scan with one served group and zero cursor navigation. Both require zero implicit resolver
  calls. ImplicitRevisionResolverTest checks node key 0, object, array, value/key views and stored
  scalars with history on/off, pinned empty versus default head; QueryRevisionPagingTest covers a
  real late-resource snapshot continuation. Oracles are QRY-801 / REST-403, the stored history,
  explicit counts and the existing independently measured work bounds.
- Lesson: [bootstrap and absence boundaries](../lessons.d/query-bootstrap-and-empty-head.md).

## Caller trace and vision check

SirixCompileChain.parse installs the provider for both explicit timestamp source forms. Its
bootstrap resolver bypasses the implicit resolver only for that hint. Runtime SourceRef resolution
and bound-document hints always carry ordinary selection semantics; cached executors still use
revision keys and the store resolver. Explicit timestamp execution acquires its actual revision,
including a historical revision different from the bootstrap's head. Ordinary implicit jn:doc
continues to pin and explicit revision jn:doc continues to use its named revision.

TemporalNavigation.last alone calls inRevision; revision 0 now returns before opening a reader,
for structural and atomic items alike. Positive revisions preserve array views and reader ownership.
First/last-existing and item-history return absence at 0; is-deleted returns true. First, previous
and past retain their explicit starting-item semantics; next/future/all-times already stop at a
zero ceiling. Most-recent-revision still reports the resolved zero. XML temporal axes remain outside
this change's scope.

Contract class: restore. This restores historical serving and snapshot absence without a new default.
The changes align with the vision's historical consistency and speed requirements: the existing
projection route and work bounds remain, and the empty-head checks allocate nothing per query row.
The specification defines the behavior, shared boundaries retain one owner, and the library changes
have no REST dependency. No new format, route or product scope is introduced. RecordRevisionsLookupTest checks the shared
page-reader boundary against the committed node's literal revision [1], an absent key and the
internal root with history enabled/disabled.

## Verification

The focused run passed 4 core, 156 query and 124 REST cases (284 total). The four query
and one REST regression cases failed with the starting query implementations restored from
94dafb946322d8c5d97fd2c46f0c9c23fa2abff0 and passed after restoration of the correction.
The new core lookup overload stayed available during this comparison so its added API test
could compile; the baseline query functions did not use that overload.

After establishing fresh-thread isolation, both serving cases were checked again: both failed
before the bootstrap correction and passed afterward, with the original work assertions intact.
Changed-line mutation covers 27 distinct mutants, all killed. The completed core, query and
isolated cache reports are combined by exact mutant identity; no survivor or uncovered mutant
remains. The initial wider query selection was stopped after prolonged legacy fixture setup
under mutation; the focused retry retained every changed query mutant. Mutation minions used
the 3 GB heap cap. The existing LastExisting boundary disposition was re-reviewed and remapped
from instruction 122 to 126 using the generated census; its positive-revision equivalence
argument remains unchanged.

Commands, regression comparisons, source hashes and combined mutation evidence are recorded
under build/review-bootstrap-empty-head. Full repository test/lint and delivery phases remain
owned by the outer executor.
