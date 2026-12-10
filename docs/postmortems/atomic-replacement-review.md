# Bug: replacement could publish failed or unusable staging

- Fix / issue: review findings R1–R10 on the store/load API change; TXN-405.
- Symptom: replacement could delete a valid old history after a swallowed writer failure,
  publish path-bound RAM or encrypted content that could not be reopened, or temporarily hide the
  target from live callers. Recovery could redirect a trailing-space name to an unrelated resource.
  Empty JSON targets failed before replacement/drop, published ID lookups were missing, and lexical
  prefix matching both missed retired calls and rejected unrelated application functions.
- Trigger: malformed JSON sources or storage failures; IN_MEMORY staging; encrypted replacements;
  interrupted publication of `orders ` beside `orders`; concurrent listing between renames; rename
  failures; empty documents; statically boolean fourth arguments and rebound function prefixes.
- Root cause: publication trusted normal return from a writer that swallowed errors, validated only
  the predecessor's storage, and treated directory relocation as sufficient for path-owned state.
  Listing, failure restoration and ID registration did not share the publication contract.
  Recovery normalized a name that is an exact persisted identity. Query lifecycle used document
  presence as session ownership, and migration refusal guessed names before namespace resolution.
- Fix: propagate shared writer failures; validate persistent staging for live and recovered publish;
  rebind replacement-family encryption paths during settings decoding while preserving ordinary external keys; preserve and cross-check
  decision names; synchronize listing; restore failed moves and refuse access if restoration fails;
  release sessions directly; resolve declared namespaces and recognize language boolean forms;
  restore name/ID mappings as resources move.
- Why tests missed it: existing cases covered successful content, absent sources and constructed
  crash states, but omitted malformed acquired sources, storage failure, encrypted recovery, RAM
  staging, live relocation failure/listing interleavings, empty targets and namespace rebinding.
  Follow-up compatibility tests retain explicit external encryption keys and use Brackit's real
  default function-namespace resolution rather than an alias.
- Regression tests: `ResourceReplacementTest`, JSON `ReplaceResourceTest`, and `RetiredStoreFlagTest`
  execute public engine/query interfaces. TXN-405 supplies the old-history/new-history oracle;
  the approved migration contract supplies the compile-time oracle. No pre-fix run was made because
  this review round requires all fixes before one focused verification. Added cases reject silent
  publication, missing names, broken ID lookups, unreadable content and execution-only refusal.
- Verification command: `./gradlew :sirix-core:test --tests io.sirix.access.ResourceReplacementTest
  :sirix-query:test --tests io.sirix.query.function.RetiredStoreFlagTest
  --tests io.sirix.query.function.jn.io.ReplaceResourceTest`.
- Verification result: 88 focused engine/query cases passed, with no failures or skips.
- Vision check: preserves the engine's bytes, result and historical-read contracts during the
  maintainer-approved explicit history replacement; introduces no new product default.
- Lesson: see [Lessons](../LESSONS.md). Mutation execution remains owned by the outer validation
  phase; associations include the new regression coverage.


## Follow-up: recovery, notification, cache and upload ownership

- Findings R2–R6 and R10 were rechecked against HEAD: their persistent-staging guard, exact
  decision-name check, listing monitor, restoration and ID registration are present and retain
  their behavior tests.
- R11: direct marker creation exposed empty or partial records after a crash. The decision is now
  written and forced as a temporary file, then atomically installed. A partial-write fault at the
  filesystem boundary must leave the old resource readable through two fresh database opens.
- R12: publication and discard held the metadata monitor while session closure waited for callbacks
  that were allowed to read metadata. Retirement now encloses monitor acquisition. Publish/discard
  tests retain a staged session and two pending notifications, and require both metadata reads and
  lifecycle completion without dropping the queued callback.
- R13: cached revision and timestamp nodes outlived their closed session. Collection-owned release
  now evicts both caches before closure, shared by replace, replace-from, drop and collection remove.
  Tests read both histories after successful replacement and after a mutation another holder refuses.
- R14: database creation and XML upload preceded the precondition. Missing-database preparation now
  checks under its database gate; XML upload acquisition is inside the existing authorized resource
  hold. HTTP tests send headers without a body and require 412 before body arrival, with no database
  directory; upload tests assert no upload is acquired for authorization/precondition refusal.
- R15: rollback could strand a companion at an absent target while its source was superseded.
  Replay reconciles that split before moving staging. A failed replay with no restored target retains
  its decision for the next open rather than discarding staging. Three persisted split states cover
  forward movement, rollback and restoration, checking the published source and companion content.
- R16: basename matching mistook an external key owner for the resource being relocated. Comparison
  now uses the full canonical parent and family path. Source and derived replacement tests use a key
  owned by another database under the same resource basename, and assert both databases remain readable.
- R17: a failed directory scan was reported as empty. All recovery scans now propagate failure,
  including a missing resource directory; admission remains refused until a later successful scan.
- R9 correction: unprefixed JSONiq store/load calls keep the migration refusal, including obsolete
  arities. Local user functions with those names compile normally in JSON and XML contexts; the
  language references and limits of pre-analysis resolution are recorded beside the contract.
- Test oracles: TXN-405, REST-217, the approved migration contract and explicit external-key ownership;
  faults target filesystem and transport boundaries, never implementation source text. This review
  round applies all corrections before its focused run; the outer phases own mutation/lint/CI.


The companion tests also exposed two sibling boundaries: snapshot cleanup could revisit a companion
already removed with its source, and reservation checks treated a staged source's internal companion
as unowned. Cleanup now skips paths already removed in that snapshot; internal create/open resolves
companion ownership through the staged source while user entry points still refuse derived names.
Notification coverage checks delivery of each published revision, without imposing an unrelated
notification-cardinality rule on the engine.

Focused follow-up verification passed 152 cases with no failures or skips: io.sirix.access.ResourceReplacementTest (45), io.sirix.query.function.RetiredStoreFlagTest (40), io.sirix.query.function.xml.io.ReplaceResourceTest (13), io.sirix.query.function.ReplaceAndDropAuthorizationTest (9), io.sirix.rest.crud.PutPreconditionHttpTest (20), io.sirix.rest.crud.XmlCreateUploadCleanupTest (4), io.sirix.rest.crud.CreateOrReplacePreconditionTest (9), io.sirix.rest.crud.CreateOrReplaceResourceAuthorizationTest (12).
The engine/query classes ran through filtered test tasks with unrelated lifecycle dependencies omitted in a temporary worktree-local init script; the REST classes ran through the existing filtered offlineTest task. The temporary script was removed after verification. Full test, lint and mutation gates remain with the outer executor.


## Follow-up: canonical XML identity and typed replacement input

- R13/R20: historical keys and eviction used caller spellings while session ownership used the
  engine-normalized resource. Both cache populations now use the name in the opened resource
  configuration; release derives that same identity before evicting either cache and closing.
  Canonical-name cache hits keep their existing direct lookup. Reader/writer failure closures use
  that same eviction boundary. Tests cover both spelling directions (first and ./first), both
  replacement inputs, refused replacements/drops, and an invalid historical read followed by valid
  revision and timestamp reads.
- R18: ContentOnlyStore selected string parsing even for the node-taking replace-resource.
  Node parsing is now independent of the store marker; validated inline string parsing resides
  only in replace-resource-from's content-only branch. REST-store queries assert successful node
  replacement and inline-source replacement, unchanged history after invalid content, and no
  server file/URI reads. The parser representation, rather than the store, determines input handling.
- R19: explicit boolean casts and XML Schema boolean constructors escaped compile-time migration
  refusal. The shared recognizer now includes those two language-defined forms by namespace
  identity, including rebound schema prefixes, without general type inference. Each form is
  exercised through compilation of all four store/load functions, with ordinary string casts and
  existing dynamic before-effect refusal retained.
- Oracles: the approved typed replace signatures, TXN-405, REST-210, the historical-reader ownership
  contract and compile-time migration contract in STORE_LOAD_FUNCTIONS_SPEC.md. The focused run
  follows all edits; broader test, lint and mutation phases remain with the outer executor.

Focused verification passed 115 cases with no failures or skips: io.sirix.query.function.RetiredStoreFlagTest (45), io.sirix.query.function.xml.io.ReplaceResourceTest (26), io.sirix.query.node.XmlCollectionQueryRegressionTest (11), io.sirix.query.function.ReplaceAndDropAuthorizationTest (9), io.sirix.rest.crud.ContentImportAuthorizationTest (24).
The four query classes ran through the filtered test task with unrelated lifecycle dependencies omitted by a temporary worktree-local init script; the REST-store class ran through the existing filtered offlineTest task. The temporary script and parser source archive were removed after verification. Broader validation remains with the outer executor.


## Follow-up: XML runtime diagnostics and bounded recovery names

- Symptom and trigger: a compiled XML store/load with a boolean variable in the commit-message
  position failed argument checking before its migration diagnostic; a successfully created
  240–255-byte resource could not be replaced because internal names appended to the user name.
- Root causes: the XML signature bypassed the shared runtime guard; the recovery protocol used
  directory spelling as both an internal locator and an exact target record. These are boundary
  defects, shared by both metadata arities, all replacement callers, companion moves and encryption.
- Correction: XML metadata signatures accept an optional item, reject booleans with the approved
  diagnostic and validate string kind before store or source access. Bounded replacement names carry
  a SHA-256 target identity and random suffix. The exact name resides in durable records in staging
  and the old source before it moves aside. Recovery validates identity, restores/removes recorded
  superseded sources, removes orphan superseded companions and clears records left in public targets.
  Encryption compares the full database parent and family digest, preserving external key ownership.
- Why tests missed it: the XML query test accepted any exception; name tests used short targets.
  Regression oracles are the approved migration diagnostic and TXN-405's complete readable history
  with no internal leftovers. Compiled store/load calls exercise both metadata arities; maximum
  filename and companion lengths exercise successful creation/publication and every interrupted
  recovery state, with a second reopen. Existing failure injection, whitespace and encryption tests
  retain coverage of ordinary and failing paths. The outer executor owns full validation and mutation.
- Vision check: accepted resource identities retain their supported lifecycle, and refused legacy
  calls preserve existing history with actionable diagnostics; no new default or history behavior.
- Lesson: validate migration arguments at the executable boundary and keep internal filesystem
  identities bounded independently of user identities; see the atomic replacement lesson fragment.

The first focused run exposed a sibling maximum-name case: Files.notExists cannot confirm
absence for an over-limit companion path, so recovery treated that path as present and attempted
a rename. Companion reconciliation now requires confirmed existence before moving anything.
The maximum-name interrupted-state case supplies the regression; no filesystem limit or work
budget was widened.

Focused verification passed 195 cases with no failures or skips: io.sirix.access.ResourceReplacementTest (86), io.sirix.access.ResourceConfigurationTest (15), io.sirix.budget.ResourceReplacementRetirementWorkBudgetTest (16), io.sirix.query.function.RetiredStoreFlagTest (62), io.sirix.query.function.xml.io.StoreLoadSignatureTest (1), io.sirix.query.function.xml.io.StoreIntoExistingDatabaseTest (15).
The filtered core/query test tasks used a temporary worktree-local init script to omit unrelated lifecycle dependencies; the script and run log were removed after verification. Full test, lint, mutation and CI gates remain with the outer executor.


## Follow-up: one complete replacement revision and generated uploads

- Symptom: a successful replacement using synchronous import checkpoints exposed parser-progress
  revisions before the complete document; REST JSON PUT accepted maxNodes=2 and inherited this mode.
- Root cause: staging reused creation's checkpointing transaction policy. The invariant belongs to
  transaction selection, shared by inline/source replacement functions and content-only query stores.
  JSON and XML import transaction setup now opens staging without count-based auto-commits; the
  streaming JSON PUT writer makes the same choice. XML PUT already uses a non-checkpointing writer.
  Input streaming and the existing final commit/index construction stay in place.
- Regression: query replacement suites configure a two-node synchronous threshold, prove creation
  checkpoints are active, then require the full replacement at revision 1 with no other history.
  The HTTP lifecycle suite PUTs a replacement with maxNodes=2 and verifies cold persisted content
  and a one-entry history, for JSON and XML. Oracles are the approved revision-1 contract, TXN-405,
  REST-210 and REST-217, independent of writer implementation. Large replacements can retain more
  uncommitted data; that consequence is documented in the function and REST contracts.
- Repository hygiene: 62 runtime multipart payload files were committed during earlier CI work.
  They are removed, and file-uploads directories are ignored through Git's actual ignore rules.
- Vision check: publication exposes one complete document/history, preserving atomic replacement;
  checkpointed creation retains its existing behavior. Full lint/mutation/CI belong to outer phases.
- Lesson: creation checkpoint policies are not replacement history policies; assert both history
  cardinality and full revision-1 content under the smallest configurable threshold.

Focused verification through the specified heavy.sh wrapper passed 121 cases with no failures or skips: io.sirix.query.function.jn.io.ReplaceResourceTest (20), io.sirix.query.function.xml.io.ReplaceResourceTest (31), io.sirix.query.json.JsonCollectionResourceConfigurationTest (15), io.sirix.query.node.XmlCollectionResourceConfigurationTest (13), io.sirix.rest.crud.PutResourceLifecycleTest (18), io.sirix.rest.crud.ContentImportAuthorizationTest (24).
The REST suites used offlineTest to exercise the handlers without Docker. The query task used a temporary worktree-local init script to omit unrelated lifecycle dependencies. Git check-ignore confirmed the runtime upload path is ignored. The temporary script and log were removed after verification.


## Follow-up: legacy XML trailing metadata precedence

- Trigger: a compiled five-argument store/load supplied a runtime boolean fourth value and a
  legacy commit-message string fifth value. Fifth-argument timestamp conversion ran before the
  function's migration guard, yielding XPTY0004 instead of the required migration diagnostic.
- Root cause: the fourth-argument boundary was deferred, but its trailing metadata conversion
  still ran outside the function. The missing test used the new timestamp shape rather than the
  legacy message shape. Both shared XML signature factories now defer fifth-argument typing;
  after boolean refusal, the functions invoke Brackit's existing required-dateTime conversion
  through FunUtil. This preserves atomization/untyped conversion and required cardinality.
- Regression oracle: the approved migration diagnostic must name replace, replace-from and drop
  before source/database effects, for static and dynamic flags in both functions. Tests use real
  legacy fifth strings, both boolean values and compiled queries. Successful timestamp constructors
  and untyped XML timestamp nodes must persist the same commit metadata; invalid/empty timestamp
  values must fail without writing. No general inference or alternate timestamp parser is added.
- Upload recheck: the current tree already contains no tracked file-uploads paths and ignores those
  directories. The previous removal is retained; no duplicate ignore entry or replacement snapshot
  is introduced. Git's actual tracked-file inventory and ignore consumer provide the evidence.
- Vision check: failure ordering preserves existing history and actionable migration guidance;
  valid commit metadata retains its existing semantics. Full validation remains with outer phases.
- Lesson: error precedence must cover the whole argument list, and legacy regression inputs must
  retain their old trailing metadata shapes instead of substituting the new API's valid shape.

Focused verification through the specified heavy.sh wrapper passed 117 cases with no failures or skips: io.sirix.query.function.RetiredStoreFlagTest (70), io.sirix.query.function.xml.io.StoreLoadSignatureTest (1), io.sirix.query.function.xml.io.StoreIntoExistingDatabaseTest (15), io.sirix.query.function.xml.io.StoreAuthorizationTest (2), io.sirix.query.LoadSourceOwnershipTest (5), io.sirix.rest.crud.ContentImportAuthorizationTest (24).
REST used the existing offlineTest task; a temporary worktree-local init script limited the query test task to the selected classes. The script and run log were removed after verification. Git confirmed no tracked upload paths and that the reported upload filename is ignored. Full test, lint, mutation and CI phases remain with the outer executor.


## Follow-up: explicit companion ownership during recovery

- Trigger: old source without a companion, staged source with one, and a crash after the staged
  companion moved to the target but before its source did. Reconciliation inferred old ownership
  from the superseded companion's absence, moved the new companion beside the old source, and
  deleted the new durable derived history during cleanup.
- Root cause/invariant: directory absence describes location, not ownership. A source must keep its
  own complete companion across publication, rollback, restoration and cleanup, independently of
  whether the other source has a companion. Recovery's prior tests assumed both were present.
- Correction: the existing atomically installed record now holds the target and companion UUID or
  explicit absence. Before replay, recorded pairs are reattached by UUID, starting with staging;
  superseded-only restoration uses the same boundary. Existing records retain their ownership
  snapshot during replay. Missing or conflicting ownership fails closed before source publication instead
  of guessing or rebuilding. No permanent new subsystem or compatibility reader is introduced.
- Regression: all eight interrupted states cross old/new companion presence independently (32
  cases), using real maintained companions and checking their original UUID and revision frontier
  across two reopens. Twelve split-move cases cover old-companion-first, new-companion-first and
  interrupted restoration; their persisted companion content must belong to the new source. A
  missing-recorded-companion case refuses open without changing the old data bytes, then resolves
  after the companion returns. The oracles are TXN-405's pair integrity and seeded durable identity,
  history and contents, rather than a rebuild or an implementation-text assertion.
- Vision check: retained derived history stays paired with its source incarnation; configuration
  changes cannot silently discard it. Full lint/mutation/CI phases remain with the outer executor.
- Lesson: persist the ownership identity before a multi-directory move; never infer it from another
  component's absence. Cross presence/configuration choices independently in recovery tests.

The first focused run showed that the new history oracle must run before opening the source:
normal derived maintenance may rewind its frontier after source admission. The matrix now
inspects the companion immediately after database recovery, across two opens with no source
admission, and verifies source content afterwards. Persisted-state fixtures clear both members'
path caches when simulating an already-published rename, matching a dead process.

The final retrace also covers live publication after a previous cleanup left a public marker:
a source may have acquired a companion since that earlier snapshot. Live publication captures
both current owners after quiescence; replay preserves existing records because a pair may be
partly moved. A regression seeds the earlier no-companion record, enables a companion through
the engine, then successfully replaces the resource.

Current old-owner capture precedes the staged decision, so a crash cannot expose a new decision
with the prior publication's stale ownership record. The existing injected old-record failure
checks that no staged decision appears before this boundary. The retry fixture explicitly
configures derived support while initially keeping its companion absent.

Reconciliation is limited to active source pairs and a displaced target companion's explicit
owner. A superseded source being deleted can legitimately have no companion left after partial
cleanup; it must not be normalized as though it were going to be restored. A cleanup-failure
regression deletes the old companion, refuses removal of its superseded source, then completes
a later replacement and verifies all superseded history is removed.

Focused verification through the specified heavy.sh wrapper passed 161 cases with no failures or skips: io.sirix.access.ResourceReplacementTest (130), io.sirix.access.ResourceConfigurationTest (15), io.sirix.budget.ResourceReplacementRetirementWorkBudgetTest (16).
The selected core test task used a temporary worktree-local init script to omit unrelated lifecycle dependencies. The script and run log were removed afterwards. Full test, lint, mutation and CI gates remain with the outer executor.
