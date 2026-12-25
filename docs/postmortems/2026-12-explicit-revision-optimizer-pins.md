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
  probed directly. Unresolved operands are probed at the resource's physical head without resolver
  side effects and keep their rewrite, as corrected in the review follow-up below; this round
  deferred the CAS probe and declined the path and VALIDTIME ones instead.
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
(including the head sentinel) retain their literal meaning. Unresolved operands probe the physical
head and rely on the existing runtime index-availability check and fallback. Executor
auto-wiring distinguishes explicit timestamp/bitemporal bootstrap hints from implicit selections;
provider installation must retain serving without recording a pin, as corrected in the
[bootstrap follow-up](2026-12-query-bootstrap-and-empty-head.md). Abstract path rewrites bind the original operand and fallback as before.
CAS rewrites retain the original operand and use the same known revision for their metadata.
VALIDTIME rewrites still receive the original document function and deferred point, preserving
runtime index checks and fallback. Borrowed stores/sessions remain borrowed. No resolver is added
at execution: Doc, DocByPointInTime and IndexExpr already distinguish implicit revision defaults
from explicit revision/instant operands. Duplicate literal parsing is removed from the walkers.

## Review follow-up: the borrowed session had no owner, and a token's names were never checked

- Fix / issue: review findings `unused-session-release-races-in-flight-acquisition`,
  `vectorized-pipeline-refusal-closes-shared-session`, `snapshot-token-resource-name-unvalidated`,
  `snapshot-resource-existence-rechecked-per-lookup`, `temporal-stream-class-left-dead`; QRY-801,
  REST-402, REST-403, CONF-105.
- Symptom: (1) the release rule of the section above closed a session whose only holder had not yet
  begun a transaction: a caller that had taken the handle from `beginResourceSession` and was about
  to read through it found it closed by another thread's refused or empty lookup, and
  `activeTrxCount` cannot tell an idle holder from no holder. (2) The vectorized pipeline resolved
  inside the scope that closes the session when a reader fails to open, so a refusal there closed
  the shared session as the collections used to; the routing stages that build that expression are
  disabled in `SirixOptimizer`, so today only its own interface reaches it. (3) A snapshot token's database and resource names
  were decoded without any check, so a client-supplied `../x` reached the lookup path as a name.
  (4) Every collection lookup of a request re-ran `existsResource` for every recorded pin, so a
  query with many selections paid repeated file-system work for an answer that is fixed per request.
  (5) `TemporalSirixJsonItemStream` had no production caller left and the navigation it was written
  for built an anonymous stream over a private copy of its rule.
- Trigger: (1) hold a session handle without a transaction while another selection resolves to an
  empty revision or is refused. (2) Evaluate a vectorized pipeline expression under a refusing resolver. (3) Send
  a token naming `db/../res`. (4) Page a query that looks the same database up per selection.
- Root cause: the release rule inferred ownership from a count that does not record ownership.
  `Database.beginResourceSession` defines the opposite: it hands out one session per resource and
  keeps its lifetime, and a borrower owns only the transactions it starts. The reviewed fix of the
  previous round made the lookup a second owner of a session it merely borrowed, which no in-use
  signal available to it can make safe. The token's names were trusted because validation had been
  written for the fields that encode numbers, not for the keys that name targets, and the existence
  check was written per lookup because the snapshot had no memory of what this request had checked.
- Correction: the collections and the vectorized pipeline release nothing for an answer of no
  document or a refusal; the session stays cached on the database handle that owns it, and only a
  failed reader open still tears the resource down. `QuerySnapshot.decode` checks every recorded
  database and resource name with `ResourceConfiguration.canonicalResourceName`, the one canonical
  naming rule of the engine, and answers the existing malformed-token 400 for anything else, and
  the snapshot remembers the recorded resources it has verified for this request so each is checked
  once, while a resource it records during evaluation is checked by the next lookup that covers it.
  The temporal navigation's materialization rule moved into `TemporalSirixJsonItemStream`, which
  `jn:past`/`jn:future`/`jn:all-times` now return and `jn:last` shares.
  **Superseded on 2026-12-24:** a failed reader open no longer closes the session either; see
  [the write-up](2026-12-24-failed-lookup-closes-session.md).
- Why tests missed it: the collection regressions asserted the release rule itself, which is why
  they passed while it was wrong; no test held a session without a transaction across a lookup. The
  vectorized source had no refusal case, every token test was built from names a server issues, and
  no test counted file-system work per request.
- Regression: the refusal and empty-revision cases of both collection regressions now prove a
  borrowed idle session is still the database's session and still reads the document afterwards;
  `ImplicitRevisionResolverTest.aRefusedVectorizedSourceKeepsTheBorrowedResourceSessionUsable`
  builds the pipeline expression from the routing stage's properties and asserts the same; `QuerySnapshotTest` covers every
  unaddressable name shape, the round trip of the names the API accepts, and one existence check per
  recorded resource per request with a counting database; `QueryRevisionPagingTest` answers 400 for
  a token naming an unaddressable target over HTTP. Oracles are
  `Database.beginResourceSession`'s documented ownership, CONF-105's naming rule and REST-402/403.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

## Review follow-up: the token validator refused the names the server wrote

- Fix / issue: review finding `snapshot-token-records-noncanonical-names`; REST-402, CONF-105.
- Symptom: a paged query whose source is spelled non-canonically answered a token that the next
  page refused with 400 "Malformed snapshot token". `jn:doc('db','./res').items[]` records the pin
  under `./res`, and the name check the previous section added rejects a key whose canonical form
  differs, so the server refused a token it had issued itself one request earlier. The same holds
  for `'res/'` and for a database spelled `'./db'`.
- Trigger: `POST /` with `{"query":"jn:doc('db','./res').items[]","startResultSeqIndex":0,
  "endResultSeqIndex":3}`, then the same query with the `Sirix-Snapshot` token it answered.
- Root cause: two spellings of one identity. The engine canonicalizes a name before it opens a
  resource, but the resolver is handed the query literal, and the pin map keyed on that literal
  while the validator demanded the canonical form. A query literal never passes the path-parameter
  validation, so nothing upstream had narrowed it. The same split made
  `ImplicitRevisionResolver.forItem`, which passes the session's canonical name, able to record a
  second pin for a resource another selection had already pinned under its raw spelling.
- Correction: the snapshot keys a pin canonically at the one boundary that records it: the resource
  by `session.resourceConfig.name`, the name the engine opened it under, and the database by its
  own canonical form, which the recorded-target checks apply to their argument as well. The
  `resource` parameter of `revisionFor` had no reader left and is gone. Decoding stays strict, so a
  name no request can address is still the malformed-token 400 of the previous section.
- Why tests missed it: every token test used names that are already canonical - `res`, `res..2`,
  `my.resource-2` - and the only non-canonical names in the suite were the malformed cases, which
  assert the 400 the fix must keep. No test issued a token and sent it back for a spelling the
  engine accepts but the validator does not.
- Regression: `QueryRevisionPagingTest.aWindowOfAnAliasedSourceContinuesItsSnapshot` pages
  `jn:doc('./db','./res')` over HTTP, commits between the pages and asserts the second window reads
  the pinned revision under the identical token;
  `QuerySnapshotTest.anAliasedSpellingRecordsTheCanonicalPin` asserts the recorded token's JSON,
  that a second spelling finds the same pin instead of adding one, and that the recorded-target
  checks answer for either spelling. Oracles are REST-402's token content and CONF-105's naming
  rule.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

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

## Review follow-up: keeping the resolver out cost the index route

- Fix / issue: review finding `optimizer-declines-unresolved-explicit-operand-rewrites`; QRY-801.
- Symptom: correct answers, full scans. Every `jn:open(..., <instant>)` source and every revision
  operand that is not an `Int32` literal - a variable, an `xs:*` constructor - lost its path, name
  and valid-time index route, with or without a snapshot. `jn:open('db','res',xs:dateTime($t))[]`
  with a valid-time stabbing predicate scanned the whole array where it used to stab the index.
- Trigger: any such source compiled by `AbstractJsonPathWalker` or `JsonValidTimeStep`.
- Root cause: one value served two different questions. The probe revision, whose only job is to
  find the index metadata at compile time, was conflated with the revision the plan reads. Keeping
  the implicit resolver out of explicit probes was therefore implemented by abandoning the probe,
  and with it the rewrite, instead of probing a revision the resolver does not own. Before this
  branch both sites probed the physical head; the branch replaced the head with the resolver and
  then had to decline wherever the resolver was not allowed.
- Correction: `RevisionData.probeRevision` answers the probe question once for all three walkers -
  the resolver for a selection that names no revision or names literal -1, the named revision when
  it is an `Int32` literal, the resource's physical head for anything that only resolves at
  runtime. No site declines, and the CAS step's conditional skip of its own probe is gone with the
  rest. The plan still binds the original operand, so `IndexExpr` resolves the selected revision per
  evaluation and falls back to the generic pipeline when the index is absent there.
- Why tests missed it: `ValidTimeIndexOptimizerRewriteTest`'s six rewrite shapes all use `jn:doc`
  with no revision argument, and `ImplicitRevisionResolverTest` asserted answers and resolver call
  counts but never which route ran - so losing the route changed no assertion.
- Regression: ImplicitRevisionResolverTest.unresolvedExplicitOperandsKeepTheirIndexRoute asserts the
  optimized plan of each walker's route for `jn:open(..., xs:dateTime(...))`, `jn:doc(...,$rev)` and
  `jn:doc(...,xs:int(1))`, that the probe calls no resolver, the historical answers, and that an
  index missing in the evaluated revision falls back while still answering correctly. The oracles
  are QRY-801, the literal stored data and the compiler's public optimized plan - the one
  `?plan=true` serializes; a declined rewrite leaves no index node in it.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

Caller trace: `JsonPathStep`, `JsonObjectKeyNameStep` and `JsonCASStep` share
`AbstractJsonPathWalker`, so one probe rule covers all three; `JsonCASSourceStep` and
`JsonValidTimeStep` call it directly. An implicit selection resolves and pins exactly as before, a
literal revision is probed at itself, and the empty-sequence operand keeps the head probe it had
before this branch. The empty-sequence shortcut for an absent path segment still requires
`operand() == null`, so a runtime operand can never be rewritten to the empty sequence.

## Review follow-up: an empty revision kept its session, a pruned one blamed the snapshot

- Fix / issue: review findings `xml-collection-empty-revision-retains-its-session` and
  `pruned-explicit-revision-blamed-on-the-snapshot`; QRY-801 / REST-403.
- Symptom: (1) under a pin resolving to the empty revision 0, `xn:doc` and the XML collection's
  document sequence answered nothing but left the resource session open for the store's lifetime,
  where the refusal arm of the same method releases it. (2) A paged request naming `revision=1`
  whose revision 1 retention pruned was answered `Snapshot is gone: a revision it pins was pruned`
  and told to start a new snapshot - which cannot help, because the explicit revision stays gone.
- Trigger: (1) `xn:doc('xdb','res')` under a resolver answering 0. (2) page `/db/res?revision=1`,
  prune revision 1, continue with the token.
- Root cause: (1) the arm that answers "no document" returned before the method's own
  release step, so one method released its session on a throw but not on an empty answer. (2) one
  message asserted a cause the wrapper cannot know: `openPinned` spans the context open and the
  whole evaluation, which read pinned and explicitly named revisions alike.
- Correction: (1) both empty-revision arms release the session when no other reader holds an open
  transaction on it - the signal that this lookup was its only user - and keep it otherwise, so a
  cached document, an explicit selection or a writer sharing the session is untouched; that release
  rule is withdrawn by the last section, while the answer of no document itself stands. (2) the 410
  stays, as every pruned-revision route of this API answers it; the message now names the revision
  as one this request reads and scopes the new-snapshot guidance to a pinned one.
- Why tests missed it: the session invariant was asserted for the refusal arm only, and the pruned
  tests asserted the status and the absent token header, never the message a client acts on.
- Regression: XmlCollectionQueryRegressionTest.anEmptyRevisionKeepsTheBorrowedResourceSessionUsable
  covers the idle and the already-reading borrowed session for both arms through the real
  collection, and QueryRevisionPagingTest.aPrunedRevisionIsNotAttributedToTheSnapshot pages an
  explicit revision, prunes it and asserts the 410 body does not claim a pin. Oracles are QRY-801's
  absence rule, `activeTrxCount` as the session's own reader count, and REST-403's attribution
  rule.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

## Review follow-up: a refused resolution closed a session other readers held

- Fix / issue: review findings `xml-collection-refusal-closes-a-shared-session` and
  `json-collection-empty-revision-retains-its-session`; QRY-801.
- Symptom: (1) when the store's resolver refused - `QuerySnapshot.revisionFor` raises for a pin that
  is gone - the refusal arms of both collections closed the one session the database hands out for
  that resource, force-rolling back an in-flight writer and closing the reader of a preceding
  explicit selection; a caller that recovered from the refusal, an XQuery `try`/`catch` or a
  fallback to an explicit revision, then found a dead reader and lost uncommitted work, with no
  error naming the real cause. (2) The JSON collection never released the session of an implicitly
  resolved empty revision, where the XML collection does, and opened a reader on revision 0 only to
  discover there was no document.
- Trigger: (1) hold a writer on `A`, or `xn:doc('db','A',1)`, then evaluate `xn:doc('db','A')` under
  a resolver that refuses. (2) `jn:doc('db','res')` per resource under a resolver answering 0.
- Root cause: session ownership was decided by the shape of the outcome instead of by what the
  lookup owned. A throw took the collections' pre-existing "a failed operation releases the
  resource and evicts its caches" path, which predates the resolver and is right for a failed
  reader open - the reader may already be half-acquired - while a refusal happens before the lookup
  owns anything at all. And the empty-revision rule was written into the arms the previous finding
  named, the two XML ones, so the JSON half of the same spec sentence was never implemented.
- Correction: every implicit resolution in either collection now goes through the one method that
  asks the resolver, the refusal reaches the caller unchanged, and the JSON collection answers an
  empty revision without opening a reader for it, for its named document, single document and
  document sequence alike. A failed reader open kept the pre-existing contract then, so
  `failedOperationsReleaseReadersAndAllowAFreshHistoricalRead` and
  `failedImportsReleaseTheirSessionAtBothTransactionBoundaries` held as they were written. The
  release half of this correction - closing the session when no transaction was open on it - was
  withdrawn by the next section; the opening-no-reader half and the unchanged refusal stand.
  **Superseded on 2026-12-24:** a failed reader open no longer closes the session either; see
  [the write-up](2026-12-24-failed-lookup-closes-session.md). Both tests now cover a failed write
  alone: the first is `failedWritesReleaseReadersAndAllowAFreshHistoricalRead`, without its four
  lookup cases, and the second is `failedImportsKeepTheSessionOnceTheirWriteIsCommitted`, which
  asserts the opposite once the import's write is committed.
- Why tests missed it: the refusal test held no transaction on the session it watched, so the
  destructive rule and the safe one both passed it; the JSON side of the ownership sentence had no
  test at all. `JsonCollectionRootTest` did hold the session - as a bare handle with no transaction -
  and reused it after the empty lookups, which is what made the withdrawn release rule visible.
- Regression: the refusal and empty-revision cases of `XmlCollectionQueryRegressionTest` and the
  three routes of `JsonCollectionQueryRegressionTest` cover a refusal and an empty revision with an
  idle borrowed session and with a real reader of another selection open, and assert that no reader
  is opened for revision 0. Oracles are QRY-801's ownership rule and `activeTrxCount` as the
  session's own reader count.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

Contract class: **restore**.

## Review follow-up: the identity was re-derived from the request, not taken from what was opened

- Fix / issue: review finding `snapshot-database-key-noncanonical-fallback`; maintainer decision
  019; REST-402, CONF-105.
- Symptom: no request could be shown to reach it, which is the finding: the previous section's
  writer canonicalized the name a request supplied and kept a branch that recorded the raw spelling
  when the name had no canonical form - `a/db`, a name with a NUL byte. Decoding refuses exactly
  those keys, so had the branch ever run, the page reporting more results would have answered a
  token whose continuation is a 400. Either way it was a path the intent does not ask for.
- Trigger: none demonstrable through the API. `PathValidation.validatePathParam` keeps a path
  parameter to one segment, and a query literal can only name a database that already exists under
  the store location, which a multipart name does not.
- Root cause: the identity was being reconstructed from the request at every recording, instead of
  read off the object the request had already resolved. A name is one spelling of a database; the
  directory the engine opened is the database. Reconstruction needs a rule for every spelling that
  resolves to nothing, which is where the extra branch came from.
- Correction: a pin now takes both names from the open resource session - the resource by
  `resourceConfig.name`, its database by the directory the resource lies in, read as
  `SirixVectorizedExecutor.acceptsDocument` reads it - so `revisionFor` needs no name argument and
  no normalization per call, and two spellings of one physical database share one pin. The
  recorded-resource check takes the same identity from the database it was handed, so it needs no
  name argument either. The one place with no object to ask, a lookup that found no database,
  resolves the name it was given and answers nothing for a name with no canonical form; the raw
  fallback is gone. Decoding is unchanged, and so is the behaviour of every name that is invalid
  under the existing rules.
- Why tests missed it: the previous round's tests passed canonical and aliased names, both of which
  the canonicalizing writer handled; nothing asserted where the recorded identity comes from, so a
  writer reconstructing it and a writer reading it off the session were indistinguishable.
- Regression: `QuerySnapshotTest.aPinNamesTheDirectoryTheResourceLiesIn` records through sessions
  opened in `./db` and `db/`, asserts the single recorded pin and the token's JSON, that an open
  database spelled `./db` answers for the pin, and that a lookup which found no database refuses a
  recorded spelling but not a name that names no directory of the location.
  `QueryRevisionPagingTest.aWindowOfAnAliasedSourceContinuesItsSnapshot` keeps paging
  `jn:doc('./db','./res')` over HTTP under one token. Oracles are REST-402's token content and
  CONF-105's naming rule.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

Contract class: **restore**.

## Review follow-up: the identity was read off the session on every row

- Fix / issue: review findings `snapshot-pin-key-recomputed-per-row` and
  `resolver-interface-carries-unread-name-arguments`; maintainer decision 020; QRY-801, REST-402.
- Symptom: taking the pin's identity from the open resource session moved work into the hot path.
  `QuerySnapshot.revisionFor` walked `resourceConfig.resource.parent.parent.fileName.toString()` -
  three `Path` objects and a decoded `String` - on every resolution, and a resolution is a
  per-query-row event under a token: `sdb:most-recent-revision`, `sdb:is-deleted`,
  `sdb:item-history`, `jn:first-existing`, `jn:last-existing` and the four forward navigations all
  ask the resolver once per call. Before the pin existed those functions read a session field and
  allocated nothing, which is what AGENTS.md's hot-path rule requires of work done per row.
- Trigger: a paged query under a token whose rows call any of those functions, one walk per row.
- Root cause: the identity is invariant for an open session - a resource does not change directory
  while it is open - but it was being derived at the point of use rather than once per handle. The
  same round's correction also left the resolver seam carrying `database` and `resource`, which no
  implementation read any more: every call site still had to produce them, and the REST resolver
  was written `{ _, _, session -> … }`.
- Correction: the request's snapshot memoizes the database name per `ResourceConfiguration` it has
  resolved, by identity, so a resolution after the first for an open resource does no path work;
  the memo lives on the request's snapshot and nothing is shared between pages. The resolver seam
  is narrowed to `int revision(ResourceSession<?, ?> session)` - the session names the resource and
  its directory - and every call site, the two collections, the index and vectorized routes, the
  store-bound executors, the optimizer probe and `forItem` drop the two arguments they computed
  only to pass on. `MOST_RECENT` keeps answering the session's most recent revision.
- Why tests missed it: the suite asserted resolver answers and call counts, and both are unchanged
  by where the key comes from; no test asked how much work one resolution does, and the work
  budgets cover query-module read paths rather than the REST snapshot.
- Regression: `QuerySnapshotTest.theDatabaseOfAnOpenResourceIsWalkedOncePerRequest` resolves one
  configuration three times and asserts the session's configuration is asked for its path once,
  that a second resource is asked once for itself, and that a continued snapshot asks again - no
  cross-request cache. The oracle is AGENTS.md's hot-path rule plus REST-402's token content, which
  the asserted token bytes pin down. `ImplicitRevisionResolverTest.theResolverIsAskedForTheResourceItResolves`
  now reads database and resource off the session it is handed, which is QRY-801's narrowed contract.
- Lesson: [explicit probe identity](../lessons.d/explicit-revision-optimizer-probes.md).

Contract class: **restore**.

