# REST API Compatibility

This guide describes the current SirixDB REST surface and its caveats, and, in
[On-disk format: reader and writer guarantees](#on-disk-format-reader-and-writer-guarantees), what
a reader and a writer promise for stored bytes. The
[REST specification](../spec/REST-api.md#rest-101--one-rest-schema-baseline)
owns the 1.0 release baseline and records unresolved schema contradictions;
the current schema is not a frozen 1.0 conformance claim. The machine-readable contract is
[`bundles/sirix-rest-api/src/main/resources/openapi.yaml`](../bundles/sirix-rest-api/src/main/resources/openapi.yaml),
served by every server at `GET /openapi.yaml` (unauthenticated, like
`/health` and `/metrics`).

## Schema surface

For the compatibility boundary, see
[REST-102](../spec/REST-api.md#rest-102--compatible-rest-evolution).
The schema covers:

* Database/resource CRUD (`PUT`/`GET`/`DELETE`/`HEAD` on `/{database}` and
  `/{database}/{resource}`, multipart bulk upload on `POST /{database}`),
  including `hashType`, `descendantCounts`, `useDeweyIDs`, `commitMessage`,
  `commitTimestamp`, and the repeatable `nameIndex` of JSON resource creation
  ([REST-221](../spec/REST-api.md#rest-221--name-indexes-built-by-the-creating-commit),
  rejected with 400 on `POST /{database}` and on an XML body).
* Query execution (`GET`/`POST /`, and resource-scoped queries) with
  `startResultSeqIndex` / `endResultSeqIndex` pagination, read from the query
  string on every query route and from the JSON body on the `POST` ones;
  `startResultSeqIndex` is what opens a window, alone running to the end of the
  result sequence, and `endResultSeqIndex` bounds it, so the end bound requires
  the start bound; a query that changes data or commits refuses a window with 400
  ([REST-219](../spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query));
  the JSON result wrapper `{"rest": […]}`.
* Paged query continuation: a windowed response carries `Sirix-Result-More` and
  the opaque `Sirix-Snapshot` token, which the next window sends back as
  `snapshot` (query string, or JSON body on the `POST` routes) so that every
  revision the query does not name reads what the first window read; a token
  whose resource or revision is gone answers 410, and `snapshot` without
  `startResultSeqIndex` 400. A read without `query` ignores the parameter — see
  [REST-401 to REST-404](../spec/REST-api.md#rest-401--query-result-window-and-continuation-signal),
  which own the contract.
* Revision selection (`revision`, `revision-timestamp`,
  `start-/end-revision`, `start-/end-revision-timestamp`) and the JSON
  serialization parameters (`nodeId`, `maxLevel`, `maxChildren`,
  `nextTopLevelNodes`, `startNodeKey`, `numberOfNodes`, `withMetaData`
  (see the schema's parameter definition for its accepted values), `prettyPrint`).
* `dropWhitespaceOnlyText` of the routes that take an XML document, and `prettyPrint` for XML answers
  ([REST-227](../spec/REST-api.md#rest-227--the-content-of-an-xml-document-over-rest)).
* The wire formats: the metadata-wrapped node
  (see the schema's `NodeMetadata` definition),
  the multi-revision envelope
  (`{"sirix": [{"revisionNumber", "revisionTimestamp", "revision"}, …]}`,
  XML: `<sdb:sirix>`), the history entries
  (`{"history": [{revision, revisionTimestamp, author, commitMessage}]}`),
  the flat diff document
  (`{database, resource, "old-revision", "new-revision", diffs: [{insert|delete|update|replace: …}]}`),
  and the error envelope (`{"statusCode", "message"}`, with `commitOutcome`, `database`,
  `resource`, `revision` and `commitTimestamp` added when a commit's outcome is unknown).
* The diff tree: `GET /{database}/{resource}/diff` with `format=tree`, its scope, range and
  grouping parameters, the `Sirix-Diff-Source` response header, the `sirix-diff-tree`
  object and its records — see the [guide to the diff tree](DIFF_READ.md), which owns the
  request shape and the response contract.
* `ETag`/`If-Match` optimistic concurrency on node-targeted updates/deletes, on the delete of a
  whole resource, on the revert route and on the create-or-replace `PUT`, with the conditional-write
  token: 412 for a stale token, 428 for a missing required one. On `PUT` the token is checked
  against the resource the replacement would destroy and is required of it again when the replacement
  is published, so a commit that lands while the body is read is answered 412 and survives;
  `If-Match: *` is the deliberate overwrite, and
  a replacement keeps the `requirePreconditions` setting of the resource it replaced; the legacy
  request `ETag` header is no precondition on that route. A delete of a whole database, the
  server-wide delete, the creation of a database and a multipart upload address
  no resource the token could be about: a supplied precondition — `If-Match`, `If-None-Match` or the
  legacy request `ETag` header — answers 400 on each of them, and a
  database holding a resource that requires preconditions, or an upload naming one, answers 428
  before anything is removed or imported.
  [REST-204](../spec/REST-api.md#rest-204--conditional-write-token-preconditions),
  [REST-211](../spec/REST-api.md#rest-211--conditional-write-failure-response),
  [REST-212](../spec/REST-api.md#rest-212--precondition-scope-for-root-and-query-mutations) and
  [REST-217](../spec/REST-api.md#rest-217--resource-create-or-replace-preconditions) own it.
* Node hashes are off by default: a resource created without `hashType` gets
  `NONE`. `hashType=ROLLING` on resource creation turns them on. The choice is
  part of the persisted resource settings and is not changed by a later request
  ([REST-216](../spec/REST-api.md#rest-216--supported-hash-kind-creation-parameter)).
  `ETag` and `If-Match` do not depend on it: they carry the conditional-write
  token on every resource, and a node hash is never a precondition.
* Content negotiation: a GET of a resource answers in the format it stores
  unless `Accept` names only the other one; a query without a resource answers
  in `application/json` by default and in `application/xml` via `Accept`.
* Cross-origin access: every documented response header is listed in
  `Access-Control-Expose-Headers`, and every documented request header — the
  `If-Match`/`If-None-Match` preconditions above — in the preflight's
  `Access-Control-Allow-Headers`, alongside the transport headers a request
  needs anyway (`Authorization`, `Content-Type`, `Accept`)
  ([REST-220](../spec/REST-api.md#rest-220--cross-origin-header-access)).
* HTTP metric names on `/metrics` (`http_requests_total`,
  `http_request_duration_seconds*`, `http_active_requests`).

## Current caveats and experimental features

The schema identifies experimental capabilities; REST-102 owns their compatibility
treatment. Other caveats below record implementation/schema conflicts rather than
additional compatibility exemptions.

* `GET /{database}/{resource}/pathSummary` — the whole endpoint. The schema
  describes the typed rows and refusals of
  [REST-501 to REST-503](../spec/REST-api.md#rest-501--path-summary-request-and-revision-selection)
  ahead of the handler; the chapter records where the served route diverges.
* `plan` / `planStage` on queries, and especially the **plan JSON shape**,
  which serializes an internal compiler structure.
* `maxNodes`, `validFromPath`, `validToPath`, `useConventionalValidTime` on
  resource creation (bitemporal/import tuning).
* The `POST /{database}/{resource}` content-type dispatch: `application/json`
  /`application/xml` mean *update*, anything else means *query* — so a
  resource-scoped query cannot be sent as `application/json`. Odd, documented
  as implemented, likely to be revised.
* `POST /` (and `GET /`) with a missing/empty `query` falling back to the
  database listing — don't rely on it.
* Empty and updating query response shapes: see the `executeQuery` responses
  in the [OpenAPI contract](../bundles/sirix-rest-api/src/main/resources/openapi.yaml).
* Preconditions on the resource-scoped query routes are evaluated, with 409 and 428 for what a
  query may not change, but what a refused query leaves behind after one of its functions already
  committed is not settled; see
  [REST-212](../spec/REST-api.md#rest-212--precondition-scope-for-root-and-query-mutations).
* A diff of an XML resource is refused with 400; see
  [REST-208](../spec/REST-api.md#rest-208--json-only-diff).
* The `sirix_*` and `jvm_*` gauge set on `/metrics` — names follow Prometheus
  conventions but track internals and may evolve.
* `auth.mode=none` (local development) — an operational switch, not part of
  the wire contract.

## Deprecation policy

* Deprecations are announced in the release notes of the release that
  introduces them.
* A deprecated path/parameter/field keeps working for **at least one further
  minor release** after the announcement. Removal also follows
  [CONV-105](../spec/CONV-conventions.md#conv-105--compatibility-and-versioning),
  as required by REST-102, and is noted in release notes.
* Experimental items are exempt; they only get a release-notes mention.

### Removed without an alias

| Removed | Replacement | Contract and rationale |
|---|---|---|
| Query parameter `lastTopLevelNodeKey` on JSON resource serialization (`GET` without `query`) | `startNodeKey` | [REST-213](../spec/REST-api.md#rest-213--retired-pagination-parameter) |

Clients that send `lastTopLevelNodeKey` must send `startNodeKey` instead, retaining
`nextTopLevelNodes` as the page size. Verify that the client or SDK emits the new name
before retrying.

## Java source compatibility

`NodeReadOnlyTrx.getLastModifiedRevisionNumber()` is abstract, like
`getPreviousRevisionNumber()`. External implementations must implement the new
accessor or inherit it from a reader implementation or forwarding reader.
JSON and XML readers follow
[VER-206](../spec/VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping);
path-summary readers explicitly reject the operation with
`UnsupportedOperationException`, as they do for the previous-revision accessor.

`ResourceConfiguration.Builder.hashKind(HashType)` is renamed to `hashType(HashType)`, the name
every other surface uses, without an alias. Code that calls `hashKind` must call `hashType`; the
default (`HashType.NONE`) and the persisted settings are unchanged.

## On-disk format: reader and writer guarantees

The REST API and the Java API sit on stores, and an upgrade of either is also an upgrade of the
engine that reads and writes them. These are the guarantees for the stored bytes, in the terms of
the format guide ([DISK_FORMAT §6](DISK_FORMAT.md#6-compatibility-after-10)); the rules are owned
by [FMT-403](../spec/FMT-disk-format.md#fmt-403--compatibility-after-10). *1.0* means any 1.0.x
release and a *later release* any release after it that keeps format version 1.0. A store written
before 1.0 is read by no release
([FMT-401](../spec/FMT-disk-format.md#fmt-401--10-format-baseline)): move its data by export and
import.

**Reader guarantees.**

* Every release from 1.0 on reads every store a 1.0 writer produced, in every revision, with no
  conversion step.
* A 1.0 reader reads a store that a later release wrote as long as the store carries no feature bit
  it does not know. It skips what it is allowed to skip, an optional page-extension entry and the
  settings `extensions` object, and nothing else.
* A 1.0 reader never guesses. A store with an unknown `incompat` bit is refused when its resource
  is opened; an unknown page kind, record kind, index type, page flag, required page-extension
  entry, hash form, codec ID, settings member or format version is refused where it is read. A
  refused feature bit raises `UnsupportedStoreFeatureException`, a refused format version (of a
  file, a page or the settings) its subtype `UnsupportedFormatVersionException`, and another
  refused value inside a page an `IllegalStateException`. Each names what was found, and for a
  reserved value it says what the value is reserved for. A refused open changes no byte of the
  store.
* A store with an unknown `readOnlyCompat` bit opens for reading only: every revision reads, every
  write is refused, including revert, truncate and index creation.

**Writer guarantees.**

* A 1.0 writer emits no reserved and no retired value
  ([reserved values](DISK_FORMAT.md#2-pages)), and never changes the bytes of a committed revision.
* A later release that writes to a 1.0 store leaves it readable and writable by 1.0 until the store
  first uses a feature 1.0 does not have. It sets the feature bit for that feature in the commit
  that first writes it, and never clears a bit.
* A 1.0 writer refuses to write a store with an unknown `readOnlyCompat` or `incompat` bit, and it
  keeps an unknown `compat` bit across its commits. A page it rewrites loses optional
  page-extension entries it does not know; anything that has to survive such a rewrite is protected
  by a `readOnlyCompat` bit instead.
* Maintenance tools, backup and restore among them, refuse a store with any feature bit they do not
  know, in any of the three words, and change nothing.

**What this means for an upgrade.** Upgrading the engine does not change a store. A store becomes
unreadable for an older engine only when a feature of the newer engine is first used on it, and
from then on the older engine refuses it, or opens it read-only, with an error that names the bit.
There is no downgrade conversion; to go back, restore a backup taken before the feature was used.
The executable form of these guarantees is `io.sirix.format.FormatCompatibilityFixtureTest`.

## Recent wire-format changes (already in effect)

* **Per-node history.** Full resource-read metadata now exposes the node revision
  pair. See [REST-222](../spec/REST-api.md#rest-222--node-revision-metadata)
  for scope, history traversal and XML namespace/collision rules, including the
  namespace change for standalone `emitMetaData()`.
* **Concrete fused node-type names.** `withMetaData` now reports the stored
  node kind verbatim — object members fused with their value are
  `OBJECT_NAMED_OBJECT|ARRAY|STRING|NUMBER|BOOLEAN|NULL` (instead of the
  legacy `OBJECT_KEY` + separate value node), **consistently across the
  unbounded, limited (`maxLevel`/`maxChildren`), and paginated
  (`nextTopLevelNodes`) serializers** (the latter two historically collapsed
  the name to `OBJECT_KEY`).
* **Fused-member values are bare arrays.** The metadata-wrapped `value` of a
  named object/array member is a bare array of child entries — there is no
  inner `{metadata, value}` wrapper node anymore; clients re-wrap using the
  member's own `metadata.childCount`.
* **An empty object is `{}` in the metadata form.** A `withMetaData` read used to
  write the empty object of an object member as `[{}]`, unless a limit such as
  `maxLevel` was set too. It is now `{}` in every read — see
  [REST-224](../spec/REST-api.md#rest-224--value-and-extent-of-a-json-resource-read).
* **Limits and indentation of a JSON read.** `maxLevel` and `maxChildren` apply at their whole
  64-bit value; a value above 32 bits used to be cut to its low half. With `prettyPrint`, a line of a
  metadata read or of a revision envelope is indented by its depth; it used to move to the right
  after each empty member. A plain read at an empty member, or cut by `numberOfNodes` before an
  object's first member, has other line breaks too. Only white space differs.
* **Multi-revision envelope.** Range reads (`start-revision`/`end-revision`
  and timestamp forms) wrap results in `{"sirix": […]}` (JSON) /
  `<sdb:sirix>` (XML); single-revision reads stay unwrapped.
* **XML responses are `application/xml`.** The XML pipeline — selected by the
  content negotiation above, owned by
  [REST-203](../spec/REST-api.md#rest-203--serialization-revision-selection) —
  yields `<rest:item>`-wrapped output with `rest:id` node keys.
* **XML answers are not indented unless asked.** The text of a document comes back as it was stored,
  so an answer without `prettyPrint` has no added line breaks.
* **Client errors are 400s.** Invalid query expressions (`err:` codes) and
  malformed parameters now map to 400 with the engine/validation message
  (previously masked as generic 500s).
* **Refusals name what was wrong** ([REST-203](../spec/REST-api.md#rest-203--serialization-revision-selection),
  [REST-231](../spec/REST-api.md#rest-231--a-body-or-a-format-the-route-cannot-take)). What a client sees differently:

  | Request | Before | Now |
  |---|---|---|
  | two of `revision`, `revision-timestamp`, a number range, a time range | 200 for one of them | 400 |
  | one end of a range | 200 for the most recent revision | 400 |
  | `/history` with `revisions` and a range | 200 for `revisions` | 400 |
  | a body that cannot be parsed | 500 | 400 |
  | a JSON update with `nope`, or a JSON body with a second value | stored | 400 |
  | an unsupported or missing `Content-Type` on a creation, an upload or a revert | 404 | 415 |
  | a document in the format the database does not store | 500 | 415 |
  | `Accept` naming only the format the resource does not store | 500 | 406 |
  | `Accept` without JSON on `/history`, `/diff`, `/pathSummary` | 404 | 406 |
  | `/history`, `/diff` of an absent database or resource | 500 | 404 |
* **One rule for every switch**
  ([REST-230](../spec/REST-api.md#rest-230--a-switch-is-true-empty-or-false)). It covers `prettyPrint`,
  `nodeIdentity`, `plan`, `withResources`, `include-data`, `descendantCounts`, `useDeweyIDs`,
  `useConventionalValidTime` and `autoCreateValidTimeIndex`: `true` or an empty value is on, `false` is
  off, anything else is 400 and names the parameter. What a client sees differently:

  | Request | Before | Now |
  |---|---|---|
  | `prettyPrint=false` | indented | not indented |
  | `prettyPrint=1`, or any other value | indented | 400 |
  | `?plan`, `?nodeIdentity`, `?withResources`, `?include-data`, `?useDeweyIDs`, `?useConventionalValidTime` without a value | off | on |
  | `?autoCreateValidTimeIndex` without a value | off | on |
  | `?descendantCounts` without a value | 400 | on |
  | `TRUE` for a switch other than `descendantCounts` | on | 400 |
  | `FALSE`, `0`, `1`, `yes` for such a switch | off | 400 |
  | `"plan"` in a query body with a value that is no boolean | 500 | 400 |
  | `"nodeIdentity"` in a query body with a value that is no boolean | off | 400 |
  | an XML answer without `prettyPrint` | indented | the stored content, nothing added |

* **`plan=true` wraps a windowed result too** ([REST-228](../spec/REST-api.md#rest-228--the-plan-accompanies-the-result)).
  A client that sent both and read `rest` from the top level reads it from `results` now.
* **`descendantCount` follows the resource setting, not the node hash.**
  With full `withMetaData` the field is emitted exactly when the resource was
  created with `descendantCounts` on, and only on container nodes (objects,
  arrays, fused named objects and arrays, the document root) — see
  [REST-215](../spec/REST-api.md#rest-215--descendant-counts-in-serialized-metadata).
  On the default settings — no node hashes, counts on — every container now
  carries it where a response carried none before, because the field used to
  follow a nonzero node hash and a resource without hashes has none. With
  `hashType` ROLLING the field is gone from leaves: the wrapper metadata of a
  paginated read (`nextTopLevelNodes`, `startNodeKey`) carried
  `"descendantCount":0` for a leaf node, which the unbounded and
  `maxLevel`/`maxChildren` reads never did. With `descendantCounts` false no
  response carries the field, at either hash kind. A diff tree
  now derives count availability from the same setting: on the
  default settings every container carries `descendantCount`, and `size`,
  `oldSize`, `descs` and `mods` are exact with `exact` true — `size` and
  `oldSize` from the stored counts — where that read used to report lower bounds
  with `exact` false and no `descendantCount` on an unhashed resource. Only
  `descendantCounts` false still gives those lower bounds — see the
  [count-source seam](DIFF_READ.md#sources-and-concurrency).
* **One diff endpoint.** The tree of the changes between two revisions moved from the
  resource read (`GET /{database}/{resource}?diffAgainst=M`) to
  `GET /{database}/{resource}/diff?format=tree`. `diffAgainst`, `rootSide`, `startNodeSide`,
  `lastChildKey`, `lastChildSide`, `changeBudget` and `runMin` mean nothing to the resource read any
  more, on GET and on HEAD, which answer as if they were absent. The answer is an object with
  the root record under `root`. The flat list stays the default of the diff route, unchanged, and
  refuses the parameters of the tree with 400. Both forms now accept `first-revision-timestamp`
  and `second-revision-timestamp` instead of the numbers. The guide has a
  [table of the renames](DIFF_READ.md#from-diffagainst-to-formattree) — see
  [REST-312](../spec/REST-api.md#rest-312--one-diff-route-the-revision-pair-and-the-form-of-the-answer).
* **A query needs the right on the database it changes, and opens no server file.** An updating
  query used to need the server-wide `modify`; a role for the one database is now enough, and
  `jn:drop-database` needs `delete` alone. The functions of the namespace `io`, `bit:mkdir`,
  `bit:load` and `xn:serialize` with a file argument answer 403 for every caller of the server; the
  command line and embedded queries are unchanged — see
  [REST-226](../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes).
* **`endResultSeqIndex` requires `startResultSeqIndex`.** The end bound alone
  used to be ignored, so a query answered with its whole result sequence (and an
  updating one committed once per request); it is now refused with 400 naming
  both parameters. This tightens accepted input under
  [REST-102](../spec/REST-api.md#rest-102--compatible-rest-evolution), and only
  a client that sends the end bound alone is affected: for a query that changes
  nothing, sending both bounds, the start bound alone (a window to the end of
  the sequence) or neither (the whole sequence) all behave as before. A query
  that changes data refuses every window — see the next entry.
* **A result window on a query that changes data or commits is refused.** Such
  a query — updating, or calling a mutating function such as `jn:store`,
  `jn:replace-resource`, `sdb:commit` or the index DDL — used to answer 200 for
  each `startResultSeqIndex` window and apply its updates again per page, since
  every page re-evaluates the query; a paging client therefore committed one
  revision per page it fetched. It now fails with 400 naming
  `startResultSeqIndex`, before any effect. This too tightens accepted input
  under [REST-102](../spec/REST-api.md#rest-102--compatible-rest-evolution):
  send such a query without a window, and page only queries that read
  ([REST-219](../spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query)).
* **A result window in the JSON body is honoured on the resource-scoped query
  route too.** `startResultSeqIndex`/`endResultSeqIndex` sent in the body of
  `POST /{database}/{resource}` used to be discarded, so the response carried
  the whole result sequence; that route now reads the body after the query
  string, as `POST /` already did. A client that sent a body window to it now
  gets the window it asked for — or the refusal above, when its query changes
  data. A body value that is not a JSON integer answers 400 naming the
  parameter instead of 500, and a fraction is no longer truncated into a
  different window
  ([REST-203](../spec/REST-api.md#rest-203--serialization-revision-selection)).
