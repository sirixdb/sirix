# REST — REST baseline

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 REST semantics beyond the OpenAPI schema: compatibility, auth, resource/revision selection, preconditions, revert, history, diff and error mapping. OpenAPI remains the machine schema; this chapter lists known conflicts rather than duplicating its schemas.

## Requirements

### REST-101 — One REST schema baseline

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt):`start`
- **Verified by:** No existing test mapped. **Planned:** RestOpenApiConformance: parse bundled schema, serve /openapi.yaml, compare bytes, validate positive/negative live responses for every operation.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** The baseline schema still labels itself 1.0.0-alpha22 and contains the XML-diff contradiction. The release artifact is not yet claimed frozen.

The release MUST publish its bundled openapi.yaml as the normative route, parameter and response-schema baseline. The final 1.0 schema MUST be identified by an immutable release revision and checked against live responses. Known contradictions listed here MUST be reconciled before claiming freeze conformance; prose MUST NOT silently declare a conflicting schema correct.

### REST-102 — Compatible REST evolution

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt)
- **Verified by:** No existing test mapped. **Planned:** RestSchemaCompatibilityConformance: compare final 1.0 schema with candidate and replay retained request/response fixtures.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** Compatibility check and frozen schema corpus are planned. Existing API_COMPATIBILITY guide is a lead; current handlers/schema are the baseline evidence.

After freeze, endpoints, required inputs, response types and documented status semantics MUST remain compatible within 1.x. Additive optional fields MAY be introduced; clients MUST tolerate unknown response fields. Removal/renaming or tightening accepted input MUST be reviewed as a breaking change under CONV-105. Experimental capabilities MUST be explicitly labelled in the schema.

### REST-201 — Authentication and mutation authorization

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Auth.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/Auth.kt):`checkIfAuthorized`; [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt); [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`
- **Verified by:** [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt); [QueryMutationAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryMutationAuthorizationTest.kt); [StoreMutationBoundaryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/StoreMutationBoundaryTest.kt); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`viewRoleCannotRevert`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Deployment authentication mode remains configurable; NoneAuth is not a production identity provider. This requirement does not claim auth is enabled in every configuration.

Protected requests MUST require authenticated authorization for the target database. VIEW MUST NOT permit node updates, create/drop, commit, index mutation or revert through either REST CRUD or an updating query. Authorization MUST be checked at mutation boundaries, including indirect collection/store/session operations, before effects. Explicitly public endpoints follow the schema security declarations.

### REST-202 — Path confinement

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [PathValidation.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathValidation.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`
- **Verified by:** [PathValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PathValidationTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt):`anUnsafeUploadNameIsRefusedBeforeAnyWrite` (multipart upload names over the live route) **Planned:** RestPathConformance: encoded traversal, separators, symlink aliases and malformed names over actual HTTP routes, assert no out-of-root side effects.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** PathValidation rejects blank/long names, dot-dot, separators and NUL. It does not itself resolve symlinks; confinement through real filesystem aliases needs implementation evidence and a live-route regression.

Database/resource path parameters MUST be validated before filesystem access and MUST NOT permit traversal, absolute paths or aliases that escape the configured storage root. Rejection MUST leave database/resource state unchanged.

### REST-203 — Serialization revision selection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt); [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`moveToOrNotFound`; [AbstractHeadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractHeadHandler.kt)
- **Verified by:** [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt); [ReadNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeIdValidationTest.kt) (node selection); [ReadNodeKindMatrixTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeKindMatrixTest.kt) (all node kinds across read branches) **Planned:** RestRevisionSelectionConformance: latest, exact, timestamp, microsecond-separated timestamps under VER-204, range, conflicting/incomplete groups and pruned target.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Node selection is covered at route level for GET (with and without `query`) and HEAD, both formats and both hash modes ([#1387](https://github.com/sirixdb/sirix/issues/1387)). Revision-parameter precedence and missing-revision mapping still need route-level coverage; the revision half of the failure requirement is not claimed fully implemented.

GET without a query MUST serialize the requested committed revision/subtree, defaulting to the most recent revision. Numeric/timestamp single selection and start/end ranges MUST follow the schema; a timestamp selector MUST resolve at the microsecond precision of VER-201/204, so two commits inside one millisecond are separately addressable; multiple revisions MUST use the documented JSON/XML revision envelope. Missing node/revision requests MUST fail rather than serialize another cursor position. Conflicting selection groups MUST NOT be silently interpreted as an arbitrary revision.

Node selection by `nodeId` on GET (with or without `query`) and HEAD, for JSON and XML, with or without node hashes. The hash-based ETag behavior below describes the current implementation; REST-205 specifies its planned replacement:

- Absent: plain GET reads the whole resource. Plain GET and HEAD use the document root's first child, or the root itself when empty, for their ETag when hashes are kept. Query GET binds that same node as context and does not emit an ETag.
- Not a decimal 64-bit integer (including empty and overflowing values): 400, before any storage access.
- A 64-bit integer that is not a node key in every selected revision: 404, with no body bytes serialized and no ETag.
- An existing node key: 200 with that node's subtree; the ETag, when hashes are kept, is that node's hash in the first selected revision.

The existing-key rule covers every stored node kind on plain GET, query GET, paginated query GET and HEAD: JSON documents, unnamed objects/arrays, named object/array fields, named scalar fields and unnamed string/number/boolean/null values; XML documents, elements, attributes, namespaces, text, comments and processing instructions. A JSON document context retains node key `0`; it MUST NOT be replaced by its first child. An identity query returns the addressed subtree in the existing query envelope; other queries return their evaluated result while retaining the addressed node's ETag. HEAD MUST omit ETag entirely when hashes are disabled. Result-sequence pagination treats any single item, including a JSON array, as one result: index `0` includes it and a window starting at index `1` is empty. Empty windows MUST still return a complete JSON/XML query envelope and the addressed node's ETag when hashes are enabled. XML comment values MUST round-trip without inserted padding.

An empty JSON document, including one left after deleting its only top-level node, still has document key `0`. Reading that document MUST return status 200 and the JSON value `null`, or `"revision": null` inside a revision/query item wrapper. This applies to plain and limited serialization, record pagination, ordinary identity queries and paginated identity queries, character and UTF-8 byte output, metadata modes, and each empty revision in a range. The document identity and ETag rules remain unchanged; an identity query yields one item containing `null`, while an out-of-range query-result window remains an empty sequence. Empty documents MUST NOT produce empty payloads or incomplete revision wrappers.

Within the REST XML item envelope, an addressed attribute is represented as `<rest:attribute name="qualified-name" namespace="namespace-URI" value="attribute-value"/>`; an addressed namespace is represented as `<rest:namespace prefix="prefix" uri="namespace-URI"/>`. These fields MUST preserve decoded names and values through XML escaping. The REST representation applies to both direct and query serialization; ordinary XML serialization keeps its attribute/namespace restrictions.

JSON record pagination (`nextTopLevelNodes`) MUST use `nodeId` as its subtree root, including the initial page. A supplied `startNodeKey` MUST exist inside that subtree in every selected revision; otherwise the request is 400 with no ETag. Continuation pages serialize only right siblings inside the subtree; a cursor at a non-document subtree root returns an empty page. The document-root cursor `0` retains its initial-page meaning. Without `nodeId`, existing whole-resource pagination remains unchanged. Queries with `nodeId`, including result-sequence pagination, MUST return the selected context node's hash as ETag when hashes are kept, even when the query returns a transformed result.

An initial record page rooted at a named JSON field MUST retain its field name: selecting `arr` from `{"arr":[1,2,3]}` with `nextTopLevelNodes=2` returns `{"arr":[1,2]}`, and selecting `obj` from `{"obj":{"a":1,"b":2,"c":3}}` returns `{"obj":{"a":1,"b":2}}`. Scalar fields retain their name as well. Empty named containers retain their name and container type. In metadata output within a selected non-document subtree, a named page parent MUST include its decoded field name in `key`, alongside `metadata` and the existing `value` array, for initial and continuation pages. Field names MUST be JSON-escaped in character and UTF-8 byte output. The same rules apply inside revision envelopes.

A `nodeId` on DELETE narrows the delete to one subtree and MUST NOT widen it: a value that is not a decimal 64-bit integer is a 400, a `nodeId` on a route without a resource (all databases, one database) is a 400, and a key that is not a node of the most recent revision is a 404. Each refusal MUST leave every database, resource and revision unchanged. Verified by [DeleteNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DeleteNodeIdValidationTest.kt).

### REST-204 — Conditional-write token preconditions

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`checkNodeHashPrecondition`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`checkHashCode`; [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt); [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java)
- **Verified by:** [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenPreconditionConformance: absent, malformed, separator-free, quoted, unquoted, weak, list-valued and `*` If-Match; a mismatched incarnation id after truncate, replacement, database recreation and backup restore, even with the same revision number; a token older and newer than the head; an interleaved commit that does and does not touch the target subtree; a concurrent reorder of the target's children; each insert mode against a changed and an unchanged insertion point, including first/last-child inserts, before-first/after-last sibling inserts after a disjoint opposite-end edit, empty containers, opposite-side context-link changes and XML context-element membership changes; non-root XML attribute/namespace insertion and removal, plus edits to retained attribute/namespace records, followed by stale conditional subtree replacement in both hash modes; a deleted target; a resource reverted after the token; `requirePreconditions` on and off; every case repeated with hashing enabled and disabled and asserted identical; assert status, headers and unchanged head.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** The implemented mechanism is still the node hash and is unavailable under the 1.0 default `HashType.NONE` (CONF-104), so this requirement describes a decided replacement, not current behavior. The hash is retired as a precondition in every hash mode, not only where hashing is off: the TXN-311 rationale records that the rolling hash is order-insensitive, so it cannot detect a concurrent reorder or same-depth move. Current hash-precondition scope and missing-header behavior follow [REST-218](#rest-218--missing-node-hash-precondition); a stale or malformed header throws IllegalArgumentException mapped to 400. Update and delete share `checkNodeHashPrecondition`. The superseded hash wording is recorded in [RETIRED](RETIRED.md).

The node hash is retired as a precondition for 1.0: update and delete MUST evaluate `If-Match` as the opaque token of REST-205 through the single conditional check of JAPI-111/TXN-311, with identical semantics on resources with and without hashing. The token MUST have the form `<incarnation-hex>.<revision>` where `incarnation-hex` is exactly 16 lowercase hexadecimal digits encoding the FMT-209 unsigned 64-bit incarnation id and `revision` is a non-negative decimal integer, as a strong entity tag, and MUST NOT carry a node hash. A token with no `.` separator is the retired hash form and MUST return 400. Servers MUST accept the token quoted or bare, MUST accept a comma-separated list and succeed when any member succeeds, MUST treat `*` as satisfied exactly when the addressed target exists, and MUST fail a weak (`W/`) tag rather than match it. A token whose incarnation id differs from the resource's current incarnation id MUST return 412, which is how truncate, whole-resource replacement, recreation and backup restore invalidate tokens from the history they ended, subject to the 2^-64 reproduction bound of FMT-209. The legacy request `ETag` header MUST remain accepted with identical meaning. The target kind MUST follow the request: a node-targeted update with an insertion mode uses the insertion-point check of TXN-311: first-child and last-child modes use `A = P`, while left-sibling and right-sibling modes use `A != P` and require that `A` remains a child of `P`; only the latter modes check `stamp(A)`, every occupied insertion-side neighbour is checked, and `stamp(P)` is checked only when `P` is empty. An `insert=replace` update and a node-targeted delete MUST use the subtree check for that node, including attribute and namespace records owned by every included XML element. Attribute/namespace membership changes MUST stamp the owning element (VER-206) and MUST conflict when that element is in the checked subtree or is an insertion-context record under TXN-311. A request with no single node target MUST follow REST-212. The check MUST run after authorization (REST-201) and writer admission, and before any mutation. `If-Match` MUST remain optional unless the resource persists `requirePreconditions` (CONF-109), in which case a mutating request carrying no precondition MUST be answered 428 Precondition Required (RFC 6585). A supplied token that does not match the grammar — no separator, an incarnation id with the wrong length or a non-lowercase-hex digit, a non-decimal or negative revision, or trailing content — MUST return 400. A failed precondition MUST return 412 (RFC 9110), including when the addressed node no longer exists at the head revision; an unconditional request for an absent node keeps its 404. Nothing MUST be committed on any of those failures. This MUST NOT be represented as database-wide compare-and-swap: the token's meaning is exactly the TXN-311 predicate for the addressed target.

### REST-205 — Conditional-write token output

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractHeadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractHeadHandler.kt); [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt); [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`handleResponse`
- **Verified by:** [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenETagConformance: JSON and XML HEAD and GET, subtree and whole resource, latest, numeric and timestamp selection, a multi-revision envelope, both hash modes, a resource whose incarnation id was regenerated and successful mutations publishing one surviving resource head; also cover resource deletion, database deletion and multi-resource operations. Assert the emitted token names the incarnation id and the revision actually served, has the same grammar in both hash modes (and the same bytes for a fixed id and revision), round-trips through If-Match, and is absent for deletion and multi-resource responses.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Current read ETag behavior is recorded in REST-203; the incarnation/revision token is not implemented. The superseded wording is recorded in [RETIRED](RETIRED.md). The hash-mode branch in `AbstractHeadHandler` and the `handleResponse` branch in `AbstractUpdateHandler` are the two implementation seams.

HEAD and GET MUST return, in `ETag`, the token of the revision actually served — `<incarnation-hex>.<revision>` as a strong entity tag, in the grammar of REST-204 — and HEAD MUST return no serialized body. The token MUST NOT depend on the resource's hash configuration: the same request against two resources differing only in `hashType` MUST produce the same form of entity tag. The token MUST reflect the incarnation id and revision a timestamp or default selection resolved to rather than the request's literal parameters. A response serializing more than one revision MUST NOT carry an `ETag`, because no single revision identifies it. A successful mutating operation that publishes exactly one surviving resource head MUST carry that new head's token, so a client can chain conditional writes without an extra read. Successful resource deletion, database deletion and multi-resource operations MUST NOT return an `ETag`, because they publish no single surviving resource head to identify. A node hash MUST NOT be emitted as an entity tag; `sdb:hash` remains a query-level feature of hash-enabled resources and is not a concurrency token.

### REST-206 — Whole-resource revert

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`; [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`positiveRevision`
- **Verified by:** [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Current handler implements the append semantics and has concurrency, pruned-target and authorization cases. No exactly-once retry token is promised after an ambiguous transport failure.

POST /{database}/{resource}/revert MUST accept only targetRevision, optional expectedHead and optional message in its JSON object body. targetRevision/expectedHead MUST be positive 32-bit integers; query parameters and subtree selectors MUST be rejected. Writer admission MUST precede expectedHead comparison. Success MUST return 201 with revision and previousHead and append even when target equals head. A stale expectedHead MUST return 409, pruned target 410, absent database/resource 404 and invalid body/target 400, all without appending.

### REST-207 — History response

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HistoryHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HistoryHandler.kt):`handle`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getHistory`
- **Verified by:** [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestHistoryConformance: newest-first, escaped metadata, limit/range boundary, missing paired bound, conflicting groups and pruned history.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Current handler prefers revisions when both forms are supplied; mutual-exclusion enforcement is an implementation gap. The schema is the intended input contract.

History MUST return newest-first revision metadata in a history array with revision, revisionTimestamp, author and commitMessage. revisionTimestamp MUST carry the effective commit timestamp at the microsecond precision of VER-201, so revisions committed inside one millisecond are distinguishable in the response. Limit and explicit range parameters MUST obey the documented input contract; malformed values MUST be client errors. Supplying conflicting limit/range selectors MUST be rejected before reading an arbitrary subset.

### REST-208 — JSON-only diff

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffHandler.kt):`handle`; [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java)
- **Verified by:** [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerArrayPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerArrayPositionTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java) **Planned:** RestDiffConformance: XML rejection, invalid revision order, sidecar present/absent, type-change replacement and include-data parity.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Handler rejects XML; current OpenAPI description still says literal null. Schema correction plus a live XML regression is required before freezing REST-101.

The REST diff route MUST operate on JSON revisions with 1 <= first-revision < second-revision, honoring subtree/depth/include-data selectors. XML diff requests MUST return 400, not the literal JSON null/string null. Type-changing JSON replacement semantics MUST agree with JAPI-301; sidecar and computed diff MUST represent the same change.

### REST-209 — Error status and safe response

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`coroutineHandler`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`routerFailureHandler`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`endWithErrorResponse`
- **Verified by:** [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt) (including quotes, backslashes, control characters and Unicode in messages) **Planned:** RestErrorSchemaConformance: validate emitted JSON against Error schema.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decoded control characters in malformed node parameters are covered through GET and DELETE. Full Error-schema validation remains planned. This chapter does not silently bless every IllegalStateException as a client error; the one client error that used to be an IllegalStateException, a missing node-hash precondition, has its own type and requirement ([REST-218](#rest-218--missing-node-hash-precondition)).

Unhandled request failures MUST terminate with a JSON error response containing statusCode and message rather than hang. Message strings MUST preserve their decoded content and escape every JSON control character, quote and backslash. IllegalArgumentException and query evaluation errors MUST map to 400; explicit HttpException status (including nested wrapped causes) MUST be preserved. Unknown server failures MUST map to 500 with a generic client message, without stack traces. Fatal VM errors MAY be rethrown after best-effort request failure.

### REST-210 — Resource creation and query import boundaries

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt); [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt)
- **Verified by:** [ContentImportAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ContentImportAuthorizationTest.kt); [StoreMutationBoundaryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/StoreMutationBoundaryTest.kt); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt); [CreateOrReplaceResourceAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplaceResourceAuthorizationTest.kt); [QueryMutationAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryMutationAuthorizationTest.kt); [XmlCreateUploadCleanupTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlCreateUploadCleanupTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt); [JSON StoreIntoExistingDatabaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/StoreIntoExistingDatabaseTest.java); [XML StoreIntoExistingDatabaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/StoreIntoExistingDatabaseTest.java); [LoadSourceAcquisitionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/LoadSourceAcquisitionTest.java); [JsonDBCollectionAutomaticNamesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonDBCollectionAutomaticNamesTest.java); [XmlDBCollectionAutomaticNamesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlDBCollectionAutomaticNamesTest.java); [RetiredStoreFlagTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/RetiredStoreFlagTest.java); [JSON ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/ReplaceResourceTest.java); [XML ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/ReplaceResourceTest.java); [XML DropResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/DropResourceTest.java); [JSON DropResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/DropResourceTest.java); [ReplaceAndDropAuthorizationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ReplaceAndDropAuthorizationTest.java) **Planned:** RestCreateImportConformance: existing resource history, unauthorized replace through the HTTP route, malformed body, content resembling a path/URL and a token from the replaced resource failing afterwards; assert no unintended reads/writes.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Existing implementation/tests mapped; full OpenAPI response conformance remains planned. A replacement no longer removes the resource first: it stages the new content and publishes it atomically (TXN-405), and the staged resource's creation draws the fresh FMT-209 incarnation id ([PutResourceIncarnationIdTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutResourceIncarnationIdTest.kt)); the token that would then fail (REST-204) is not implemented. The query replace and drop functions exist and the retired `$create-new` argument is gone; the crash conformance suite of TXN-405 is still planned.

PUT resource creation MUST follow the schema’s replace behavior: replacing an existing resource creates a new resource history, rather than appending an update to old history. Because the new history restarts revision numbering, replacement MUST generate a new resource incarnation id (FMT-209), so conditional-write tokens issued against the replaced resource fail under REST-204 instead of being satisfied by an unrelated revision of the same number, subject to the 2^-64 reproduction bound of FMT-209. REST import/load content MUST be treated as supplied content and MUST NOT read arbitrary server paths/URLs from query input. Creation and import MUST check target authorization before side effects. Creating a resource that does not exist MUST require CREATE on its database. Replacing an existing resource through PUT discards its history, so it MUST additionally require MODIFY and DELETE on the database, checked before the resource is removed; a refused replacement MUST answer 403 and leave the resource's revisions and content unchanged. A PUT that replaces MUST be atomic under TXN-405: the replaced resource MUST stay complete and readable until the new content is durable, and no refused, failed or interrupted PUT may leave the name holding partial content, no content or a mixture of the two histories. The query functions `jn:store`, `jn:load`, `xn:store` and `xn:load` MUST NOT replace a resource at all: a target name that is already taken MUST be refused with `SIRIXDBF0006` before anything is written, and a free name MUST be added without dropping the database or touching any other resource. The four functions MUST NOT accept the removed `$create-new` argument; a call that still supplies it MUST be refused as the [store/load function contract](../docs/STORE_LOAD_FUNCTIONS_SPEC.md) specifies, before any part of the query is evaluated where the argument is statically a boolean and before any effect otherwise. Replacing a resource from a query is the separate operation `jn:replace-resource`/`xn:replace-resource`, with `jn:replace-resource-from`/`xn:replace-resource-from` for file and URI sources: it requires CREATE, MODIFY and DELETE on the database, discards the old history, and follows TXN-405.

A replacement MUST ignore count-based import checkpoints, including `?maxNodes=`, and commit
its complete input once as revision 1 of the fresh history. Input remains streamed; a very large
replacement may hold more uncommitted data in memory than a checkpointed create.

The authorization/existence decision MUST remain valid through the complete resource write and
failure cleanup, including concurrent replacements. Temporary upload files MUST be released on
success and failure, including authorization refusal.

The 201-on-create / 200-on-replace split of REST-217 applies only to single-resource
`PUT /{database}/{resource}`. Multipart `POST /{database}` (`createMultipleResources`)
MUST answer 201 after all files have been imported successfully, including when an uploaded name
replaces an existing resource, as its REST-101 response schema specifies.

For multipart `POST /{database}`, each file MUST contain exactly one complete document and MUST
be consumed through its end before commit. JSON objects, arrays and scalar roots (strings, numbers,
booleans and null) MUST be accepted using strict JSON syntax, including lowercase literal names
and escaped control characters in strings. Empty, malformed or trailing document content MUST fail the
request and remove that file's half-built resource. Database-creation failure, including a durability
failure after publishing its settings, MUST prevent all file imports and a success response. These
boundaries MUST retain streaming input and release staged uploads and their open descriptors on
either outcome, including failure while constructing a document reader.

The four query store/load functions MUST create only a missing database and MUST preserve all
unrelated resources. Exactly one input MUST use the named target regardless of sequence
representation, applying the unconditional refusal above. Several inputs MUST
use new automatic names even when a target name is supplied. Automatic naming MUST retry only
name collisions and MUST report other creation failures. A load MUST acquire and retain every
source before target preparation or writing; acquisition failure MUST leave existing content
and revisions unchanged. Store/load imports into existing databases MUST use the configured
bounded import transaction policy and release transactions whose results are discarded; documents
returned by collection additions remain caller-owned. A singleton empty JSON store string MUST
create an empty resource with its configured indexes under a free name.

### REST-211 — Conditional-write failure response

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`coroutineHandler`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`endWithErrorResponse`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`checkHashCode`
- **Verified by:** No existing test mapped. **Planned:** RestPreconditionFailureResponseConformance: 412 and 428 on every applicable mutating route and target kind, including an incarnation-id mismatch, a missing resource and requests with no single identifiable resource head. Assert the Error body, the current token only when one surviving resource head is identified, otherwise no ETag, unchanged state after cold reopen, and a successful retry where a token was returned.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Token-based 412/428 responses remain unimplemented: current node-hash refusals follow [REST-204](#rest-204--conditional-write-token-preconditions) and [REST-218](#rest-218--missing-node-hash-precondition), without a current-revision header. Resource PUT implements the existence preconditions of [REST-217](#rest-217--resource-create-or-replace-preconditions), whose failed checks return 412; it does not issue the REST-204 token.

A 412 or 428 response to a mutating request MUST carry the REST-209 error object naming the failed precondition. When the request identifies exactly one existing resource with a surviving head, the response MUST also carry that resource's current token — its incarnation id and head revision — as an `ETag` response header, so a client can re-read exactly that revision and retry. When no such single head exists, including an absent resource or a multi-resource request, the response MUST NOT carry an `ETag`. A 412 caused by a mismatched incarnation id MUST say so in the message, because the client's next read starts a new token history rather than continuing its own. The refused request MUST NOT append a revision, change resource metadata or leave a partially applied mutation, and the failure MUST be produced before any content is written. A 412 MUST NOT be reported as 400: a client distinguishes a malformed request it must fix from a stale token it must refresh.

### REST-212 — Precondition scope for root and query mutations

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`checkHashCode`; [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt); [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt)
- **Verified by:** No existing test mapped. **Planned:** RestPreconditionScopeConformance: a document-root update with a current and a stale token, in both hash modes with identical verdicts; a resource-scoped updating query with both; conditional queries addressed to A but mutating B or both A and B in each mutation order, through direct and indirect store/session/function calls, with strict policy on B both off and on; unconditional queries addressed to A but mutating strict B, and database-wide queries, through every query route and both header forms. Assert 409 naming B for cross-resource conditional mutations, 428 for unconditional mutations of a strict resource, 400 for database-wide preconditions, accepted ordinary same-resource writes, and unchanged heads, metadata and pending state for every refused request.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** This replaces the previously open document-root and query scope item. Today the document-root branch of `checkHashCode` skips the check and the query routes carry no precondition field at all, so both are last-writer-wins. Shared mutation-boundary scope and strict-policy enforcement for cross-resource queries are also unimplemented.

A mutating request whose target is the whole document root, or that has no single node target, MUST use the resource-level check of TXN-311: after its incarnation-id, future-revision and last-revert gates, the precondition fails exactly when the head revision is greater than the token's revision, on resources with and without hashing. A resource-scoped updating query, whose resource the request path names, MUST apply that same check when `If-Match` is supplied. Such a conditional query MUST refuse any mutation of a resource other than the addressed one with 409 Conflict and an error naming the other resource, leaving the entire request without effect, including no change to either resource's head, metadata or pending state. This restriction MUST be enforced at the shared mutation boundary before any effect, including indirect store/session/function mutations, rather than only in route handlers. An unconditional query that reaches any resource persisting `requirePreconditions` MUST be refused with 428 before any effect through every route, including a resource-scoped route addressed to another resource; this policy MUST likewise be enforced at the shared mutation boundary. The database-wide query route has no path-addressed resource, so a precondition MUST NOT be silently bound to one there: supplying `If-Match` on it MUST return 400. The legacy request `ETag` form MUST have the same scope and refusal semantics as `If-Match` (REST-204).

### REST-213 — Retired pagination parameter

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PaginationParameters.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/PaginationParameters.kt):`rejectRetiredPaginationParameter`; [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`getSerializedBody`
- **Verified by:** [RetiredPaginationParameterTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/json/RetiredPaginationParameterTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The server never accepted `lastTopLevelNodeKey` after the rename to `startNodeKey` and silently ignored it, so a client still sending it received the first page for every request. This requirement replaces that silence with a refusal; it deliberately adds no alias, because the schema was not frozen when the rename landed (REST-101, REST-102). Unknown query parameters in general stay ignored; widening that is a separate 1.0 decision.

A JSON resource GET without `query` that carries the retired pagination parameter `lastTopLevelNodeKey` MUST fail with status 400 and a message naming `startNodeKey` as its replacement, whether or not `startNodeKey` is also present and whatever the parameter's value, even without `nextTopLevelNodes`, and MUST NOT serialize any page. The paginated read MUST continue after the node key given in `startNodeKey` and MUST advance with it; the replacement name is the only accepted spelling.

### REST-214 — Descendant-count creation parameter

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt); [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml) (`components.parameters.hashType`)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [RestDescendantCountsParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountsParameterConformanceTest.kt). No enabled test is mapped yet. **Planned:** RestDescendantCountsParameterConformance, for JSON and XML, on every creation route on which the schema declares `hashType`. Cases: no parameter; `true`; `false`; `ROLLING` together with `false`; and the values `yes`, `False` and an empty string. For accepted requests, open the resource through the Java API and assert the persisted `descendantCounts`. For refused requests, assert a 400 that names the parameter, with no database, resource or temporary upload left behind. Replace an existing resource with the other value and assert that the new value is persisted. Validate the OpenAPI declaration of the parameter.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q3 A, `?descendantCounts=false`). The parameter does not exist at this baseline.

Every REST route that creates a resource and accepts `hashType` MUST accept the query parameter
`descendantCounts` with the values `true` and `false`, defaulting to `true`, and MUST persist it
under CONF-110. Any other value MUST be answered with 400 naming the parameter, and so MUST
`false` combined with `hashType=ROLLING`. Unsupported hash kinds follow REST-216. The refusal
MUST come before any database, resource or upload file is created or changed, in the order
REST-210 requires. A replacement
through PUT creates the new resource with the supplied or default value, and MUST NOT inherit the
replaced resource's value. On a route that creates no resource the parameter has no effect. The
OpenAPI schema (REST-101) MUST declare the parameter wherever it declares `hashType`.

### REST-215 — Descendant counts in serialized metadata

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java):`emitMetaData`; [JsonLimitedSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonLimitedSerializer.java); [JsonRecordSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonRecordSerializer.java); [JsonSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSerializeHelper.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml) (`withMetaData`, `NodeMetadata.descendantCount`)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [RestDescendantCountMetadataConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountMetadataConformanceTest.kt). No enabled test is mapped yet. **Planned:** RestDescendantCountMetadataConformance, on three JSON resources: counts on with `hashType` NONE, counts on with ROLLING, and counts off. It runs every REST-203 read branch with `withMetaData=true`. The test asserts that `descendantCount` is present on every container with the TXN-901 oracle value, 0 on an empty container, and absent on every leaf. On the counts-off resource the field must be absent everywhere. The `nodeKey` and `nodeKeyAndChildCount` modes must produce unchanged output. The responses are validated against the updated schema descriptions.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q4 A, and the accepted default that the web GUI's diff view and sunburst use counts whenever present). Today the three serializers emit `descendantCount` only when the node's hash is nonzero, so the field appears only on hashed resources and never on a container of a hashless one. The REST diff tree output for the GUI sunburst view is specified by its own server items ([#1521](https://github.com/sirixdb/sirix/issues/1521), [#1522](https://github.com/sirixdb/sirix/issues/1522), [#1523](https://github.com/sirixdb/sirix/issues/1523)). The last sentence of this requirement constrains only where those items take subtree sizes from.

JSON serialization with full metadata MUST emit `descendantCount` on every container node exactly
when the resource has counts (CONF-110), whatever its hash kind and whatever the node's hash value.
Full metadata means `withMetaData=true`, or any value other than `nodeKey` and
`nodeKeyAndChildCount`. The field holds the stored count, which is 0 for an empty container. It
MUST NOT be emitted on leaf nodes. On a resource without counts it MUST be omitted on every node,
not replaced by 0 or by a count computed by traversal. The `nodeKey` and `nodeKeyAndChildCount`
modes are unchanged. This applies to plain, limited and record-paginated serialization, character
and UTF-8 byte output, revision envelopes, and query results serialized with metadata. The OpenAPI
descriptions of `withMetaData` and `NodeMetadata.descendantCount` MUST say that the field is present
on the container nodes of resources created with descendant counts, not that it depends on hashes.
Any REST output for the web GUI's diff and sunburst views that reports subtree sizes MUST take them
from the stored counts when the resource has counts, and MUST NOT traverse to recompute them.

### REST-216 — Supported hash-kind creation parameter

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt); [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`components.parameters.hashType`
- **Verified by:** [RestHashKindParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestHashKindParameterConformanceTest.kt):`supportedKindIsPersisted` (omitted, NONE and ROLLING on both creation routes, enabled); the POSTORDER-removal cases of the same class are written ahead of the implementation and disabled until descendant-count step 1 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). **Planned:** RestHashKindParameterConformance. POSTORDER and an unknown value must return 400 naming `hashType`, the rejected value and both supported values. Run refusals with counts true, false and omitted, against absent and existing targets, including replacement and multipart creation. Assert no database, resource or temporary upload is created or changed, and that an existing target's content, history and settings remain unchanged after cold reopen. A subsequent supported request must succeed. The served and bundled OpenAPI schemas must declare exactly NONE and ROLLING, default NONE.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28 (CONF-111). The handlers and OpenAPI enum still accept POSTORDER at this baseline. Implementation and the schema edit are deferred to the implementation PR.

Every resource-creation route accepting `hashType` MUST accept only NONE and ROLLING, defaulting
to NONE. A request carrying `hashType=POSTORDER` or any other unsupported value MUST return 400
with a message naming `hashType`, the rejected value and the supported values NONE and ROLLING.
This MUST hold with either `descendantCounts` value and when it is omitted. Validation MUST
precede any database, resource or upload-file creation or change, including replacement, under
REST-210. The OpenAPI enum at `components.parameters.hashType` MUST become `[NONE, ROLLING]`,
with default NONE, before REST-101 freeze conformance is claimed.

### REST-217 — Resource create-or-replace preconditions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`createAndWriteResource`; [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`createResource`
- **Verified by:** [PutPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutPreconditionHttpTest.kt); [CreateOrReplacePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplacePreconditionTest.kt); [CreateOrReplaceResourceAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplaceResourceAuthorizationTest.kt); [PutResourceLifecycleTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutResourceLifecycleTest.kt) **Planned:** RestCreateOrReplacePreconditionConformance: PUT on an absent and on an existing resource, each with no precondition, with `If-None-Match: *`, with a matching and a stale `If-Match` token, with both headers, with `If-Match: *`, with a weak and a malformed token, and with a token whose incarnation id was regenerated by an earlier replacement, truncate or restore; JSON and XML; assert 201 for a creation and 200 for a replacement, 412 with no effect for each failed precondition, the `ETag` of the published head on success, authorization refusal ahead of the precondition check, and that a refused request left the existing resource's revisions, content, configuration and indexes unchanged after cold reopen.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** `If-None-Match: *`, `If-Match: *`, the 201/200 split and the atomic replacement are implemented; a token-valued `If-Match` is not, because the conditional-write token of REST-204 is unimplemented even though the FMT-209 incarnation id it is built from now exists (#1507). Until it does, a token-valued `If-Match` on this route is answered 400 rather than compared, so a client cannot mistake a value this server never issued for protection it does not have — the same treatment REST-204 gives the retired hash form. The schema corrections below cover the route's parameters and responses.

PUT `/{database}/{resource}` MUST remain the create-or-replace route of RFC 9110: with no
precondition it MUST create the resource when the name is free and replace it when the name is
taken, where replacing discards the old history under REST-210 and TXN-405. `If-None-Match: *`
MUST make the request create-only and MUST return 412 when the resource already exists, without
reading or writing its content. `If-None-Match` carries no other meaning on this route: any other
value, including an entity tag or a list, MUST return 400 rather than be ignored, and a weak tag
MUST NOT be accepted as a precondition here either (REST-204). `If-Match` MUST be evaluated as the conditional-write token of
REST-204, in the same grammar and with the same list, quoting, weak-tag and `*` rules, against the
resource's current incarnation id and head revision. The legacy request `ETag` header, which
REST-204 keeps as an alias of `If-Match` for update and delete, MUST NOT be read as a precondition
on this route: it never was one here, so reading it now would refuse requests that are correct
under the published contract; a token from a history the resource no longer
has MUST return 412 rather than being satisfied by a coincident revision number. When both headers
are supplied, `If-None-Match` MUST be evaluated first (RFC 9110 §13.2.2), so a request carrying
`If-None-Match: *` on an existing resource MUST return 412 whatever `If-Match` says. A
precondition on an absent resource MUST distinguish the two headers: `If-None-Match: *` is
satisfied, while `If-Match` with a token MUST return 412 and `If-Match: *` MUST return 412,
because no resource exists to match. Every precondition MUST be evaluated after authorization
(REST-201, REST-210) and before any content is read from the body, written, or removed, and a
failed precondition MUST leave the database, the existing resource and its revisions, metadata and
indexes unchanged. Authorization decides first in both directions: a caller who may not replace the
resource MUST be answered 403 even when the precondition would also have failed, so a client cannot
learn from a 412 that a resource exists which it may not touch. A successful create MUST answer 201 and a successful replace 200, each carrying
the published head's token as `ETag` under REST-205. A replacement's staged import
MUST commit exactly once, ignoring `maxNodes` checkpoints, so revision 1 contains the entire
new document (REST-210). Large replacements may hold more uncommitted data in memory than
checkpointed creations. Failure responses follow REST-211, including
the current token when the request identifies one surviving resource head.

### REST-218 — Missing node-hash precondition

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`checkNodeHashPrecondition`, `MissingPreconditionException`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`routerFailureHandler`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`checkHashCode`; [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt)
- **Verified by:** [MissingNodePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MissingNodePreconditionTest.kt); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Interim contract for the node-hash mechanism that REST-204 retires. When the token replaces the hash, an absent `If-Match` becomes optional (428 only under `requirePreconditions`) and this requirement is retired with a record in [RETIRED](RETIRED.md). Until then the failure is a dedicated exception type, not an IllegalStateException, so no other IllegalStateException is reclassified as a client error (REST-209). The 428 of REST-204 and the current-token header of REST-211 are not part of this interim.

Until REST-204's token replaces it, an update or delete of a non-root node on a resource that stores node hashes (`hashType` other than `NONE`) MUST carry the node hash in `If-Match` or the legacy request `ETag` header. A request that carries neither MUST return 400 with the REST-209 error object, whose message names the missing `If-Match` header, and MUST NOT commit a revision or change the resource. The failure MUST be raised by a type that identifies this one condition, so that no other internal failure is answered with a 4xx status. A resource without stored hashes, and a document-root target, keep accepting the request without the header.

## Machine contract and route coverage (REST-101)

Schema: [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml).
The route inventory below is a baseline index, not an additional independent schema.
Every operation needs a successful response and each documented failure status in the planned
RestOpenApiConformance suite, including response content type and security declaration.

| Method | Path | operationId |
|---|---|---|
| GET | `/` | `listDatabasesOrQuery` |
| POST | `/` | `executeQuery` |
| DELETE | `/` | `deleteAllDatabases` |
| POST | `/token` | `token` |
| POST | `/logout` | `logout` |
| GET | `/user/authorize` | `authorize` |
| GET | `/health` | `health` |
| GET | `/metrics` | `metrics` |
| GET | `/openapi.yaml` | `openapi` |
| GET | `/{database}` | `listResources` |
| PUT | `/{database}` | `createDatabase` |
| POST | `/{database}` | `createMultipleResources` |
| DELETE | `/{database}` | `deleteDatabase` |
| HEAD | `/{database}/{resource}` | `headResource` |
| GET | `/{database}/{resource}` | `getResource` |
| PUT | `/{database}/{resource}` | `createResource` |
| POST | `/{database}/{resource}` | `updateOrQueryResource` |
| DELETE | `/{database}/{resource}` | `deleteResource` |
| POST | `/{database}/{resource}/revert` | `revertResource` |
| GET | `/{database}/{resource}/history` | `getHistory` |
| GET | `/{database}/{resource}/diff` | `getDiff` |
| GET | `/{database}/{resource}/pathSummary` | `getPathSummary` |

The table MUST match the route inventory in `openapi.yaml`.

## Conditional-write token rationale (informative)

[RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110#section-13.1.1) defines `If-Match` as a
strong-comparison precondition answered with 412 when it fails, and
[RFC 6585 §3](https://www.rfc-editor.org/rfc/rfc6585#section-3) defines 428 for an origin server
that requires a request to be conditional. The entity tag here is a version token for the resource
rather than a digest of the returned bytes, which the RFC permits: it changes whenever the resource
changes. Sirix deliberately evaluates it more permissively than tag equality — a write is accepted
when the token's revision differs from the head but nothing the write depends on changed since.
That is the same relaxation as etcd's `mod_revision` comparison, where a transaction guards only the
keys it names against a revision, and it is why Kubernetes' stricter `resourceVersion` equality, which
rejects any concurrent change to the whole object, is not copied. Elasticsearch's `if_seq_no` is the
per-document form of the same idea. The incarnation id is the Kubernetes `uid` half of the `uid` plus
`resourceVersion` pair: a version number only means something together with the identity of the
incarnation that issued it, since a deleted and recreated object restarts versioning, which is
exactly what truncate and whole-resource replacement do to a Sirix resource. The id is an independent
cryptographically secure 64-bit draw at creation, truncate, replacement and restore, so deleting a
database or restoring an older backup cannot reset an allocator; reproduction of a particular old id
has probability 2^-64 (FMT-209). The insert rule
follows `patch` context lines: an insertion is still valid while the lines around the insertion
point are unchanged, regardless of edits elsewhere in the file. The token deliberately carries no
content digest: TXN-311's rationale records that Sirix's rolling hash is an order-insensitive sum,
so it cannot stand in for one.

## Required schema corrections for the conditional-write token (REST-101, REST-204, REST-205)

The conditional-write token schema corrections remain pending. Before REST-101 freeze conformance can be
claimed, `openapi.yaml` MUST be corrected so that the machine contract states the decided
mechanism rather than the retired hash form:

| Schema location | Required correction |
|---|---|
| `components.headers.ETag` | the opaque token `<incarnation-hex>.<revision>` (16 lowercase hex digits, then non-negative decimal revision) as a strong entity tag, independent of `hashType`; present for single-revision HEAD/GET and successful mutations publishing exactly one surviving resource head; absent for multi-revision envelopes and successful resource/database deletion or multi-resource operations; failures follow REST-211 |
| `If-Match` parameter on update and delete | the token from a previous `ETag`; optional unless the resource sets `requirePreconditions`; quoted, bare, list-valued and `*` forms accepted; a separator-free legacy hash is rejected |
| update and delete responses | add `412` for a failed precondition, including a mismatched incarnation id, and `428` for a missing required one; include the current token only when the failure identifies one surviving resource head (REST-211); successful tokens follow REST-205 |
| `components.parameters.hashType` | remove the claim that `ROLLING` enables the `ETag`/`If-Match` mechanism; token semantics follow REST-205, and the required hash-kind enum and default follow REST-216 |
| info description, `BadRequest` | move stale preconditions from 400 to 412; 400 keeps malformed tokens |
| HEAD description | replace the hash-dependent ETag behavior in REST-203 with the hash-independent token of REST-205 |
| `createResource` parameters | add `If-None-Match` (only `*` is meaningful: create-only) and `If-Match` (the REST-204 token; only `*` until the token is issued), both optional |
| `createResource` responses | add `201` for a creation and keep `200` for a replacement, both carrying the published head's `ETag`; add `412` for a failed precondition (REST-217) |
| `createResource` description | state that a replacement is atomic and starts a new history with a new incarnation id, instead of describing the resource as removed and re-created |

## Deferred endpoint conformance work

- `If-Match` handling is the decided revision-token mechanism of REST-204/205 and is unimplemented:
  the handlers still compare node hashes under the interim contract of
  [REST-218](#rest-218--missing-node-hash-precondition). Token-based failure responses remain
  deferred under [REST-211](#rest-211--conditional-write-failure-response). Retiring the hash form,
  the `requirePreconditions` setting and the schema corrections above belong to that implementation.
- PUT create-or-replace preconditions (REST-217) are implemented for `If-None-Match: *` and
  `If-Match: *`; a token-valued `If-Match` waits for the REST-204 token and is answered
  400 until then. The atomicity of the replacement itself (TXN-405) is implemented, its crash
  conformance suite is not.
- XML diff schema says null; implementation/intended behavior is 400.
- Mixed revision selectors and history selectors need explicit rejection coverage.
- Pruned-read HTTP mapping outside revert remains a deferred endpoint conformance detail; this
  draft does not expand its guarantees. Document-root and query precondition scope is no longer
  open: REST-212 decides it. Timestamp precision must conform to VER-201/204; strict generation is decided.
- A response-validation filter, final schema version and immutable 1.0 baseline are planned.
- REST-214/215: the `descendantCounts` creation parameter, the counts-gated metadata field and their schema descriptions are decided and unimplemented.
- REST-216/CONF-111: POSTORDER refusal before creation side effects and the OpenAPI `hashType` enum `[NONE, ROLLING]` are decided; handlers and schema remain to be changed in the implementation PR.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| REST-101 | No existing test mapped. **Planned:** RestOpenApiConformance: parse bundled schema, serve /openapi.yaml, compare bytes, validate positive/negative live responses for every operation. | proposed |
| REST-102 | No existing test mapped. **Planned:** RestSchemaCompatibilityConformance: compare final 1.0 schema with candidate and replay retained request/response fixtures. | proposed |
| REST-201 | [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt); [QueryMutationAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryMutationAuthorizationTest.kt); [StoreMutationBoundaryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/StoreMutationBoundaryTest.kt); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`viewRoleCannotRevert` | partial |
| REST-202 | [PathValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PathValidationTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt):`anUnsafeUploadNameIsRefusedBeforeAnyWrite` **Planned:** RestPathConformance: encoded traversal, separators, symlink aliases and malformed names over actual HTTP routes, assert no out-of-root side effects. | designed |
| REST-203 | See the [REST-203 evidence inventory](#rest-203--serialization-revision-selection). | partial |
| REST-204 | [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenPreconditionConformance: header forms, mismatched ids after truncate, replacement, database recreation and restore with coincident revision numbers, stale and future tokens, touching and non-touching interleaved commits, concurrent reorder, every insert mode including unchanged child positions, disjoint boundary edits, empty containers, opposite-side context changes and XML context-element membership changes, XML attribute/namespace membership and retained-record edits rejecting stale subtree replacements, deleted target, reverted resource and `requirePreconditions`, each with hashing enabled and disabled; assert status, headers and unchanged head. | designed |
| REST-205 | [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenETagConformance: HEAD and GET for JSON and XML, subtree and whole resource, every revision selection, multi-revision envelopes, both hash modes, a regenerated incarnation id and mutations publishing one surviving head; assert the emitted id and served revision, hash-mode independence, the If-Match round trip and absent ETags for deletion and multi-resource operations. | designed |
| REST-211 | No existing test mapped. **Planned:** RestPreconditionFailureResponseConformance: 412 and 428 on every applicable mutating route and target kind including an incarnation-id mismatch; Error body, ETag only for one identified surviving resource head, unchanged state after cold reopen and successful retry where a token exists. | proposed |
| REST-212 | No existing test mapped. **Planned:** RestPreconditionScopeConformance: document-root and same-resource queries with current and stale tokens; cross-resource conditional queries return 409 naming the other resource in both mutation orders, unconditional queries to strict resources return 428 through every route, database-wide preconditions return 400, both header forms agree, and refusal preserves heads, metadata and pending state. | proposed |
| REST-213 | [RetiredPaginationParameterTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/json/RetiredPaginationParameterTest.kt); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt) | partial |
| REST-217 | [PutPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutPreconditionHttpTest.kt); [CreateOrReplacePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplacePreconditionTest.kt) **Planned:** RestCreateOrReplacePreconditionConformance: create and replace with no precondition, `If-None-Match: *`, matching, stale, weak, malformed, list-valued and `*` `If-Match`, both headers together and a regenerated incarnation id, for JSON and XML; assert 201/200 with the published token, 412 with no effect, authorization ahead of the check and unchanged existing state after cold reopen. | partial |
| REST-218 | [MissingNodePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MissingNodePreconditionTest.kt); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt) | partial |
| REST-206 | [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt) | partial |
| REST-207 | [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestHistoryConformance: newest-first, escaped metadata, limit/range boundary, missing paired bound, conflicting groups and pruned history. | partial |
| REST-208 | [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerArrayPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerArrayPositionTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java) **Planned:** RestDiffConformance: XML rejection, invalid revision order, sidecar present/absent, type-change replacement and include-data parity. | partial |
| REST-209 | See the [REST-209 evidence inventory](#rest-209--error-status-and-safe-response). | partial |
| REST-210 | See [REST-210 evidence](#rest-210--resource-creation-and-query-import-boundaries). | partial |
| REST-214 | See [REST-214 verification](#rest-214--descendant-count-creation-parameter). | proposed |
| REST-215 | See [REST-215 verification](#rest-215--descendant-counts-in-serialized-metadata). | proposed |
| REST-216 | See [REST-216 verification](#rest-216--supported-hash-kind-creation-parameter). | proposed |
