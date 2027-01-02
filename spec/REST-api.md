# REST — REST baseline

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 REST semantics beyond the OpenAPI schema: compatibility, auth, resource/revision selection, preconditions, revert, history, diff, the diff-annotated read (REST-301 to REST-311), query result windows, revision-pinned query result paging (REST-401 to REST-404), typed path summaries (REST-501 to REST-504), cross-origin response headers and error mapping. OpenAPI remains the machine schema; this chapter lists known conflicts rather than duplicating its schemas.

## Requirements

### REST-101 — One REST schema baseline

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt):`start`; [build.gradle](../bundles/sirix-rest-api/build.gradle):`processResources` (the build writes its version into the bundled schema)
- **Verified by:** [OpenApiContractTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiContractTest.kt) (version, and that the check rejects); [OpenApiReadProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiReadProperty.kt) (metadata reads of random documents); [OpenApiResponses.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiResponses.kt) (the check, run by every REST suite that serves documented routes); [QueryPlanRouteContractTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryPlanRouteContractTest.kt) (the `plan` wrapper on both GET query routes); [RootEmptyQueryListingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RootEmptyQueryListingTest.kt) (the database listing `POST /` answers for an empty `query`); [JsonSerializerTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/JsonSerializerTest.java):`metadataNodeLimitsPreserveTheAdmittedSubtree` (strict JSON and node-limit semantics with metadata); [RestOpenApiConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RestOpenApiConformance.kt) (one live request for every documented operation and status, the set of routes, and the documented bodies of `POST /token` and `POST /logout`)
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** XML bodies are checked for their media type only. The two query routes that take their request in a body, `POST /` and `POST /{database}/{resource}`, have their bodies checked against the whole 200 schema rather than the alternative the request selected, because the check sees the response alone. A read whose revision range is given as timestamps is held against no alternative, because the bounds resolve against the stored commits: the request does not reveal whether the body is one revision or the multi-revision envelope. The release artifact is not yet claimed frozen.

The release MUST publish its bundled openapi.yaml as the normative route, parameter and response-schema baseline. The final 1.0 schema MUST be identified by an immutable release revision and checked against live responses. Known contradictions listed here MUST be reconciled before claiming freeze conformance; prose MUST NOT silently declare a conflicting schema correct.

The served `info.version` MUST equal the version of the build that serves it; the build MUST supply it, so that no release step can leave it behind.

Every response a documented operation gives MUST be one the schema describes: a declared status, a declared media type, a JSON body valid under the declared schema, and `ETag` and `Sirix-*` response headers that are declared for that status and valid under their schema. Where the schema offers alternatives that depend on the request, the body MUST follow the one the request selected. The REST test suites MUST hold every response of a documented operation they receive against the bundled schema, and an undescribed response MUST fail the test that received it.

The reverse MUST hold too, because a schema that promises more than the server gives also misleads a client:

- The routes the server serves and the operations the schema documents MUST be the same set.
- For every status a documented operation declares, a suite MUST hold at least one request that a running server answers with exactly that status. A declared status without such a request MUST fail the build.
- The members a request body schema describes MUST be the members the operation reads, for every media type it lists.

Where the schema and the server disagree and no requirement decides between them, the server's behaviour is the baseline and the schema is corrected to it.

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

Protected requests MUST require authenticated authorization for the target database. VIEW MUST NOT permit node updates, create/drop, commit, index mutation or revert through either REST CRUD or an updating query. Authorization MUST be checked at mutation boundaries, including indirect collection/store/session operations, before effects; REST-226 says where and with which rights for a query. Explicitly public endpoints follow the schema security declarations.

### REST-202 — Path confinement

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [PathValidation.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathValidation.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`
- **Verified by:** [PathValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PathValidationTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt):`anUnsafeUploadNameIsRefusedBeforeAnyWrite` (multipart upload names over the live route); [DeletePathConfinementTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DeletePathConfinementTest.kt) (database and resource names over the live delete routes: a dot-dot and an over-long name are 400, an absent safe name is 404, and nothing under the storage root changes) **Planned:** RestPathConformance: encoded traversal, separators, symlink aliases and malformed names over actual HTTP routes, assert no out-of-root side effects.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** PathValidation rejects blank/long names, dot-dot, separators and NUL. It does not itself resolve symlinks; confinement through real filesystem aliases needs implementation evidence and a live-route regression.

Database/resource path parameters MUST be validated before filesystem access and MUST NOT permit traversal, absolute paths or aliases that escape the configured storage root. Rejection MUST leave database/resource state unchanged.

### REST-203 — Serialization revision selection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ReadResponse.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ReadResponse.kt); [JsonReadShape.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonReadShape.kt); [XmlMaxLevelVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/serialize/XmlMaxLevelVisitor.java); [QueryRequest.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryRequest.kt); [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`requireLongParam`, `requireLongField`, `requireResultWindowPair`, `moveToOrNotFound`, `requireNodeInEveryRevision`; [Revisions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/Revisions.kt):`toSerialize`; [AbstractHeadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractHeadHandler.kt)
- **Verified by:** [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt); [ReadNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeIdValidationTest.kt) (node selection); [ReadNodeKindMatrixTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeKindMatrixTest.kt) (all node kinds across read branches); [UpdatingQueryResultWindowTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdatingQueryResultWindowTest.kt) (result-window parameter values, both carriers and both query routes); [GetHandlerFormatTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/GetHandlerFormatTest.kt) (format selection); [RestMethodParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestMethodParityTest.kt) (every revision selector on GET and HEAD, JSON and XML) and [HeadGetSelectionProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/HeadGetSelectionProperty.kt) (random combinations of selectors, `nodeId`, `query`, `Accept`, a precondition and the shape and window parameters, with GET as the oracle for HEAD); [ReadAnswerParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadAnswerParityTest.kt) (the stored values of `Accept`, a missing database or resource, a resource without a commit, a pruned revision, the shape and window parameters, a snapshot, conditional headers, every versioning type and restore window after a reopen, a revert and a truncation, for both methods, formats and hash modes); [XmlMaxLevelVisitorTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/serialize/XmlMaxLevelVisitorTest.java) and [XmlLimitedReadProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlLimitedReadProperty.kt) (XML `maxLevel`); [ReadAuthenticationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadAuthenticationTest.kt) (a caller the identity provider does not vouch for) **Planned:** RestRevisionSelectionConformance: latest, exact, timestamp, microsecond-separated timestamps under VER-204, range, conflicting/incomplete groups and pruned target.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Node selection is covered at route level for GET (with and without `query`) and HEAD, both formats and both hash modes ([#1387](https://github.com/sirixdb/sirix/issues/1387)). HEAD and GET read the revision selectors through one function, `Revisions.toSerialize`, and `RestMethodParityTest` and `HeadGetSelectionProperty` hold the two methods together. What a request that sends several selection groups, or half of a pair, should answer is not decided: today a complete range wins over a single selector, the numeric range over the timestamp one, and half a pair is ignored; the tests assert only that HEAD answers as GET does. A request whose `Accept` names only the other format is answered 500 on both methods. A plain read ignores `If-Match` and `If-None-Match`; no requirement gives it conditional reads (`304`).

A GET of a resource, with or without `query`, MUST be answered in the format the resource stores, JSON or XML, unless `Accept` names only the other format. An absent `Accept`, a wildcard (`*/*`, `application/*`), both formats, or neither format selects the stored format. A request whose `Accept` names only the other format is not served.

On an XML resource `maxLevel` MUST cut every branch at the same depth: the serialized root element has level 0, and an element keeps its children exactly when its level plus one is less than `maxLevel`, whatever its position among its siblings and in every selected revision. A read MUST NOT drop content above that depth.

GET without a query MUST serialize the requested committed revision/subtree, defaulting to the most recent revision. Numeric/timestamp single selection and start/end ranges MUST follow the schema; a timestamp selector MUST resolve at the microsecond precision of VER-201/204, so two commits inside one millisecond are separately addressable; multiple revisions MUST use the documented JSON/XML revision envelope. Missing node/revision requests MUST fail rather than serialize another cursor position. Conflicting selection groups MUST NOT be silently interpreted as an arbitrary revision.

HEAD MUST select revisions exactly as a GET with the same parameters does: `revision`, `revision-timestamp`, a complete `start-revision`/`end-revision` pair and a complete `start-revision-timestamp`/`end-revision-timestamp` pair, under the same precedence and with the same refusals. On both methods a `revision`, or an end of a revision range, that is not an integer or lies outside `[1, most recent]`, a range whose end precedes its start, and a timestamp in none of the forms the schema lists MUST be answered 400, before any revision is serialized and with no `ETag`. The same holds for every selector on a resource that has no committed revision yet.

HEAD MUST answer the status, the `Content-Type` and the `ETag` of the GET with the same parameters and request headers. This includes the format `Accept` selects, a database or resource that does not exist (404 on both), a revision that retention pruned (410 on both), a parameter that shapes the body and that GET refuses, and what a query request says besides the query: its result window, `snapshot`, `If-Match` and `commitTimestamp`. There are two exceptions. HEAD does not evaluate a query (REST-205), so it reports no failure that only the evaluation finds and sends neither `Sirix-Snapshot` nor `Sirix-Result-More`; and HEAD refuses `diffAgainst` (REST-301).

Node selection by `nodeId` on GET (with or without `query`) and HEAD, for JSON and XML, with or without node hashes. ETag output follows REST-205:

- Absent: plain GET reads the whole resource. Query GET binds the document root's first child, or the root itself when empty, as context.
- Not a decimal 64-bit integer (including empty and overflowing values): 400, before any storage access.
- A 64-bit integer that is not a node key in every selected revision: 404, with no body bytes serialized and no ETag.
- An existing node key: 200 with that node's subtree.

The existing-key rule covers every stored node kind on plain GET, query GET, paginated query GET and HEAD: JSON documents, unnamed objects/arrays, named object/array fields, named scalar fields and unnamed string/number/boolean/null values; XML documents, elements, attributes, namespaces, text, comments and processing instructions. A JSON document context retains node key `0`; it MUST NOT be replaced by its first child. An identity query returns the addressed subtree in the existing query envelope; other queries return their evaluated result. Result-sequence pagination treats any single item, including a JSON array, as one result: index `0` includes it and a window starting at index `1` is empty. Empty windows MUST still return a complete JSON/XML query envelope. `startResultSeqIndex` and `endResultSeqIndex` MUST themselves be decimal 64-bit integers, whether they arrive in the query string or, on a route that reads a request body, in the JSON body, where the schema declares them integers. A value that is not one — empty, non-numeric, fractional, overflowing, or of another JSON type such as a string or a boolean — MUST fail with 400 and the REST-209 error object whose message names that parameter, before the query is evaluated, and MUST NOT be truncated into a different window or answered as an internal error. XML comment values MUST round-trip without inserted padding.

An empty JSON document, including one left after deleting its only top-level node, still has document key `0`. Reading that document MUST return status 200 and the JSON value `null`, or `"revision": null` inside a revision/query item wrapper. This applies to plain and limited serialization, record pagination, ordinary identity queries and paginated identity queries, character and UTF-8 byte output, metadata modes, and each empty revision in a range. The document identity and ETag rules remain unchanged; an identity query yields one item containing `null`, while an out-of-range query-result window remains an empty sequence. Empty documents MUST NOT produce empty payloads or incomplete revision wrappers.

Within the REST XML item envelope, an addressed attribute is represented as `<rest:attribute name="qualified-name" namespace="namespace-URI" value="attribute-value"/>`; an addressed namespace is represented as `<rest:namespace prefix="prefix" uri="namespace-URI"/>`. These fields MUST preserve decoded names and values through XML escaping. The REST representation applies to both direct and query serialization; ordinary XML serialization keeps its attribute/namespace restrictions.

JSON record pagination (`nextTopLevelNodes`) MUST use `nodeId` as its subtree root, including the initial page. A supplied `startNodeKey` MUST exist inside that subtree in every selected revision; otherwise the request is 400 with no ETag. Continuation pages serialize only right siblings inside the subtree; a cursor at a non-document subtree root returns an empty page. The document-root cursor `0` retains its initial-page meaning. Without `nodeId`, existing whole-resource pagination remains unchanged.

An initial record page rooted at a named JSON field MUST retain its field name: selecting `arr` from `{"arr":[1,2,3]}` with `nextTopLevelNodes=2` returns `{"arr":[1,2]}`, and selecting `obj` from `{"obj":{"a":1,"b":2,"c":3}}` returns `{"obj":{"a":1,"b":2}}`. Scalar fields retain their name as well. Empty named containers retain their name and container type. In metadata output within a selected non-document subtree, a named page parent MUST include its decoded field name in `key`, alongside `metadata` and the existing `value` array, for initial and continuation pages. Field names MUST be JSON-escaped in character and UTF-8 byte output. The same rules apply inside revision envelopes.

A `nodeId` on DELETE narrows the delete to one subtree and MUST NOT widen it: a value that is not a decimal 64-bit integer is a 400, a `nodeId` on a route without a resource (all databases, one database) is a 400, and a key that is not a node of the most recent revision is a 404. Each refusal MUST leave every database, resource and revision unchanged. Verified by [DeleteNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DeleteNodeIdValidationTest.kt).

### REST-204 — Conditional-write token preconditions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`checkWritePrecondition`, `IfMatchHeader`, `WriteTarget`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`writeTarget`; [JsonUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonUpdate.kt); [XmlUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlUpdate.kt); [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt); [DeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DeleteHandler.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt); [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`requiresPreconditions`
- **Verified by:** [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (update and delete, JSON and XML, both hash modes with identical verdicts: a stale and a current token, a change outside the target, quoted, bare, list-valued, legacy `ETag`, weak and `*` forms, every malformed form, a token of another resource and of a future revision, an absent node with and without a token, no committed revision on a refusal); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (through the server's own routes: every insertion mode and the XML replace, accepted after a change elsewhere and refused after a write at its point, `*` on an insertion point, a token outliving a replaced resource, the delete of a whole resource and the revert route against a stale and a current token in both hash modes, 428 before a delete that removes a resource persisting `requirePreconditions` and before one that removes its database, 400 for a precondition on a database or server-wide delete, and 428 before a revert of a resource persisting `requirePreconditions` that carries only `expectedHead`); [ConditionalWriteGrammarTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteGrammarTest.kt) and [ConditionalTokenProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalTokenProperty.kt) (the token grammar at its edges and over random values); [ConditionalWriteRaceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRaceTest.kt) (writers racing with one token; a commit placed while a conditional delete of the whole resource waits for the removal's own hold is seen by its check and survives); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) (428 under `requirePreconditions`); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) (token round trips behind Keycloak) **Planned:** RestConditionalTokenPreconditionConformance, the cases not yet covered at route level: a mismatched incarnation id after truncate, database recreation and backup restore; a concurrent reorder of the target's children; the boundary, empty-container and opposite-side cases of each insert mode; XML attribute/namespace membership and retained-record edits; a resource reverted after the token. The core suites of TXN-311 cover those predicates below the route.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented for node update, node delete, the delete of a whole resource, the revert route and the create-or-replace route of REST-217: the handlers parse `If-Match` (or the legacy request `ETag`, which REST-217 does not read) once and call the single check of JAPI-111 after writer admission and before any mutation. Every member of a list is validated before any is evaluated, so one malformed member answers 400 even when another would match. The XML replace mode committed nothing and answered 500 before this implementation; it now commits ([write-up](../docs/postmortems/xml-rest-replace-uncommitted.md)). The route has no last-child insertion mode. The node hash is no longer read as a precondition in any hash mode; the superseded hash wording and the interim REST-218 are recorded in [RETIRED](RETIRED.md). Route-level coverage of the cases listed as planned is outstanding. A delete that removes a whole resource or a whole database is a request with no single node target and follows REST-212; the resource-level check of a delete that removes the whole resource runs inside the removal's own exclusion, so no commit can land between it and the removal it guards. A revert has no single node target either and follows REST-212; `expectedHead` is a separate expectation about the head and never stands in for the token, so a revert of a resource persisting `requirePreconditions` that carries only `expectedHead` is 428, and a stale `expectedHead` keeps its 409. Query routes are owned by REST-212, the PUT route by REST-217, which evaluates the token against the resource its replacement would destroy, inside the hold that spans the check and the replacement.

The node hash is retired as a precondition for 1.0: update and delete MUST evaluate `If-Match` as the opaque token of REST-205 through the single conditional check of JAPI-111/TXN-311, with identical semantics on resources with and without hashing. The token MUST have the form `<incarnation-hex>.<revision>` where `incarnation-hex` is exactly 16 lowercase hexadecimal digits encoding the FMT-209 unsigned 64-bit incarnation id and `revision` is a non-negative decimal integer, as a strong entity tag, and MUST NOT carry a node hash. A token with no `.` separator is the retired hash form and MUST return 400. Servers MUST accept the token quoted or bare, MUST accept a comma-separated list and succeed when any member succeeds, MUST treat `*` as satisfied exactly when the addressed target exists, and MUST fail a weak (`W/`) tag rather than match it. A token whose incarnation id differs from the resource's current incarnation id MUST return 412, which is how truncate, whole-resource replacement, recreation and backup restore invalidate tokens from the history they ended, subject to the 2^-64 reproduction bound of FMT-209. The legacy request `ETag` header MUST remain accepted with identical meaning. The target kind MUST follow the request: a node-targeted update with an insertion mode uses the insertion-point check of TXN-311: first-child and last-child modes use `A = P`, while left-sibling and right-sibling modes use `A != P` and require that `A` remains a child of `P`; only the latter modes check `stamp(A)`, every occupied insertion-side neighbour is checked, and `stamp(P)` is checked only when `P` is empty. An `insert=replace` update and a node-targeted delete MUST use the subtree check for that node, including attribute and namespace records owned by every included XML element. Attribute/namespace membership changes MUST stamp the owning element (VER-206) and MUST conflict when that element is in the checked subtree or is an insertion-context record under TXN-311. A request with no single node target MUST follow REST-212. The check MUST run after authorization (REST-201) and writer admission, and before any mutation. `If-Match` MUST remain optional unless the resource persists `requirePreconditions` (CONF-109), in which case a mutating request carrying no precondition MUST be answered 428 Precondition Required (RFC 6585). A supplied token that does not match the grammar — no separator, an incarnation id with the wrong length or a non-lowercase-hex digit, a non-decimal or negative revision, or trailing content — MUST return 400. A failed precondition MUST return 412 (RFC 9110), including when the addressed node no longer exists at the head revision; an unconditional request for an absent node keeps its 404. Nothing MUST be committed on any of those failures. This MUST NOT be represented as database-wide compare-and-swap: the token's meaning is exactly the TXN-311 predicate for the addressed target.

### REST-205 — Conditional-write token output

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`ConditionalToken`; [AbstractHeadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractHeadHandler.kt); [JsonSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSerializeHelper.kt); [XmlSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlSerializeHelper.kt); [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`putPublishedToken`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`putPublishedToken`; [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt); [Revisions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/Revisions.kt):`toSerialize`
- **Verified by:** [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (HEAD and GET return the token of the revision served for the whole resource and a subtree, identical grammar in both hash modes, round trip through `If-Match`, the published head's token on update and delete); [ReadNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeIdValidationTest.kt) and [ReadNodeKindMatrixTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeKindMatrixTest.kt) (token on every single-revision read branch and node kind, none on a multi-revision envelope or a query result); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (the token of a create, a replacement, an update and a revert whether or not the resource is echoed back, none on a query result, a resource deletion or a database deletion, and HEAD refusing a revision outside the history with 400 and no token, as GET does); [RestMethodParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestMethodParityTest.kt) and [HeadGetSelectionProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/HeadGetSelectionProperty.kt) (HEAD and GET answer the same status and the same token, or both none, for every revision selector, a query and a refused selection, JSON and XML); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenETagConformance remainder: a truncated resource, and the absence of an ETag on multi-resource operations.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented for HEAD, single-revision GET, PUT create and replace, node update, node delete and the revert route. HEAD resolves every revision selector through the function GET uses, so it answers the token of the revision the matching GET serves, none for a range of more than one revision, and 400 where GET answers 400 ([#1659](https://github.com/sirixdb/sirix/issues/1659), [write-up](../docs/postmortems/rest-head-range-selectors.md)). Everything else the two methods must agree in is owned by REST-203. A query response carries no `ETag`: the node hash it used to carry is retired, and whether a query result should carry the token of the revision its context was bound to is left with the query scope of REST-212, because a query may read other revisions and resources and may itself commit. The superseded wording is recorded in [RETIRED](RETIRED.md).

HEAD and GET MUST return, in `ETag`, the token of the revision actually served — `<incarnation-hex>.<revision>` as a strong entity tag, in the grammar of REST-204 — and HEAD MUST return no serialized body. The token MUST NOT depend on the resource's hash configuration: the same request against two resources differing only in `hashType` MUST produce the same form of entity tag. The token MUST reflect the incarnation id and revision a timestamp or default selection resolved to rather than the request's literal parameters. A response serializing more than one revision MUST NOT carry an `ETag`, because no single revision identifies it. HEAD MUST answer for the revisions the matching GET selects (REST-203): the token of that revision when it is exactly one, and 200 without an `ETag` when that GET would serialize more than one revision or evaluate a non-empty `query`; HEAD MUST NOT evaluate the query. A successful mutating operation that publishes exactly one surviving resource head MUST carry that new head's token, so a client can chain conditional writes without an extra read. Successful resource deletion, database deletion and multi-resource operations MUST NOT return an `ETag`, because they publish no single surviving resource head to identify. A node hash MUST NOT be emitted as an entity tag; `sdb:hash` remains a query-level feature of hash-enabled resources and is not a concurrency token.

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
- **Verified by:** [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [BasicJsonDiffSubtreeSelectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffSubtreeSelectionTest.java); [DiffCacheIdentityHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffCacheIdentityHttpTest.kt); [JsonDiffSerializerArrayPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerArrayPositionTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [XmlDiffRefusalTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlDiffRefusalTest.kt) (XML refusal and its schema); [FlatDiffReplayTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FlatDiffReplayTest.kt) (recorded and computed answers applied) **Planned:** RestDiffConformance: invalid revision order, sidecar present/absent, type-change replacement and include-data parity.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The OpenAPI description used to promise the literal `null` for an XML resource although the handler refuses it; the schema now states the 400 below. The planned conformance cases remain open.

The REST diff route MUST operate on JSON revisions with 1 <= first-revision < second-revision, honoring subtree/depth/include-data selectors. XML diff requests MUST return 400 with the REST-209 error object whose message says that only JSON resources can be diffed, not the literal JSON null/string null, and `openapi.yaml` MUST document that refusal. Type-changing JSON replacement semantics MUST agree with JAPI-301; sidecar and computed diff MUST represent the same change. Whichever of the two serves a request, the answer MUST satisfy [JAPI-306](JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second): applied to the first revision, it yields the second, and no operation in it is without effect.

**Subtree and depth selectors.** With `startNodeKey`, the diff MUST contain exactly the changes inside
that node's subtree, and with a positive `maxDepth` only those at most `maxDepth` levels below the
start node, which is level 0. Without `startNodeKey` the document node is the start, so the root value
is level 1. A start node that exists in only one of the two revisions MUST contribute only its own
insert or delete; one that exists in neither selects no change.

### REST-209 — Error status and safe response

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`coroutineHandler`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`routerFailureHandler`; [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`endWithErrorResponse`, `undecodableRequestHandler`
- **Verified by:** [UndecodableRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/UndecodableRequestTest.kt); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt) (including quotes, backslashes, control characters and Unicode in messages, and the unknown commit outcome, as the request's own and as a refusal, under each wrapper, and unreadable pages); [ReadAnswerParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadAnswerParityTest.kt):`aRevisionThatRetentionPrunedIsGoneForEverySelector`, `everyRouteThatReadsAPrunedRevisionAnswersThatItIsGone`; [RouteTerminationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RouteTerminationTest.kt) (every documented operation, with each parameter, header and body in turn malformed, ends its response, and every refusal is held against the `Error` schema); [RouteTerminationProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RouteTerminationProperty.kt) (the same for random combinations of faults); [UnknownCommitOutcomeRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UnknownCommitOutcomeRestTest.kt); [CreateOrReplaceUnknownOutcomeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplaceUnknownOutcomeTest.kt) (a creation and a replacement that removed what they wrote, and a removal that failed); [SecondRootElementRefusalTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/SecondRootElementRefusalTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decoded control characters in malformed node parameters are covered through GET and DELETE. This chapter does not silently bless every IllegalStateException as a client error; a failed or missing precondition has its own type and requirement ([REST-211](#rest-211--conditional-write-failure-response)).

Unhandled request failures MUST terminate with a JSON error response containing statusCode and message rather than hang. Message strings MUST preserve their decoded content and escape every JSON control character, quote and backslash. IllegalArgumentException and query evaluation errors MUST map to 400; so MUST a refused second root element ([JAPI-304](JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element)), wherever its `SecondRootElementException` sits in the cause chain, with the reason as the message, and a refused XML document, one that is not well-formed or that [JAPI-320](JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition) refuses, wherever its `XMLStreamException` sits, unless a failed read of the server caused it; explicit HttpException status (including nested wrapped causes) MUST be preserved. A request that reads a revision retention pruned MUST be answered 410 naming the revision, whether or not it carries a `snapshot` (REST-403). A request whose path or query string is not valid percent-encoding MUST be refused with 400 in the same envelope on every route, although the router rejects it before a route is selected. A failure caused by an unreadable page ([FMT-248](FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read)) MUST map to 500, also when it arrives inside a query error or an IllegalArgumentException, and its message MUST be the one that names the page and the resource. Other unknown server failures MUST map to 500 with a generic client message, without stack traces. Fatal VM errors MAY be rethrown after best-effort request failure. A commit whose outcome is unknown (TXN-705) is not an unknown server failure and never a client error: wherever a `CommitOutcomeUnknownException` sits in the cause chain, also under a query error or an explicit status, the response MUST be 500 with the members `commitOutcome`, `database`, `resource`, `revision` and `commitTimestamp` next to `statusCode` and `message`. `commitOutcome` MUST be `"unknown"` when the commit is the request's own, and the message MUST then tell the client not to repeat the request before it has read the resource's history. It MUST be `"refused"` when the exception is a refusal because of another request's commit; the message MUST then say that the write changed nothing in that resource, that the revision is not its own and when it may be sent again. While a resource is fenced, its history response MUST carry the member `commitOutcome` with the value `"unknown"` next to `history`, because the absence of a revision is no answer then; otherwise the member MUST be absent. A request that created or staged the resource it wrote to and removed it again answers an ordinary 500 instead, because nothing of it exists.

Every request that reaches a route MUST end with a complete response, whatever its path, parameters, headers and body and however the server is configured. A handler MUST either end the response itself or hand the request to the failure handler; a status that is set on a response which is never ended is no answer. `GET /user/authorize` on a server that is not configured for the authorization-code flow MUST be refused with 400 and this error object, whose message names the setting `oAuthFlowType=AUTH_CODE`.

### REST-210 — Resource creation and query import boundaries

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt); [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt); [JsonSessionDBStore.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSessionDBStore.kt):`databaseDirectory` and [XmlSessionDBStore.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlSessionDBStore.kt):`databaseDirectory`, which forward the directory the store functions hold while they decide whether the database exists
- **Verified by:** [ContentImportAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ContentImportAuthorizationTest.kt); [StoreMutationBoundaryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/StoreMutationBoundaryTest.kt); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt); [CreateOrReplaceResourceAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplaceResourceAuthorizationTest.kt); [QueryMutationAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryMutationAuthorizationTest.kt); [ConcurrentStoreIntoMissingDatabaseTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConcurrentStoreIntoMissingDatabaseTest.kt); [ConcurrentStoreIntoMissingDatabaseProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConcurrentStoreIntoMissingDatabaseProperty.kt); [SessionStoreDelegationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/SessionStoreDelegationTest.kt); [XmlCreateUploadCleanupTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlCreateUploadCleanupTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt); [JSON StoreIntoExistingDatabaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/StoreIntoExistingDatabaseTest.java); [XML StoreIntoExistingDatabaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/StoreIntoExistingDatabaseTest.java); [LoadSourceAcquisitionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/LoadSourceAcquisitionTest.java); [JsonDBCollectionAutomaticNamesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonDBCollectionAutomaticNamesTest.java); [XmlDBCollectionAutomaticNamesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlDBCollectionAutomaticNamesTest.java); [RetiredStoreFlagTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/RetiredStoreFlagTest.java); [JSON ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/ReplaceResourceTest.java); [XML ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/ReplaceResourceTest.java); [XML DropResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/DropResourceTest.java); [JSON DropResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/DropResourceTest.java); [ReplaceAndDropAuthorizationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ReplaceAndDropAuthorizationTest.java) **Planned:** RestCreateImportConformance: existing resource history, unauthorized replace through the HTTP route, malformed body, content resembling a path/URL and a token from the replaced resource failing afterwards; assert no unintended reads/writes.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Existing implementation/tests mapped; full OpenAPI response conformance remains planned. A replacement no longer removes the resource first: it stages the new content and publishes it atomically (TXN-405), and the staged resource's creation draws the fresh FMT-209 incarnation id ([PutResourceIncarnationIdTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutResourceIncarnationIdTest.kt)); the check of TXN-311 refuses a token whose incarnation id is not the resource's, so a token issued before the replacement fails afterwards ([ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt):`aTokenOfAReplacedResourceIsRefusedAsAnotherIncarnation`). The query replace and drop functions exist and the retired `$create-new` argument is gone; the crash conformance suite of TXN-405 is still planned.

PUT resource creation MUST follow the schema’s replace behavior: replacing an existing resource creates a new resource history, rather than appending an update to old history. Because the new history restarts revision numbering, replacement MUST generate a new resource incarnation id (FMT-209), so conditional-write tokens issued against the replaced resource fail under REST-204 instead of being satisfied by an unrelated revision of the same number, subject to the 2^-64 reproduction bound of FMT-209. REST import/load content MUST be treated as supplied content and MUST NOT read arbitrary server paths/URLs from query input. Creation and import MUST check target authorization before side effects. Creating a resource that does not exist MUST require CREATE on its database. Replacing an existing resource through PUT discards its history, so it MUST additionally require MODIFY and DELETE on the database, checked before the resource is removed; a refused replacement MUST answer 403 and leave the resource's revisions and content unchanged. A PUT that replaces MUST be atomic under TXN-405: the replaced resource MUST stay complete and readable until the new content is durable, and no refused, failed or interrupted PUT may leave the name holding partial content, no content or a mixture of the two histories. The query functions `jn:store`, `jn:load`, `xn:store` and `xn:load` MUST NOT replace a resource at all: a target name that is already taken MUST be refused with `SIRIXDBF0006` before anything is written, and a free name MUST be added without dropping the database or touching any other resource. This MUST hold when concurrent requests find the database missing: a database another request created in the meantime is an existing one, whatever roles the caller holds. The four functions MUST NOT accept the removed `$create-new` argument; a call that still supplies it MUST be refused as the [store/load function contract](../docs/STORE_LOAD_FUNCTIONS_SPEC.md) specifies, before any part of the query is evaluated where the argument is statically a boolean and before any effect otherwise. Replacing a resource from a query is the separate operation `jn:replace-resource`/`xn:replace-resource`, with `jn:replace-resource-from`/`xn:replace-resource-from` for file and URI sources: it requires CREATE, MODIFY and DELETE on the database, discards the old history, and follows TXN-405.

A replacement MUST ignore count-based import checkpoints, including `?maxNodes=`, and commit
its complete input once as revision 1 of the fresh history. Input remains streamed; a very large
replacement may hold more uncommitted data in memory than a checkpointed create.

The authorization/existence decision MUST remain valid through the complete resource write and
failure cleanup, including concurrent replacements. Temporary upload files MUST be released on
success and failure, including authorization refusal.

The 201-on-create / 200-on-replace split of REST-217 applies only to single-resource
`PUT /{database}/{resource}`. Multipart `POST /{database}` (`createMultipleResources`)
MUST answer 201 after all files have been imported successfully, including when an uploaded name
replaces an existing resource, as its REST-101 response schema specifies. An upload states no
precondition, so a request naming a resource that persists `requirePreconditions` (CONF-109) MUST
be answered 428 before the database is created and before the first file is imported, rather than
discarding the history that setting protects partway through the request. The route names no single
resource, so a *supplied* precondition belongs to none of the resources its uploads may replace: an
`If-Match`, an `If-None-Match`, or the legacy request `ETag` header, MUST be refused with 400 before
any upload file is staged, rather than read and then ignored (REST-212).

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`endWithErrorResponse`; [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`PreconditionFailureException`, `checkWritePrecondition`
- **Verified by:** [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (412 with the Error object and the current token on update and delete, a mismatched incarnation id named in the message, 400 kept for malformed tokens, unchanged head after a refusal, successful retry with the returned token); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (the 412 after a replacement names the incarnation id and carries the new history's token); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) (428 with the current token); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt) (status and header mapping, no other failure reclassified) **Planned:** RestPreconditionFailureResponseConformance remainder: unchanged state after cold reopen, a missing resource and requests with no single identifiable resource head.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented for node update, node delete, the delete of a whole resource, the revert route and the create-or-replace route, where the request always identifies one existing resource with a surviving head, so every 412 and 428 carries that head's token, and for queries (REST-212). A delete that removes a whole database identifies no single resource, so its 428 carries no token: a 412 carries the addressed resource's token, a 428 carries a token only when the resource that requires the precondition is the one the path names, and a 409 carries none. Resource PUT follows [REST-217](#rest-217--resource-create-or-replace-preconditions): a refused token — whether refused before the body is read or when the replacement is published — and a missing one on a strict resource carry the current token, while the existence preconditions — `If-None-Match: *` on an existing resource and any `If-Match` on an absent one — carry none, because neither names a surviving head. The multipart upload route names no single resource, so its 428 carries no token either. The failure is a dedicated exception type mapped by the failure handler, so no other internal failure is answered 412 or 428 (REST-209).

A 412 or 428 response to a mutating request MUST carry the REST-209 error object naming the failed precondition. When the request identifies exactly one existing resource with a surviving head, the response MUST also carry that resource's current token — its incarnation id and head revision — as an `ETag` response header, so a client can re-read exactly that revision and retry. When no such single head exists, including an absent resource or a multi-resource request, the response MUST NOT carry an `ETag`. A 412 caused by a mismatched incarnation id MUST say so in the message, because the client's next read starts a new token history rather than continuing its own. The refused request MUST NOT append a revision, change resource metadata or leave a partially applied mutation, and the failure MUST be produced before any content is written. A 412 MUST NOT be reported as 400: a client distinguishes a malformed request it must fix from a stale token it must refresh.

### REST-212 — Precondition scope for root and query mutations

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`writeTarget`; [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`WriteTarget`; [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt); [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`evaluating`; [GetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/GetHandler.kt); [ResourceAccessScope.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceAccessScope.java):`Policy.checkWrite`, `Policy.writerAdmitted`, `Policy.checksRemoval`; [ResourceDeletePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ResourceDeletePolicy.kt); [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeTrx`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`beginResourceReplacement`, `removeResourceInternal`; [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`requireNoPreconditionHeader`, `requireNoStrictResource`; [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt); [DeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DeleteHandler.kt); [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt); [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt):`start` (the multipart upload route); [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`handle` (the database creation route)
- **Verified by:** [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (an update with no node target or addressed to the document root uses the resource-level check in both hash modes); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (`If-Match` and the legacy `ETag` on the database-wide query route, GET and POST, and on a database or server-wide delete, answer 400 before any effect; the delete of a whole resource and a revert use the resource-level check in both hash modes; a delete that would remove a resource persisting `requirePreconditions`, its database, or every database, answers 428 before anything is removed); [QueryPreconditionScopeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryPreconditionScopeTest.kt) (a resource-scoped updating query with a current and a stale token, GET and POST, `If-Match` and the legacy `ETag`, both hash modes; a token of another resource, a future revision, a weak tag, a malformed token, a list and `*`; a conditional query addressed to A that changes B through an updating expression, an explicit commit, an index definition, a replacement and a removal, with the strict policy on B off and on, and that changes both through updating expressions in each order: 409 naming B, unchanged heads and documents, no writer left; creation, replacement and removal of resources and databases by a conditional query, a resource created and written in the same request included; a conditional and an unconditional query writing through a collection call; an unconditional query reaching a strict resource through the same five ways on the addressed route, another resource's route and the database-wide route: 428; eight concurrent conditional queries with one token admit exactly one; an XML resource; a refused step after an explicit commit in the same query, conditional and unconditional: the function's commit stays, the pending updates in either order and every writer are rolled back; a stale token refuses the explicit commit before it publishes anything); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt):`aPreconditionOnTheBulkUploadIsRefusedAndReplacesNothing` (`If-Match`, `If-None-Match: *` and the legacy `ETag` on the multipart upload route answer 400, the resource the upload names keeps the content, the incarnation and the head revision it had, and the same upload without the header is imported); [PutPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutPreconditionHttpTest.kt):`aPreconditionOnADatabaseCreationIsRefusedAndCreatesNothing` (`If-Match` and the legacy `ETag` on `PUT /{database}` answer 400 and create no database, while the same request without them answers 201); [ResourceDeletePolicyTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ResourceDeletePolicyTest.kt) (the policy of a whole-resource delete decides the removal of the addressed resource alone — also when the engine spells its name non-canonically — and leaves the hidden derived companion and every other resource to the engine, which removes them without admitting a writer the request could judge); [ResourceAccessScopeWriteBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceAccessScopeWriteBoundaryTest.java) (the engine boundary: the admitted writer reaches the policy before the caller, a refusal on it closes the writer, frees the write permit and appends no revision, a replacement asks for its target before anything is staged)
- **Evidence class:** code+test (partial: one recorded residual, see the note)
- **Gap/note:** The delete of a whole resource and the revert route evaluate a supplied token as the resource-level check on their own admitted writer, before anything is removed or restored. The delete's writer is the one the removal itself admits, inside the exclusion that keeps a session from being opened until the removal has run, so no commit can land between the check and the removal it guards (TXN-311). A delete of a whole database, and the server-wide delete, name no resource a token could be about: a supplied `If-Match`, `If-None-Match` or legacy `ETag` is a 400 there, as on the database-wide query route, and a database holding a resource that persists `requirePreconditions` answers 428 before any database is removed, each of them judged before the first one is. Queries are implemented at the engine's request-scoped write boundary, which every query write passes whatever expression or function performs it: before a writer is admitted, on the writer just admitted, and before a resource or database is created, replaced or removed. A conditional query's token is evaluated once, on the first writer the query is admitted on the addressed resource and before that writer changes anything; a query that writes nothing to the addressed resource is answered without evaluating it. A refusal (409, 412, 428) happens before the refused write starts, and every pending update and every writer the query opened is rolled back. **Residual, by the maintainer's decision of 2026-12-22, and the only reason this requirement stays partial:** a mutating function such as `sdb:commit` takes effect when it is called, so an effect such a function committed earlier in the same query stays when a later step is refused; the engine has no transaction across two commits or two resources. For that ordering "leaving the entire request without effect" and "before any effect" hold for everything the query has not yet committed, and not for what it committed itself. A conditional query is not barred from calling mutating functions. Where the text is silent, the implementation reads it as follows: the token is evaluated on the first writer the query is admitted on the addressed resource, and once per request, so a request that commits twice is not refused by its own first commit; an unconditional query *reaches* a strict resource when it writes to it, replaces or removes it, or removes its database, and reading it is free; in a conditional query, creating, replacing or removing any resource, the addressed one included, and creating or removing a database are mutations outside the addressed resource's content and answer 409; the 428 carries a token only when the strict resource is the one the path names, and that token is the head the request started on. Writes to a hidden derived-index resource are the engine's own maintenance (CONF-109) and are not judged; the write to its source is.

A mutating request whose target is the whole document root, or that has no single node target, MUST use the resource-level check of TXN-311: after its incarnation-id, future-revision and last-revert gates, the precondition fails exactly when the head revision is greater than the token's revision, on resources with and without hashing. A resource-scoped updating query, whose resource the request path names, MUST apply that same check when `If-Match` is supplied. Such a conditional query MUST refuse any mutation of a resource other than the addressed one with 409 Conflict and an error naming the other resource, leaving the entire request without effect, including no change to either resource's head, metadata or pending state. This restriction MUST be enforced at the shared mutation boundary before any effect, including indirect store/session/function mutations, rather than only in route handlers. An unconditional query that reaches any resource persisting `requirePreconditions` MUST be refused with 428 before any effect through every route, including a resource-scoped route addressed to another resource; this policy MUST likewise be enforced at the shared mutation boundary. The database-wide query route has no path-addressed resource, so a precondition MUST NOT be silently bound to one there: supplying `If-Match` on it MUST return 400. Every other mutating route that names no single resource MUST refuse a supplied precondition the same way, before any effect: the delete of a whole database, the server-wide delete, the creation of a database (`PUT /{database}`) and the multipart bulk creation (`POST /{database}`), whose uploads may replace resources the request itself does not name. The legacy request `ETag` form MUST have the same scope and refusal semantics as `If-Match` (REST-204). `If-None-Match`, the create-only precondition that only the create-or-replace route of REST-217 evaluates, MUST be refused by those routes the same way and for the same reason: a route that names no single resource can bind it to none of the resources its request may replace either.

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt); [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`requestedDescendantCounts`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml) (`components.parameters.hashType`, `components.parameters.descendantCounts`)
- **Verified by:** [RestDescendantCountsParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountsParameterConformanceTest.kt):`acceptedCreationPersistsTheValue`, `refusedValueLeavesNothingBehind`, `refusalAgainstAnExistingTargetChangesNothing`, `replacementDoesNotInheritTheReplacedValue`, `routesThatCreateNoResourceIgnoreTheParameter`, `bundledSchemaDeclaresTheParameter`, `servedSchemaDeclaresTheParameter`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java); `routesDeclaringHashTypeAreExactlyTheOnesExercised` of the same class always runs. Still planned for step 3: `creationEqualsTheReference` of [RestStreamingImportEquivalenceConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestStreamingImportEquivalenceConformanceTest.kt), which compares a created resource with the TXN-903 reference. The tests run for JSON and XML, on every creation route on which the schema declares `hashType`. Cases: no parameter; `true`; `false`; `ROLLING` together with `false`; and the values `yes`, `False` and an empty string. For accepted requests, the resource is opened through the Java API and the persisted `descendantCounts` is asserted. Refused requests return a 400 that names the parameter, with no database, resource or temporary upload left behind; against an existing target, its content, history and settings are unchanged. Replacing an existing resource with the other value persists the new value. A route that creates no resource neither refuses the parameter nor changes the setting. The bundled and served OpenAPI documents declare the parameter wherever they declare `hashType`.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q3 A, `?descendantCounts=false`). The parameter exists since descendant-count step 2: `requestedDescendantCounts` validates it after the hash kind (REST-216) and before anything is created. Only the exact values `true` and `false` are accepted.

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java):`emitMetaData`; [JsonLimitedSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonLimitedSerializer.java); [JsonRecordSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonRecordSerializer.java); [JsonSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSerializeHelper.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml) (`withMetaData`, `NodeMetadata.descendantCount`)
- **Verified by:** [RestDescendantCountMetadataConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountMetadataConformanceTest.kt):`fullMetadataEmitsCountsExactlyWithCounts`, `emptyContainersCarryZeroAndLeavesNone`, `otherMetadataModesAreUnchanged`, `javaSerializerFollowsTheRule`, `schemaDescriptionsFollowTheRule`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). The test uses three JSON resources: counts on with `hashType` NONE, counts on with ROLLING, and counts off. It runs the resource-read branches of REST-203 with full metadata: plain, limited and record-paginated reads, a single revision and revision envelopes. A read with `query` is not covered, as the requirement states; [QueryReadIgnoresWithMetaDataTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryReadIgnoresWithMetaDataTest.kt):`aQueryReadCarriesNoPerNodeMetadata` states that scope as one test: a counts-on resource read with `withMetaData=true` and the context-item query answers 200 with the query's result and carries neither a `metadata` nor a `descendantCount` member, while the same read without the query carries both. `descendantCount` is present on every container with the TXN-901 oracle value, 0 on an empty container, and absent on every leaf. On the counts-off resource the field is absent everywhere. The `nodeKey` and `nodeKeyAndChildCount` modes produce the same output on all three resources, without the field. The JSON serializer follows the rule in character and UTF-8 byte output. The bundled and served OpenAPI descriptions of `withMetaData` and `NodeMetadata.descendantCount` tie the field to descendant counts on container nodes, not to hashes.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q4 A, and the accepted default that the web GUI's diff view and sunburst use counts whenever present). Since descendant-count step 2 the three serializers emit `descendantCount` on container nodes exactly when the resource has counts; before, they emitted it only when the node's hash was nonzero, so the field appeared only on hashed resources. The requirement covers resource reads: query results carry no per-node metadata. Decided by the maintainer on 2026-12-05: REST-215 covers resource reads; a read with query ignores withMetaData and emits no per-node metadata, because query results have no metadata mode. The diff output for the GUI sunburst view is the diff-annotated read of REST-301 to REST-311. The last sentence of this requirement constrains only where that read takes subtree sizes from (REST-304); its tests belong to those requirements.

JSON serialization with full metadata MUST emit `descendantCount` on every container node exactly
when the resource has counts (CONF-110), whatever its hash kind and whatever the node's hash value.
Full metadata means `withMetaData=true`, or any value other than `nodeKey` and
`nodeKeyAndChildCount`. The field holds the stored count, which is 0 for an empty container. It
MUST NOT be emitted on leaf nodes. On a resource without counts it MUST be omitted on every node,
not replaced by 0 or by a count computed by traversal. The `nodeKey` and `nodeKeyAndChildCount`
modes are unchanged. This applies to resource reads: plain, limited and record-paginated
serialization, character and UTF-8 byte output, and revision envelopes. It does not cover query
results: a read with `query` ignores `withMetaData` and emits no per-node metadata. The OpenAPI
descriptions of `withMetaData` and `NodeMetadata.descendantCount` MUST say that the field is present
on the container nodes of resources created with descendant counts, not that it depends on hashes.
Any REST output for the web GUI's diff and sunburst views that reports subtree sizes MUST take them
from the stored counts when the resource has counts, and MUST NOT traverse to recompute them.

### REST-216 — Supported hash-kind creation parameter

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt); [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`components.parameters.hashType`
- **Verified by:** [RestHashKindParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestHashKindParameterConformanceTest.kt):`supportedKindIsPersisted` (omitted, NONE and ROLLING on both creation routes), `unsupportedKindAgainstAnAbsentTargetLeavesNothingBehind`, `unsupportedKindAgainstAnExistingTargetChangesNothing`, `bundledSchemaDomain`, `servedSchemaDomain`; the refusal and schema cases are enabled since descendant-count step 1 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). POSTORDER and an unknown value return 400 naming `hashType`, the rejected value and both supported values, with counts true, false and omitted, against absent and existing targets, including replacement and multipart creation. No database, resource or temporary upload is created or changed, and an existing target's content, history and settings are unchanged after cold reopen. A subsequent supported request succeeds. The served and bundled OpenAPI schemas declare exactly NONE and ROLLING, default NONE.
- **Additional regression:** [MultipartHashKindValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartHashKindValidationTest.kt) observes upload-file creation events while JSON/XML request bodies are unfinished, requires rejection before completion, and checks accepted uploads as a staging control.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (CONF-111). The value is matched without regard to letter case, as before. Since descendant-count step 2 the server validates the `descendantCounts` values of the refusal cases as REST-214 says.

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
- **Code:** [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`createAndWriteResource`, `handleUploads`; [CreatePreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/CreatePreconditions.kt); [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`IfMatchHeader.ofIfMatch`, `checkWritePrecondition`, `requireNoStrictReplacement`; [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`createResource`
- **Verified by:** [PutConditionalReplaceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutConditionalReplaceTest.kt) (through the server's own routes, JSON and XML in both hash modes: a stale token refused with 412 and the current one accepted with 200, a token of the incarnation an earlier replacement ended, every malformed form answered 400, `*` replacing what exists and refused when nothing does, a weak tag never matching, a strict resource refusing a replacement that carries no token and keeping the setting across the replacement, the legacy request `ETag` header satisfying nothing, `If-None-Match` deciding first, and an upload naming a strict resource importing nothing — each refusal leaving the resource's revisions, content, incarnation id and indexes as they were); [PutPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutPreconditionHttpTest.kt); [CreateOrReplacePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplacePreconditionTest.kt); [CreateOrReplaceResourceAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplaceResourceAuthorizationTest.kt); [PutResourceLifecycleTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutResourceLifecycleTest.kt) **Planned:** RestCreateOrReplacePreconditionConformance: PUT on an absent and on an existing resource, each with no precondition, with `If-None-Match: *`, with a matching and a stale `If-Match` token, with both headers, with `If-Match: *`, with a weak and a malformed token, and with a token whose incarnation id was regenerated by an earlier replacement, truncate or restore; JSON and XML; assert 201 for a creation and 200 for a replacement, 412 with no effect for each failed precondition, the `ETag` of the published head on success, authorization refusal ahead of the precondition check, and that a refused request left the existing resource's revisions, content, configuration and indexes unchanged after cold reopen.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented: `If-None-Match: *`, `If-Match` as the conditional-write token of REST-204 in the same grammar, `If-Match: *` as the deliberate overwrite, the 201/200 split, the atomic replacement and the 428 of a resource that persists `requirePreconditions` (CONF-109). The token is decided by the single conditional check of JAPI-111/TXN-311 on the writer of the resource the replacement would destroy, inside the hold that spans the check and the replacement it guards, so no concurrent store, replacement or removal of the same name comes between them; what the name currently holds decides first, so `If-None-Match: *` on an existing resource and any `If-Match` on an absent one are 412 without a token, because neither names a surviving head. The multipart upload route states no precondition, so a filename naming a strict resource is refused with 428 before the database or the first file is touched. The hold orders operations on the same name, not writers inside the resource, so a request that states a token requires the state it was decided against at the publish as well: a node write that commits and closes while the replacement stages its content is answered 412 and survives, instead of being discarded by the publish. The comparison runs inside the publish's own exclusion, after the target is known to hold no session and before anything is recorded or moved, and a refusal discards only the staged copy (`ResourceReplacement.publish(long, int)`). A request that states no token, and one that states `If-Match: *` as the deliberate overwrite, keep the behaviour of an unconditional replacement (TXN-405). The schema corrections below cover the route's parameters and responses. Route-level coverage of the cases listed as planned is outstanding, which is the only reason this requirement stays partial.

PUT `/{database}/{resource}` MUST remain the create-or-replace route of RFC 9110: with no
precondition it MUST create the resource when the name is free and replace it when the name is
taken, where replacing discards the old history under REST-210 and TXN-405. The one exception is a
resource that persists `requirePreconditions` (CONF-109): a replacement of it that carries no
`If-Match` MUST be answered 428 Precondition Required, before any content is read from the body,
written or removed, and `If-Match: *` MUST remain the deliberate overwrite there as anywhere else.
A replacement MUST carry that setting over to the resource it publishes, for JSON and for XML, so
the request that discards a protected history does not drop the protection of the next one; a
creation under a free name MUST be unaffected. `If-None-Match: *`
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
indexes unchanged. A token MUST also still hold when the replacement is published: the resource the
replacement would destroy MUST still carry the incarnation id and the head revision the token was
evaluated against, compared inside the publish's own exclusion, so a revision committed to that
resource while the body was being read MUST be answered 412 and MUST survive rather than be
discarded. That refusal MUST discard only the staged content and MUST leave the resource, its
revisions, its metadata and its indexes as the commit left them. A request stating no `If-Match`,
and one stating `If-Match: *`, MUST publish as an unconditional replacement does (TXN-405). Authorization decides first in both directions: a caller who may not replace the
resource MUST be answered 403 even when the precondition would also have failed, so a client cannot
learn from a 412 that a resource exists which it may not touch. A successful create MUST answer 201 and a successful replace 200, each carrying
the published head's token as `ETag` under REST-205. A replacement's staged import
MUST commit exactly once, ignoring `maxNodes` checkpoints, so revision 1 contains the entire
new document (REST-210). Large replacements may hold more uncommitted data in memory than
checkpointed creations. Failure responses follow REST-211, including
the current token when the request identifies one surviving resource head.

### REST-219 — No result window on a mutating query

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`xquery`; [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`requireResultWindowPair`; [QuerySerializer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QuerySerializer.kt):`serializePaginated`; [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt):`run`, `inResultWindow`; [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt):`authorize`; [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt):`requireRight`
- **Verified by:** [UpdatingQueryResultWindowTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdatingQueryResultWindowTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Before this requirement every page of a windowed updating query evaluated the whole query, applied its updates and committed a new revision, so each page a client fetched repeated the update. The refusal has two layers, because a query mutates in two ways: the compiler classifies XQuery Update and JSONiq update expressions (and the functions that declare themselves updating) as updating, which the query-level check sees, while the remaining mutating functions (`sdb:commit`, `sdb:rollback`, the store, load, import and replace functions and the index DDL that declares no updating flag) are ordinary calls that the same check cannot see. The request-scoped window marker therefore also reaches the function/store authorizer and the engine's write policy; REST-226 defines the engine boundary that covers changes regardless of which function requests them. Both query routes read the window parameters in the one function both of them pass through: from the query string first, then from the JSON body, which only the `POST` routes have because no `GET` route installs a body handler. Before this requirement the resource-scoped route read the query string only, so a body window sent to `POST /{database}/{resource}` was silently discarded. Status stays `partial` until the mapped test passes in a default CI lane (CONV-102).

A query request that carries `startResultSeqIndex` asks for a window of the result sequence, and the server serves each window by evaluating the query again. Such a request MUST NOT mutate anything: it MUST fail with status 400 and the REST-209 error object, whose message names `startResultSeqIndex` and says that the query changes data or commits. It MUST NOT name `endResultSeqIndex` as part of the refused request, because the refusal is about the window `startResultSeqIndex` opens, nor call the query updating, because that is false for a mutating function call. This holds both when the query is updating and when it mutates through a function call that the updating classification does not cover (`jn:store`, `jn:load`, `jn:replace-resource`, `jn:import`, `sdb:commit`, `sdb:rollback`, the index DDL that does not declare itself updating, and the `xn:` counterparts of all of them). This applies on every query route (`GET /` and `POST /` with `query`, and the resource-scoped query read on `GET`/`POST /{database}/{resource}`) and for JSON and XML output. The query string carries the parameter on every one of them; the JSON body carries it on the `POST` routes, the only ones that read a request body. The refusal MUST happen before any effect: before the query is evaluated for an updating query, and before a write transaction is begun, reverted or committed, a resource or database is created, dropped or replaced, or input is read for a mutating call. It MUST NOT apply an update, commit a revision, or change a resource, the resource list or the index catalogue. It follows the role check the mutation passes first (REST-201), so a caller without the required role still receives 403. The same query without either parameter MUST still be evaluated once and take effect, and a window on a query that does not mutate MUST be served as before. The two parameters are one pair: `endResultSeqIndex` bounds the window `startResultSeqIndex` opens, so a request carrying `endResultSeqIndex` without `startResultSeqIndex` MUST fail with 400 and the REST-209 error object whose message names both parameters, for any query, on every route and carrier above, and before the query is evaluated — it describes no window, and serving it would return the whole result sequence unbounded and, for an updating query, commit it once per request. That refusal is its own message, not the mutation refusal above. The experimental `plan`/`planStage` parameters are ignored on a windowed request: a paged response is always the plain result envelope.

### REST-220 — Cross-origin header access

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt):`EXPOSED_RESPONSE_HEADERS`, `createRouter`
- **Verified by:** [CorsExposedHeadersTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/CorsExposedHeadersTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Before this requirement the CORS handler exposed no response header, so a browser client on another origin could not read the `ETag` of a read or an update, nor `Sirix-Diff-Source`, and its allowed request headers omitted `If-Match` and `If-None-Match`, so it could not send the preconditions of REST-204 and REST-217 back. Headers added later, such as those of revision-pinned query paging, join the corresponding list in the change that documents them; the test reads the served schema on both sides, so a documented header left out of either fails it.

A browser gives a script only the headers CORS admits, in each direction, so both halves of the schema's header contract MUST be configured.

A response to a cross-origin request, one whose `Origin` the configured `cors.allowedOriginPattern` admits, MUST carry `Access-Control-Expose-Headers` naming every response header that the bundled `openapi.yaml` declares on any response, except the CORS-safelisted response headers (`Cache-Control`, `Content-Language`, `Content-Length`, `Content-Type`, `Expires`, `Last-Modified`, `Pragma`), which a browser exposes anyway. A request without `Origin` MUST NOT receive `Access-Control-Expose-Headers`.

The preflight of a cross-origin request MUST carry `Access-Control-Allow-Headers` naming every request header that `openapi.yaml` declares as a header parameter (`in: header`), so a client can send the `If-Match` of REST-204 and the `If-None-Match` of REST-217 — the conditional requests the `ETag` it reads above exists for. That list is a superset of those parameters, not an exact match: the headers a request needs as transport rather than as a documented parameter — the `Authorization` bearer token of REST-201, `Content-Type`, `Accept` and the browser's own `Origin` — MUST stay allowed, so the list MUST NOT be pruned to the declared parameters.

A change that declares a new header in `openapi.yaml` MUST add it to the matching list in the same change.

### REST-221 — Name indexes built by the creating commit

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt):`insertJsonSubtreeAsFirstChild`, `requireSupportedNameIndexes`, `requestedNameIndexFields`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`handle`, `requireSupportedNameIndexes`, `requireNoNameIndexes`; [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt):the `post("/:database")` route; [NameIndexes.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/NameIndexes.java); [CreationIndexes.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/CreationIndexes.java); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`createResource`, `createMultipleResources`
- **Verified by:** [RestNameIndexCreationParameterTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/json/RestNameIndexCreationParameterTest.kt): a creation and a replacement each leave exactly one revision holding the document and one name index per requested field, numbered as `jn:create-name-index` numbers them, that answers a lookup through `jn:find-name-index`/`jn:scan-name-index` after cold reopen (that a later update maintains indexes built this way is verified for the builder this route shares with `jn:store` by [StoreNameIndexOptionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/StoreNameIndexOptionTest.java)); a name index requested together with a valid-time configuration lands in the same single revision; an empty value, a repeated value and the parameter on an XML body are a 400 naming `nameIndex` against an absent target (nothing created) and against an existing one (content, history and settings unchanged); the parameter on `POST /{database}` is a 400 naming `nameIndex` and the route, with no database, resource or staged upload file created, while the same upload without it is imported; the bundled and served OpenAPI documents declare the repeatable parameter on `createResource` and on no other operation.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Asked for by the web GUI demo, whose resources each need one name index: before this requirement the index could only be added by a query, which committed it as a second revision beside the document or, with `jn:store`, after the document's own commit. `POST /{database}` refuses the parameter instead of serving a creation without the indexes it asks for; building them on that route is a possible follow-up. With `maxNodes` checkpoints (creation only) the checkpoint revisions hold data without the indexes, as they hold data without the valid-time indexes; the indexes are in the revision of the final commit. A resource has 1,021 name-index slots; a request naming more fields fails when the indexes are built, after the body is read.

`PUT /{database}/{resource}` with a JSON body MUST accept the repeatable query parameter
`nameIndex`, whose every value names one object field. For each value, in the order given, the
server MUST create one name index restricted to that field, the definition
`jn:create-name-index($doc, $field)` creates, numbered as that function numbers it, and MUST build
it in the write transaction that shreds the body, before that transaction's final commit and
together with any valid-time indexes the request configures. The commit that stores the document
therefore stores its indexes: a creation without `maxNodes` checkpoints, and every replacement,
leaves exactly one revision, which holds both, and no request on this route leaves a revision that
holds an index without its data. The indexes MUST answer lookups of their field from that revision
on and MUST be maintained by later updates. A replacement creates exactly the indexes its request
names and MUST NOT inherit the replaced resource's. Without the parameter the route is unchanged.

An empty value and a value given more than once (field names are compared exactly) MUST be
answered with 400 naming `nameIndex` and the value. A request with an XML body that carries the
parameter MUST be answered with 400 naming `nameIndex`, because XML resources do not take it; it
MUST NOT be ignored. These refusals MUST precede any database, resource or body read, under
REST-210, and leave an existing resource unchanged.

`POST /{database}` creates resources from its uploads but builds no name index, and MUST NOT
ignore a request for one: a request that carries `nameIndex` — for a JSON as for an XML upload —
MUST be answered with 400 naming `nameIndex` and the route, before the database, any resource or
any staged upload file exists, so that a refused request leaves nothing behind. On a route that
creates no resource the parameter has no effect, as REST-214 specifies for creation parameters.
The OpenAPI schema (REST-101) MUST declare the parameter on `createResource` as a repeatable
string, MUST NOT declare it on any other operation, and MUST record the refusal on
`createMultipleResources`.

### REST-222 — Node revision metadata

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java), JsonLimitedSerializer, JsonRecordSerializer, DiffReadSerializer, [XmlSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/serialize/XmlSerializer.java), [XmlGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlGet.kt)
- **Verified by:** [ReadNodeKindMatrixTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeKindMatrixTest.kt), [NodeRevisionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/NodeRevisionPropertyTest.java), [NodeRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeRevisionTest.java).
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** No query-result metadata mode is introduced. XML namespace, collision and linear-depth traversal regressions: `XmlRevisionMetadataNamespaceTest`; signed decimal emission: `JsonRevisionMetadataTest` and `XmlRevisionMetadataNamespaceTest`.

On a resource GET without a query, full `withMetaData` (REST-215, including `true` and `all`) MUST expose the selected record's [VER-206](VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping) pair.
JSON MUST emit integer `lastModifiedRevision` and `previousRevision` in each ordinary node's `metadata`, including named fields, limited reads, page parents, revision envelopes, character and UTF-8 output.
A diff read uses the old side for deleted ghosts and the new side for live records, and MUST omit both fields on synthetic groups, runs and document node key 0.
XML MUST emit decimal `rest:lastModifiedRevision` and `rest:previousRevision` on each element alongside `rest:id` and on the `rest:item` of an addressed ordinary non-element. Synthetic document node key 0 has no revision chain and its wrapper MUST omit the pair. XML `withMetaData=false` MUST behave as omitted; `true` and `all` enable full metadata, and reduced modes keep baseline IDs.
The XML builder's `emitMetaData()` MUST put generated revision attributes and the virtual ID
in `https://sirix.io/rest`, including standalone single-revision output. Prefer `rest`,
reuse an applicable existing binding (including `sdb` in revision envelopes), and choose
an unbound prefix when that prefix is bound to another URI. Local declarations,
inherited bindings, shadowing and detached subtree roots MUST be respected. Stored
attributes MUST remain intact. A stored attribute with the same REST namespace URI
and local name as a generated attribute (`id`, `lastModifiedRevision`, or
`previousRevision`) MUST cause a clear error before the conflicting start tag is
emitted, regardless of its prefix. Cursor state MUST be restored after checks. Namespace resolution MUST maintain effective
scope on entry and exit, initialize inherited scope once per selected subtree, reset
at revision boundaries, and use linear traversal work on namespace-free chains. Decimal emission MUST handle the full signed
integer range, including -1, 0 and Integer.MIN_VALUE, without per-value strings or arrays.
Absent metadata, ID-only output, `nodeKey`, `nodeKeyAndChildCount`, queries, HEAD, empty JSON and the flat diff MUST remain unchanged.

`lastModifiedRevision` identifies the latest mutation of this key as of the selected snapshot, including rename, move and direct child edits.
Follow the same key at `previousRevision` until -1 (no earlier change, including an ordinary revision-1 insertion).
Deleted keys retain REST-203's missing-node response, and a replacement under a new key does not inherit the removed node's history.
A pruned target remains subject to ordinary revision availability rules.
Emit the stored fields without further history reads or per-node temporary objects.

### REST-223 — Commit metadata of an update

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HandlerPreconditions.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/HandlerPreconditions.kt):`requestedCommitTimestamp`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`getCommitTimestamp`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt); [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java):`applyUpdates`; [XmlUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlUpdate.kt):`XmlInsertionMode`; [JsonUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonUpdate.kt):`JsonInsertionMode`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`updateOrQueryResource`
- **Verified by:** [QueryTimestampAdmissionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryTimestampAdmissionTest.kt) (timestamp admission before store functions, pending updates and reads on every query route); [RestMethodParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestMethodParityTest.kt) (one table over every insertion mode, the omitted mode, `PUT` and `DELETE`, JSON and XML, read back through `/history`; the refusals; a subtree that would span several automatic commits) and [UpdateCommitMetadataProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdateCommitMetadataProperty.kt) (random messages and instants on random modes, both formats); [QueryCommitTimestampTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/QueryCommitTimestampTest.java) (the automatic commit of an updating query); [XmlRootElementUpdateTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlRootElementUpdateTest.kt) (the node an XML update without `nodeId` acts on)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The XML insert modes read both parameters and committed without them, while `replace` and every JSON mode recorded them ([write-up](../docs/postmortems/xml-rest-insert-commit-metadata.md)). `DELETE /{database}/{resource}?nodeId=N` declares neither parameter and ignores both in either format; whether it should take them is open. A commit without a message keeps the message of the revision before it, because the new revision root is copied from it; no requirement says so, and it is not changed here. `PUT` answered 500 for a `commitTimestamp` in the future and left the database it had created behind; an updating query answered 500 and yet published its changes ([write-up](../docs/postmortems/refused-commit-timestamp-side-effects.md)). An automatic commit that fails for another reason is no longer completed when the stores of the request close (REST-230); an embedded store still completes it.

An update of `POST /{database}/{resource}`, in every insertion mode of either format and when XML omits the mode, MUST publish exactly one revision, however large the inserted subtree is. When the request carries `commitMessage`, that revision MUST record it. When the request carries `commitTimestamp`, that revision MUST record it as its commit timestamp under [TXN-310](TXN-transactions-durability.md#txn-310--strictly-increasing-commit-timestamps) and [VER-201](VER-versioning-bitemporal.md#ver-201--timestamp-precision-and-persistence): the instant given, in whole microseconds, or one microsecond after its predecessor when that is later.

A `commitTimestamp` that cannot be parsed, that lies in the future or outside the representable range, or that is sent to a resource not configured for custom commit timestamps MUST be answered 400 naming the parameter. An XML update without `nodeId`, or addressed to the document root by `nodeId=0`, acts on the root element when the document has one, whatever stands before it, and otherwise on the first node of the document, or on the document itself when it is empty. An XML update addressed to an attribute or a namespace node, which has neither children nor siblings to insert at, MUST be answered 400. Neither refusal may publish a revision or keep the next writer out.

`PUT /{database}/{resource}` and an updating query on either query route record `commitMessage` and `commitTimestamp` on the revision they publish. A `commitTimestamp` they cannot record MUST be answered 400 under the same rule: `PUT` before it creates a database or a resource. On the server and resource query routes, GET with a query parameter and POST MUST refuse a malformed, future or out-of-range timestamp before evaluating the query, including read-only queries and calls to `jn:store` or `xn:store`. An accepted timestamp behaves as before. Whether an updated resource accepts custom commit timestamps is known only after evaluation: that refusal MUST precede applying pending updates, but a resource created and committed by a store function in the same query stays committed.

### REST-224 — Value and extent of a JSON resource read

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java); [JsonLimitedSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonLimitedSerializer.java); [JsonRecordSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonRecordSerializer.java); [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`getSerializedBody`
- **Verified by:** [JsonReadTableTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/JsonReadTableTest.java) (every parameter combination over every node of small documents) and [JsonReadPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/JsonReadPropertyTest.java) (random documents and reads) and [JsonReadHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/JsonReadHistoryPropertyTest.java) (every revision of a randomly edited resource after a reopen, for each versioning type and the restore windows 1, 3 and 8), all against [JsonReadModel.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/JsonReadModel.java), which derives the answer from the document text; [JsonReadHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/JsonReadHttpTest.kt) and [OpenApiReadProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiReadProperty.kt) (the same through the route); [JsonReadCommandTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/JsonReadCommandTest.kt) (the CLI read)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** `prettyPrint` has no effect on a record page (`nextTopLevelNodes`). A `nextTopLevelNodes` below 1 is not specified; the server answers one record. The CLI and a direct caller of the serializer classes get the whole document, or with a limit no value, for a `nodeId` the revision does not hold; REST answers 404 before it serializes (REST-203). On a record page the CLI reads its node key option as the cursor, not as the subtree root.

A read of a JSON resource without `query` and without `diffAgainst` MUST answer exactly one valid JSON value, whichever of `nodeId`, `withMetaData`, `maxLevel`, `maxChildren`, `numberOfNodes`, `nextTopLevelNodes`, `startNodeKey`, `prettyPrint` and the revision selection of REST-203 it combines. The values and names it holds are the stored ones; `prettyPrint` MUST change white space only: each object member, each array element and the closing bracket of a container that is not empty stands on a line of its own, one space follows the colon of a member, and `{}` and `[]` stay on their line. A line is indented by two spaces for each object and each array it stands in, so the indentation follows the depth of the document and never the number of its nodes. The CLI's resource read follows the same rules for the parameters it offers.

**Empty containers.** An object without members MUST be written `{}` and an array without elements `[]`, wherever it stands: at the root, as an array element, or as the first, a middle or the last member of an object. A container that keeps none of its children under the limits below is written in the same way, so `{}` never stands for an array nor `[]` for an object.

**Metadata form.** With `withMetaData` each node is `{"key"?, "metadata", "value"}`, `key` being the name of an object member. `value` is the scalar, or an array holding the wrapped nodes of the container's children, or `{}` or `[]` when it holds none. An array in `value` MUST hold wrapped nodes only; `[{}]` is not a form of an empty object. The parent of a record page is the exception: its `value` is the array of the page's records, `[]` when the page has none, whichever kind of container it is (REST-203).

**Continuation pages.** The page behind a cursor inside the subtree is `{"value": [records]}`, in the metadata form with the wrapper of the records' parent. The page whose cursor is the subtree root itself, other than the document root, is `{"value":[]}` in both forms, because nothing follows the root inside its subtree.

**Limits.** A limit is a 64-bit integer and MUST be applied at its whole value: one that the document does not reach, 2^32+1 for instance, limits nothing. Neither does a limit below 1 or an absent one.

- `maxLevel`: the addressed node is on level 1 and a child one level below its container. A container on level `maxLevel` keeps no child.
- `maxChildren`: a container keeps its first `maxChildren` children.
- `numberOfNodes`: an array element counts 1, an object member 2 (its name and its value), and the addressed node counts likewise. The addressed node is always written. Below it, nodes are written in document order while the count stays within the limit; the first node that would exceed it and every node after it are left out. In the metadata form a container whose first child does not fit is written empty and does not end the answer: an array element behind it that counts 1 still takes the node left over, so `[{"a":0},[true]]` limited to 3 nodes is `[{}]` plain and holds `{}` and `[]` with metadata. Nodes cut by the other two limits are not counted.

On a record page each record is a read of its own, addressed at that record, and the limits apply to each record anew.

### REST-225 — Valid-time parameters when creating an XML resource

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [JsonCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonCreate.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`createResource`
- **Verified by:** No existing test mapped. **Planned:** RestXmlValidTimeCreationTest.
- **Evidence class:** doc-only (unverified)
- **Gap/note:** `XmlCreate` reads none of these parameters today, so an XML request that carries them is accepted and they are ignored without a word.

`PUT /{database}/{resource}` with an XML body MUST accept `validFromPath`, `validToPath`,
`useConventionalValidTime` and `autoCreateValidTimeIndex`, with the paths of CONF-112. A path that
CONF-112 refuses, or one path without the other, MUST be answered with 400 before the body is read and
before anything is created or replaced. The document and its index MUST be in one revision, as
REST-221 requires for name indexes. The OpenAPI description MUST stop calling the parameters JSON only.

### REST-226 — A query's rights are decided where the engine writes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt); [QueryRights.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryRights.kt); [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt); [ResourceAccessScope.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceAccessScope.java):`Policy`; [ServerFileAccess.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/ServerFileAccess.java); [EvalQuery.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/EvalQuery.java); [ServerFileModuleResolver.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/ServerFileModuleResolver.java); [StoreDatabasePaths.java](../bundles/sirix-query/src/main/java/io/sirix/query/StoreDatabasePaths.java):`directoryOf`
- **Verified by:** [QueryRightsHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRightsHttpTest.kt); [QueryRightsAllocationBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/QueryRightsAllocationBudgetTest.kt); [QueryRightsZeroAllocationBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/QueryRightsZeroAllocationBudgetTest.kt); [ResourceAccessScopeWriteBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceAccessScopeWriteBoundaryTest.java); [ServerFileAccessTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ServerFileAccessTest.java); [QueryLibraryFileAccessTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/QueryLibraryFileAccessTest.java)
- **Evidence class:** code+test (partial: one recorded residual, see the note)
- **Gap/note:** Before this requirement a query's rights were checked by the functions and store calls that knew they write, each by a call of its own, and an updating query needed the server-wide `modify` role whatever it wrote. **Residual, shared with REST-212:** what a function of the same query committed before a later step is refused stays committed. What the query has not committed is rolled back (REST-230). **Choices a maintainer could take differently.** (1) A caller with a right on one database only may run an updating query, and is refused where it writes elsewhere; asking for the server-wide role instead would refuse a query that `POST /{database}/{resource}` accepts from the same caller. (2) No role permits a server file, so an administrator is refused too: roles name databases, and `jn:load` and `xn:load` already refuse a path. A role for server files would restore the file functions for administrators at the price of a right that covers the data files of every database. (3) Reading a server file is refused with writing one, because a data file of a database the caller may not view is a server file; permitting reads would need a rule about which paths are harmless.

Pending JSON and XML updates from `bit:eval`, including nested calls, MUST join the enclosing REST request and apply only after successful evaluation, with its commit strategy, message and timestamp; a refusal MUST leave those updates uncommitted (REST-230). Embedded callers apply evaluated updates through their calling context immediately, retaining that context’s commit strategy and metadata.

The REST server MUST decide what a query may change where the engine takes the change: before a
write transaction, an index writer or a storage writer is admitted, and before a database or a
resource is created, replaced or removed. The decision MUST NOT depend on which function or
expression caused the change, so that a function added later is covered without being named.

The right a change needs, server-wide or for the database it touches:

| Change | Right |
|---|---|
| a writer on a resource that existed before the request, and access to an open one | MODIFY |
| the creation of a database or of a resource | CREATE |
| a writer on, or the removal of, a database or resource this same request created | CREATE |
| the replacement of a resource | CREATE, MODIFY and DELETE |
| the removal of a resource or a database | DELETE |

"Created by this request" is decided by the persisted id of the resource or database, not by its
name: a resource that somebody else put under the same name in between is not the request's own.
A database that a symbolic link in the data directory leads to has no name of its own for a role and
needs the server-wide right.
The engine's own maintenance of derived index resources (CONF-109) is not judged; the write to the
source resource that causes it is. An import needs only MODIFY on its existing target. Private
staging databases created by the engine carry that authorization only for their exact directory
and only during staging; the target writer, other targets and server files remain checked.
Conditional imports still check the addressed target token before changing it.

A refused change MUST answer 403, and MUST leave every database, resource, revision, index
definition and open transaction as it was. The check of the right comes before the refusals of
REST-212, REST-219 and REST-404. A query that contains an updating expression MUST be refused with
403 before it is evaluated when the caller holds none of CREATE, MODIFY and DELETE, neither
server-wide nor for any database.

A query MUST NOT open a file, a directory or a URL of the server, whatever the caller's roles: no
role is a right to one, and the data files of the databases are such files. The answer MUST be 403
before anything is opened, created or connected to. That covers

- the functions of the namespace `io`, `bit:mkdir`, `bit:load`, the query library's own two-argument
  `jn:load`, and `xn:serialize` with a file argument, by any prefix or none;
- a module import that names a location, which is opened while the query is compiled;
- `bit:parse` of a document with a document type declaration. The reader of this release opens nothing
  that such a declaration names
  ([JAPI-320](JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition)), so the
  refusal is a second guard and not the only one;
- a database name that leads outside the data directory, or contains a `..` path component,
  for reading as for writing. A database an operator put into the data directory by a
  symbolic link has a name like any other;
- all of these inside `bit:eval` and `sdb:explain`. `bit:eval` MUST read the stores of the query that
  calls it and no others.

These are named one by one, because a file that is opened never reaches the engine. Tests MUST
therefore execute the registered function surface against disposable file, directory and connection
fixtures, asserting that protected calls expose no fixture content, leave fixtures unchanged and
make no connection. Unbound calls MUST provide positive controls for reads, writes and connections.
Embedded callers and the command line are not affected.

A query that only reads MUST NOT pay for this: opening its databases, resources and read
transactions performs no role check and no file access for the decision, and allocates nothing for it
beyond comparing the name of a database with the data directory.

### REST-227 — The content of an XML document over REST

- **Level:** MUST
- **Status:** enforced
- **Since:** 1.0
- **Code:** [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`dropsWhitespaceOnlyText`; [XmlCreate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlCreate.kt); [XmlUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlUpdate.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`dropWhitespaceOnlyText`
- **Verified by:** [XmlContentRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/XmlContentRestTest.kt); [OpenApiContractTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiContractTest.kt):`everyRouteThatAnswersXmlNamesPrettyPrint`
- **Evidence class:** code+test
- **Gap/note:** Decided by the maintainer on 2026-12-31: an XML answer is exact, and `prettyPrint` asks for the indented form. Until 2026-12-30 every XML answer was indented; [XML_FIDELITY.md](../docs/XML_FIDELITY.md#the-form-of-a-rest-answer) names the price of each form.

Every route that takes an XML document (`POST /{database}`, `PUT /{database}/{resource}` and
`POST /{database}/{resource}`) MUST store its content as JAPI-318 defines it, and
`GET /{database}/{resource}` and the query routes MUST answer with it as JAPI-319 defines it. Every
one of these routes MUST decode the body as the document itself declares; a `charset` in the
`Content-Type` header is not read. The
three routes accept the query parameter `dropWhitespaceOnlyText`, which is JAPI-318's option to leave
out texts of white space only. Its values are `true` and `false`, and the default is `false`. The
creating routes MUST answer any other value with 400, naming the parameter, before anything is created
or replaced, for a JSON body too; the update of an XML resource MUST answer it with 400 and change
nothing. For a JSON body a supported value has no effect. The same three routes accept
`ignoreExternalDefinitions`, which is the option of
[JAPI-320](JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition), by the same
rules.

An XML answer (a resource, the result of a query, the echo of a creation or an update) MUST NOT add
white space to the content of an item. `rest:sequence`, `rest:item` and the `rest:` attributes on the
elements are the envelope, not content. With the query parameter `prettyPrint`, whatever its value,
each of these answers is indented by JAPI-319's rule for pretty printing. The API description MUST
name the parameter on every route that answers in XML.

### REST-228 — A request that waits for a writer blocks nobody else

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RequestDispatchers.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RequestDispatchers.kt); [WriteTurns.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/WriteTurns.kt); [AbstractDeleteHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractDeleteHandler.kt), [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt), JsonCreate, XmlCreate, JsonUpdate, XmlUpdate, RevertHandler, [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt) `xquery`; [KotlinJsonStreamingShredder.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/KotlinJsonStreamingShredder.kt)
- **Verified by:** [WaitingWriteRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/WaitingWriteRequestTest.kt) (clauses 1 to 4); [WriteTurnsTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/WriteTurnsTest.kt) (clause 5); [CancelledWriteRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CancelledWriteRequestTest.kt) (clause 6).
- **Evidence class:** code+test (local execution)
- **Gap/note:** Whether a query writes is known only while it runs, so queries share one pool: as many waiting updating queries as that pool has threads delay the next query, but no other request. HEAD and the path summary still run on the server's ordered queue; no request that waits for a writer uses that queue any more.

A request *waits for a writer* while it waits for a resource's writer permit (TXN-105) or for a hold on a resource or database that a create, replace or delete keeps until it has finished.

1. A request that waits for a writer MUST NOT do so on an event loop, on the server's ordered queue of blocking tasks, or on a thread that reads are served from.
2. While requests wait for a writer, however many they are, a read of any resource, a write to a resource nobody holds, and the request that holds what they wait for MUST proceed. Neither may need a thread that waiting requests can use up; a write to another resource is bounded by the number of write requests served at once.
3. A delete of a database or resource that waits for a running create or replace MUST take effect after it, and both MUST be answered.
4. The answers of the operations do not change: a refused wait is answered as before.
5. Updates and deletes that name the same resource MUST run one after the other, in the order in which the server began to serve them, and those of different resources MUST NOT wait for each other. A request that waits for such a turn MUST NOT occupy a thread. A request that fails or is cancelled MUST pass its turn on.
6. A create, replace, update, revert, delete or query that is cancelled before its thread begins with it MUST change nothing.

### REST-229 — The insert positions of an update

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`stageAt`; [XmlUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlUpdate.kt):`XmlInsertionMode`, `moveToTarget`; [JsonUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonUpdate.kt):`JsonInsertionMode`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`validateSubtreePosition`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`updateOrQueryResource`
- **Verified by:** [UpdateInsertPositionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdateInsertPositionTest.kt) (every mode at every kind of node, for JSON with every kind of body, and at an empty document); [SecondRootElementRefusalTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/SecondRootElementRefusalTest.kt); [XmlRootElementUpdateTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlRootElementUpdateTest.kt); [RefusedMutationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RefusedMutationTest.java) (the refusals of the engine)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-rest-insert-positions.md). Partial until the tests have passed in a default CI lane. An object takes new members only as its first ones, by an object as the body: a member has no address beside another one.

`POST /{database}/{resource}` inserts its body at the addressed node (REST-223 says which one that is
without `nodeId`) where the table says yes. An XML body always holds one element.

| XML node | `asFirstChild` | `asLeftSibling`, `asRightSibling` | `replace` |
| --- | --- | --- | --- |
| element below the root element | yes | yes | yes |
| root element | yes | no: a second root element | yes |
| text, comment, processing instruction below the root element | no: has no children | yes | yes |
| comment, processing instruction beside the root element | no: has no children | no: a second root element | no: a second root element |
| the same in a document without a root element | no: has no children | yes | yes |
| attribute, namespace | no | no | no |
| empty document | yes | no: has no siblings | no |

| JSON node | `asFirstChild` | `asLeftSibling`, `asRightSibling` |
| --- | --- | --- |
| array | yes, every body | by its own place |
| object | an object, whose members become its first ones | by its own place |
| string, number, boolean, `null` | no | by its own place |
| empty document | yes, every body | no |

An element of an array has siblings, for every body. The value of an object member and the top-level value
have none.

Every other combination MUST be answered 400. The message MUST give the reason; where the engine refuses
the place, it also names the mode, the node and the node's kind. The answer MUST NOT be a 500. A refused request
MUST change nothing: it publishes no revision, and the next writer is let in. The order of checks is that of
[REST-204](#rest-204--conditional-write-token-preconditions): an unknown mode, then the precondition (412),
then the node (404), then the position.

### REST-230 — A query request that fails saves nothing

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`executeQueryAndSerialize`; [XmlGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlGet.kt):`executeQueryAndSerialize`; [JsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBStore.java):`rollbackWriters`; [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`rollbackWriters`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java):`close`; [WriterRelease.java](../bundles/sirix-query/src/main/java/io/sirix/query/WriterRelease.java)
- **Verified by:** [FailedQueryRequestHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FailedQueryRequestHttpTest.kt); [FailedQueryRequestProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FailedQueryRequestProperty.kt); [StoreWriterRollbackTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreWriterRollbackTest.java)
- **Evidence class:** code+test (partial: three recorded residuals, see the note)
- **Gap/note:** Before this requirement the close of the JSON store committed every writer that an update of the request had used, also when the request had failed ([write-up](../docs/postmortems/2027-01-failed-query-request-saved-a-change.md)). XML stores discard at their close and never had this fault. The query tool of the MCP server evaluates in the same manner and has nothing to roll back: the engine refuses it every writer ([QueryAccessPolicy.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/QueryAccessPolicy.java)). **Residuals:** (1) What a function of the query committed by itself before the failure stays committed (REST-212, REST-226). (2) The engine has no transaction over two resources, so a request that changes several commits them one after the other: when a later commit fails, the earlier ones stay, and the later ones are rolled back. (3) `jn:store` of malformed content under a new name in a database that existed before leaves an empty resource of that name, on the server and for an embedded caller. A new database, and `xn:store`, leave nothing. **Choices a maintainer could take differently.** An index function alone in a request still saves nothing without `sdb:commit`, as its documentation says, and the answer does not say so; committing it at the end of a successful request would be a new default.

A request on any route that evaluates a query, `GET` or `POST`, database-wide or resource-scoped, with
either output format, MUST save nothing that it has not committed yet when evaluation, the application
of its updates, their commit or the serialization of the result ends with an error. That covers a query
error, a refusal (REST-212, REST-219, REST-226), an expired wait for a writer and a failure of the
storage. Every writer the request still holds MUST be rolled back and closed before its
stores are closed and before the request is answered, whoever opened it: an updating expression, a
function that leaves its writer open, or a query evaluated by `bit:eval`. Afterwards every resource the
request did not commit has the revisions, the content and the index definitions it had before, and the
next request can write to it.

The failure reported MUST be the one that ended the evaluation; a failure to roll back is attached to it
and MUST NOT lead to a commit.

A client that goes away does not end the evaluation. Whether the changes are saved is decided by the
evaluation alone: a request that fails afterwards saves nothing, and one that succeeds is saved although
nobody reads the answer.

A successful request MUST save what it saved before this requirement, and MUST NOT pay for it: no lock,
no lookup and no allocation is added to it. Embedded callers and the command line are not affected:
closing a store commits what its queries left open, because there the writer can belong to the caller.

### REST-231 — A successful change is in the newest revision

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`xquery`; [QueryAttempts.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryAttempts.kt); [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt); [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt)
- **Verified by:** [OverlappingUpdateHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/OverlappingUpdateHttpTest.kt); [OverlappingUpdateProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/OverlappingUpdateProperty.kt) (queries, updates, reverts, index creation, moves and imports of a new version at once, against a model); [FailedLoadDuringOverlapTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FailedLoadDuringOverlapTest.kt) (with TXN-315); the write tools of the MCP server [OverlappingWriteToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/OverlappingWriteToolTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The engine rule is QRY-814. **Choices a maintainer could take differently:** three attempts, and the writers taken before the third. Holding them during the evaluation makes other writers of these resources wait for it, with the same bounded wait as for any other writer. A request that gives up that wait saves nothing and fails as before. A request whose attempts each change a resource no earlier attempt has named can use up all three: one that names another resource each time, or one whose functions change several resources while it is evaluated, which become known one by one. Only such a request conflicts without having committed.

A change that a request was told is saved MUST be part of the newest revision when no later request
changed the same content: overlapping requests have the effect of some order in which each one ran
alone. That holds for the query routes, for creating a resource, for inserting below or beside a node,
for deleting a node and for a revert. The routes that do not evaluate a query take the writer first and
read everything they decide on through it.

When a query request fails with `sdb:SIRIXDBF0008` (QRY-814) and has committed nothing itself, the server
MUST roll back what it holds and evaluate the request again from the start on the newest revision. The
client is not told. The third attempt is the last. It MUST take the writers of the resources the earlier
attempts wrote to, in the order every query keeps (QRY-815), before it evaluates, so that no other request can
commit to them in between and the request cannot starve. An attempt whose updates were refused wrote to
every resource these updates name, not only to the one the conflict was raised for.

A request that has committed something itself, or created, replaced or removed a resource or a database,
MUST NOT be evaluated again. It, and a request whose last attempt conflicts, is answered 409 with the
members `code` (`"sdb:SIRIXDBF0008"`), `database`, `resource`, `revision`, the revision the change was
evaluated on, and `newestRevision`. Nothing that was not committed before is saved (REST-230).

Every attempt evaluates the preconditions of the request anew. A conditional request whose resource has
changed is therefore answered 412 and not repeated (REST-211, REST-212). An update that names an older
revision starts from it and never conflicts.

A request that changes several resources commits them one after the other: the engine has no transaction
over two resources, so a failure between two of these commits leaves the earlier ones saved.

### REST-232 — A failed request that has saved something says so

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`routerFailureHandler`; [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt):`hasSavedSomething`; `saved` and `removed` of [ResourceAccessScope.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceAccessScope.java)
- **Verified by:** [UpdatingQueryAnswerHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdatingQueryAnswerHttpTest.kt); [ResourceAccessScopeWriteBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceAccessScopeWriteBoundaryTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** **What HTTP allows.** The status line is sent first and cannot be taken back. A server that streams an answer can only cut it off afterwards, or name the failure in a trailer, which most clients do not read. This server writes the whole answer into memory before it sends the status, so status and body can still tell. HTTP has no status for "done, but I cannot show you the result". A 2xx would claim a complete answer. **Choice a maintainer could take differently:** the status stays the one of the error, 400 when the query asked for something that cannot be written, and the member tells the rest. A 500 for every such case would invite clients and proxies that repeat a request after a 5xx to repeat the change.

An updating expression answers nothing, and the query is evaluated once (QRY-813), so writing its answer
cannot fail on the result. A query that commits by a function, such as `sdb:commit` or `jn:store`, goes on
afterwards and can fail later: in its evaluation, or because an item of its result cannot be written.

When a query request fails after it has committed something, or has created, replaced or removed a
resource or a database, the failure answer MUST carry the member `commitOutcome` with the value
`"committed"`, and its message MUST say that what was committed before is saved, that only the answer is
incomplete, and that the request is not to be sent again as it is. Status and the other members are those
of the error. A creation that fails and is undone by the function that made it is not claimed: a failed
store leaves nothing ([TXN-407](TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all)).
The answer MUST NOT contain a part of the result. What was not committed is not saved
(REST-230). An answer without that member claims nothing of the kind; when the outcome of a commit is
unknown or refused, `commitOutcome` says that instead (TXN-705).

The server sends the status 200 only after every commit of the request. A client that has received it and
loses the connection before the end of the body therefore knows that the changes are saved. One that
receives no status cannot know, and reads the history of the resource.

### REST-301 — Diff-annotated read: request and envelope

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffReadHandler.kt); [GetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/GetHandler.kt); [AbstractHeadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractHeadHandler.kt); [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`getSerializedBody`; [JsonSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSerializeHelper.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`getResource`, `NodeMetadata`
- **Verified by:** [DiffReadRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadRequestTest.kt) (enabled) and [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt):`diffReadUsesPlainReadAuthorization` (enabled). **Conformance plan:** RestDiffReadRequestConformance: a valid request on a hashed and on an unhashed resource (status, content type, root record shape, every `diff` member, no `ETag`); each refusal of the list below with its status, a message naming the parameter and no body record; numeric, timestamp and default selection of the new revision; a view-only user and an unauthorized one; an XML resource; HEAD; the diff-only parameters without `diffAgainst`, including the last-bound side; ordinary read paging with an omitted side equals explicit `new`, while `old` is refused; a request without `diffAgainst` compared byte for byte with the same request on a build without this feature's parameters; `GET /{database}/{resource}/diff` unchanged; the OpenAPI declarations.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (the diff is served through the existing resource read with `withMetaData=all` and `diffAgainst`, not through a separate tree endpoint; the flat `/diff` stays). Server requirement SRV-1 of the web GUI's sunburst diff view ([#1516](https://github.com/sirixdb/sirix/issues/1516)). The resource GET now provides the annotated response; clients may detect an earlier server by the lack of its diff envelope. Conformance tests and the REST-311 harness were authored before implementation; CONF-110 is integrated, and full acceptance is pending the revised independent suite and REST-311. The refusal of the diff-only parameters without `diffAgainst` and the absent `ETag` are choices of this draft, following REST-213 and REST-205. Decided by the maintainer on 2026-12-06: `HEAD` refuses the diff-only parameters without `diffAgainst` as `GET` does, and a child-range bound of key 0 is malformed (REST-307), so it is refused before any diff is computed.

`GET /{database}/{resource}` on a JSON resource MUST accept the query parameter `diffAgainst` and
answer with the *diff-annotated read*: the metadata serialization of one revision (the *new*
revision) annotated with its changes against revision `diffAgainst` (the *old* revision). The
request MUST select exactly one revision under REST-203, by number, by timestamp or by the
default most recent revision; that revision is the new one. `diffAgainst` MUST be a decimal
integer with `1 <= diffAgainst < new revision`. `withMetaData` MUST be present and MUST select
full metadata as REST-215 defines it (canonically `all`).

The request MUST be answered 400, with a message naming the offending parameter, before any diff
is computed and without serializing a record, when:

- `diffAgainst` is not a decimal integer, is below 1, or is not below the new revision;
- the request selects a revision range (`start-revision`, `end-revision` or their timestamp forms);
- `withMetaData` is absent, `nodeKey` or `nodeKeyAndChildCount`;
- `query`, `maxChildren`, `numberOfNodes` or `nextTopLevelNodes` is present (the last three cut
  records without counting them; REST-306 bounds the response instead);
- a parameter of REST-306 or REST-307 is malformed, as those requirements state;
- the resource is not a JSON resource (the message says that diffs support JSON resources only).

`HEAD` with `diffAgainst` MUST return 400. A `GET` or `HEAD` request that carries `rootSide`, `lastChildKey`,
`lastChildSide`, `changeBudget` or `runMin` without `diffAgainst` MUST return 400 naming
`diffAgainst`. Without `diffAgainst`, `startNodeSide` defaults to `new`, which means the
single selected revision; explicit `new` with `startNodeKey` has the same meaning, while any
other value or `startNodeSide` without `startNodeKey` MUST return 400. A new
revision that does not exist fails as REST-203 requires. The request needs the same authorization
as the plain read (REST-201).

A successful response MUST have status 200 and content type `application/json`. Its body MUST be
exactly one JSON object: the record of the scope root (REST-307) in the shape the plain metadata
read gives a node, `{"metadata": {…}, "value": …}`, or `{"key": …, "metadata": {…}, "value": …}`
when the scope root is an object member, with one additional member `diff` on that root object.
No revision envelope is used. `diff` MUST be an object with exactly these members:

| Member | Value |
|---|---|
| `version` | the integer `1` |
| `database`, `resource` | the names from the request path |
| `old-revision`, `new-revision` | the two revision numbers the response compares, as integers |
| `childRange` | present exactly for a child-range request (REST-307): `{"firstChildKey": …, "firstChildSide": …, "lastChildKey": …, "lastChildSide": …}`, echoing the request's bounds |
| `totalChanges` | the number of change entries in the request's scope (REST-304) |
| `totalChangeCounts` | their per-type counts (REST-304) |
| `grouped` | `true` exactly when at least one record of the response carries `groupedChanges` (REST-306) |
| `hashed` | `true` exactly when the resource's `hashKind` is not NONE |

Every record of the response MUST carry the diff metadata of REST-304 and REST-305 beside the
fields the plain read emits (`nodeKey`, `type`, `childCount`, and `hash` and `descendantCount`
where the plain read emits them). The response MUST NOT carry an `ETag`, because no single
revision identifies it (REST-205). `prettyPrint` keeps its meaning.

A request without `diffAgainst` MUST produce the same bytes as before this requirement existed.
`GET /{database}/{resource}/diff` and its flat response (REST-208) are unchanged. The OpenAPI
schema (REST-101) MUST declare `diffAgainst`, `rootSide`, `startNodeSide`, `lastChildKey`,
`lastChildSide`, `changeBudget` and `runMin` on `getResource`, MUST describe the `diff` member and the diff metadata, and MUST state
that `startNodeKey` and `maxLevel` have the meanings of REST-306 and REST-307 on a diff read.

### REST-302 — Change entries are a function of the two revisions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [DiffReadChildren.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadChildren.java); [DiffReadValues.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadValues.java); [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java); [JsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiff.java); [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`normalizeReplacements`
- **Verified by:** [DiffReadTreePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadTreePropertyTest.java) (REST-302 to REST-304 against a model of random histories), [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt), [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt) and [DiffReadSourceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadSourceTest.kt) (available cases enabled, including the independent-count case of `DiffReadSourceTest`). In core, for all three sources: [CoreDiffReadSourceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/CoreDiffReadSourceConformanceTest.java) and [DiffReadModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadModelPropertyTest.java) (random edits against a plain model of clauses 1 to 6). **Conformance plan:** DiffReadClassificationConformance, on hashed and unhashed resources, asserting the entries (type, keys, pairing) each example below names and: an insert, delete, value update, rename and type-changing replacement of an object member and of an array element; a subtree insert and delete with further edits inside (one entry); `a → b → a` over three revisions (no entry for the outer pair); insert then delete inside the span (no entry); `P` in r1, `X` inserted in `P` in r2, `P` deleted in r3 (one deleted entry); a deletion inside a subtree inserted during the span; a replacement chain 5 → 9 → 13 (one replaced entry, old 5, new 13); replace 5 by 9 against delete 5 then insert 9 at the same position (identical entries); two adjacent replaced array elements; unequal numbers of deleted and inserted children in one gap; a move to another parent, a move among the siblings of one parent, and a tie between two longest in-place sets; a replaced document root value.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Decided by the maintainer: on 2026-11-28 that the recorded-changes paths and the computed diff return identical results, and on 2026-12-04 that the replacement pairing is the rule of clause 5, defined over the two revisions alone. The existing computed diff (`AbstractDiff`) could not serve as the common rule: it decides a replacement from the traversal's running state, the right siblings of the compared pair or, for a last child, whether the preceding comparison, possibly deep inside the previous sibling's subtree, ended as unchanged. It therefore reports the type-changing replacement of a last member that follows an updated member as an insert and a delete, which JAPI-301 forbids, and no rule over the two revisions alone reproduces it. The read's computed source applies clause 5 itself. The flat `/diff` (REST-208) keeps its own pairing and may label such a pair differently from this read; both describe the same change. Rejected alternatives: making the existing traversal's verdicts canonical, and restricting pairing in objects to members of equal name. The in-place rule of clause 1 exists because the Java API can move a JSON subtree; no REST or query operation does.

The change entries of a revision pair MUST be a function of the committed content of the two
revisions alone. They MUST NOT depend on which source served the request (REST-308), on any
revision between the two, on the order or labels of recorded operations, or on the request's
scope, depth cap or budget. They are defined as follows.

1. **Retained.** The document node is retained. A node key is retained when it exists in both
   revisions with the same parent key, that parent is retained, and the key belongs to the parent's
   in-place set. For a retained parent, let `C` be the keys that are its children in both revisions.
   When `C` has the same relative order in both revisions, the in-place set is `C`. Otherwise it is
   a longest subsequence of `C`, taken in new-revision order, whose old-revision order is also
   increasing; among several longest ones it is the one whose members' new-revision positions,
   listed ascending, are lexicographically smallest.
2. **Deleted.** A node that exists in the old revision, is not retained, and whose old parent is
   retained is one `deleted` entry. Its whole old subtree belongs to that entry.
3. **Inserted.** A node that exists in the new revision, is not retained, and whose new parent is
   retained is one `inserted` entry. Its whole new subtree belongs to that entry.
4. **Updated.** A retained node whose member name or whose primitive value differs between the two
   revisions is one `updated` entry. Two numbers differ when they are not equal under
   [JAPI-307](JAPI-java-api.md#japi-307--equal-json-numbers), whatever class, scale or notation they
   are stored in. A node's kind never differs for one key (JAPI-301).
5. **Replaced.** Among the children of one retained parent, the in-place children split the child
   list into gaps: before the first, between two neighbours, and after the last. Within one gap let
   `D1 … Dm` be the deleted children in old order and `I1 … In` the inserted children in new order.
   For every `i <= min(m, n)`, `Di` and `Ii` form one `replaced` entry in place of the two, whatever
   their names, kinds and keys; `Di` is its old side and `Ii` its new side. The document node's
   child is paired by the same rule.
6. Nothing else is an entry. In particular a node below a deleted, inserted or replaced node has no
   entry of its own; a value or name that differs in an intermediate revision but is equal in the
   two compared ones has none; a node inserted and deleted inside the span has none; and a node
   that changed its parent, or left its place among its siblings, has exactly one `deleted` entry at
   its old place and one `inserted` entry at its new one, unless clause 5 pairs either.

Each entry has exactly one type: `inserted`, `updated`, `deleted` or `replaced`.

Examples, all for arrays whose elements are named by their keys: `[a, b, c] → [a, x, c]` is one
`replaced` entry (`b`, `x`); `[a, b, c] → [a, c, d]` is one `deleted` (`b`) and one `inserted` (`d`)
entry, because they lie in different gaps; `[a, b] → [x, y]` is two `replaced` entries (`a`, `x`)
and (`b`, `y`); `[a, b, c] → [x]` is one `replaced` (`a`, `x`) and two `deleted` entries;
`[a, b] → [b, a]` keeps `b` in place and gives one `deleted` and one `inserted` entry for `a`.
`{"k": 1} → {"k": 2}` keeps the member's key and is one `updated` entry; `{"k": 1} → {"k": "x"}`
gives the member a new key (JAPI-301) and is one `replaced` entry.

### REST-303 — Aggregated tree: records, order and values

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadSerializer.java); [DiffReadDisplay.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadDisplay.java); [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java):`emitNode`, `emitMetaData`; [JsonSerializeHelper.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSerializeHelper.kt)
- **Verified by:** [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt), [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt) and [DiffReadGroupingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadGroupingTest.kt) (enabled). **Conformance plan:** DiffReadTreeConformance: `[a, b, c] → [a, c, d]` gives `a`, ghost `b`, `c`, `d`; deleting the first child; deleting two adjacent children; a replacement (ghost directly followed by its new node); a gap with more deleted than inserted children and the reverse; a changed leaf deep in a large tree gives its ancestor chain, each ancestor expanded, and every unchanged sibling subtree along it collapsed with no record below it; an inserted and a deleted subtree are one collapsed record each; a scope root inside an inserted and inside a deleted subtree; the value of a collapsed, an empty and an expanded object and array, as document root, array element and object member; every primitive kind unchanged, inserted, updated, as ghost and at the depth cap, including `false`, `0`, `""` and `null`; an empty old document, an empty new document and both empty.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-1 ([#1516](https://github.com/sirixdb/sirix/issues/1516)); the order is that of the web GUI spec's aggregated tree. An expanded scope root that is not retained has inherited children rather than change records, so these children never form runs. REST-309 clause 7 excludes such scopes; their bodies can be read page by page through the plain read's ordinary paging parameters on the appropriate revision, or by the explicit child ranges of REST-307 in the diff read.

The response is the *aggregated tree* below the scope root: the nodes of the new revision plus
every deleted node at its old position. A record is a *node record* for one node, read from the
new revision, or from the old revision when the node is a *ghost*: the node of a `deleted` entry,
the old side of a `replaced` entry, or a node below either. Unchanged runs and range groups
(REST-306) are *synthetic records* and stand for several sibling records.

**Order.** The child records of a retained node MUST appear in this order: its in-place children
in new-revision order and, in each gap of REST-302 clause 5, first the pairs `D1, I1, D2, I2, …`,
then the remaining deleted children in old order, then the remaining inserted children in new
order. Every deleted child therefore lies in the gap after its nearest preceding in-place sibling,
or in the first gap when there is none, and the ghost of a replacement is directly followed by its
new node. The child records of a node that is not retained are its children in its own revision's
order.

**Which records.** The scope root is always a record. A node record is *expanded* when all its
aggregated children are records of the response, each child either as its own node record or
inside a synthetic record, and *collapsed* when it has at least one aggregated child and none of
its aggregated children is represented in the response. For a retained node, aggregated children
include ghosts even when its own revision has no children. For a non-retained node they are its
children in its own revision. A container with no aggregated children is not collapsed. The
response MUST contain the records of every expanded record's children and no other record.
Subject to the cap and the budget of REST-306:

- the scope root MUST be expanded;
- any other retained node with at least one change entry strictly below it MUST be expanded;
- any other retained node with no change entry strictly below it MUST NOT be expanded; records
  strictly inside its subtree MUST NOT be read solely for sizing or serialization, except for
  the immediate-child count recovery permitted by REST-309 clause 3. Reads required to establish
  classification are also governed by that clause;
- the node of an `inserted` or `deleted` entry and both nodes of a `replaced` entry MUST NOT be
  expanded, unless the node is the scope root. Below a scope root that is not retained, no child
  record is expanded.

**Values.** An expanded container's `value` MUST be what the plain metadata read serializes for
that container, with its child records, ghosts and synthetic records included, in the order above.
A collapsed container and a container without aggregated children MUST serialize the empty
container of their own type, `{}` for an object and `[]` for an array, as document root, array element and
object member alike. A primitive MUST always serialize its value: the new value for a node of the
new revision, the old value for a ghost, whatever its change type and also at the depth cap. An
object member's `key` is its name in the revision its record is read from. A synthetic record is
`{"metadata": {…}}`, without `key` and `value`.

**Empty documents.** Without `nodeId` the scope root is the document's root value. When the new
revision has no root value and the old one has, the root record is the old root value as a ghost.
When neither has one, the root record is `{"metadata": {…}, "value": null}` for the document node,
with key 0, `change` `unchanged` and no change entries.

### REST-304 — Diff metadata: change type, counts and sizes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [DiffReadDisplay.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadDisplay.java); [DiffReadSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadSerializer.java); [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java):`emitMetaData`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`NodeMetadata`
- **Verified by:** [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt), [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt), [DiffReadGroupingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadGroupingTest.kt) and [DiffReadWorkBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/DiffReadWorkBudgetTest.kt) (available cases enabled, including the independent-count and count-reuse cases; the large-subtree allocation case of `DiffReadWorkBudgetTest` stays gated). **Conformance plan:** DiffReadCountsConformance, each case on a resource with counts and on one without: every field of the table on node, ghost, replacement, run, group and capped records; two inserts, three updates, four deletes and one replacement give `totalChanges` 10 and `totalChangeCounts` 2/3/4/1; an inserted subtree of 1,000 records is one record with `changes` 0 and adds 1,000 to its ancestors' `mods`; a replacement adds both subtree sizes to `mods` and counts once in `replaced`; a deleted subtree's records count in `descs` once; a group's and a capped record's counts equal those of the entries they hide; the root's own entry counts in `totalChanges` for a subtree request and not for a child range; sizes against an independent subtree walk on the counts resource, and the stated lower bounds with `exact` `false` on the other, where no record of a collapsed subtree is read; counts are equal for the three sources of REST-308; the renamed-container example below, with independently updated and unchanged retained descendants, on scoped and unscoped reads.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-3 ([#1518](https://github.com/sirixdb/sirix/issues/1518)); sizes come from stored descendant counts by the maintainer's decision of 2026-11-28 (REST-215). A resource *has counts* when it stores them under CONF-110. CONF-110 is implemented since descendant-count step 2, so exact sizes exist on every resource created with `descendantCounts` true, the default, hashed or not. Every object member is one record at 1.0 (FMT-501, TXN-901), so a member's entry key and value key coincide and no key-wrapper accounting applies on the server. The wire names are fixed here; the web GUI spec leaves them to the server.

Every record's `metadata` MUST carry the fields below that apply to it. *Below* a record means
strictly inside its aggregated subtree; for a synthetic record it means the records it stands for
and everything below them. *Its revision* is the old revision for a ghost and the new one otherwise.

| Field | On | Value |
|---|---|---|
| `kind` | every record | `node`, `unchanged-run` or `group` |
| `change` | every record | `inserted`, `updated`, `deleted`, `replaced-old`, `replaced-new` or `unchanged`. A node record carries the type of its own entry, with the two sides of a `replaced` entry as `replaced-old` and `replaced-new`. Only a record below the node of an `inserted`, `deleted` or `replaced` entry inherits `inserted` on the new side or `deleted` on the old side. An `updated` entry confers no inherited change type: its retained descendants keep their own classification and counts. Every other node record and every synthetic record is `unchanged`. |
| `changes` | every record | the number of change entries below the record. An inherited record and the node of an `inserted`, `deleted` or `replaced` entry have 0. |
| `changeCounts` | every record | `{"inserted": …, "updated": …, "deleted": …, "replaced": …}`, non-negative integers that sum to `changes`; a replacement counts once, in `replaced`. |
| `mods` | every record | the number of changed records below the record: each `inserted` entry contributes the size of its new subtree, each `deleted` entry the size of its old subtree, each `replaced` entry both, each `updated` entry 1. Below an inherited record or the node of an `inserted`, `deleted` or `replaced` entry every record is changed, so `mods` equals `descs`. |
| `descs` | every record | the number of records below the record in the aggregated tree: the descendants in its revision plus, for a retained node, the old subtree of every `deleted` entry and of every `replaced` entry's old side below it. |
| `size` | node records read from the new revision; synthetic records | for a node record the number of records of its new subtree, itself included; for a synthetic record the sum, over the records it stands for, of `size`, or of `oldSize` for a ghost. |
| `oldSize` | retained node records and ghosts | the number of records of the node's old subtree, itself included. |
| `oldChildCount` | retained container records | the node's child count in the old revision. |
| `exact` | every record | whether `size`, `oldSize`, `mods` and `descs` are exact |
| `collapsed` | every record | `true` for a collapsed node record (REST-303), including one with hidden ghost children and no children in its own revision, and for every synthetic record; otherwise `false` |
| `replaces` | `replaced-new` records | the node key of the entry's old side |
| `replacedBy` | `replaced-old` records | the node key of the entry's new side |

For example, in `{"p":{"a":{"v":1}}} → {"q":{"a":{"v":2}}}`, with all node keys retained,
the member renamed from `p` to `q` has `change` `updated`, the member `a` has `change`
`unchanged`, `changes=1` and `changeCounts.updated=1`, and `v` has `change` `updated` and
`oldValue=1` (REST-305). There are exactly two updated entries in the whole document; the
rename neither marks `a` as changed nor suppresses the update of `v`.

`changes` and `changeCounts` MUST always be exact and complete, whatever the cap and the budget
hide, including when every child of a retained container is a ghost. On a resource that has
counts, `size` and `oldSize` MUST equal the stored descendant count plus one, `mods` and `descs`
MUST be the exact values defined above, `exact` MUST be `true` on every record, and no record MAY
be read only to count descendants (REST-215, REST-309).

A resource that omits stored child counts (`storeChildCount=false`, CONF-104) still MUST report
the exact `childCount` and `oldChildCount` wherever the fields apply. Only an immediate-child
list walk may recover such a count (REST-309 clause 3); this exception does not permit traversal
to compute descendant counts, sizes, `mods` or `descs`.

On a resource without descendant counts the server MUST NOT traverse to count descendants. A
primitive node record has `size` or `oldSize` 1, `mods` and `descs` 0, and `exact` `true`. Every other record MUST have
`exact` `false` and these lower bounds. For a node record, `size` is one plus the number of node
records read from the new revision that the response serializes below it, plus the `runLength` of
every run below it; `oldSize` is the same over retained node records and ghosts; `descs` is the
number of node records below it plus those run lengths; `mods` is the number of node records
below it whose `change` is not `unchanged`. A `group` record below contributes nothing to these
sums. A run's and a group's own `size` and `descs` are the number of records they stand for, a
run's `mods` is 0 and a group's `mods` is the number of records it stands for whose `change` is
not `unchanged`. The lower bounds depend on the records serialized in this response: expanding
a formerly collapsed node as the scope root (REST-307) can change these bounds as defined above
without changing the classification of any node or the number or types of change entries below it.

`totalChanges` MUST be the number of change entries of the request's scope and
`totalChangeCounts` their per-type counts, summing to it. For a subtree request the scope is the
scope root's own entry, if it has one, and every entry below it. For a child range it is the entry
of every selected child and every entry below one; the context root's own entry is excluded.

### REST-305 — Old side

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadSerializer.java); [DiffReadValues.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadValues.java); [DiffReadJsonWriter.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadJsonWriter.java); [JsonSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/JsonSerializer.java):`emitMetaData`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`NodeMetadata`
- **Verified by:** [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt) and [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt) (enabled). **Conformance plan:** DiffReadOldSideConformance: a value update, a rename and both at once on an object member; a value update of an array element; every primitive kind including `false`, `0`, `""` and `null` as old value; a deleted first child, a deleted later child and a deleted subtree (old parent, old left sibling, old size); a replaced primitive and a replaced container; a pair whose old value differs from every intermediate value; no old-side field on unchanged and inserted records.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-4 ([#1519](https://github.com/sirixdb/sirix/issues/1519)).

Old-side fields MUST be read from the old revision only, never from an intermediate one.

- An `updated` record MUST carry `oldType`, the node's kind in the old revision; `oldName`, its old
  member name, when it is an object member; and `oldValue`, its old value, when it is a primitive.
- A `deleted` and a `replaced-old` record MUST carry `oldParentKey`, the key of its old parent, and
  `oldLeftSiblingKey`, the key of its left sibling in the old revision, omitted when it was the
  first child. Its `nodeKey`, `type`, `childCount` and `key` are those of the old revision, and its
  `oldSize` is that of REST-304. A primitive one MUST also carry `oldValue`, equal to its `value`.
- A `replaced-new` record MUST carry `oldType`, the kind of the entry's old side, and `oldValue`
  when that old side is a primitive.

An old value that is `false`, `0`, the empty string or `null` MUST be emitted as that value, not
omitted. Records with `change` `unchanged` or `inserted` carry none of these fields.

### REST-306 — Depth cap, change budget and unchanged runs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadDisplay.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadDisplay.java); [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [DiffReadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffReadHandler.kt); [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`getSerializedBody`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`maxLevel`
- **Verified by:** [DiffReadGroupingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadGroupingTest.kt) and [DiffReadRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadRequestTest.kt) (enabled). **Conformance plan:** DiffReadBudgetConformance: `maxLevel` 1, 2 and 3 on a tree with changes at depth 5 (records, collapsed capped records, complete counts, primitive values kept); a retained object and a retained array that lose every child, scoped with `maxLevel=1` (empty value, `collapsed` true, all deletions counted in `groupedChanges` and `changeCounts`), and truly empty containers under the same cap (`collapsed` false, no `groupedChanges`); budgets 4, 10, 50 and 5,000 on fixtures whose changes fit, fit at some depth only, and do not fit at depth 1; the number of change records never exceeds the budget; the chosen depth is the deepest that fits; the hidden entries of every group and capped record sum with the visible ones to `totalChanges`; 100,000 inserted and 10,000 updated children alternating with unchanged siblings under budget 5,000 (range groups in order, every change represented once, replacement pairs undivided, summed sizes preserved, no member also a record); the exact range boundaries for small unit counts; a single-unit chunk; a changed root; drilling a range group and a subtree group repeatedly reaches a single change; 8 unchanged siblings stay records and 9 form a run with `runMin` 8; runs never cross a changed, ghost or group record; `runMin` 0 and a large value; each malformed value returns 400.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-5 ([#1520](https://github.com/sirixdb/sirix/issues/1520)); the maintainer decided on 2026-11-28 that `maxLevel` is the depth cap, that capped records carry their counts so that changes are grouped and never dropped, and that `changeBudget` bounds wide levels. The web GUI spec asks for balanced sibling ranges without fixing their boundaries; the split below fixes them. It spends two slots per range so that a range holding one replacement stays within the budget, and the minimum budget of 4 is what makes a range drill always split its range. The defaults 5,000 and 8 are the web GUI's `DIFF_CHANGE_BUDGET` and `UNCHANGED_RUN_MIN`; they are new defaults of this draft.

Depth counts from the scope root, which has depth 0. `maxLevel`, when present, MUST be an integer
of at least 1; `changeBudget` an integer of at least 4, default 5,000; `runMin` an integer of at
least 0, default 8. Any other value MUST return 400 (REST-301).

A *change record* is a node record whose `change` is neither `unchanged` nor inherited, a node
record that carries `groupedChanges`, or a `group` record; a record that is several of these
counts once. The response MUST contain at most `changeBudget` change records. No change entry may
be dropped: every entry of the scope is either the entry of a node record or counted in exactly
one record that carries `groupedChanges`.

**Depth cap.** No record deeper than `maxLevel − 1` is serialized. A container at that depth
MUST be collapsed if it has any aggregated children (REST-303), including when its own revision
has none and its aggregated children are all ghosts. With `maxLevel=1` the response is the root
record alone.

A collapsed node record with `changes > 0`, whatever collapsed it, MUST carry `groupedChanges`,
equal to its `changes`, and its complete per-type `changeCounts` (REST-304). A truly empty
container (no aggregated children, including no ghosts) at the cap MUST have `collapsed` false
and MUST NOT carry `groupedChanges`.

**Subtree grouping.** Let `tree(∞)` be the tree REST-303 and the depth cap give, and for a depth
`G >= 1` let `tree(G)` be that tree with no children represented at depth `G + 1` or deeper,
and each node record at depth `G` collapsed exactly when REST-303 defines it to be. When
`tree(∞)` has at most `changeBudget` change records, it MUST be the response.
Otherwise the response MUST be `tree(G)` for the greatest `G >= 1` whose number of change records
does not exceed the budget.

**Range grouping.** When no such `G` exists, the scope root's children MUST be grouped instead;
the scope root itself is never collapsed by the budget. A *unit* is a child record of the root
that is a change record or has `changes > 0`, where the two records of a replacement are one
unit. With `u` units in order, `s` the budget minus one when the root is itself a change record,
and `g = min(floor(s / 2), u)`, chunk `i` (`0 <= i < g`) holds the units with index `j`,
`floor(i·u / g) <= j < floor((i + 1)·u / g)`. No child record of the root is expanded. A chunk of
one unit is serialized as that unit's node records. A chunk of several units is replaced by one
`group` record, at the position of its first record, that stands for every child record from the
first record of its first unit to the last record of its last unit, unchanged records between
them included. A `group` record carries `groupedChanges`, the number of entries it hides (equal
to its `changes`), and `groupFirst` and `groupLast`, the `nodeKey` of the first and of the last
record it stands for, together with `groupFirstSide` and `groupLastSide`, the corresponding
`old` or `new` record sides of REST-307. Child records outside every chunk stay records.

**Unchanged runs.** After grouping, at every expanded record, each maximal sequence of more than
`runMin` consecutive child records that are node records with `change` `unchanged` and
`changes` 0 MUST be replaced by one `unchanged-run` record carrying `runLength`, the number of
records it stands for, and `runFirstKey` and `runLastKey`, the `nodeKey` of the first and the
last, with `runFirstSide` and `runLastSide` both `new`. A run never extends over a record with a
change, a ghost or a group.

### REST-307 — Scope: subtree root, root side and child range

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [DiffReadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffReadHandler.kt); [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`getSerializedBody`, `requireCursorInSubtree`; [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml):`nodeId`, `startNodeKey`
- **Verified by:** [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt), [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt), [DiffReadGroupingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadGroupingTest.kt) and [DiffReadRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadRequestTest.kt) (enabled). **Conformance plan:** DiffReadScopeConformance: no `nodeId` and `nodeId=0`; `nodeId` on a retained, an updated, an inserted and a replaced node and on a node inside an inserted subtree; `rootSide=old` on a deleted node, on a node inside a deleted subtree and on a retained node (same response as `new`); a key absent on the named side (404); the scoped response equals the corresponding subtree of the unscoped one where neither is grouped and the scope root is already expanded; select a previously collapsed unchanged node, inserted node and ghost as the scope root, with and without counts, asserting the expansion, the recomputed shape-dependent lower bounds where applicable and the invariant classification and per-type counts; a child range over present children, over ghosts, across a replacement, of one member and of a whole run; the context root's own update excluded, its counts and sizes restricted to the range; `childRange` echoed; each invalid range (missing key or side, invalid side, a key that is not a child on the requested side, reversed bounds, a split replacement) returns 400; the moved-key example below with both groups drilled separately, including the same key selected on both of its distinct sides; changes outside the range are absent from records and counts.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-6 ([#1521](https://github.com/sirixdb/sirix/issues/1521)); the maintainer decided on 2026-11-28 that the read's existing `nodeId`, `startNodeKey` and `maxLevel` scope and drill. Unlike the paginated plain read, where `startNodeKey` is the last loaded sibling and is excluded, a diff read includes it and ends at `lastChildKey` instead of after a count, because a group knows its first and last record but not how many it stands for. The clarification of 2026-12-04 from the GUI review (SDV-64) makes both bounds side-qualified: a moved key occurs twice in the aggregated child sequence, so using only its key can reopen a larger range and repeatedly reproduce the same group. Decided by the maintainer on 2026-12-06: a bound of key 0 is malformed rather than a key that happens to name no child, because no read is needed to know it.

`nodeId` scopes the read to one subtree. `rootSide`, `old` or `new` with default `new`, names the
revision in which the key is resolved; any other value MUST return 400. A key that is not a node
of that revision MUST return 404 without a body record (REST-203). Without `nodeId`, or with
`nodeId=0`, the scope root is the document's root value (REST-303). The scope root's record is
read from the new revision when the node is retained and from the revision named by `rootSide`
otherwise; a node resolved on the old side that is not retained is a ghost. Its `change` is its
own or inherited change type, and classification never depends on the scope (REST-302). For a
subtree request, a scoped response MUST carry, for every node record it shares with the enclosing
response, the same diff metadata, except where the cap, the budget or the runs of REST-306 apply
differently or the scope root is expanded as described next. A previously collapsed node selected
by `nodeId` MUST be expanded as the scope root (REST-303), subject to the cap. The expansion
changes `collapsed` and can change any serialized-shape-dependent lower bound (`size`, `oldSize`,
`descs` and `mods`) on resources without counts, as REST-304 defines them. Exact sizes and counts, `change`, `changes` and `changeCounts` of shared
node records MUST remain invariant across subtree reads, including at the expanded scope root.
The context root of a child range is governed by the following paragraphs instead.

A *child range* restricts the read to consecutive child records of the scope root. The inclusive
first bound is the pair `(startNodeKey, startNodeSide)`, and the inclusive last bound is the pair
`(lastChildKey, lastChildSide)`. A diff child-range request MUST supply all four parameters;
a missing parameter or a side other than `old` or `new` MUST return 400. Both pairs name
child records of the scope root in the aggregated order of REST-303 before any grouping or runs.
A ghost is on the `old` side, and every record read from the new revision, including a retained
node, is on the `new` side. A node key that appears twice after a move therefore names two
distinct records, and the requested side selects exactly one of them. The server MUST NOT
infer a side from the key or silently choose the first or last occurrence. The request MUST
return 400 when a bound does not name such a child on its specified side, when the last member
precedes the first, or when the range would divide a replacement, that is when it starts at a
`replaced-new` record or ends at a `replaced-old` one. Key 0 names the document node, which is
never a child: a bound of key 0 is malformed, and REST-301 refuses it before any diff is computed. Without `diffAgainst` the ordinary
paging cursor has implicit side `new` (the selected single revision), as REST-301 states;
its existing exclusive-start semantics are unchanged.

For example, from `[u,a,b,c,d]` to `[u,b,c,d,a]`, moving `a` to the end and updating the
retained `u`, `b` and `c`, the aggregated order is
`[u(new), a(old), b(new), c(new), d(new), a(new)]`. With `changeBudget=4`, REST-306 makes
two groups: the first stands for `u(new), a(old)`, the second for
`b(new), c(new), d(new), a(new)`. Drill the first with
`startNodeKey=u&startNodeSide=new&lastChildKey=a&lastChildSide=old` (keys are symbolic here),
and the second with
`startNodeKey=b&startNodeSide=new&lastChildKey=a&lastChildSide=new`. Each returns exactly its
own range, with totals 2 and 3 respectively. Key-only last bounds would select the wrong
occurrence of `a` for the first group and could prevent drilling from making progress.

For a child range the scope root is a *context root*: its record MUST be expanded, MUST have
`change` `unchanged` and no old-side fields whatever its own entry, and MUST have as child records
exactly the members of the range, subject to REST-306, which applies inside the range with the
context root as the scope root. Its `changes`, `changeCounts`, `mods` and `descs` cover the range
only; its `size` is one plus the sizes of the members that exist in the new revision and its
`oldSize` one plus the old sizes of those that exist in the old one. The fields of the plain read
(`childCount`, `descendantCount`, `hash`) keep their meaning. `diff.childRange` MUST echo the two
side-qualified bounds. Entries outside the range MUST NOT appear in any record or count, and the response MUST
NOT be computed by building the full parent's tree (REST-309).

### REST-308 — Change sources and identical results

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadSource.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffReadSource.kt); [DiffReadCandidates.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadCandidates.java); [DiffReadPageCandidates.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadPageCandidates.java); [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`read`; [JsonDiffIntegrity.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffIntegrity.java); [BasicJsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/BasicJsonDiff.java); [DiffHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffHandler.kt):`readValidSidecar`; [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt)
- **Verified by:** [DiffReadSourceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadSourceTest.kt), [DiffReadHistoryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadHistoryTest.kt) and [DiffReadTreeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadTreeTest.kt):`computedReorderRetainsTheEarliestNewPosition` (enabled, including the independent-count case of `DiffReadSourceTest`); [DiffReadRequestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadRequestTest.kt):`plainReadPreservesBytesAndFlatDiffPreservesItsEnvelope` (enabled). **Conformance plan:** DiffReadSourceEquivalenceProperty: generated revision histories of inserts, deletes, value updates, renames, type-changing replacements, subtree inserts and deletes and Java-API moves over many revisions, on each of the three valid configurations (ROLLING with counts, NONE with counts, NONE without counts); ROLLING without counts is instead covered by the resource-creation refusal of CONF-110; for consecutive and non-consecutive pairs, whole roots, subtree scopes on both sides, child ranges, depth caps and budgets, the recorded or accumulated response and the computed response are byte-identical, with the source forced through the setting and by removing a file. DiffReadSourceConformance: the source named for a consecutive pair with and without its file; for a span whose summed operations are one below, equal to and above the setting; with the setting 0 and with the setting absent; the header absent on a plain read, on a refused request and on the flat `/diff`; with one file of the span missing, truncated, failing its integrity check, belonging to another resource or written by a bulk insert spanning several revisions; with `storeDiffs` false; after a truncate that reissues a revision number, where the response describes the current history only; forced-computed comparisons on ROLLING resources after an array reorder and after a same-depth move, retaining the entries of REST-302, in particular the deleted and inserted entries for `a` in `[a, b] → [b, a]`.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirements SRV-2 and SRV-6 ([#1517](https://github.com/sirixdb/sirix/issues/1517), [#1521](https://github.com/sirixdb/sirix/issues/1521)). Maintainer decisions of 2026-11-28: consecutive pairs are served from the commit-time update-operations file, non-consecutive pairs accumulate those files when the summed operation count is below a measured bound, the computed diff is the fallback, and the paths return identical results. Maintainer decision of 2026-12-04: the response names its source in the `Sirix-Diff-Source` header, because identical bodies cannot show it. The default of `diffAccumulationMaxOperations` is the crossover REST-311 measures; it is not yet measured, so the default stated below is 0 until this requirement records the figure. The recorded sources depend on the incarnation-aware identity checks of FMT-218, which prevent a file left by a truncated revision from being served. As clarified on 2026-12-04, REST-302 takes precedence over pruning by equal ROLLING hashes: a hash exists only where `hashKind` is ROLLING and an equal 64-bit non-cryptographic value is evidence of equal content, not proof ([TXN-909](TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers), TXN-311). Without independent order-sensitive evidence the computed source may have to examine the entire scope, including on hashed resources. Hashing alone therefore does not guarantee change-proportional computation or the scaling target of REST-311. Decided by the maintainer on 2026-12-06: a non-integer setting is refused at start-up, and FMT-218's rule for results computed across an incarnation change binds the diff read.

A diff read takes its change entries from one of three sources, and the response body MUST be
byte-identical whichever one serves a given request. This holds on all three resource
configurations allowed by CONF-110: ROLLING with counts, NONE with counts and NONE without
counts. ROLLING without counts MUST be refused at creation under CONF-110, not treated as a
fourth configuration in the diff equivalence matrix.

The three sources are:

- **recorded**: for `diffAgainst = new revision − 1`, the commit-time file
  `update-operations/diffFromRev{N}toRev{N+1}.json` of that step;
- **accumulated**: for a wider span, the files of every step of the span, composed into their net
  effect;
- **computed**: a comparison of the two revisions, independent of the update-operations files,
  applying REST-302.

**Subtree pruning.** The computed source MUST NOT descend into a retained subtree when it has
evidence, available without descending, that its ordered content (record keys, kinds, names,
values, membership and child order throughout the subtree) is identical in the two revisions.
For example, identity of immutable storage covering every record and structural link of that
subtree establishes such evidence. Identity of just the root record or its containing page, an
unchanged root revision stamp, or the same root key, parent and ROLLING hash in both revisions
does not establish it. The two revisions may store their records in page tries of different height:
a document that outgrows its trie gets a new level above the old root. The storage of a record that
both tries cover is then still comparable, and the pair MUST NOT be treated as one without
evidence. Pruning does not excuse comparing the root's placement in its parent's child order
under REST-302 clause 1. Where sufficient evidence is absent the computed source MUST
compare the subtree even when the ROLLING hashes agree. A ROLLING hash alone MUST NOT be used as
evidence of equality.

A file is *usable* when it exists and passes the integrity and identity checks of its format for
this resource, this incarnation of it and exactly this one revision step. The server MUST use the
recorded source for a consecutive pair whose file is usable. For a wider span it MUST use the
accumulated source exactly when every file of the span is usable and the sum of the numbers of
operations they record is below the server setting `diffAccumulationMaxOperations`. In every
other case it MUST use the computed source: a missing, torn or foreign file, a file written by a
bulk insert for several revisions, a resource with `storeDiffs` false, or a sum at or above the
setting. An unusable file MUST NOT fail the request and MUST NOT be rewritten by it.

`diffAccumulationMaxOperations` is a non-negative integer of the server configuration, beside
`port`; 0 disables the accumulated source. Any other configured value, such as `1.5`, MUST make
the server refuse to start with a message naming the setting. Its default MUST be the crossover that REST-311
measures and this requirement records; until a figure is recorded here the default MUST be 0.
Every successful diff read MUST name its source in the response header `Sirix-Diff-Source` with
exactly one of the values `recorded`, `accumulated` and `computed`. The header is not part of the body comparison above, and no other response
carries it.

Recorded operations are inputs to REST-302, not results. Whatever the files record — operation
labels, replacement links, operations later undone, operations on nodes that no longer exist at
either end, operations below a node that was itself inserted or deleted, their order — the
entries, pairings, counts, sizes, old-side fields and order of the response are those REST-302 to
REST-307 define from the two revisions. After a truncate that publishes a revision number again,
a file left by the discarded revision MUST NOT influence any response. A diff read is a result in
the sense of FMT-218, whatever its source: one computed across an incarnation change MUST NOT be
served; it is computed once more against the completed current incarnation, or fails when the
pair is no longer retained.

### REST-309 — Work, response-size and allocation budgets of the diff read

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadWork.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadWork.java); [DiffReadTree.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadTree.java); [DiffReadPageCandidates.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadPageCandidates.java); [DiffReadJsonWriter.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadJsonWriter.java); [README.md](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md); [BasicJsonDiffWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/BasicJsonDiffWorkBudgetTest.java) (the existing flat-diff budget)
- **Verified by:** [DiffReadMatchingWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/DiffReadMatchingWorkBudgetTest.java) (clause 8), [DiffReadIntegralNumberAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadIntegralNumberAllocationBudgetTest.java) (integral numbers), [DiffReadWorkBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/DiffReadWorkBudgetTest.kt) (work and allocation), [DiffReadTrieHeightWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/DiffReadTrieHeightWorkBudgetTest.java) (clauses 1 and 2 across a growth of the page trie) and [DiffReadGroupingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadGroupingTest.kt) (response size); the independent-count and count-reuse cases run since the count-source integration, and the large-subtree allocation case of `DiffReadWorkBudgetTest` stays gated. **Conformance plan:** DiffReadWorkBudgetTest and DiffReadAllocationBudgetTest in the work-budget package (CONV-301), with no wall-clock assertion: clauses 1 to 7 below on lane-scale fixtures, each for the sources it names, on FILE_CHANNEL and MEMORY_MAPPED; a control per counter showing it is nonzero for a read that does descend; the size pair of clause 1 at 1,000 and 100,000 records. A fixture of 1,000,000 records for clause 1 may run as a recorded `heavy` measurement beside the lane-scale one. For the computed source, exercise the pruning bounds where the evidence of REST-308 exists and the comparison bound where it does not, including on ROLLING resources. For clause 7, read an inserted array and a deleted array, each with nine primitive children, by its own `nodeId` with default `runMin`: all nine inherited children are records, not a run; reading a child range restricts them to the chosen range. For clause 2, exercise zero scoped entries (including a scope root expanded inside an inserted or deleted subtree), varying emitted-record counts with no changed-entry paths; count the emitted records and check the output term. For the direct-child count allowance, request a retained collapsed container on a resource with `storeChildCount=false`, with immediate children leading to deep subtrees: compare both child counts to independent counts and establish that only the direct children, not their descendants, are read for this purpose. Require a positive dedicated recovery control where classification did not already obtain the required list lengths; where it did, assert reuse without additional count-only traversal, including unequal old and new child counts. Reconcile the disjoint purpose counters with total record reads. For the sibling-order allowance, scope a primitive in a wide reordered array and compare its classification with an unscoped read; compare non-consecutive revisions with structural operations undone at the endpoints, checking the net-zero entries and that unrelated sibling subtrees are not traversed.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-2 ([#1517](https://github.com/sirixdb/sirix/issues/1517)) and the deterministic half of the web GUI's performance acceptance SDV-120 to SDV-123, which the maintainer approved on 2026-11-28 ("The view must scale of course and it must be very fast"); the timed half is REST-311. The constants 4, 8 and 16 are allowances for cursor positioning, both-side reads and reading the records to be emitted; the change-proportional bounds include the emitted record count but no term in resource size, which is the property they exist for. A *record read* is one positioning of a cursor on a document record of either revision, as the engine's work counters count it. Decided by the maintainer on 2026-12-06: clause 8 bounds the in-memory matching that keeps an unchanged child order cheap, the allocation sentence admits the amortized growth of request-local tables, integral numbers are compared and emitted without allocating, and an evidence-free computed comparison of a parent's child lists is classification, not `P`. Clause 8 is counted through the request's work observer.

Let `E` be the number of change entries of the request's scope, `h` the greatest depth of one
below the scope root (0 when `E = 0`), and `K` the sum, over the retained nodes on a path from
the scope root to an entry, of their child counts in both revisions. Let `R` be the summed number
of operations in the files a recorded or accumulated read uses, and `d` the greatest depth,
below the document node, of a node one of those operations names (0 when `R = 0`). Let `M` be
the number of records emitted by the response, including the scope root, every emitted child
record and every synthetic record. The children of an expanded scope root need not have any
change entries; the emitted-record term accounts for that work even with `E = 0` or `K = 0`.

Let `C` be the number of immediate child-list positions in the two revisions needed to recover
required `childCount` and `oldChildCount` fields whose stored values are omitted
(`storeChildCount=false`). Count each required list once; `C = 0` when child counts are stored.
If classification or a necessary sibling-order comparison already obtained the complete length
of a required direct list, the server MUST reuse that length without any additional count-only
traversal; that list contributes zero to `C`. Each positioning MUST be attributed once to its real
primary purpose, not counted again as child-count recovery when it served classification or
sibling-order comparison.
Let `P` be the sum of the child-list lengths in both revisions of retained ancestor parents
whose sibling order must be compared to classify the scope root, and of retained parents of
structural candidate keys whose sibling order must be compared to determine the net effect,
including parents at which no net entry survives. Count each such parent once. A parent for
which sufficient order-covering evidence establishes its in-place set, or for which the recorded
or accumulated source establishes the absence of structural candidates, MUST NOT be scanned for
classification and contributes zero to `P`. When the computed source has no order-covering
evidence for a retained parent inside the scope, comparing that parent's child lists is part of
the comparison traversal of clause 4 and is attributed to classification, not to `P`. These
terms account only for the required direct-child and direct-sibling work, not for traversing
unrelated descendant subtrees.

For the computed source, *prunable* below means an unchanged subtree for which the evidence of
REST-308 establishes equality without descending. A matching ROLLING hash alone never qualifies.

1. **Independence of unchanged size.** For two resources and revision pairs that differ only in
   records strictly below unchanged records the response collapses, the same request MUST perform
   the same number of record reads, read the same update-operations files and return the same
   number of records. This holds for the recorded and accumulated sources and for the computed
   source when the unchanged subtrees whose sizes differ are prunable. It holds as well for a pair
   of revisions across which the page trie of the document grew or shrank in height, and a record
   that exists in neither of the two revisions costs the computed source no read. The leaf pages whose
   records the computed source compares are those the two tries reach by different references, and no
   others. If child counts are
   omitted, the assertion applies when the widths of the child lists required for count
   recovery are also identical; otherwise only the additional direct-child recovery work
   allowed by `C` may differ.
2. **Bound.** Record reads MUST NOT exceed `8 × (R × (d + 1) + K + P + C + M) + 16` for the
   recorded and accumulated sources and `8 × (E × (h + 1) + K + P + C + M) + 16` for the computed
   source when all unchanged subtrees collapsed by REST-303 are prunable. The `8 × M` allowance is
   for emitting the response records, not traversing their collapsed subtrees. The `P` and `C`
   allowances may be spent only on the necessary direct-list work defined above.
3. **No unnecessary read below a collapsed record.** No source reads a record strictly inside
   the subtree of a collapsed response record solely for sizing or serialization, except to
   recover a required immediate-child count when `storeChildCount=false`. That exception permits
   positioning on the direct children, and restoring the parent cursor, but never on descendants
   of those children for count recovery. Reads necessary to establish the exact endpoint
   classification and counts of REST-302 and REST-304 are permitted within the applicable bounds of clauses 1, 2 and 4: these include computed endpoint
   comparison and recorded-key and ancestor-path reads for the recorded and accumulated sources,
   even when the depth cap or budget hides the resulting entries or the net effect is unchanged.
   The computed source MUST still prune unchanged subtrees for which sufficient order-covering
   evidence exists (REST-308); the recorded and accumulated sources MUST NOT traverse unrelated
   subtrees. Every source MUST avoid unnecessary sibling-order comparisons as specified for
   `P` and MUST NOT descend into unrelated sibling subtrees to establish sibling order. Descendant
   sizes never justify a read: they come from stored descendant counts or are the lower bounds
   of REST-304.
4. **Computed, without sufficient pruning evidence.** When the computed source cannot meet the
   prerequisites of clause 2, including on ROLLING resources, record reads MUST NOT exceed
   `4 × (n_old + n_new + P + C + M) + 16`, with `n_old` and `n_new` the numbers of records of
   the scope in the two revisions: one comparison traversal, the necessary direct-list
   comparisons and child-count recovery, and the emitted records. No traversal for descendant
   sizes.
5. **Files.** A request reads each update-operations file at most once, and an operation whose
   node does not exist at the end it would be read from costs at most one record read.
6. **Child range.** For a child-range request, `E` and `h` count the range's entries only, and
   `K` the context root's child counts plus those on paths inside the range. No record strictly
   inside the subtree of a context-root child outside the range is read by the computed source.
7. **Response size.** In change-record scopes (those with a retained scope root), the number of child records of an expanded
   record with `c` child records that are change records or have `changes > 0` MUST NOT exceed
   `c + (c + 1) × max(runMin, 1)`. On a resource of uniform objects with the default `runMin`,
   the response to such a request whose scope holds `E` entries at depth at most `h` therefore
   has at most `20 × (E + 1) × (h + 1)` records, whatever the resource's size. Both bounds
   explicitly exclude an expanded non-retained scope root (the root of or a node inside an
   inserted, deleted or replaced subtree), including a child-range context rooted at such a node:
   its children inherit their change type and are not change records (REST-303, REST-306). They
   retain their ordinary order and are bounded instead by ordinary paging on the appropriate
   revision in a plain read, or by the requested inclusive child range in a diff read (REST-307).
   The plain read's paging parameters remain refused on a diff read as REST-301 states.
8. **Child matching.** Matching the two child lists of a retained parent (REST-302 clause 1)
   whose common children keep their relative order MUST take at most `2 × (w_old + w_new)`
   matching steps, with `w_old` and `w_new` the lengths of its child lists in the two revisions.
   A *matching step* is one store or lookup of a child's position or one update or query of a
   subsequence length. Matching steps are not record reads; a diagnostic counter that is off in
   production counts them.

Allocation: subject to the same applicability conditions as clause 1, for its two resources the
same request MUST allocate the same number of bytes after warm-up, within the fixed measurement allowance the test states, and serializing one
more unchanged collapsed child record MUST allocate nothing beyond the output's own growth and
the amortized geometric growth of request-local tables. Classifying or emitting an integral
number value MUST allocate nothing. A
read without `diffAgainst` MUST execute no diff code per node: the existing serialization budgets
and allocation checks hold unchanged for it.

### REST-310 — Diff concurrency and cancellation

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DiffReadHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffReadHandler.kt); [DiffReadWork.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadWork.java); [DiffReadCursor.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadCursor.java); [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java):`invokeJsonDiff`, `invokeFullXmlDiff`, `invokeStructuralXmlDiff`; [DiffHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffHandler.kt):`handle`; [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt)
- **Verified by:** [DiffEarlyDisconnectTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffEarlyDisconnectTest.kt) (a client that left before its worker), [ConcurrentXmlDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/ConcurrentXmlDiffTest.java) (XML entry points), [DiffReadPageLoadCancellationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadPageLoadCancellationTest.java) (page loads after a close), [DiffReadConcurrencyTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffReadConcurrencyTest.kt) (enabled; request-local observation binding). **Conformance plan:** DiffConcurrencyConformance, with no wall-clock assertion: while a computed diff of resource A is held inside its comparison by a test seam, a diff read and a flat `/diff` of resource B, of another pair of A and of the same pair of A complete; results under concurrency equal the serial ones. DiffCancellationConformance: a client closes the connection while a computed diff read of a large unhashed resource is in flight; the request's record reads stop within the stated bound, its read-only transactions are closed, no cache or update-operations file is written or changed, and a following request of the same pair succeeds with the full response; the same for the accumulated source during composition and for the flat `/diff`.
- **Evidence class:** code+test (partial; available pre-implementation conformance cases enabled, follow-up cases and full acceptance remain unverified)
- **Gap/note:** Server requirement SRV-7 ([#1522](https://github.com/sirixdb/sirix/issues/1522)). The request-local work and cancellation path replaces the process-wide synchronized JSON diff entry point. Full acceptance remains subject to the independent conformance and work gates. The interval of 4,096 record reads is this draft's bound for noticing a closed connection. Decided by the maintainer on 2026-12-06: page loads are bounded after a close like record reads, because the computed source's page-evidence walk is storage I/O; the release duty covers every request outcome and survives a failing release; the work observer's comparison-start event is part of the work-observation contract (the test seam that holds a comparison relies on it); and the flat `/diff` reports exactly the positionings the engine performs, so that post-close reads measured through the observer are the engine's. The exact flat-diff accounting is not yet implemented. The 16 page loads of a record read are this draft's derivation from the largest document index and the default restore window; a resource with a longer window can exceed it, and the interval of the check, 256 record reads, is what keeps the product at the bound.

No diff computation may wait for another one: diff reads and `GET /{database}/{resource}/diff`
requests MUST run concurrently, across resources and within one, with no process-wide,
database-wide or resource-wide mutual exclusion around the computation. A response computed under
concurrency MUST equal the one computed alone. The same holds for every entry point of the engine's
diff library, JSON and XML: a query that computes an XML diff (`xn:diff`) MUST NOT wait for the
diff of another query.

When the client's connection closes before the response is complete, the server MUST stop
computing that request. This includes a connection that closed while the request was being
authenticated or was waiting for a worker: such a request MUST NOT start its computation. After the
close is observed by the server's HTTP layer, the request MUST
perform at most 4,096 further record reads and at most 4,096 further page loads, and read no
further update-operations file. A *page load* is one dereference of an indirect or leaf page of
either revision by one of the request's readers, whether or not the page cache serves it. A record
read counts as 16 page loads, whatever it needs: at most eight levels of the document index and at
most eight fragments of the record's page.
Looking for the close MUST take at most one question per 128 record reads. The
request MUST NOT write or replace any file on behalf of the request and MUST NOT affect any other
request. A cancelled request MUST leave no state that changes a later response.

Every request, whether it completes, fails or is cancelled, MUST release its read-only
transactions, the database handle it opened and every other resource it holds. A failure to
release one of them MUST NOT keep the others held.

### REST-311 — Timed acceptance of the diff read

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [CONV-conventions.md](CONV-conventions.md) (CONV-302, CONV-303); [timed_gate.py](../bundles/sirix-query/bench/common/timed_gate.py); [bench_ledger.py](../bundles/sirix-query/bench/common/bench_ledger.py); [diff_read_benchmark.py](../bundles/sirix-benchmarks/src/test/python/diff_read_benchmark.py)
- **Verified by:** [test_diff_read_benchmark.py](../bundles/sirix-query/bench/common/test_diff_read_benchmark.py) (synthetic scaling, crossover, absolute-gate and interrupted-round evidence checks; no timing acceptance claim). **Planned timed evidence:** [HTTP harness and protocol](../bundles/sirix-benchmarks/src/test/python/DIFF_READ_PROTOCOL.md), run in a granted timing slot on a dedicated machine under a conditions entry of CONV-303, never in the ordinary suites: the three figures below, with every measured process in the results ledger and the report attached to the implementation PR. **Synthetic coverage:** scaling and crossover verdicts beside the existing gate tests: for the crossover, an improvement, equal performance, a regression, an unstable result and equality at either strict improvement boundary; for scaling, a ratio below, at and above 2 with small and with large spread, fewer than 10 and more than 20 rounds, a missing size in a round.
- **Evidence class:** code+test (synthetic verdict and evidence-retention coverage only); server timing acceptance unverified
- **Gap/note:** Decided by the maintainer on 2026-12-04: the server has its own timed gate, an absolute 200 ms for the consecutive pair of F1 and the scaling ratio of F2, measured in a timing slot only and judged run by run in pairs as CONV-302 judges a change. The 200 ms are what the web GUI's approved end-to-end targets of 2026-11-28 leave the server: timeline release at most 500 ms including the server (SDV-122) less first render at most 300 ms from the response (SDV-120). The ratio is SDV-123's. The fixtures are the web GUI spec's F1 and F2. No timed run has been made for this requirement.

Every figure is measured at the HTTP interface, from the request to the last response byte, with
the web GUI's request shape (`withMetaData=all`, `changeBudget=5000`, `runMin=8`, no `nodeId`),
each measurement in its own fresh server process. Every measured process MUST be recorded in the
results ledger under the conditions entry in force (CONV-303). Fixture creation is never part of
a measured figure.

1. **Absolute, F1.** F1 is a resource with hashes and counts of 50,000 nodes and depth 12 with
   5,000 changes (40 % updates, 30 % inserts, 30 % deletes) over all depths between two
   consecutive revisions. The median over at least 10 accepted processes MUST NOT exceed 200 ms,
   for the recorded source and for the computed source separately.
2. **Scaling, F2.** F2 is three resources with hashes and counts of 100,000, 1,000,000 and
   10,000,000 nodes with the same 10 updates. A round holds one measurement at each size, in the
   alternating order the plan states, and is accepted or rejected as a whole by the plan's
   admission rule (CONV-302, Input). For each of the two larger sizes, with `aᵢ` the 100,000-node
   measurement and `bᵢ` the larger one of accepted round `i`, the paired difference `d` and the
   noise threshold `T` MUST be computed from `rᵢ = ln(bᵢ / aᵢ)` exactly as CONV-302 defines them,
   over at least 10 and at most 20 accepted rounds ended by CONV-302's stop rule. The figure MUST
   fail when `d − ln 2 > T`; otherwise it is `unstable`, reported as not judged, when
   `T > ln 1.04`; otherwise it passes. Both sizes MUST pass for the recorded source and for the
   computed source. The same MUST hold for the recorded source on resources without hashes, with
   and without counts.
3. **Crossover.** On a resource with many revisions the benchmark measures the accumulated and
   the computed source over spans of growing summed operation count, in rounds that hold both
   sources for one span. For each measured operation count the computed source is arm `a` and
   the accumulated source arm `b`; calculate `d` and `T` from `ln(bᵢ / aᵢ)` under CONV-302,
   including its admission and stop rules. The accumulated source MUST be preferred at that
   count only for an `improvement` verdict, that is, both `−d > T` and `−d > F` with
   `F = ln 1.04`. For every other verdict (including `unstable` or `unchanged`) the computed
   source is preferred. The first measured count in increasing order at which this improvement
   criterion is not met is the crossover, recorded in REST-308 as the default of
   `diffAccumulationMaxOperations` (an exclusive upper bound). If no such count has been
   measured, the crossover is not established and the unmeasured default of REST-308 remains 0.

A later change to the diff read is judged against its baseline by CONV-302 unchanged, with this
benchmark's figures as judged benchmarks. A timed figure MUST NOT be asserted in an ordinary test
(CONV-301); REST-309 is the part every CI machine checks.

### REST-401 — Query result window and continuation signal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [QuerySerializer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QuerySerializer.kt):`serializePaginated`; [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`executeQueryAndSerialize`; [XmlGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlGet.kt):`executeQueryAndSerialize`
- **Verified by:** [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt); [QuerySerializerLifecycleTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySerializerLifecycleTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The window is offset-based, so every page re-evaluates the query up to its last item, and a blocking operator (`order by`, `group by`) re-reads its whole input on every page. No upper bound on the window size is imposed: a cap is a new default and needs the maintainer's decision. No total count is reported; computing it costs a full evaluation. The web GUI's "Load more" row is a separate change.

A query request (`GET`/`POST /` with `query`, and `GET`/`POST /{database}/{resource}` with
`query`, in JSON and in XML output) that carries `startResultSeqIndex` returns the items of the
query's result sequence from index `startResultSeqIndex` to `endResultSeqIndex` inclusive, or to the
end of the sequence when `endResultSeqIndex` is absent, in the existing JSON or XML query envelope.

Every successful response to such a request MUST carry the header `Sirix-Result-More`, with the
value `true` when the result sequence has an item at index `endResultSeqIndex + 1` and `false`
otherwise. It is `false` when `endResultSeqIndex` is absent, when the window reaches or passes the
last item, and when the result is a single item (which only index `0` includes, REST-203). To
decide it, the server MUST evaluate at most one item beyond the window and MUST NOT serialize that
item. A request without `startResultSeqIndex` MUST NOT carry the header. A client continues by
requesting the next window, starting at `endResultSeqIndex + 1`, with the snapshot of REST-402.

### REST-402 — Snapshot token of a query request

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [QuerySnapshot.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QuerySnapshot.kt); [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`xquery`; [GetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/GetHandler.kt):`executeGlobalQuery`
- **Verified by:** [QuerySnapshotTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySnapshotTest.kt); [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Both headers are listed in `Access-Control-Expose-Headers` (REST-220), so a cross-origin browser can read them. A query that opens many resources makes a long token: send it in the JSON body, because a query string is bounded by the server's request-line limit.

Every successful response to a query request that carries `startResultSeqIndex` MUST carry the
header `Sirix-Snapshot`, an opaque token. `snapshot` is a parameter of a query request only: a read
without `query` - a plain resource read, or a database or resource listing - MUST ignore it, MUST be
served at the revision it selects normally, from `revision`/`revision-timestamp` or the most recent
one, and MUST NOT carry the header, so those two parameters stay the way to pin such a read. On a
query request a `snapshot` is accepted only together with `startResultSeqIndex` (REST-403), so every
request that continues a snapshot carries the header too. The token records:

- the *snapshot instant*: the instant the first request of the snapshot began, at microsecond
  precision; a request without `snapshot` begins a new snapshot;
- for every resource whose revision the request or an earlier request of the snapshot selected
  implicitly (REST-403), the database, the resource, the revision an implicit selection of it reads
  and the resource's incarnation id (FMT-209). A resource-scoped request records the resource it
  addresses exactly when it names no `revision` and no `revision-timestamp` for it, because only
  then is its context item such an implicit selection.

A recorded database and resource MUST be named canonically
([CONF-105](CONF-configuration.md#conf-105--input-bounds)) and as the engine opened them: the
resource by its own name and its database by the directory the resource lies in, whatever spelling
the request used - a query literal is not a path parameter and reaches the engine as written. One
physical target therefore has one pin however the requests of a snapshot spell it, and every token
this server issues is one it decodes again. A lookup that finds no database has none to take the
name from and MUST resolve the name it was given to its canonical form to decide whether the
snapshot records that database; a name with no canonical form names no database of the server's
location, so it names no pin and its absence is answered as without a token.

The server MUST NOT keep any state for a snapshot between requests: any server instance serving the
same storage MUST continue a snapshot from the token alone, and a token never expires. The token
returned for a request that selects no resource missing from the token it received MUST be
identical to that token, byte for byte. The token grants nothing: every request is authorized as
if it carried no token (REST-201). Clients MUST treat the token as opaque and send the one from the
most recent response.

### REST-403 — Revision pinning by a snapshot

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [QuerySnapshot.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QuerySnapshot.kt); [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`xquery`, which passes the snapshot to the query's stores as their QRY-801 resolver, and `openingPinned`; `requireRecordedDatabaseExists` and `requireRecordedResourcesExist` of `QuerySnapshot`, called from `lookup` of [JsonSessionDBStore.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonSessionDBStore.kt) and [XmlSessionDBStore.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlSessionDBStore.kt). Which revision a pinned selection reads is owned by QRY-801 alone.
- **Verified by:** [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt); [QuerySnapshotTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySnapshotTest.kt); [PinnedJsonCollectionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/json/PinnedJsonCollectionTest.kt); [PinnedXmlCollectionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/PinnedXmlCollectionTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** A resource first selected after the first request resolves by its commit timestamps. A commit whose explicit `commitTimestamp` lies at or before the snapshot instant but which commits after it can therefore still enter a later page; revisions selected by an earlier request are not affected. Under a token the XQuery temporal axes on XML nodes read the head and not the pinned revision; that limitation, the axes it affects and its recorded follow-up are owned by [QRY-801](QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision)'s gap.

A request selects a resource's revision *implicitly* when it names no revision for it: every
selection QRY-801 lists (`jn:doc` and `xn:doc` without a revision argument or with `-1`, the
collection's document sequence, the optimizer's index and vectorized routes, and the functions that
start from the most recent revision, and the JSON temporal functions that navigate forward in
time), and the context item of a resource-scoped query without `revision` or `revision-timestamp`.
The server passes the snapshot to the query's stores as their QRY-801 resolver. Under a token,
`sdb:most-recent-revision` therefore answers the pinned revision, `jn:last-existing` and
`sdb:item-history` stop at it, and `jn:next`, `jn:last`, `jn:future` and `jn:all-times` reach no
revision past it, even from an item the query selected at an explicit revision: a snapshot is the
database as of its instant, and the real head stays reachable by a request without a token.
Explicit selections, by a revision argument, a point in time or the
`revision`/`revision-timestamp` parameters, MUST be served as without a snapshot. A resource-scoped
request naming `revision` or `revision-timestamp` therefore MUST NOT add the resource it addresses
to the response token, and neither MUST deciding whether an analytical executor may serve it:
replacing that resource between windows leaves such a request served as the explicit read it is,
never refused as a gone snapshot. Optimizer metadata probes for solely explicit document selections
MUST NOT add a resource to the response token,
even when optimization declines or the explicit operand is evaluated only at runtime. Replacing
such a resource between windows must not cause a snapshot-incarnation failure solely because it
was probed during compilation. Installing an executor provider for an explicit timestamp source
is likewise a bootstrap hint, not an implicit read, and MUST NOT record a pin. Actual implicit reads, including runtime revision -1, still pin it.

A query request may carry `snapshot`, a token from REST-402, as a query parameter or as a field of
the JSON request body; the query parameter wins. With a token, every implicit selection MUST
resolve to the revision the token records for that resource, or, for a resource the token does not
record, to the revision valid at the snapshot instant (VER floor semantics), which the response
token then records. Without a token, an implicit selection of a request carrying
`startResultSeqIndex` resolves to the resource's most recent revision, as without paging, and is
recorded. Consequently, two windows requested with the token of the first return the items that
one evaluation of the query over the recorded revisions returns at those indexes, whatever is
committed between or during the requests.

A `snapshot` pins the revisions of the window it continues, and pins nothing on its own, so it MUST
be sent together with `startResultSeqIndex`: a query request carrying `snapshot` without
`startResultSeqIndex` MUST be refused with status 400 and the REST-209 error object, whose message
names both parameters, before the query is evaluated and without any effect. A request without
`query` has no window to continue and is not refused either: it ignores the parameter (REST-402).

A resource whose implicit revision resolves to the internal empty revision 0, because no commit of
it lies at or before the snapshot instant, held no document then: it contributes no document to the
collection's document sequence, in the JSON and in the XML collection alike, a `jn:doc`/`xn:doc` of
it answers the empty sequence, and a function that reads the resource's document fails as for a
resource that is not there, all three by QRY-801's rule. For a resource-scoped query, that implicit
revision supplies no context item, including with `nodeId=0`: `count($$)` raises the normal
undefined-context query error (HTTP 400, XPDY0002) instead of counting a bootstrap document.
Implicit temporal head navigation of an explicitly selected late resource MUST also return no item,
even when that item names node key 0. Without a pin, its actual committed document remains visible.
A context-independent query still executes, and invalid explicit node keys are still refused.
Explicit `revision` and `revision-timestamp` selections retain their existing behavior.

A token that is not one this server issued (not decodable, unknown version, a malformed field)
MUST be refused with 400 before the query is evaluated. Decoding MUST check every recorded database
and resource name against the canonical naming rule of
[CONF-105](CONF-configuration.md#conf-105--input-bounds): a name that is
not a canonical single relative name - empty, absolute, multipart, `..`, or any spelling that
normalizes to a different string - addresses nothing this server issued a token for, and MUST make
the token malformed and answer that same 400, so no name a client sends back is resolved against the
file system unchecked. Every name the API accepts MUST keep round-tripping through the token. When
the token records a resource whose
incarnation id differs from the resource's current one, that no longer exists, or whose recorded
revision was pruned, the request MUST fail with 410 Gone and serialize nothing. A recorded database
or resource that no longer exists MUST answer that 410 before the request opens it, on the
resource-scoped route as in a collection lookup: a request addressing it is refused as a gone
snapshot, never as a failed open. That check belongs to the request: within one request each
recorded resource MUST be checked for existence once, however many times the request looks its
database up, and a resource the request records while it evaluates MUST be checked by the next
lookup that covers it; every continued request MUST check afresh, so a resource removed between two
pages makes the later page gone. A recorded revision
beyond the resource's most recent revision MUST be refused with 400.

A revision the request names explicitly that retention pruned answers the same 410 a pruned pin
does - the status every pruned-revision route of this API answers - but its message MUST NOT state
that the snapshot pinned the revision, because the failure does not say which of the two is gone
and a client cannot recover an explicitly named revision by starting a new snapshot. One message
covering both cases MUST name the pruned revision as one this request reads and MUST scope the
new-snapshot guidance to a pinned one.

### REST-404 — No snapshot on a mutating query

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractGetHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractGetHandler.kt):`xquery`; [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt):`run`, `inResultWindow`; [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`executeQueryAndSerialize`; [XmlGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/xml/XmlGet.kt):`executeQueryAndSerialize`; [SessionMutationAuthorizer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/SessionMutationAuthorizer.kt):`authorize`; [QueryWritePolicy.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryWritePolicy.kt):`requireRight`
- **Verified by:** [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Follows from REST-219 and REST-403's pair rule rather than adding a second refusal: a change made "at" pinned old revisions has no meaning, and a request carrying `snapshot` is a page of a paged read, which REST-219 already refuses. The refusal follows REST-219, including the engine-boundary enforcement defined by REST-226.

A query request that carries `snapshot` MUST NOT mutate anything. REST-403 accepts `snapshot` only
together with `startResultSeqIndex`, so such a request is one REST-219 refuses, whether the query
is updating or mutates through a function call: status 400 with the REST-209 error object, whose
message names `startResultSeqIndex` and `snapshot` and says that the query changes data or commits,
after the role check the mutation passes first (REST-201) and before any effect, without applying
any update, committing any revision or changing any database, resource or revision.

### REST-405 — JSON query result node identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonGet.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonGet.kt):`executeQueryAndSerialize`
- **Verified by:** [QueryNodeIdentityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryNodeIdentityTest.kt)
- **Evidence class:** code+test
- **Gap/note:** Implemented. `partial` until a passing default-lane result is attributed to it (CONV-102).

Global and resource-scoped JSON query routes MUST accept `nodeIdentity` in the URL or as a JSON
body member. The first URL value takes precedence when present. A URL value of `true`
(case-insensitive) or, in its absence, a JSON boolean `true` enables the option. All other values
disable it and the response body MUST match the response with the option omitted.

For a stored JSON node returned as a result item, the existing revision wrapper MUST include
`database`, `resource` and `nodeKey`, in that order between `revisionTimestamp` and `revision`.
Names are JSON strings from that node's resource, including for queries over multiple resources or
revisions. `nodeKey` is the integer returned by `sdb:nodekey` for the item. These members apply to
stored objects, arrays, named members and scalars. Computed values, including constructed objects
and arrays, and slices retain their existing serialization. The option applies to both result
windows and unpaged responses, including results inside a query-plan envelope. XML ignores it.

### REST-501 — Path summary request and revision selection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummaryHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummaryHandler.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml), `getPathSummary`
- **Verified by:** [RestPathSummaryRequestConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryRequestConformance.kt), [RestPathSummaryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryProperty.kt), [RestPathSummaryHistoryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryHistoryProperty.kt) (rollback, revert, truncation and cold reads in every versioning type)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The maintainer approved typed rows as the default response on the existing experimental route before 1.0. The offline suites drive the served route with authentication replaced.

`GET /{database}/{resource}/pathSummary[?revision=N]` MUST be read-only and support both JSON and XML resources. The route MUST apply REST-201 and REST-202, with VIEW access to the named database, and send an `application/json` success body regardless of resource type and of `Accept`: the response has one format, so an `Accept` that names another one MUST NOT turn an existing resource into a refusal. The route MUST resolve exactly one readable revision, using the current committed head at selection time when `revision` is omitted. Explicit `revision` MUST be a single decimal integer of ASCII digits `0` to `9`, in `0..2147483647`, and MUST be validated even when the index is disabled. Revision 0 identifies bootstrap. The response MUST return the resolved number as `revision`, including for an empty list. All rows MUST derive from that revision's path summary, including if a commit takes place during the read.

_Verify: live HTTP (omitted revision for JSON and XML, explicit historical JSON and XML, revision zero, disabled index, and a commit coordinated after selection). Validate the route and matching bundled and served OpenAPI._

### REST-502 — Typed entries and display fields

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummarySerializer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummarySerializer.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml), `PathSummary`
- **Verified by:** [RestPathSummaryEntriesConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryEntriesConformance.kt), [RestPathSummaryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryProperty.kt), [RestPathSummaryHistoryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryHistoryProperty.kt) (rollback, revert, truncation and cold reads in every versioning type)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** `path` serves display clients. The root cursor is internal to the index. The property compares the rows with path classes derived from the document text by an independent parser, for every revision of a growing history. Choice, open to the maintainer: `references` stays a JSON integer, as `nodeKey` is. A client whose numbers are doubles, such as JavaScript, rounds a count above 2^53. A string would be exact there and would break every present reader of the field.

The envelope MUST include the `pathSummary` array. It MUST emit one row per stored descendant path class in path-summary preorder and omit the synthetic document-root row. Each entry MUST include `nodeKey`, `path`, `references`, `level` and `segments`. The segments MUST be in root-to-leaf order, with exactly `level` elements. Every nonempty proper prefix MUST identify a row of the same response. Segment lists MUST be unique in that response by kind and the names defined below. `nodeKey` is the index path-node key scoped to the resource and revision. Callers MUST use document metadata for document node keys. `references` is the stored count of document occurrences represented by that index entry, an integer from 1 to 2^63 − 1 ([FMT-502](FMT-disk-format.md#fmt-502--reference-counts-of-paths-and-names)) that MUST be served exactly and that the published schema MUST admit. `level` is index depth with top-level entries at level 1. `path` is the existing Brackit display label. Clients MUST use `segments` for structural identity, parentage and generated expressions. Names and display text MUST serialize as valid JSON strings and preserve their decoded content, including quotes, backslashes, controls and Unicode.

- **JSON:** `{"kind":"key","name":…}` carries an exact raw member name, including the empty string. Preserve its characters without normalization, trimming, or a second escaping convention. `{"kind":"array"}` identifies an array layer. It stands for an unindexed array traversal in structural expressions and carries neither a name nor a position. It may terminate a row for an empty array. Its count is the number of array occurrences at that path. An array with two elements still contributes one array reference. A literal `[]`, `__array__`, or numeric key is a key step.
- **XML:** `element` and `attribute` steps carry local `name` and `namespaceUri` (empty for no namespace). Prefix aliases for an expanded name identify the same index class. `namespace` carries the declared prefix as `name` (empty for the default binding) and the bound `namespaceUri`. `processingInstruction` carries the target as `name`. Only kinds actually present in the path summary are emitted. The endpoint does not synthesize text, comment, or root rows. JSON and XML kinds MUST follow the resource type for the entire response.

_Verify: live HTTP (slash name versus nested keys, same-display/same-level array and literal key, empty name, numeric and reserved-looking names, backslash/quote and U+0000–U+001F JSON escapes on accepted stored names, distinct Unicode spellings, fused member fixture, root/empty/nested arrays and reference units). Live HTTP (XML element versus attribute, equal local names with different URIs, prefix aliases, distinct prefixes bound to one URI, default binding, processing instruction). Validate path-class uniqueness, prefix closure, preorder and stored row fields against the reader after a cold reopen, including on seeded random documents._

### REST-503 — Empty summaries and refusal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummaryHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummaryHandler.kt); [PathSummarySerializer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummarySerializer.kt), which refuses a stored kind without a representation
- **Verified by:** [RestPathSummaryErrorConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryErrorConformance.kt) and [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt):`pathSummaryAuthorizesBeforeExistenceOrRevision` (authorization ordering, on the Keycloak lane)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Revision validation is independent of index configuration. Pruned-read mapping here is specific to this route.

A readable revision with a disabled summary index, or one with an enabled index and zero stored path classes, MUST return 200 with the selected `revision` and `pathSummary: []`. This list alone conveys neither document emptiness nor the reason the list is empty. The following statuses apply to the entire route.

| Status | Condition |
|---|---|
| 400 | Invalid database/resource path component, or an explicitly supplied `revision` that is empty, repeated, negative, malformed, written with non-ASCII digits, overflows int32, or is greater than the resource head. Name the invalid parameter in the safe message. A path or query string that is not valid percent-encoding is refused as such, since no parameter can be named (REST-209). |
| 401 | Missing or invalid credentials. |
| 403 | Insufficient VIEW access. |
| 404 | The authorized database or resource is absent. |
| 410 | The selected revision exists but its contents were pruned. Name the selected revision in the safe message. |
| 500 | An unexpected storage or encoding failure, including a stored path kind with no defined representation. Return a safe generic message. |

Errors MUST use the REST-209 `{statusCode,message}` envelope, with no path-summary rows. A request, refused or not, MUST have closed every database, session and reader it opened when it is answered. Authorization MUST precede checking existence or revision readability. An invalid or unreadable revision MUST fail without silently returning another revision or an empty success. Once the request is found valid, a failure while reading the summary is the 500 row whatever type the engine reports it with; in particular an `IllegalArgumentException` raised by storage MUST NOT become a 400 (REST-209) or disclose its message, and a path class that cannot be read ([TXN-911](TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write) clause 7) MUST NOT shorten the list.

_Verify: live HTTP (on indexed and disabled resources, malformed, out-of-range and repeated revisions, absent resource/database after authorization, pruned revision, bootstrap and truly empty index, missing/invalid credentials, wrong database role, unexpected failure). Check the status, safe JSON, absence of partial success and preservation of the resource head._

### REST-504 — Indexed read work

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummaryHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummaryHandler.kt) and [PathSummarySerializer.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PathSummarySerializer.kt)
- **Verified by:** [RestPathSummaryWorkBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/RestPathSummaryWorkBudgetTest.kt) (counted HTTP reads and row allocations). **Planned:** the GUI DWS-191 perf script.
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Repeating full ancestry makes the output proportional to the sum of depths as well as name bytes. Recorded for the rows alone, on a loaded summary: `[{"item":{"qty":0}},…]` with 1,000 and with 9,000 elements gives the same 351 characters and 2,872 allocated bytes each; a chain of 8, 32 and 128 nested members gives 1,503, 16,813 and 239,399 characters for 8,880, 72,664 and 1,076,224 bytes. Browser decode and first paint on the GUI's 50,000-item fixture are not measured. The GUI's render budget is independent of the number of index rows returned.

The route MUST read the path summary without enumerating document records, running a query or rebuilding a disabled index. For a fixed number of index rows, underlying row visits MUST stay independent of the number of matching document nodes and MUST NOT rewalk ancestors from storage for each row. Output work may scale with emitted path data. The implementation MUST run the existing work-budget suites for read-path changes.

_Verify: count index and document record visits at fixed shape with rising multiplicity and retained history, using cold and warm opens, plus a deep fixture that separates row traversal from emitted segment count. Measure allocations on the same fixtures, and record response bytes, browser decode and first paint on the GUI's 50,000-item fixture. Keep timing measurements out of unit assertions._

## Diff-annotated read example (informative)

Revision 1 holds `{"a": 1, "b": [10, 20, 30], "c": "x"}` and revision 2
`{"a": 2, "b": [10, 30, 40], "c": "x"}`: `a` was updated, the element `20` deleted and the element
`40` inserted. On a resource with counts,
`GET /db/res?revision=2&diffAgainst=1&withMetaData=all` answers as below. The listing is abridged:
`…` stands for the plain read's own fields (`type`, `childCount`, `hash`, `descendantCount`) and
for the diff fields not shown, and the node keys are illustrative.

```json
{"metadata": {"nodeKey": 1, "kind": "node", "change": "unchanged", "changes": 3,
              "changeCounts": {"inserted": 1, "updated": 1, "deleted": 1, "replaced": 0},
              "mods": 3, "descs": 7, "size": 7, "oldSize": 7, "exact": true, "collapsed": false, …},
 "value": [
   {"key": "a", "metadata": {"nodeKey": 2, "change": "updated", "oldValue": 1, "oldName": "a", …},
    "value": 2},
   {"key": "b", "metadata": {"nodeKey": 3, "change": "unchanged", "changes": 2, "mods": 2,
                             "descs": 4, "size": 4, "oldSize": 4, …},
    "value": [
      {"metadata": {"nodeKey": 4, "change": "unchanged", …}, "value": 10},
      {"metadata": {"nodeKey": 5, "change": "deleted", "oldValue": 20, "oldParentKey": 3,
                    "oldLeftSiblingKey": 4, "oldSize": 1, …}, "value": 20},
      {"metadata": {"nodeKey": 6, "change": "unchanged", …}, "value": 30},
      {"metadata": {"nodeKey": 8, "change": "inserted", "size": 1, …}, "value": 40}]},
   {"key": "c", "metadata": {"nodeKey": 7, "change": "unchanged", …}, "value": "x"}],
 "diff": {"version": 1, "database": "db", "resource": "res", "old-revision": 1, "new-revision": 2,
          "totalChanges": 3,
          "totalChangeCounts": {"inserted": 1, "updated": 1, "deleted": 1, "replaced": 0},
          "grouped": false, "hashed": false}}
```

The deleted element is a ghost at its old position, after its nearest in-place sibling. It is not
paired with the inserted element, because the in-place element `30` lies between them
(REST-302 clause 5). The root's `descs` is its six new descendants plus the one deleted record.

## Path summary examples (informative)

Keys, display labels and sibling order illustrate the wire shape. An actual response uses the existing index's keys, labels and traversal order.

`GET /example/data/pathSummary?revision=7` for `{"a/b":1,"a":{"b":2},"list":[{"id":1},{"id":2}]}`:

```json
{
  "revision": 7,
  "pathSummary": [
    {"nodeKey": 1, "path": "/a\\/b", "references": 1, "level": 1,
     "segments": [{"kind": "key", "name": "a/b"}]},
    {"nodeKey": 2, "path": "/a", "references": 1, "level": 1,
     "segments": [{"kind": "key", "name": "a"}]},
    {"nodeKey": 3, "path": "/a/b", "references": 1, "level": 2,
     "segments": [{"kind": "key", "name": "a"}, {"kind": "key", "name": "b"}]},
    {"nodeKey": 4, "path": "/list", "references": 1, "level": 1,
     "segments": [{"kind": "key", "name": "list"}]},
    {"nodeKey": 5, "path": "/list/[]", "references": 1, "level": 2,
     "segments": [{"kind": "key", "name": "list"}, {"kind": "array"}]},
    {"nodeKey": 6, "path": "/list/[]/id", "references": 2, "level": 3,
     "segments": [{"kind": "key", "name": "list"}, {"kind": "array"}, {"kind": "key", "name": "id"}]}
  ]
}
```

`GET /example/mixed/pathSummary?revision=3` for a root array `[{"[]":1},[2]]` shows two rows with identical display labels and levels:

```json
{
  "revision": 3,
  "pathSummary": [
    {"nodeKey": 1, "path": "/[]", "references": 1, "level": 1,
     "segments": [{"kind": "array"}]},
    {"nodeKey": 2, "path": "/[]/[]", "references": 1, "level": 2,
     "segments": [{"kind": "array"}, {"kind": "key", "name": "[]"}]},
    {"nodeKey": 3, "path": "/[]/[]", "references": 1, "level": 2,
     "segments": [{"kind": "array"}, {"kind": "array"}]}
  ]
}
```

`GET /xml/catalog/pathSummary?revision=4` for `<catalog><item sku="A"/><item sku="B"/></catalog>`:

```json
{
  "revision": 4,
  "pathSummary": [
    {"nodeKey": 1, "path": "/catalog", "references": 1, "level": 1,
     "segments": [{"kind": "element", "name": "catalog", "namespaceUri": ""}]},
    {"nodeKey": 2, "path": "/catalog/item", "references": 2, "level": 2,
     "segments": [{"kind": "element", "name": "catalog", "namespaceUri": ""},
                  {"kind": "element", "name": "item", "namespaceUri": ""}]},
    {"nodeKey": 3, "path": "/catalog/item/@sku", "references": 2, "level": 3,
     "segments": [{"kind": "element", "name": "catalog", "namespaceUri": ""},
                  {"kind": "element", "name": "item", "namespaceUri": ""},
                  {"kind": "attribute", "name": "sku", "namespaceUri": ""}]}
  ]
}
```

In `<p:item xmlns:p="urn:catalog" sku="A"/>` the root element step is `{"kind":"element","name":"item","namespaceUri":"urn:catalog"}`, the namespace step is `{"kind":"namespace","name":"p","namespaceUri":"urn:catalog"}`, and the unprefixed attribute step is `{"kind":"attribute","name":"sku","namespaceUri":""}`.

`GET /example/empty/pathSummary?revision=0`:

```json
{"revision":0,"pathSummary":[]}
```

If `revision=abc` is sent with valid VIEW authorization, an example REST-209 error is `{"statusCode":400,"message":"revision must be a non-negative 32-bit integer"}`.

## Machine contract and route coverage (REST-101)

Schema: [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml).
The route inventory below is a baseline index, not an additional independent schema.
Live-server schema coverage is defined by
[REST-101](#rest-101--one-rest-schema-baseline).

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
content digest: Sirix's rolling hash exists only on resources that enable it and is a 64-bit
non-cryptographic sum (TXN-909, TXN-311's rationale), so it cannot stand in for one.

## Required schema corrections for the conditional-write token (REST-101, REST-204, REST-205)

The corrections below are applied to `openapi.yaml`, except where a row says otherwise. The table
stays as the record of what the machine contract must state instead of the retired hash form:

| Schema location | Required correction |
|---|---|
| `components.headers.ETag` | the opaque token `<incarnation-hex>.<revision>` (16 lowercase hex digits, then non-negative decimal revision) as a strong entity tag, independent of `hashType`; present for single-revision HEAD/GET and successful mutations publishing exactly one surviving resource head; absent for multi-revision envelopes and successful resource/database deletion or multi-resource operations; failures follow REST-211 |
| `If-Match` parameter on update and delete | the token from a previous `ETag`; optional unless the resource sets `requirePreconditions`; quoted, bare, list-valued and `*` forms accepted; a separator-free legacy hash is rejected |
| update and delete responses | add `412` for a failed precondition, including a mismatched incarnation id, and `428` for a missing required one; include the current token only when the failure identifies one surviving resource head (REST-211); successful tokens follow REST-205 |
| `revertResource` | add the `If-Match` header parameter as the resource-level token, `412` and `428`, and the published head's `ETag` on `201` |
| `deleteDatabase`, `deleteAllDatabases` | state that neither addresses a resource a token could be about, so a supplied `If-Match` or legacy `ETag` is a 400, and add `428` for a database holding a resource that requires preconditions |
| `components.parameters.hashType` | remove the claim that `ROLLING` enables the `ETag`/`If-Match` mechanism; token semantics follow REST-205, and the required hash-kind enum and default follow REST-216 |
| info description, `BadRequest` | move stale preconditions from 400 to 412; 400 keeps malformed tokens |
| HEAD description and parameters | follow [REST-203](#rest-203--serialization-revision-selection) for selection, request validation and the exceptions to GET parity; token semantics follow REST-205 |
| `createResource` parameters | add `If-None-Match` (only `*` is meaningful: create-only) and `If-Match` (the REST-204 token), both optional |
| `createResource` responses | add `201` for a creation and keep `200` for a replacement, both carrying the published head's `ETag`; add `412` for a failed precondition and `428` for a missing one on a resource that requires it (REST-217) |
| `createResource` description | state that a replacement is atomic and starts a new history with a new incarnation id, instead of describing the resource as removed and re-created |

## Deferred endpoint conformance work

- `If-Match` on node update, node delete, the delete of a whole resource and the revert route is the
  revision token of REST-204/205, with the failure
  responses of [REST-211](#rest-211--conditional-write-failure-response). The scope rule of
  [REST-212](#rest-212--precondition-scope-for-root-and-query-mutations) — which routes name no
  single resource, so that a supplied precondition is a 400 there, and which answer 428 before
  anything is removed — is implemented as that requirement states it; its query scope is enforced
  at the engine's write boundary: a conditional resource-scoped query, its 409 for a change outside
  the addressed resource and the 428 for an unconditional query writing to a resource that requires
  preconditions.
  One residual is recorded there by the maintainer's decision: a refused step does not take back what a
  mutating function already committed earlier in the same query. Query responses carry no `ETag`.
- PUT create-or-replace preconditions (REST-217) are implemented, `If-Match` included: the token is
  decided against the resource the replacement would destroy and required of it again at the publish,
  so a commit that lands while the body is read is answered 412 and kept, and a resource that requires
  a precondition answers 428 without one. The atomicity of the replacement itself (TXN-405) is
  implemented, its crash conformance suite is not.
- Mixed revision selectors and history selectors need explicit rejection coverage.
- Every route that reads a revision retention pruned answers 410 (REST-209). A resource whose history holds one
  answers it for the whole history too, although the times of its revisions survive; the ranges around it are
  served. Document-root and query precondition scope is no longer
  open: REST-212 decides it. Timestamp precision must conform to VER-201/204; strict generation is decided.
- Live-server schema coverage is defined by [REST-101](#rest-101--one-rest-schema-baseline); the immutable 1.0 baseline is planned.
- A JSON, XML, multipart or text body that cannot be parsed is answered 500 on every route except `/token`, `/logout`, revert and, for a JSON body, `PUT /{database}/{resource}` and `POST /{database}/{resource}` with a `nodeId`, which answer 400, and an absent database or resource is answered 500 on the history route and for the flat diff. The schema records both as served. A client error status would fit both better; the decision is open.
- REST-301 to REST-310: the diff-annotated read and all three sources are implemented. Count availability is the resource's `descendantCounts` setting (CONF-110), read through `hasDescendantCounts()`, so a hashless resource that stores counts reports exact sizes. Side-qualified ranges, retained-member renames, the independent-count cases and the count-reuse assertion run unconditionally; the large-subtree HTTP allocation prototype remains gated. REST-311 timing is unmeasured; the default of `diffAccumulationMaxOperations` remains 0.

The approved 2026-12-05 staged merge kept hashless sizes as explicit lower bounds until the
independent persisted counts of CONF-110 existed; since descendant-count step 2 they do, and
the [count-source seam](../docs/DIFF_READ.md#sources-and-concurrency) reads them, so only a
resource without counts reports lower bounds. REST-311 and SDV-120..123 scaling, including the 10M-node
fixture, remain mandatory before the diff view becomes user-visible (GUI PR C)
and before 1.0; this stage claims neither timed acceptance nor measured crossover.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| REST-101 | [OpenApiContractTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiContractTest.kt); [OpenApiResponses.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/OpenApiResponses.kt) in every REST suite; [RestOpenApiConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RestOpenApiConformance.kt) | partial |
| REST-102 | No existing test mapped. **Planned:** RestSchemaCompatibilityConformance: compare final 1.0 schema with candidate and replay retained request/response fixtures. | proposed |
| REST-201 | [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt); [QueryMutationAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryMutationAuthorizationTest.kt); [StoreMutationBoundaryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/StoreMutationBoundaryTest.kt); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`viewRoleCannotRevert` | partial |
| REST-202 | [PathValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PathValidationTest.kt); [MultipartResourceUploadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/MultipartResourceUploadTest.kt):`anUnsafeUploadNameIsRefusedBeforeAnyWrite`; [DeletePathConfinementTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DeletePathConfinementTest.kt) (the live delete routes) **Planned:** RestPathConformance: encoded traversal, separators, symlink aliases and malformed names over actual HTTP routes, assert no out-of-root side effects. | designed |
| REST-203 | See the [REST-203 evidence inventory](#rest-203--serialization-revision-selection). | partial |
| REST-204 | [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (update and delete, JSON and XML, both hash modes with identical verdicts: a stale and a current token, a change outside the target, quoted, bare, list-valued, legacy `ETag`, weak and `*` forms, every malformed form, a token of another resource and of a future revision, an absent node with and without a token, no committed revision on a refusal); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (through the server's own routes: every insertion mode and the XML replace, accepted after a change elsewhere and refused after a write at its point, `*` on an insertion point, a token outliving a replaced resource, the delete of a whole resource and the revert route against a stale and a current token in both hash modes, 428 before a delete that removes a resource persisting `requirePreconditions` and before one that removes its database, 400 for a precondition on a database or server-wide delete, and 428 before a revert of a resource persisting `requirePreconditions` that carries only `expectedHead`); [ConditionalWriteGrammarTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteGrammarTest.kt) and [ConditionalTokenProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalTokenProperty.kt) (the token grammar at its edges and over random values); [ConditionalWriteRaceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRaceTest.kt) (writers racing with one token; a commit placed while a conditional delete of the whole resource waits for the removal's own hold is seen by its check and survives); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) (428 under `requirePreconditions`); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) (token round trips behind Keycloak) **Planned:** RestConditionalTokenPreconditionConformance remainder, see the requirement. | partial |
| REST-205 | [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (HEAD and GET return the token of the revision served for the whole resource and a subtree, identical grammar in both hash modes, round trip through `If-Match`, the published head's token on update and delete); [ReadNodeIdValidationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeIdValidationTest.kt) and [ReadNodeKindMatrixTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ReadNodeKindMatrixTest.kt) (token on every single-revision read branch and node kind, none on a multi-revision envelope or a query result); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (the token of a create, a replacement, an update and a revert whether or not the resource is echoed back, none on a query result, a resource deletion or a database deletion, and HEAD refusing a revision outside the history with 400 and no token, as GET does); [RestMethodParityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestMethodParityTest.kt) and [HeadGetSelectionProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/HeadGetSelectionProperty.kt) (HEAD and GET answer the same status and the same token, or both none, for every revision selector, a query and a refused selection, JSON and XML); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestConditionalTokenETagConformance remainder, see the requirement. | partial |
| REST-211 | [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (412 with the Error object and the current token on update and delete, a mismatched incarnation id named in the message, 400 kept for malformed tokens, unchanged head after a refusal, successful retry with the returned token); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (the 412 after a replacement names the incarnation id and carries the new history's token); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) (428 with the current token); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt) (status and header mapping, no other failure reclassified) **Planned:** RestPreconditionFailureResponseConformance remainder, see the requirement. | partial |
| REST-212 | [ConditionalWriteTokenTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteTokenTest.kt) (an update with no node target or addressed to the document root uses the resource-level check in both hash modes); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (`If-Match` and the legacy `ETag` on the database-wide query route, GET and POST, and on a database or server-wide delete, answer 400 before any effect; the delete of a whole resource and a revert use the resource-level check in both hash modes; a delete that would remove a resource persisting `requirePreconditions`, its database, or every database, answers 428 before anything is removed); [QueryPreconditionScopeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryPreconditionScopeTest.kt) (conditional resource-scoped queries: 200, 412, 409 and no effect in each order of updating expressions; unconditional queries reaching a strict resource: 428; a refused step after an explicit commit keeps only that commit; JSON and XML; concurrent conditional queries); [ResourceAccessScopeWriteBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceAccessScopeWriteBoundaryTest.java) (the engine boundary) | partial |
| REST-213 | [RetiredPaginationParameterTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/json/RetiredPaginationParameterTest.kt); [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt) | partial |
| REST-217 | [PutConditionalReplaceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutConditionalReplaceTest.kt); [PutPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutPreconditionHttpTest.kt); [CreateOrReplacePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplacePreconditionTest.kt) **Planned:** RestCreateOrReplacePreconditionConformance: create and replace with no precondition, `If-None-Match: *`, matching, stale, weak, malformed, list-valued and `*` `If-Match`, both headers together and a regenerated incarnation id, for JSON and XML; assert 201/200 with the published token, 412 with no effect, authorization ahead of the check and unchanged existing state after cold reopen. | partial |
| REST-219 | [UpdatingQueryResultWindowTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdatingQueryResultWindowTest.kt) | partial |
| REST-220 | [CorsExposedHeadersTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/CorsExposedHeadersTest.kt) | partial |
| REST-221 | See [REST-221 verification](#rest-221--name-indexes-built-by-the-creating-commit). | partial |
| REST-222 | See [REST-222 verification](#rest-222--node-revision-metadata). | partial |
| REST-223 | See [REST-223 verification](#rest-223--commit-metadata-of-an-update). | partial |
| REST-224 | See [REST-224 verification](#rest-224--value-and-extent-of-a-json-resource-read). | partial |
| REST-225 | See [REST-225 verification](#rest-225--valid-time-parameters-when-creating-an-xml-resource). | proposed |
| REST-226 | See [REST-226 verification](#rest-226--a-querys-rights-are-decided-where-the-engine-writes). | partial |
| REST-227 | [XmlContentRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/XmlContentRestTest.kt) | enforced |
| REST-228 | See [REST-228 verification](#rest-228--a-request-that-waits-for-a-writer-blocks-nobody-else). | partial |
| REST-229 | See [REST-229 verification](#rest-229--the-insert-positions-of-an-update). | partial |
| REST-206 | [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt) | partial |
| REST-207 | [SirixVerticleJsonTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleJsonTest.kt); [SirixVerticleXmlTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/SirixVerticleXmlTest.kt) **Planned:** RestHistoryConformance: newest-first, escaped metadata, limit/range boundary, missing paired bound, conflicting groups and pruned history. | partial |
| REST-208 | [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [BasicJsonDiffSubtreeSelectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffSubtreeSelectionTest.java); [JsonDiffSerializerArrayPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerArrayPositionTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [XmlDiffRefusalTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlDiffRefusalTest.kt) **Planned:** RestDiffConformance: invalid revision order, sidecar present/absent, type-change replacement and include-data parity. | partial |
| REST-209 | See the [REST-209 evidence inventory](#rest-209--error-status-and-safe-response). | partial |
| REST-210 | See [REST-210 evidence](#rest-210--resource-creation-and-query-import-boundaries). | partial |
| REST-214 | See [REST-214 verification](#rest-214--descendant-count-creation-parameter). | partial |
| REST-215 | See [REST-215 verification](#rest-215--descendant-counts-in-serialized-metadata). | partial |
| REST-216 | See [REST-216 verification](#rest-216--supported-hash-kind-creation-parameter). | [See requirement](#rest-216--supported-hash-kind-creation-parameter) |
| REST-301 | See [REST-301 verification](#rest-301--diff-annotated-read-request-and-envelope). | partial |
| REST-302 | See [REST-302 verification](#rest-302--change-entries-are-a-function-of-the-two-revisions). | partial |
| REST-303 | See [REST-303 verification](#rest-303--aggregated-tree-records-order-and-values). | partial |
| REST-304 | See [REST-304 verification](#rest-304--diff-metadata-change-type-counts-and-sizes). | partial |
| REST-305 | See [REST-305 verification](#rest-305--old-side). | partial |
| REST-306 | See [REST-306 verification](#rest-306--depth-cap-change-budget-and-unchanged-runs). | partial |
| REST-307 | See [REST-307 verification](#rest-307--scope-subtree-root-root-side-and-child-range). | partial |
| REST-308 | See [REST-308 verification](#rest-308--change-sources-and-identical-results). | partial |
| REST-309 | See [REST-309 verification](#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read). | partial |
| REST-310 | See [REST-310 verification](#rest-310--diff-concurrency-and-cancellation). | partial |
| REST-311 | See [REST-311 verification](#rest-311--timed-acceptance-of-the-diff-read). | proposed |
| REST-401 | [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt); [QuerySerializerLifecycleTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySerializerLifecycleTest.kt) | partial |
| REST-402 | [QuerySnapshotTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySnapshotTest.kt); [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt) | partial |
| REST-403 | [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt); [QuerySnapshotTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QuerySnapshotTest.kt) | partial |
| REST-404 | [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt) | partial |
| REST-405 | [QueryNodeIdentityTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryNodeIdentityTest.kt) | partial |
| REST-501 | [RestPathSummaryRequestConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryRequestConformance.kt); [RestPathSummaryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryProperty.kt); [RestPathSummaryHistoryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryHistoryProperty.kt) | partial |
| REST-502 | [RestPathSummaryEntriesConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryEntriesConformance.kt); [RestPathSummaryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryProperty.kt); [RestPathSummaryHistoryProperty.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryHistoryProperty.kt) | partial |
| REST-503 | [RestPathSummaryErrorConformance.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestPathSummaryErrorConformance.kt); [AuthNegativeTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/AuthNegativeTest.kt):`pathSummaryAuthorizesBeforeExistenceOrRevision` | partial |
| REST-504 | [RestPathSummaryWorkBudgetTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/budget/RestPathSummaryWorkBudgetTest.kt). **Planned:** GUI DWS-191 measurements. | partial |
