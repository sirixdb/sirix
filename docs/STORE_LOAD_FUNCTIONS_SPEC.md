# Store, load, replace and drop functions: specification

Status: normative for `jn:store`, `xn:store`, `jn:load`, `xn:load`,
`jn:replace-resource`, `xn:replace-resource`, `jn:replace-resource-from`,
`xn:replace-resource-from`, `jn:drop-resource` and `xn:drop-resource`
(issue [#1384](https://github.com/sirixdb/sirix/issues/1384); the 1.0 decision record is
[spec/CHANGELOG.md](../spec/CHANGELOG.md)).
Requirement identity for the clauses below lives in the specification chapters:
query store/load boundaries and the REST routes in
[REST-210](../spec/REST-api.md#rest-210--resource-creation-and-query-import-boundaries)
and [REST-217](../spec/REST-api.md#rest-217--resource-create-or-replace-preconditions),
atomic replacement in
[TXN-405](../spec/TXN-transactions-durability.md#txn-405--atomic-resource-replacement),
resource identity in [FMT-209](../spec/FMT-disk-format.md#fmt-209--conditional-write-resource-metadata).
This document is the function-level contract those requirements are read through; it
introduces no requirement ID of its own.

## Domain

A JSONiq/XQuery *collection* is a Sirix database. A collection member is a *resource*: a
document with its own revision history, configuration, indexes and conditional-write
identity (FMT-209). A resource name is unique inside its database and is the directory
name under the database's `data` directory, so a resource name denotes exactly one
history at a time.

Four operations are distinguished throughout, because 1.0 gives each its own function
rather than a flag:

| Operation | Effect on an existing name | Effect on history |
| --- | --- | --- |
| add (`store`, `load`) | refused | — |
| replace (`replace-resource`, `replace-resource-from`) | new content under the same name | old history discarded, new history starts at revision 1 |
| update (`import`) | new revision on the existing resource | history preserved |
| drop (`drop-resource`) | resource removed | history removed |

## Function inventory

```text
jn:store($coll as xs:string, $res as xs:string?, $fragments as xs:string*) as json-item()?
jn:store($coll as xs:string, $res as xs:string?, $fragments as xs:string*,
         $options as item()?) as json-item()?
jn:load($coll as xs:string, $res as xs:string?, $sources as xs:string*) as json-item()?
jn:load($coll as xs:string, $res as xs:string?, $sources as xs:string*,
        $options as item()?) as json-item()?
jn:replace-resource($coll as xs:string, $res as xs:string,
                    $fragment as xs:string) as json-item()?
jn:replace-resource($coll as xs:string, $res as xs:string, $fragment as xs:string,
                    $options as object()?) as json-item()?
jn:replace-resource-from($coll as xs:string, $res as xs:string,
                         $source as xs:string) as json-item()?
jn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string,
                         $options as object()?) as json-item()?
jn:drop-resource($coll as xs:string, $res as xs:string) as empty-sequence()
```

`xn:store`, `xn:load`, `xn:replace-resource`, `xn:replace-resource-from` and
`xn:drop-resource` are the XML counterparts: `store` and `replace-resource` take XML
nodes, while `load` and `replace-resource-from` take URI strings (inline content over REST).
The XML drop returns `empty-sequence()`; the other XML functions return `node()?`
and carry the commit metadata the JSON options object carries: their fourth argument is
`$commit-message` and their fifth is `$commit-timestamp`. For `xn:store` and `xn:load`,
both parameters are declared `item()?` for the migration diagnostic; their accepted values
and timestamp conversion are specified in
[Removed `$create-new` and migration](#removed-create-new-and-migration). The fourth
argument of `xn:store` and `xn:load` MAY instead be an options object, specified in
[XML creation options](#xml-creation-options).
`xn:replace-resource` declares these parameters as required `xs:string` and `xs:dateTime`,
respectively, when supplied. `xn:replace-resource-from` declares its fourth argument as `item()`
and its fifth as `xs:dateTime`; its accepted values and options-object form are specified under
[Text of white space only](#text-of-white-space-only).
The removed `$create-new as xs:boolean` argument MUST NOT appear
in any signature; the fourth argument of `jn:store`, `jn:load` and the JSON replace functions
is `$options`.

`jn:store` and `jn:load` MUST declare that fourth parameter as `item()?` rather than
`object()?`, so the function itself sees a boolean there and answers with the migration
message below; a fourth argument that is neither an options object nor the retired
boolean MUST be refused as a type error. The replace functions, which never carried the
flag, declare `object()?`.

## Behaviour

### Add: store and load

`store` and `load` add one resource per input and never replace one.

The target database MUST be created when it is missing and MUST NOT be dropped,
recreated or otherwise altered when it exists. Every resource of an existing database
MUST keep its content, revisions, configuration and indexes.

Whether the database exists MUST be decided together with its creation. A database that
another caller creates while the call runs therefore exists for this call, which MUST add to
it, or refuse the name if it is now taken, exactly as if that caller had finished first.
Concurrent calls that all find the database missing MUST leave every added resource in place.
This holds for the library stores and for the stores a REST query runs against, whatever
permissions the caller holds: a DELETE permission MUST NOT turn an add into a replacement.

A supplied `$res` that is already taken MUST be refused with `SIRIXDBF0006`
(`err:SIRIXDBF0006` in the `jn`/`xml` namespace) before any database, resource or
source content is written, and the refused call MUST leave the database exactly as it
was. The refusal MUST NOT depend on the content, on the kind of input sequence or on
whether the database was created by the same call.

Several inputs, and an absent `$res`, use automatic `resourceN` names as specified by
REST-210: automatic naming MUST skip names already in use, including names claimed
concurrently, and MUST report any creation failure that is not a name collision.

A `load` MUST acquire and retain every source before preparing a target or writing, so
that an unavailable source leaves existing content and revisions unchanged (REST-210).

A `store` or `load` into an existing database adds all its resources, each complete, or none
([TXN-407](../spec/TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all)).
Malformed content in any input, a failure while writing and a process that ends in the middle
MUST leave no resource of the call behind, and the same call MUST be possible again under the
same name. No other caller sees a resource of the call before all of them are complete.

### Replace: replace-resource and replace-resource-from

`jn:replace-resource`/`xn:replace-resource` take the new content inline; the `-from`
variants take a file or URI source, matching the input kinds of `load`. Both replace one
named resource of an existing database.

The result MUST be a resource with a **fresh history**: the replaced resource's
revisions are discarded and the new content is revision 1 of a new history. Staging MUST commit
exactly once after the entire input and its configured indexes are written. Count-based import
checkpoints are ignored for replacement, including synchronous import settings and REST maxNodes.
A very large replacement can therefore hold more uncommitted data in memory than a checkpointed
create; input remains streamed and no parser-progress revision is published. The new
resource MUST draw a new incarnation id (FMT-209), so conditional-write tokens issued
against the replaced resource fail under REST-204 and TXN-311 rather than being
satisfied by an unrelated revision of the same number. The draw itself is met by the staged
resource's own creation (FMT-209) and verified by
`ResourceReplacementTest.aPublishedReplacementDrawsANewIncarnationId`; the check of TXN-311
refuses a token with another incarnation id, and a conformance case that replaces a resource
and then presents the old token remains planned there.

The replacement MUST be **atomic** as specified by TXN-405: the old resource stays
complete and readable until the new content is fully written and durable, the publish
step is a single atomic operation, and no failure, crash or abort may leave the name
holding partial content, no content or a mixture of both histories. A replacement MUST
be refused, before anything is written, while a session holds the target resource; the
refusal MUST name the resource and MUST leave it unchanged. The query functions MUST
first release the session their own store holds for the target, as `jn:drop-resource`
does before removing a resource, so a caller's earlier read of the resource does not
block its replacement; a session another caller holds still refuses it. Reading the
replaced content inside the same call is therefore not promised: updating a resource
while keeping its history is `jn:import`/`xn:import`.

`$coll` MUST exist and `$res` MUST name an existing resource: a replace of an absent
name MUST be refused with `SIRIXDBF0007` rather than silently creating the resource,
because a client that wanted creation asks `store`/`load` and is entitled to the
`SIRIXDBF0006` refusal when the name is taken.

An `IN_MEMORY` resource MUST be refused: its committed state lives in the process keyed
by its path and does not move with the resource, so there is nothing to publish
atomically (TXN-615). Dropping and storing it again is the operation that works there.

`$options` MUST be interpreted exactly as for `store`/`load`, so a replacement may
change the new incarnation's configuration (versioning, hashes, valid-time paths,
indexes). An absent `$options` MUST use the store's configured resource settings, not
the replaced resource's settings, because the replaced configuration is part of the
history being discarded; a caller that wants the old settings states them.

### Drop

`jn:drop-resource`/`xn:drop-resource` remove one named resource and its history. A drop
MUST be refused while another session holds the resource, and MUST leave every other
resource of the database untouched. `xn:drop-resource` MUST exist with the same contract
as `jn:drop-resource`, so that the XML functions have the operation their migration
message names.

### Authorization

`store` and `load` MUST require CREATE on the target database, checked before the store,
the target or any input source is touched.

`replace-resource` and `replace-resource-from` discard a history, so they MUST require
CREATE, MODIFY and DELETE on the target database, all checked before anything is
written or removed (REST-210). A refusal MUST leave the resource's content and revisions
unchanged.

`drop-resource` MUST require DELETE on the target database.

### Removed `$create-new` and migration

The `$create-new` argument is removed in 1.0. Its call shapes migrate as follows:

| Retired call | 1.0 replacement |
| --- | --- |
| `jn:store($c, $r, $f, true())` on a free name | `jn:store($c, $r, $f)` |
| `jn:store($c, $r, $f, true())` on a taken name | `jn:replace-resource($c, $r, $f)` |
| `jn:store($c, $r, $f, false())` | `jn:store($c, $r, $f)` |
| `jn:store($c, $r, $f, $flag, $options)` | `jn:store($c, $r, $f, $options)` |
| drop and recreate under the same name | `jn:drop-resource($c, $r)` then `jn:store($c, $r, $f)`, or `jn:replace-resource($c, $r, $f)` |

The same table holds for `xn:store`, `jn:load` and `xn:load`, with
`xn:replace-resource`, `jn:replace-resource-from` and `xn:replace-resource-from` as the
corresponding replacements.

A call with an arity only the flag made legal — `jn:store`/`jn:load` with five arguments
and `xn:store`/`xn:load` with six — MUST be refused when the query is compiled, before
any part of the query is evaluated, with an error naming
`jn:replace-resource`/`xn:replace-resource` and
`jn:drop-resource`/`xn:drop-resource`. A call whose fourth argument is statically a
boolean MUST be refused the same way at compile time. Explicit casts to xs:boolean and
xs:boolean constructors, resolved by the XML Schema namespace, are included without general
type inference. Every documented legacy call has that shape, since the flag was written `true()` or `false()`. The error MUST name the removed
argument as well as the replacement functions: a caller reading it must see both what went and
what to call instead. Because function resolution
binds a call by name and arity only, a fourth argument that is a boolean merely at run
time MUST be refused with the same message before any database, resource or source
content is touched, rather than being read as `$options` (`jn`) or the commit message
(`xn`).

Unprefixed calls count as builtin calls, including the legacy JSON store/load shapes. JSONiq
[§8.8 Builtin Functions](https://www.jsoniq.org/docs/Introduction_to_JSONiq/html/ch08s08.html)
distinguishes unprefixed builtins from local and imported functions, and
[§12.4 User-Defined Functions](https://www.jsoniq.org/docs/Introduction_to_JSONiq/html/ch12s04.html)
requires main-query user functions to be declared and called with the local prefix.
Thus local:store and local:load are application functions and MUST NOT receive this refusal.
For prefixed calls the recognizer uses the namespace URI, including bindings declared in the
parsed module. When that binding is unavailable before analysis, canonical and unprefixed legacy
shapes retain compile-time refusal; other calls retain the before-effect runtime check. The
recognizer does not infer general expression types or resolve imported module bodies.

XML historical reader caches MUST use the resource identity returned by the engine, for both
revision and timestamp reads. Releasing a resource session MUST evict both caches by that identity
before closure, even if a subsequent replacement or drop is refused. Equivalent resource spellings
such as first and ./first MUST share this lifecycle behavior.

The node argument of xn:replace-resource remains a node in every store. Content-only REST stores
interpret only xn:replace-resource-from's source string as a validated inline XML document; that
function MUST NOT read a server-side URI or file.

The XML fourth parameter is declared as item()? so its runtime kind reaches the function.
A string remains the commit message, an empty value omits it, an object is the options object of
[XML creation options](#xml-creation-options), a boolean receives the migration
diagnostic, and every other kind is a type error before database or source access, for both
four- and five-argument store/load forms. The fifth parameter is also declared as
item()? to defer timestamp conversion until after this guard. A legacy fifth commit-message
string MUST NOT hide the migration diagnostic. For a flag-free call with five arguments, the
fifth value MUST satisfy the existing required xs:dateTime function conversion, including
atomization and conversion of untyped atomic values; invalid or empty timestamps are type errors
before database or source access.

A retired call MUST NOT be silently reinterpreted: it MUST NOT behave as an add, a
replace or a no-op.

### XML creation options

`xn:store` and `xn:load` add resources, so they MUST let the caller choose the creation settings
that the store builder otherwise fixes for every resource (CONF-111). When their fourth argument
is an object, it is the options object:

| Member | Value | Meaning |
| --- | --- | --- |
| `hashType` | a string naming `NONE` or `ROLLING` | hash kind of every resource the call creates |
| `descendantCounts` | the boolean `true()` or `false()` | whether every resource the call creates stores descendant counts (CONF-110) |
| `commitMessage` | a string | commit message, as the string fourth argument |
| `commitTimestamp` | an `xs:dateTime` or its lexical form | commit timestamp, as the fifth argument |
| `validFromPath`, `validToPath` | strings, given together | where a record's valid-time bounds are, in the path forms of [CONF-112](../spec/CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource): `@name` is an attribute, `name` a direct child element |
| `useConventionalValidTime` | a boolean, or `'true'`/`'false'` | with true, the paths are `@_validFrom` and `@_validTo`, and explicit paths are not used |
| `dropWhitespaceOnlyText` | the boolean `true()` or `false()` | `xn:load` only: with true, text of white space only is left out of every loaded document; see [Text of white space only](#text-of-white-space-only) |
| `ignoreExternalDefinitions` | the boolean `true()` or `false()` | `xn:load` only: with true, documents are loaded without the definitions they name outside themselves; see [Document type definitions](#document-type-definitions) |

An absent member keeps the store's setting, or leaves the commit metadata out. The settings apply
to this call only and to every resource it creates, in a new and in an existing database; they
never change a resource that exists. Commit metadata is used exactly where the string and
timestamp arguments are used.

The whole object MUST be validated before any database, resource or source is touched. A member
with another name, a `hashType` outside its domain, a value of the wrong kind and an invalid
timestamp MUST be refused, naming the member; a refused `hashType` also names the rejected value
and the supported kinds. `descendantCounts` false together with a `ROLLING` hash kind, whether
that kind comes from the object or from the store's setting, MUST be refused naming both settings.
One valid-time path without the other, and a path CONF-112 does not allow, MUST be refused naming
the member or the path. XML resources have no valid-time index yet
([VER-403](../spec/VER-versioning-bitemporal.md#ver-403--xml-valid-time-index)), so
`autoCreateValidTimeIndex` is not accepted: it is refused as an unknown member, with true and with
false.
Nothing is created and no default is substituted. With an options object
the call has four arguments: a fifth argument MUST be refused the same way, because the timestamp
belongs in the object.

### Document type definitions

`xn:load`, `xn:replace-resource-from`, `xn:import`, `bit:load` and `bit:parse` apply the internal
subset of a document type definition and never open what a document names
([JAPI-320](../spec/JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition)). An
external subset, a reference to an external entity and whatever else is not supported MUST be refused
with an error that names it, over REST too.

`xn:load`, `xn:replace-resource-from` and `xn:import` MUST accept `ignoreExternalDefinitions` with the
meaning of that requirement's option, for documents such as XHTML, DocBook or XMark that name an
external subset:

```text
xn:load($coll, $res, $sources, {"ignoreExternalDefinitions": true()})
```

Nothing outside the document is read, its internal subset still counts, and a reference to an entity
that the document does not declare is an error with the name of the entity. `bit:load` and `bit:parse`
belong to the query language library and take no options.

### Text of white space only

`xn:load`, `xn:replace-resource-from` and `xn:import` load a document and keep its content as
[JAPI-318](../spec/JAPI-java-api.md#japi-318--a-load-keeps-the-content-of-an-xml-document) says,
text of white space only included, whether the database exists or is created by the call. Each of
them MUST accept `dropWhitespaceOnlyText` with the meaning of that requirement's option:

```text
xn:load($coll, $res, $sources, {"dropWhitespaceOnlyText": true()})
xn:replace-resource-from($coll, $res, $source, {"dropWhitespaceOnlyText": true()})
xn:import($coll, $res, $source, {"dropWhitespaceOnlyText": true()})
```

For `xn:replace-resource-from` the fourth argument is the commit message or an options object with
the members `dropWhitespaceOnlyText`, `ignoreExternalDefinitions`, `commitMessage` and
`commitTimestamp`; with an object a fifth argument MUST be refused. For `xn:import` the object has the
first two members. An absent member, an absent argument and an empty sequence keep the text and refuse
external definitions. A value that is not a boolean and an unknown
member MUST be refused naming the member, before a database, resource or source is touched.

The choice belongs to the call and is not stored. A resource loaded with it and updated by
`xn:import` without it receives the indentation of the new document as new text.

`xn:store` and `xn:replace-resource` store nodes, not a document's text. They MUST refuse
both members. Whether white space between the constructors of a query becomes text is decided by the
query's `boundary-space` declaration.

### JSON name-index option

The options object of `jn:store`, `jn:load`, `jn:replace-resource` and `jn:replace-resource-from`
MUST accept the member `nameIndexes`, an array of field-name strings. It is the query counterpart
of the `nameIndex` creation parameter of
[REST-221](../spec/REST-api.md#rest-221--name-indexes-built-by-the-creating-commit). For each
field, in array order, every resource the call creates MUST get one name index restricted to that
field: the definition `jn:create-name-index($doc, $field)` creates, numbered as that function
numbers it. The indexes MUST be built in the transaction that writes the resource's content,
before its final commit and together with the valid-time indexes that transaction creates, so the
commit that stores the content stores the name indexes: no call leaves a revision that holds a
requested name index without its data, and a replacement's single staged commit (see
[Replace](#replace-replace-resource-and-replace-resource-from)) holds both. This holds for a new
and for an existing database, for one input and for several, including several inputs shredded
into a new database in parallel, where each resource's name indexes are built before that
resource's own final commit; there a configured valid-time index keeps the follow-up revision per
resource it had before this option existed. Import checkpoints, where the store
configures them, are revisions with data only; the indexes are in the revision of the final commit.
A resource created without content receives the definitions in the revision that creates it, so
later updates maintain them. Without index options, such a call commits no revision when it
creates the database; into an existing database it commits an empty revision 1, pre-existing
behaviour this requirement leaves unchanged. An empty array creates no index. Building the
indexes invalidates cached query plans, as `jn:create-name-index` does, so a query compiled
earlier in the process considers them.

A `nameIndexes` that is not an array, a member that is not a string or is an empty string, and a
field named twice (names compare exactly) MUST be refused with a query error naming `nameIndexes`,
before any database, resource or source is touched, like every other refused option (CONF-111).

## Error cases

| Condition | Outcome |
| --- | --- |
| `store`/`load` with a taken `$res` | `SIRIXDBF0006`, nothing written |
| `store`/`load` automatic naming hits a failure that is not a name collision | reported, not retried under another name |
| `store`/`load` of malformed content, or a failure or crash while writing | reported; no resource of the call stays, its name is free again (TXN-407) |
| `replace-resource*` with an absent database or `$res` | `SIRIXDBF0007`, nothing written |
| `drop-resource` with an absent database or `$res` | `SIRIXDBF0007`, nothing removed |
| `replace-resource*` while another session holds the resource | refused naming the resource, resource unchanged |
| `replace-resource*` on an `IN_MEMORY` resource | refused, resource unchanged |
| `replace-resource*` fails or crashes while writing | old resource intact and readable, staged content discarded (TXN-405) |
| missing CREATE for `store`/`load`; missing CREATE, MODIFY or DELETE for a replace; missing DELETE for a drop | refused before any effect |
| retired `$create-new` call | refusal as specified in [Removed `$create-new` and migration](#removed-create-new-and-migration) |
| `load`/`replace-resource-from` source unavailable | refused before target preparation; existing content and revisions unchanged |
| `nameIndexes` not an array, a member not a non-empty string, or a field named twice | refused naming `nameIndexes`, nothing written |

## Verification

The suites that carry these clauses today are `ResourceReplacementTest` (engine),
`RetiredStoreFlagTest`, `ReplaceResourceTest` and `DropResourceTest` (one of each per node
model), `ReplaceAndDropAuthorizationTest`, the two `StoreIntoExistingDatabaseTest` suites
and, for the REST route, `PutPreconditionHttpTest`, `PutResourceLifecycleTest`,
`CreateOrReplacePreconditionTest` and `CreateOrReplaceResourceAuthorizationTest`. The
concurrent-creation clause of [Add](#add-store-and-load) is carried for the library stores
by the two `StoreIntoExistingDatabaseTest` suites and for the stores a REST query runs
against by `ConcurrentStoreIntoMissingDatabaseTest`,
`ConcurrentStoreIntoMissingDatabaseProperty` and `SessionStoreDelegationTest`.

Behaviour tests MUST be derived from the clauses above, not from the implementation, and
MUST include at least:

- add onto a taken name, for each input kind, asserting `SIRIXDBF0006` and that the
  existing resource keeps its revisions, content and indexes;
- a replacement whose history restarts at revision 1, whose incarnation id differs, and
  after which a token from the replaced resource fails;
- a replacement interrupted at each stage (before the staged write, during it, after it
  and between publish steps), asserting after reopen that one complete resource is
  readable and that no staged or superseded leftover and no publish record remain. A
  replacement interrupted by a real crash is a planned conformance case: this repository
  runs no crash harness in CI, so the interrupted publishes are built as on-disk state
  between two database instances;
- a replacement refused while a reader session is open, asserting the error names the
  holder and the resource is unchanged;
- authorization refusals for each missing role, asserting no effect;
- each retired `$create-new` shape, asserting compile-time refusal (or pre-effect
  refusal for a dynamic boolean), the migration message content, and that nothing was
  written;
- for `xn:store` and `xn:load`, each member of the options object, a call into a missing and
  into an existing database, a sequence of inputs, and each refusal of
  [XML creation options](#xml-creation-options), asserting that nothing was created
  (`XmlStoreOptionsTest`, and `XmlValidTimeCreationTest` for the valid-time members);
- the XML and JSON forms of every case above, since the two function families share the
  contract;
- for the JSON `nameIndexes` option, each function and input kind, a new and an existing database,
  asserting the revision count, that the indexes exist in the revision holding the content and
  answer a lookup, and each refusal of [JSON name-index option](#json-name-index-option) with
  nothing created (`StoreNameIndexOptionTest`), which has no XML form.

## Rationale (informative)

The flag is inherited from Brackit's `bit:store($name, $fragments, $create-new)`, where a
collection is a set of documents in one store and "create new" means *this call owns the
collection*. Sirix maps a collection onto a database and a document onto a resource with
its own history, so the same flag came to mean *drop this database*, which is why
`true()` could destroy unrelated resources (#1384) and why `false()` was the safe value
nobody could infer from the name.

BrackitDB, the storage engine Brackit was written against, never had the ambiguity: its
metadata manager's `create` asserts the target path is free and fails with
`"%s already exists."` inside the transaction, and removal is the separate `drop`
operation. The 1.0 functions restore that split — add, replace, update, drop — and give
replacement the atomicity a database is expected to provide, rather than a boolean whose
two values differ by whether data survives.
