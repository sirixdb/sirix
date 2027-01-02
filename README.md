<p align="center"><img src="images/sirix-logo.svg" width="140" alt="SirixDB logo"/></p>

<h1 align="center">SirixDB: the open-source bitemporal database for JSON and XML</h1>
<h3 align="center">Query current and historical revisions directly</h3>

<p align="center">
<a href="https://github.com/sirixdb/sirix/actions"><img src="https://github.com/sirixdb/sirix/workflows/Java%20CI%20with%20Gradle/badge.svg" alt="CI Build Status"/></a>
<a href="https://central.sonatype.com/artifact/io.sirix/sirix-core"><img src="https://img.shields.io/maven-central/v/io.sirix/sirix-core.svg" alt="Maven Central"/></a>
<a href="http://makeapullrequest.com"><img src="https://img.shields.io/badge/PRs-welcome-brightgreen.svg?style=flat-square" alt="PRs Welcome"/></a>
<a href="#contributors"><img src="https://img.shields.io/badge/all_contributors-27-orange.svg?style=flat-square" alt="All Contributors"/></a>
</p>

<p align="center">
<a href="https://demo.sirix.io"><b>🟢 Live Demo</b></a> · <a href="docs/FIRST_PROGRAM.md"><b>Your first program</b></a> · <a href="docs/WHY-SIRIX.md"><b>Why SirixDB</b></a> · <a href="docs/README.md"><b>Docs</b></a> · <a href="https://sirix.io"><b>Website</b></a> · <a href="https://discord.gg/yC33wVpv7t"><b>Discord</b></a> · <a href="https://sirix.discourse.group/"><b>Forum</b></a>
</p>

<p align="center"><i>Status: <b>1.0.0-beta</b> — usable today and actively developed. The on-disk format and public APIs are stabilizing toward a 1.0 release; feedback from real use is exactly what we're looking for.</i></p>

---

<a id="quick-start"></a>
<a id="using-docker-and-the-rest-api"></a>

## Time travel in 60 seconds

Most databases keep only the latest value, so "what did this record say last month, and what
changed since?" needs history tables that you had to build in advance. SirixDB keeps every version
of your JSON and XML by itself: you can read any past state and see exactly which fields changed.

You need Docker and `curl` on Linux x86-64.

**1. Start the server.** Leave this terminal open, and open a second one for the next steps.
Authentication is off, so keep the port on `127.0.0.1`.

```bash
docker run --rm --name sirix-first-run \
  -p 127.0.0.1:9443:9443 \
  -e SIRIX_AUTH_MODE=none \
  sirixdb/sirix@sha256:76cb3ec3f8c1efa2d62b526962ff5fed1f7b3f7436bb34db4685abc7320ad33a
```

**2. Store a document.** This is revision 1. If `curl` cannot connect, the first terminal is still
downloading the image or starting the server: try again when it has finished.

```bash
curl -X PUT localhost:9443/shop/doc \
  -H 'Content-Type: application/json' \
  -d '{"price":999}'
```

```json
{"price":999}
```

**3. Change the price.** This commits revision 2. The answer is empty because an update returns no
items.

```bash
curl -X POST localhost:9443/ \
  -H 'Content-Type: application/json' \
  -d '{"query":"replace json value of jn:doc(\"shop\",\"doc\").price with 899"}'
```

```json
{"rest":[]}
```

**4. Travel back, and see what changed.** Revision 1 still has the old price:

```bash
curl 'localhost:9443/shop/doc?revision=1'
```

```json
{"price":999}
```

The diff between the two revisions names the field and its new value (one line in your terminal,
wrapped here):

```bash
curl 'localhost:9443/shop/doc/diff?first-revision=1&second-revision=2'
```

```json
{"database":"shop","resource":"doc",
 "old-revision":1,"new-revision":2,
 "diffs":[{"update":{"nodeKey":2,
   "path":"/price","type":"number",
   "value":899}}]}
```

Stop the server with `docker stop sirix-first-run`. The data lives inside this disposable container
and is removed with it.

**Where to go next:** [Your first program](docs/FIRST_PROGRAM.md) is a small Java project to copy: it
stores a document, changes it, shows what changed and asks what was known on an earlier day, without
Docker or a server. [`docs/QUICKSTART.md`](docs/QUICKSTART.md) continues with queries, more
updates, history and diffs. For grouped JSON revision comparisons and subtree navigation, see the
[diff-annotated read guide](docs/DIFF_READ.md) (newer than the image above: build from source). The
[OpenAPI specification](bundles/sirix-rest-api/src/main/resources/openapi.yaml) defines the endpoint
contract of the current source, which is newer than the image above; the source file carries a
placeholder for its version, and a running server serves the document with the version of its build
at `GET /openapi.yaml`. The [agent quickstart](docs/AGENT_QUICKSTART.md) also covers reversible
JVM, REST and JSONiq edits. To use SirixDB without Docker, see
[CLI, MCP server and embedded library](#cli-mcp-server-and-embedded-library).

> **For local development only:** authentication is disabled and every request has administrator
> access, so the port is bound to loopback. The command pins the image rather than relying on a
> changing `latest` tag. For persistent storage and OAuth2, see
> [Everything in Docker](docs/QUICKSTART.md#option-c--everything-in-docker) and
> [`docker-compose.yml`](docker-compose.yml).

## The Problem

You update a row in your database. The old value is gone.

To get history, you bolt on audit tables, change-data-capture, or event sourcing. Now you have two systems: one for current state, one for history. Querying the past means replaying events or scanning logs. Your "simple" audit requirement just became an infrastructure project.

Git solves this for files—but you can't query a Git repository. Event sourcing preserves history—but reconstructing past state means replaying from the beginning.

## The Solution

SirixDB is a database where **every revision is a first-class citizen**. Not an afterthought. Not a log you replay.

```java
// Open the first committed revision
session.beginNodeReadOnlyTrx(1)

// Query by timestamp - which revision was current at 3am last Tuesday?
session.beginNodeReadOnlyTrx(Instant.parse("2024-01-15T03:00:00Z"))

// Both open readable snapshots of committed revisions
```

This works because SirixDB uses **structural sharing with sub-page versioning**. Unchanged pages are shared between revisions via copy-on-write — and versioning continues *below* the page: under the default sliding-snapshot strategy, a commit writes page fragments containing the changed records and the few that must be carried forward to keep reads bounded, and any page is reconstructible from at most N fragments. Above the fragments, a commit rewrites the copy-on-write path up to the new revision root. Block-level COW (ZFS-style) copies a whole page when one byte in it changes; delta-based systems make reads replay ever-growing diff chains. SirixDB pays neither cost. Revision 1000 doesn't store 1000 copies—it stores the current state plus pointers to shared history.

**The result:**
- Storage under the default sliding-snapshot strategy grows with changed and carried-forward records and the height of the rewritten path, never with the size of the data
- Read any page from any revision: O(N) page fragment reads, where N is the configurable snapshot window (default 3)
- No event replay, no log scanning—direct page access

## Bitemporal: Two Kinds of Time

Most databases (if they version at all) track one timeline: when data was written. SirixDB tracks two:

- **Transaction time**: When was this committed? (system-managed)
- **Valid time**: When was this true in the real world? (user-managed)

Why does this matter?

```
January 15: You record "Price = $100, valid from January 1"
January 20: You discover the price was actually $95 on January 1

After correction, you can ask:
  "What did we THINK the price was on Jan 16?"  →  $100 (transaction time)
  "What WAS the price on Jan 1?"                →  $95  (valid time)
```

Both questions have correct, different answers. Without bitemporal support, the correction destroys the audit trail.

## Core Properties

- **Append-only storage**: Data is never overwritten. New revisions write to new locations.
- **Structural sharing**: Unchanged pages and nodes are referenced between revisions via copy-on-write.
- **Snapshot isolation**: Readers see a consistent view; one writer per resource.
- **Embeddable**: a Java library with dependencies managed by Maven or Gradle; the REST server is also available as a fat JAR and Docker image.

## Performance

Historical reads follow persisted page references rather than replaying an event log.
Actual latency depends on the query, cache state, storage and versioning strategy.

See [`BENCHMARKS.md`](docs/BENCHMARKS.md) for workload-specific measurements and
methodology. The [PostgreSQL comparison](docs/COMPARISON_POSTGRES.md) is explicitly
withdrawn as unsound; its throughput, storage and diff ratios are not performance claims.
The [DuckDB comparison](docs/COMPARISON_DUCKDB.md) describes its analytical workloads
and limitations. Measure your own workload before choosing a deployment configuration.

## How Versioning Works

<p align="center">
<img src="images/sirix-revisions.png" alt="Logical page structure of a resource with 3 revisions" width="800"/>
<br/>
<em>Logical page structure of a resource with 3 revisions — read-only transactions (RTX) can open any revision, while a single write transaction (WTX) appends to the latest.</em>
</p>

SirixDB stores data in a persistent tree structure where revisions share unchanged pages and nodes. Traditional databases overwrite data in place and use write-ahead logs for recovery. SirixDB takes a different approach:

### Physical Storage: Append-Only Log

All data is written sequentially to an append-only log. Nothing is ever overwritten.

```
Physical Log (append-only, sequential writes)
┌────────────────────────────────────────────────────────────────────────┐
│ [R1:Root] [R1:P1] [R1:P2] [R2:Root] [R2:P1'] [R3:Root] [R3:P2'] ...    │
└────────────────────────────────────────────────────────────────────────┘
     t=0      t=1     t=2      t=3      t=4       t=5       t=6    → time
```

### Logical Structure: Persistent Trie

Each revision has a root node in a trie. Unchanged pages are shared via references.

```
  [Rev 1]           [Rev 2]         [Rev 3]
     │                 │               │
     ▼                 ▼               ▼
  [Root₁]           [Root₂]         [Root₃]
   │   │             │   │           │   │
   │   └──────────┐  │   └────────┐  │   └─────────┐
   ▼              ▼  ▼            ▼  ▼             ▼
┌──────┐        ┌──────┐        ┌──────┐        ┌──────┐
│  P1  │        │  P2  │        │ P1'  │        │ P2'  │
└──────┘        └──────┘        └──────┘        └──────┘
 Rev 1          Rev 1+2         Rev 2+3          Rev 3
                (shared)        (shared)
```

Rev 2 modified only P1 (writing P1') and still shares P2 with Rev 1; Rev 3 modified only P2 (writing P2') and still shares P1' with Rev 2 — matching the physical log above.

### Page Versioning Strategies

How page versions are stored is configurable per resource:

| Strategy | Page fragments per read | Write cost | Notes |
|---|---|---|---|
| FULL | 1 | full page per change | fastest reads, largest storage |
| INCREMENTAL | up to N−1 diffs | small diffs + periodic full snapshot | write spikes at snapshot points |
| DIFFERENTIAL | 2 | diffs grow between snapshots | bounded reads, uneven writes |
| **SLIDING_SNAPSHOT** (default) | ≤ N (default 3) | small diffs, out-of-window records rescued into the newest fragment | no full-snapshot spikes, best balance |

With the default sliding-snapshot strategy, writes use the [page fragments and copy-on-write paths described above](#the-solution);
unchanged pages are referenced from the new revision, and the old revision remains intact and queryable.
**Read cost**: opening a revision is O(1) by number, O(log R)
by timestamp; each page read combines at most N fragments. The full strategy walkthrough is in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#mvcc--versioning).

## CLI, MCP Server and Embedded Library

The fastest start is the Docker walkthrough in [Time travel in 60 seconds](#time-travel-in-60-seconds).

> **Platform support:** Every pull request is tested on Linux x86-64; the `sirix-core`,
> `sirix-query`, `sirix-kotlin-api` and `sirix-kotlin-cli` tests, without the heavy suites, also
> run on Linux arm64, macOS, and Windows. Linux x86-64 additionally gets published Docker images
> and, in releases after 1.0.0-beta7, native binaries; what is supported where is specified in
> [OPS-101](spec/OPS-operations.md#ops-101--supported-platforms), and known limitations are
> listed in [`docs/KNOWN_LIMITATIONS.md`](docs/KNOWN_LIMITATIONS.md).

### Using the CLI (Native Binaries)

SirixDB provides two CLI tools. Both can be built as instant-startup native binaries; releases up
to 1.0.0-beta7 have no prebuilt downloads:

| Binary | Module | Description |
|--------|--------|-------------|
| `sirix-cli` | sirix-kotlin-cli | Full-featured CLI for database operations |
| `sirix-shell` | sirix-query | Interactive JSONiq/XQuery shell |

Releases after 1.0.0-beta7 attach `sirix-cli`, and the REST server as `sirix-rest-api`, for
Linux x86-64 to the [GitHub release](https://github.com/sirixdb/sirix/releases). They need no JDK:

```bash
sha256sum --check sirix-cli-<version>-linux-x64.tar.gz.sha256
tar -xzf sirix-cli-<version>-linux-x64.tar.gz
sirix-cli-<version>-linux-x64/sirix-cli -h
```

They need a processor with AVX2 and CLMUL (Intel Haswell, AMD Excavator or later). In a virtual
machine set the CPU type to `host` or `Haswell`; if a binary ends with "The current machine does not
support all of the following CPU features", see
[processor and virtual machine](docs/NATIVE_IMAGE.md#processor-and-virtual-machine).

The server archive unpacks the same way. Its binary is the Vert.x launcher, so it takes the
verticle as an argument and then the same configuration file as the fat jar; see the
[REST quickstart](docs/QUICKSTART.md) for that file, the data directory and authentication:

```bash
sirix-rest-api-<version>-linux-x64/sirix-rest-api io.sirix.rest.SirixVerticle -conf sirix-dev-conf.json
```

For other platforms, and for `sirix-shell`, build them with the
[GraalVM toolchain documented here](docs/NATIVE_IMAGE.md#toolchain):

```bash
# Build both CLIs as native binaries
./gradlew :sirix-kotlin-cli:nativeCompile  # produces: sirix-cli
./gradlew :sirix-query:nativeCompile -Pnative.mainClass=io.sirix.query.Main -Pnative.imageName=sirix-shell

# Or run via JAR
./gradlew :sirix-kotlin-cli:run --args="-l /tmp/mydb create"
```

The whole create/update/time-travel loop from the shell (`-l` names the database path):

```bash
sirix-cli -l /tmp/mydb create json -r myresource -d '{"name": "Alice", "role": "admin"}'
sirix-cli -l /tmp/mydb update -r myresource '{"team": "engineering"}' -im as-first-child
sirix-cli -l /tmp/mydb query  -r myresource '$$.name'   # $$ is the document root
sirix-cli -l /tmp/mydb query  -r myresource -rev 1      # query a previous revision
sirix-cli -l /tmp/mydb resource-history myresource
sirix-cli -l /tmp/mydb export history.jsonl             # every revision as text, see docs/EXPORT_IMPORT.md
```

For XML, `update -im replace` and `update` without an insertion mode replace the
addressed node and commit the replacement. An explicit node id that does not exist
is an error in either format.

`sirix-shell` is a JSONiq/XQuery REPL over the same data (`jn:store(...)`, `jn:doc(...)` —
multi-line queries, an empty line executes accumulated input, Control-D or Control-C exits).
An empty submission keeps the session open. A runtime query failure reports an error,
discards that query's pending updates and closes the read transactions that query opened,
then returns to the prompt. Read transactions kept for later queries, and those of queries
that succeeded, stay open. Reads still running after bounded cleanup are named and retain their
transactions until they end. See [QRY-806](spec/QRY-query-execution.md#qry-806--the-release-of-a-failed-query-waits-a-bounded-time)
for the wait bound, shutdown behavior and the `sdb:item-history` exception.
Its terminal presentation adds syntax highlighting, formatted results and a revision
indicator. See the [shell presentation reference](docs/shell-presentation.md) for colour
controls, error reporting, plain-output compatibility and the supported revision/diff inference forms.

Run a query script with `sirix-shell -iqf queries.xq`, or pipe it into
`sirix-shell -iqf -`. Empty lines and lines containing only spaces or tabs separate queries;
repeated separators are skipped, and the final query needs no trailing separator. LF and
CRLF line endings are accepted and joined with LF within each query, preserving indentation;
other characters remain query content. Queries run in order in one session without prompts.
A failed query uses the same failure boundary as the REPL, and later queries still run.
The shell returns status 0 if all queries succeed and -1 if any fails. An unreadable script
reports `I/O Error` and returns -1.

JSONiq array access uses zero-based positions. Negative positions count from the end of
each containing array: `jn:doc('mydb','myresource').numbers[-1].v` reads the last
element's `v` field. A position below minus the array length raises `FORG0006`, including
negative access on an empty array; a nonnegative position at or beyond the length returns
an empty sequence. Indexed queries follow the same rules, including consecutive accesses
such as `.root.numbers[-2][-1]`.

XML imports from constructed nodes preserve element and attribute namespace URIs and local
namespace declarations:

```xquery
xn:store('names', (), <root>
  <item xmlns='urn:a'>a</item>
  <item xmlns='urn:b'>b</item>
  <p:item xmlns:p='urn:a'>alias</p:item>
  <item>plain</item>
</root>)
```

`xn:store($coll, $res, $nodes)` and the sibling `jn:store`, `jn:load` and
`xn:load` functions **add** a resource: they create a database only when it is missing, never drop
an existing one, and never replace a resource in place. A single input uses `$res`, including
singleton sorted or lazy sequences. A free resource name is added beside existing resources. A name
that is already taken raises `SIRIXDBF0006` and writes nothing. Every other resource keeps its
content, revisions and indexes.

To put unrelated content under a name that is taken, use
`jn:replace-resource($coll, $res, $fragment)` / `xn:replace-resource(...)`, or
`jn:replace-resource-from` / `xn:replace-resource-from` for a file or URI source. A replacement
starts a **fresh history**: the old revisions are discarded and the new content becomes revision 1.
It needs the CREATE, MODIFY and DELETE roles and is refused while another session holds the
resource. Atomic publication and crash recovery follow
[TXN-405](spec/TXN-transactions-durability.md#txn-405--atomic-resource-replacement).
Use `jn:import`/`xn:import` below
instead to update a resource while preserving its history, and `jn:drop-resource`/`xn:drop-resource`
to remove one. The full contract is in the
[store, load, replace and drop specification](docs/STORE_LOAD_FUNCTIONS_SPEC.md).

The `$create-new` flag these functions used to take as a fourth argument is gone in 1.0: a call
that still passes it fails with a message naming the replace and drop functions. See the
[migration table](docs/STORE_LOAD_FUNCTIONS_SPEC.md#removed-create-new-and-migration).

`xn:store` and `xn:load` also take an options object in place of the commit message, to choose
the hash kind and the descendant counts of the resources the call creates:
`xn:store('names', 'hashed', <root/>, {"hashType": "ROLLING", "commitMessage": "first"})`. Its
members are `hashType`, `descendantCounts`, `commitMessage` and `commitTimestamp`; an unknown member or an invalid
value is refused before anything is created
([XML creation options](docs/STORE_LOAD_FUNCTIONS_SPEC.md#xml-creation-options)).

Several inputs use new automatic `resourceN` names regardless of `$res`.
Automatic naming skips names already in use, including names claimed by concurrent callers.
With `$res = ()`, `xn:store` uses `resource1` for a single node in a new database and `resource`
in an existing database, so storing a second unnamed single node into the same database is refused
until that resource is dropped; `xn:load` uses automatic names in either case.

For embedded Java/CLI queries, `xn:load` reads XML documents from URI strings, including a sequence of URIs. For example,
`xn:load('names', (), ('file:///tmp/first.xml', 'file:///tmp/second.xml'))` adds
documents to an existing collection, or creates it if absent. Loads acquire every source before
preparing targets or writing, so an unavailable source leaves existing content and revisions
unchanged. A later parsing or write failure can leave earlier imports committed; a load is not
a transaction across resources.

`jn:import($database, $resource, $new-version)` is the JSON counterpart of
`xn:import`: it compares a full new document against the latest stored revision with FMSE,
applies the tree edit, and commits exactly one new revision. A part that occurs exactly once in both versions keeps its node keys, also when it moved or entries were inserted before it, so its history can be followed. In JSON a field name decides first. The
[import identity rules](spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change)
define which nodes are retained and where matching is heuristic.
Earlier revisions remain available. The database and resource must already exist.
JSON accepts serialized content or a JSON item; a stored JSON string item retains its
string value rather than being parsed as serialized content. XML accepts serialized XML
content. Both return the imported document.

```xquery
jn:import('versions', 'orders', '{"orders":[{"id":1,"status":"shipped"}]}')
jn:import('versions', 'orders', {"orders":[{"id":1,"status":"delivered"}]})
xn:import('versions', 'orders', '<orders><order id="1">delivered</order></orders>')
```

Over REST, `jn:load` and `xn:load` also take inline document strings (or sequences of strings),
with the resource and optional metadata arguments described in the
[function contract](docs/STORE_LOAD_FUNCTIONS_SPEC.md#function-inventory). The
[REST query contract](bundles/sirix-rest-api/src/main/resources/openapi.yaml) defines
content restrictions, mutation permissions and error responses. Embedded `jn:load`/`xn:load`
keep URI loading, and embedded `xn:import` and the Java FMSE import services retain file imports.

XML serialization escapes default and prefixed namespace declaration values, attribute values,
and text at output; stored values and query namespace scopes remain decoded. For example, the
stored URI `https://example.test/ns?a=1&b=2` is written as
`xmlns="https://example.test/ns?a=1&amp;b=2"`, so reparsing preserves the URI. Standalone element
query results also carry inherited namespace bindings, including unused and attribute-only
prefixes; nearer declarations take precedence, including default-namespace undeclarations.

When creating a collection from several nodes with `xn:store`, or from a URI sequence with
`xn:load`, the functions import documents concurrently and return successfully only after every
import has committed and closed its write transaction. The query context can then be closed
immediately. Import or stream failures reach
the caller after submitted workers finish; interruption interrupts and drains the workers and
preserves the caller's interrupt flag. Failed creation does not roll back imports that already
committed. These semantics also apply to `BasicXmlDBStore.create(String, Stream<NodeSubtreeParser>)`.

### Using the MCP Server (for AI Agents)

SirixDB ships a native [Model Context Protocol](https://modelcontextprotocol.io) server, so AI
agents (Claude, Cursor, Windsurf, or any MCP client) can talk to it directly. Because every
revision is copy-on-write, agents can label revisions, make **time-travel reads**, and inspect
**structural diffs** before optionally reverting a change. Read-only by default, with access
control, output sanitization, and an audit log.

```bash
./gradlew :sirix-mcp:installDist   # creates build/install/sirix-mcp/bin/sirix-mcp
```

Register that binary in your MCP client with `--database-path /path/to/data` (add
`--read-write` to allow mutations). Full tool reference:
[`docs/MCP_SERVER_DESIGN.md`](docs/MCP_SERVER_DESIGN.md).

### As an Embedded Library

```xml
<dependency>
  <groupId>io.sirix</groupId>
  <artifactId>sirix-core</artifactId>
  <version>1.0.0-beta7</version>
</dependency>
```

```gradle
// Gradle (Kotlin DSL)
implementation("io.sirix:sirix-core:1.0.0-beta7")
```

Start with [Your first program](docs/FIRST_PROGRAM.md): a project for Maven and Gradle with JSON and
XML, one JVM option (`--add-modules=jdk.incubator.vector`), and the dependency `sirix-query` for
queries. In versions after 1.0.0-beta7, `JsonNewVersion.store(session, document)` takes a whole new JSON
document and returns what changed.

**XML works the same way.** This changes one sentence of a law and reads what it said before
([whole program](docs/examples/first-program/src/main/java/LawHistory.java)):

```java
try (var writer = session.beginNodeTrx()) {
  writer.moveTo(sentence);                    // the key of the text node
  writer.setValue("Shops close at 22:00.");
  writer.commit();                            // revision 2
}
try (var reader = session.beginNodeReadOnlyTrx(1)) {
  reader.moveTo(sentence);
  System.out.println(reader.getValue());      // Shops close at 20:00.
}
```

**Version 1.0 cannot erase data from old revisions.** A deleted value stays readable in the revisions
that had it; to remove it from disk you have to drop or replace the whole resource with its history
([Preparing for erasure](docs/ERASURE_PREPARATION.md)).

A second, smaller example needs **JDK 25** and Maven 3.9 or newer. The
[runnable example](docs/examples/embedded/src/main/java/io/sirix/examples/EmbeddedFirstRun.java)
creates an isolated temporary database, commits two revisions and verifies the
original value survives. Its standalone Maven project is in
[`docs/examples/embedded`](docs/examples/embedded); from a fresh checkout run:

```bash
git clone https://github.com/sirixdb/sirix.git
cd sirix
MAVEN_OPTS="--add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED" mvn -f docs/examples/embedded/pom.xml compile exec:java
```

Expected output includes `hello`, then `updated`, then the database path. Dependencies
are resolved from Maven Central. The example uses the published beta7 library; source
builds of this branch use the Brackit release described in
[operations](docs/operations.md#10-known-limitations-and-operational-caveats).

For XML collections, the `sirix-query` module provides
[`BasicXmlDBStore`](bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java).
Its builder's resource settings, including `versioningType(...)`, apply to direct imports and
resources added to collections returned by `create` or `lookup` — through `collection.add(...)`,
`xn:store(...)`, or `xn:load(...)`. Reopening a collection with different store
settings affects future additions; existing resources retain their persisted configuration.
The `numberOfNodesBeforeAutoCommit(...)` threshold applies to direct store imports and query
store/load imports into existing databases. Ordinary `collection.add(...)` calls retain their
unbounded write transactions.

Every `create` of the XML store and of
[`BasicJsonDBStore`](bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java)
creates a new database and refuses a name that is taken, before it reads its input. To replace a
database, call `drop(name)` first; to add a resource to it, call `lookup(name).add(...)`. The
single-argument `create(name)` creates an empty collection. Filesystem failures are reported
separately from a taken name, and a creation that fails leaves its name free
([JAPI-311](spec/JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there)).

JSON imports from a `Path`, through the store or `collection.add(path)`, close the reader they
open on both success and failure. Callers retain ownership of readers they supply directly.

### Query Updates

XML pending-update lists applied through
[`SirixQueryContext`](bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java)
use private writer nodes. Cached revision nodes keep reading their original snapshot,
including during nested or concurrent queries. Collection aliases identify the same node
when database, resource, revision and node key match.

Count-based and scheduled auto-commits cannot publish an XML list partway through
application. Adjacent text nodes are merged and empty text nodes removed after all
operations have run, before publication. `CommitStrategy.AUTO` commits and closes each
affected XML writer after successful application; `EXPLICIT` ends application without
committing. For application failures in either JSON or XML, see the
[`SirixQueryContext.applyUpdates()` cleanup and writer-ownership contract](bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java).
The publication-scope API contract, including rollback-only writer restrictions, is in
[`XmlNodeTrx`](bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeTrx.java).

XQuery `insert nodes` preserves the source sequence order at every insertion position:
`as first into`, `as last into`, plain `into`, `before`, and `after`. For example,
`insert nodes (<a/>, <b/>) as first into $parent` places `<a/>` before `<b/>`, ahead
of the parent's existing children. Copied elements retain local namespace bindings,
including prefix rebinding and default namespace undeclarations on descendants.

XQuery `replace value of node $element with $value` replaces the element's children
with the atomized source text, preserving the element, its attributes and namespace
bindings. An empty value removes all children. XML-illegal characters are rejected
before the replacement is queued. XML pending operations whose targets were already
removed have no effect; their identities still participate in pending-list conflict checks.

JSONiq `insert json $value into $array at position $index` uses zero-based positions
from `0` through the array length; the length appends, including position `0` for an
empty array. Omitting `at position` also appends. A sequence inserted as one array
member retains its internal order.

## Time-Travel Queries

SirixDB extends JSONiq/XQuery (via [Brackit](https://github.com/sirixdb/brackit)) with temporal axis and functions.

### Access by Revision Number or Timestamp

```xquery
(: Open specific revision :)
jn:doc('mydb','myresource', 5)

(: Open by timestamp - returns revision valid at that instant :)
jn:open('mydb','myresource', xs:dateTime('2024-01-15T10:30:00Z'))
```

JSONiq/XQuery timestamp inputs for temporal queries and commits honor explicit timezone
offsets: `2024-01-15T12:30:00+02:00` denotes the same instant as `2024-01-15T10:30:00Z`.
Offsets must be whole minutes from `-14:00` through `+14:00`. Inputs without a timezone
are converted as UTC, independently of the query's implicit timezone.

The query context captures `current-dateTime()` on first use with the JVM's timezone
offset at that instant. `current-date()`, `current-time()`, and `implicit-timezone()`
derive from that same snapshot, which remains stable for the context's lifetime. In `sirix-shell`
each query takes its own snapshot; it follows the system clock, including any clock adjustments.

### Temporal Axis Functions

Navigate a node's history across revisions — `jn:previous`, `jn:next`, `jn:first`, `jn:last`,
`jn:first-existing`, `jn:last-existing`, `jn:past`, `jn:future`, `jn:all-times`. They work on every
stored item, including numbers, strings, booleans and `null` (for example
`jn:previous(jn:doc('mydb','myresource').users[0].age)`). `jn:past`, `jn:future` and `jn:all-times`
yield every revision of their range in which the node exists, also when a revert brought it back
after a removal; see the [specification](docs/TEMPORAL_FUNCTIONS_SPEC.md):

```xquery
(: iterate through all versions of a node :)
for $version in jn:all-times(jn:doc('mydb','myresource').users[0])
return {"rev": sdb:revision($version), "data": $version}
```

### Diff Between Revisions

```xquery
(: Structured diff between any two revisions :)
jn:diff('mydb','myresource', 1, 5)

(: Diff with optional parameters: startNodeKey, maxLevel :)
jn:diff('mydb','myresource', 1, 5, $nodeKey, 3)
```

See the [JSON revision-diff sidecar contract](docs/DISK_FORMAT.md#json-revision-diff-sidecars) for stored change tracking and fallback behavior. On a resource created with node hashes enabled, changed revisions of a node can also be found by comparing `sdb:hash` across `jn:all-times`; hashes are off by default (see [erasure preparation](docs/ERASURE_PREPARATION.md)), and the diff itself reports the same differences either way.

### Bitemporal Queries

Query both time dimensions (see [Bitemporal: Two Kinds of Time](#bitemporal-two-kinds-of-time) above for why this matters).

Configure a JSON resource with valid time paths (also settable via REST query parameters). The JSONiq
and REST store layers create a VALIDTIME interval index and dateTime CAS indexes automatically;
configuration through the core API alone does not create indexes:

```java
var resourceConfig = ResourceConfiguration.newBuilder("employees")
    .validTimePaths("validFrom", "validTo")   // or .useConventionalValidTimePaths()
    .buildPathSummary(true)
    .build();
```

```xquery
(: valid time: records valid at a point in real-world time :)
jn:valid-at('mydb','myresource', xs:dateTime('2024-07-15T12:00:00Z'))

(: true bitemporal: "what records were KNOWN on Jan 20 and VALID on July 15?" :)
jn:open-bitemporal('mydb','myresource',
    xs:dateTime('2024-01-20T10:00:00Z'),   (: transaction time - opens revision :)
    xs:dateTime('2024-07-15T12:00:00Z'))   (: valid time - filters via index :)
```

`jn:open-bitemporal` uses half-open validity (`validFrom <= V < validTo`): a record starting at
`V` is included and a record ending at `V` is excluded. `jn:valid-at` and the explicit two-argument
valid-time index scan retain closed containment.

For lazy key slices, strict endpoint predicates, and obsolete-index handling, see
[Valid-time key slices](docs/VALID_TIME_KEY_SLICES.md).

XML resources have the same two reads. A record is an element child of the document element, and
its bounds are attributes (`@validFrom`) or direct child elements (`validFrom`, without `@`):

```xquery
xn:store('mydb', 'prices',
    <prices><price validFrom="2026-01-01T00:00:00Z" validTo="2026-07-01T00:00:00Z">95</price></prices>,
    {'validFromPath': '@validFrom', 'validToPath': '@validTo'})

xn:valid-at('mydb', 'prices', xs:dateTime('2026-02-01T00:00:00Z'))
xn:open-bitemporal('mydb', 'prices',
    xs:dateTime('2030-01-01T00:00:00Z'),   (: transaction time :)
    xs:dateTime('2026-02-01T00:00:00Z'))   (: valid time :)
```

A path without `@` names a child element, so a JSON configuration moved over unchanged does not
find attributes. XML has no valid-time index yet: both functions scan the records of the revision
([CONF-112](spec/CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource),
[QRY-910](spec/QRY-query-execution.md#qry-910--xml-temporal-functions)).

Revision metadata (`sdb:revision`, `sdb:timestamp`, `sdb:item-history`, author tracking,
commit messages) and optional per-node subtree hashes (`sdb:hash` — change detection)
round out the temporal API.

Node hashes are **off by default**; opt in per resource at creation time:

```java
var resourceConfig = ResourceConfiguration.newBuilder("employees")
    .hashType(HashType.ROLLING)   // default: HashType.NONE
    .build();
```

or with the `hashType` store option, `?hashType=ROLLING` on REST resource creation, or
`--hash-type ROLLING` on the CLI `create` and `create-resource` commands. They buy
`sdb:hash` change detection and the hash-optimized diff route. REST optimistic concurrency does
not need them: `ETag`/`If-Match` carry the hash-independent
[conditional-write token](spec/REST-api.md#rest-204--conditional-write-token-preconditions)
`"<incarnation-hex>.<revision>"` on every resource, whatever its `hashType`, and a node hash is
never a precondition. Hashes cost maintenance on every commit and storage on every
container record. [Descendant counts](docs/ERASURE_PREPARATION.md#descendant-counts) do not depend
on them: a resource stores the number of records below every container by default, and
`descendantCounts(false)`, the `descendantCounts` store option, `?descendantCounts=false` or
`--descendant-counts false` creates one without — refused together with `ROLLING`, whose hashes
require counts. Node hashes also leave a trace: an ancestor's hash depends on its
descendants' values, so a deleted value stays confirmable from the revisions in which it existed —
see [erasure preparation](docs/ERASURE_PREPARATION.md). These hashes do not provide cryptographic
tamper evidence; see the [storage integrity limits](docs/DISK_FORMAT.md#3-integrity). See the
[JSONiq API documentation](https://sirix.io/docs/jsoniq-api.html) for the temporal functions.

## Web Interface

The [live demo](https://demo.sirix.io) offers a browser interface. For a local,
publicly available interface, use the REST examples above or the CLI; no separate
Web GUI repository is required.

## Architecture

### JSON Tree Encoding

SirixDB shreds JSON into a typed node tree where each node has a stable key across revisions:

<p align="center">
<img src="images/sirix-json-tree-encoding.png" alt="How JSON is encoded as a node tree" width="700"/>
<br/>
<em>A JSON document and its internal tree representation — each node carries a stable key (nodeKey) for identity tracking across revisions.</em>
</p>

### Document Storage and Path Summary

When JSON is stored, SirixDB also builds a **path summary** — a compact trie capturing all unique paths in the document. This powers the path and CAS indexes:

<p align="center">
<img src="images/sirix-doc-storage-and-path-summary.png" alt="Document tree and path summary" width="700"/>
<br/>
<em>Left: the document tree. Right: the path summary trie with stable path class records (PCR) used for indexing.</em>
</p>

### On-Device Layout

<p align="center">
<img src="images/sirix-on-device-layout.png" alt="Logical device layout of a resource" width="700"/>
<br/>
<em>Physical layout on disk — data is split across two logical devices (LD₀ for metadata offsets, LD₁ for page data), written sequentially per revision.</em>
</p>

### Storage Model

```
Database (directory)
└── Resource (single JSON or XML document with revision history)
    └── Revisions (numbered 1, 2, 3, ...)
        └── Pages (variable-size blocks containing node data)
```

- **Database**: Directory containing multiple resources
- **Resource**: One logical document with its complete revision history
- **Page**: Unit of I/O and versioning. Variable-size, immutable once written.

### Key Design Decisions

| Aspect | Design | Trade-off |
|--------|--------|-----------|
| Write pattern | Append-only | No in-place updates; simpler recovery; larger storage footprint |
| Consistency | Single writer per resource | No write conflicts; readers never blocked |
| Index updates | Synchronous | Queries always see current indexes |
| Node IDs | Stable across revisions | Enables tracking node identity through time |

### Indexes

The path, CAS and name indexes are updated **synchronously** inside the writing transaction — queries never see a stale index:

- **Path index** — index specific JSON or XML paths for faster navigation. XML indexes cover
  elements, attributes, namespace declarations, and processing instructions.
- **CAS index** (Content-And-Structure) — index values with type awareness; supports equality and
  range predicates. The persisted `unique` flag is metadata only and does not enforce uniqueness.
  XML indexes cover attribute, text, comment, and processing instruction values. Attributes and
  processing instructions use their own paths; text and comments use their parent's path (the
  document path at the root).
- **Name index** — index literal JSON object keys, XML element and attribute expanded names, and
  processing instruction target names. Namespace declarations are excluded.

All three use one canonical [Height-Optimized Trie](docs/ARCHITECTURE.md#hot-height-optimized-trie-index)
representation over off-heap leaf pages. Create an index before inserting nodes or over a populated
resource, including nodes inserted in the current uncommitted transaction; both cover the same
node kinds. A JSON resource can also get name indexes from the call that creates it — the
repeatable `PUT /{database}/{resource}?nameIndex=<field>` parameter
([REST-221](spec/REST-api.md#rest-221--name-indexes-built-by-the-creating-commit)) and the
`nameIndexes` option of `jn:store`, `jn:load` and `jn:replace-resource(-from)`
([JSON name-index option](docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option)) — build one
name index per named field in the same transaction that writes the content, so a name index
requested at creation costs no extra index-only revision.
Initial creation may bulk-build a virgin tree; later insert, update, and delete
operations maintain the affected posting list. The authoritative
[CAS/VALIDTIME posting layout](docs/DISK_FORMAT.md#cas-and-validtime-posting-chunks) describes delta
updates and folded side pages. There is no per-resource backend selector or alternate mutation
route. For PATH and CAS scans, an empty path filter imposes no path restriction; supplied paths
that match no path classes return no nodes.

Like the rest of the engine, indexes are **fully versioned**: opening an index at revision *N*
returns the index state as of *N*—never a later commit's. This is verified across point and range
reads, session close/reopen, and a concurrent pinned-reader-vs-writer (see
`HOTMultiVersionInvariantsTest`).

Sirix XML functions use the `xn:` prefix for `https://sirix.io/xml`, including `xn:doc`,
`xn:store` and `xn:open`. The reserved `xml:` prefix always refers to
`http://www.w3.org/XML/1998/namespace` for attributes such as `xml:lang`, `xml:space` and `xml:id`.
There is no compatibility alias for the former XML function prefix.

Automatic JSON index routing and its fallback rules are documented in
[Runtime revision routing for CAS lookups](docs/RUNTIME_REVISION_CAS.md).

XML NAME indexes match by namespace URI and local name. Different namespaces have separate
postings; prefix aliases share a posting. Selective index definitions, exact lookups, and
include/exclude filters all use this identity. JSON field names remain literal, including colons
or braces in a key.

`xn:scan-name-index($doc, $index, $names)` accepts a sequence of `xs:QName` values. Construct a
namespaced name with `fn:QName('urn:a', 'item')`, or use `xs:QName('a:item')` with prefix `a`
declared. A QName with an empty namespace matches only namespace-free names. Pass `()` to
scan all names covered by the index. With an index covering both namespaces:

```xquery
let $doc := xn:doc('mydb', 'resource1')
let $index := xn:find-name-index($doc, fn:QName('urn:a', 'item'))
return xn:scan-name-index($doc, $index,
    (fn:QName('urn:a', 'item'), fn:QName('urn:b', 'item')))
```

The [NAME key format](docs/HOT_INDEX_SPECIFICATION.md#232-name-hotnamekeyserializerjava)
documents storage compatibility and encoding. Long names remain insertable and lookups stay exact;
[FMT-305](spec/FMT-disk-format.md#fmt-305--hot-routable-key-bound) specifies the stored-key bound
and when reads pay for candidate re-checks.

### Projection indexes (experimental, analytical)

A columnar index type accelerates analytical queries — aggregates, filtered counts,
group-bys, count-distinct — over homogeneous record sets. A **projection index** extracts
declared fields into column-oriented leaves (frame-of-reference numerics, string dictionaries,
presence bitmaps) that the vectorized executor scans with SIMD kernels instead of walking the
document tree. Projections are fully versioned copy-on-write pages like everything else and
served automatically — eligible plain JSONiq queries route through them with no scan function,
both embedded and over REST (behind a fail-closed allowlist gate). Inserts, updates and deletes
are maintained incrementally in the writing commit: only the touched units are rewritten, never
the whole index. Anything a projection cannot serve exactly falls back to the regular pipeline,
so results are always identical with or without the index.

```xquery
(: project (age, active, dept, city) over a record set, then plain JSONiq uses it :)
let $doc := jn:doc('mydb', 'sales.jn')
let $idx := jn:create-projection-index($doc, '/[]',
    ('/[]/age', '/[]/active', '/[]/dept', '/[]/city'),
    ('long', 'boolean', 'string', 'string'))
return {"revision": sdb:commit($doc)}
```

Usage guide, maintenance semantics, REST gate, and current limits:
[`docs/PROJECTION_INDEXES.md`](docs/PROJECTION_INDEXES.md); internals:
[`docs/PROJECTION_INDEX_DEEP_DIVE.md`](docs/PROJECTION_INDEX_DEEP_DIVE.md).

For grouped aggregates at a valid-time point, a covering projection can also back a
[versioned temporal aggregate index](docs/TEMPORAL_AGGREGATE_INDEX.md). That reference owns its
declaration API, maintenance and query fallback rules.

## Correctness & Formal Verification

A versioned storage engine is only useful if old revisions are *exactly* what was written. We take
correctness seriously and treat it as a first-class, reviewable artifact:

- **An invariant catalog** — [`docs/formal-verification.md`](docs/formal-verification.md) states the
  load-bearing invariants of the engine (temporal arithmetic, DeweyID encoding, page-fragment
  reconstruction, checksums, the HOT index) as precise pre/post-conditions, each with a proof sketch
  tight enough to falsify by reading and a pointer to the test that discharges it.
- **Executable verification tests** that fail CI if an invariant breaks — e.g. `DeweyIDEncodingVerificationTest`,
  `ChecksumVerificationTest`, `FragmentCacheVerificationTest`, and the `HOTFormalModelTest` /
  `HOTFormalVerificationTest` model-based suite (a formal model checked against the implementation).
- **Property-based & fuzz testing** — a SQLite-`fuzzcheck`-style random JSON round-trip property test,
  plus a long-running [bitemporal soak stress test](.github/workflows/stress.yml).

The aim isn't Coq-grade proof; it's that every behavioral claim about the storage engine is stated
precisely and guarded by a test.

## Comparison with Alternatives

| Feature | SirixDB | Postgres + Audit | Git + JSON | Event Sourcing | Datomic |
|---------|---------|------------------|------------|----------------|---------|
| Query past state | Direct page access | Scan audit log | Checkout + parse | Replay events | Direct segment access |
| Storage overhead | O(changes) | O(all writes) | O(file × revs) | O(all events) | O(changes) |
| Granularity | Node-level | Row-level | File-level | Event-level | Fact-level |
| Bitemporal | Built-in | Manual | No | Manual | Transaction time only |
| Embeddable | Yes | No | Yes | Varies | Yes (Datomic Local) |
| Query language | JSONiq/XQuery | SQL | None | Varies | Datalog |

## Building from Source

```bash
git clone https://github.com/sirixdb/sirix.git
cd sirix
./gradlew build -x test
```

**Requirements:**
- Java 25+
- Gradle 9.1+ (or use included wrapper)

**JVM option** (required for running): `--add-modules=jdk.incubator.vector`. The
[operations guide](docs/operations.md#2-jvm-options) says where to add it.

**Build native binaries**:

For the CLI build commands, see [Using the CLI (Native Binaries)](#using-the-cli-native-binaries).
For benchmark image builds and their options, see
[`docs/NATIVE_IMAGE.md`](docs/NATIVE_IMAGE.md).

```bash
./gradlew :sirix-rest-api:nativeCompile    # REST API server
```

## Project Structure

```
bundles/
├── sirix-core/          # Core storage engine and versioning
├── sirix-query/         # Brackit JSONiq/XQuery integration + sirix-shell
├── sirix-rest-api/      # Vert.x REST server
├── sirix-kotlin-cli/    # Command-line interface (sirix-cli)
├── sirix-kotlin-api/    # Kotlin coroutine-based API
├── sirix-mcp/           # Model Context Protocol server for AI agents
├── sirix-native/        # libsirix, the JVM-free shared library (C ABI, preview)
├── sirix-examples/      # Runnable usage examples
└── sirix-benchmarks/    # JMH and scale benchmarks
```

## Use Cases

- **Audit trails**: Regulatory requirements for complete data history (finance, healthcare)
- **Document versioning**: Track changes to configuration, contracts, or content
- **Debugging**: Query production state at the time a bug occurred
- **Temporal analytics**: Analyze how data evolved over time windows
- **Undo/restore**: Revert to or query any historical state

## Community

- **[Discord](https://discord.gg/yC33wVpv7t)** — Quick questions and chat
- **[Forum](https://sirix.discourse.group/)** — Discussions and support
- **[GitHub Issues](https://github.com/sirixdb/sirix/issues)** — Bug reports and feature requests

## Contributing

Contributions welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines, and please review our [Code of Conduct](CODE_OF_CONDUCT.md).

For security vulnerabilities, see [SECURITY.md](SECURITY.md).

## Contributors

SirixDB is maintained by Johannes Lichtenberger and the open source community.

The project originated from Treetank, a university research project by Dr. Marc Kramis, Dr. Sebastian Graf and many students.

<!-- ALL-CONTRIBUTORS-LIST:START - Do not remove or modify this section -->
<!-- prettier-ignore-start -->
<!-- markdownlint-disable -->
<table>
  <tr>
    <td align="center"><a href="https://github.com/yiss"><img src="https://avatars1.githubusercontent.com/u/12660796?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Ilias YAHIA</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=yiss" title="Code">💻</a></td>
    <td align="center"><img src="https://avatars1.githubusercontent.com/u/24469472?v=4?s=100" width="100px;" alt=""/><br /><sub><b>BirokratskaZila</b></sub><br /><a href="https://github.com/sirixdb/sirix/commits?author=BirokratskaZila" title="Documentation">📖</a></td>
    <td align="center"><a href="https://mrbuggysan.github.io/"><img src="https://avatars0.githubusercontent.com/u/9119360?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Andrei Buiza</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=MrBuggySan" title="Code">💻</a></td>
    <td align="center"><img src="https://avatars0.githubusercontent.com/u/11942950?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Bondar Dmytro</b></sub><br /><a href="https://github.com/sirixdb/sirix/commits?author=Loniks" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/santoshkumarkannur"><img src="https://avatars3.githubusercontent.com/u/56201023?v=4?s=100" width="100px;" alt=""/><br /><sub><b>santoshkumarkannur</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=santoshkumarkannur" title="Documentation">📖</a></td>
    <td align="center"><a href="https://github.com/LarsEckart"><img src="https://avatars1.githubusercontent.com/u/4414802?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Lars Eckart</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=LarsEckart" title="Code">💻</a></td>
    <td align="center"><a href="http://www.hackingpalace.net"><img src="https://avatars1.githubusercontent.com/u/6793260?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Jayadeep K M</b></sub></a><br /><a href="#projectManagement-kmjayadeep" title="Project Management">📆</a></td>
  </tr>
  <tr>
    <td align="center"><img src="https://avatars0.githubusercontent.com/u/318225?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Keith Kim</b></sub><br /><a href="#design-karmakaze" title="Design">🎨</a></td>
    <td align="center"><a href="https://github.com/theodesp"><img src="https://avatars0.githubusercontent.com/u/328805?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Theofanis Despoudis</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=theodesp" title="Documentation">📖</a></td>
    <td align="center"><a href="https://github.com/Mrexsp"><img src="https://avatars3.githubusercontent.com/u/23698645?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Mario Iglesias Alarcón</b></sub></a><br /><a href="#design-Mrexsp" title="Design">🎨</a></td>
    <td align="center"><a href="https://twitter.com/_anmonteiro"><img src="https://avatars2.githubusercontent.com/u/661909?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Antonio Nuno Monteiro</b></sub></a><br /><a href="#projectManagement-anmonteiro" title="Project Management">📆</a></td>
    <td align="center"><img src="https://avatars1.githubusercontent.com/u/50185337?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Fulton Browne</b></sub><br /><a href="https://github.com/sirixdb/sirix/commits?author=FultonBrowne" title="Documentation">📖</a></td>
    <td align="center"><a href="https://twitter.com/felixrabe"><img src="https://avatars3.githubusercontent.com/u/400795?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Felix Rabe</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=felixrabe" title="Documentation">📖</a></td>
    <td align="center"><a href="https://twitter.com/ELWillis10"><img src="https://avatars3.githubusercontent.com/u/182492?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Ethan Willis</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=ethanwillis" title="Documentation">📖</a></td>
  </tr>
  <tr>
    <td align="center"><a href="https://github.com/bark"><img src="https://avatars1.githubusercontent.com/u/223964?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Erik Axelsson</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=bark" title="Code">💻</a></td>
    <td align="center"><img src="https://avatars1.githubusercontent.com/u/976915?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Sérgio Batista</b></sub><br /><a href="https://github.com/sirixdb/sirix/commits?author=batista" title="Documentation">📖</a></td>
    <td align="center"><a href="https://github.com/chaensel"><img src="https://avatars2.githubusercontent.com/u/2786041?v=4?s=100" width="100px;" alt=""/><br /><sub><b>chaensel</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=chaensel" title="Documentation">📖</a></td>
    <td align="center"><a href="https://github.com/balajiv113"><img src="https://avatars1.githubusercontent.com/u/13016475?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Balaji Vijayakumar</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=balajiv113" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/FernandaCG"><img src="https://avatars3.githubusercontent.com/u/28972973?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Fernanda Campos</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=FernandaCG" title="Code">💻</a></td>
    <td align="center"><img src="https://avatars3.githubusercontent.com/u/29514264?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Joel Lau</b></sub><br /><a href="https://github.com/sirixdb/sirix/commits?author=JoelLau" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/add09"><img src="https://avatars3.githubusercontent.com/u/38160880?v=4?s=100" width="100px;" alt=""/><br /><sub><b>add09</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=add09" title="Code">💻</a></td>
  </tr>
  <tr>
    <td align="center"><a href="https://github.com/EmilGedda"><img src="https://avatars2.githubusercontent.com/u/4695818?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Emil Gedda</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=EmilGedda" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/arohlen"><img src="https://avatars1.githubusercontent.com/u/49123208?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Andreas Rohlén</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=arohlen" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/marcinbieleckiLLL"><img src="https://avatars3.githubusercontent.com/u/26444765?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Marcin Bielecki</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=marcinbieleckiLLL" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/ManfredNentwig"><img src="https://avatars1.githubusercontent.com/u/164948?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Manfred Nentwig</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=ManfredNentwig" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/Raj-Datta-Manohar"><img src="https://avatars0.githubusercontent.com/u/25588557?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Raj</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=Raj-Datta-Manohar" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/mosheduminer"><img src="https://avatars.githubusercontent.com/u/47164590?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Moshe Uminer</b></sub></a><br /><a href="https://github.com/sirixdb/sirix/commits?author=mosheduminer" title="Code">💻</a></td>
  </tr>
</table>

<!-- markdownlint-restore -->
<!-- prettier-ignore-end -->

<!-- ALL-CONTRIBUTORS-LIST:END -->

## Sponsors

Support SirixDB development on [Open Collective](https://opencollective.com/sirixdb/).

## License

[BSD 3-Clause License](LICENSE)
