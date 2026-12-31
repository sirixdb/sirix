# Your first program

A Java program that stores a document, changes it, shows what changed, and asks what was known on an
earlier day. You need JDK 25. You do not need Docker or a server: SirixDB runs inside your program.

## Run it

Copy the folder [`docs/examples/first-program`](examples/first-program) and start it:

```bash
git clone --depth 1 https://github.com/sirixdb/sirix.git
cp -r sirix/docs/examples/first-program my-program
cd my-program
mvn -q compile exec:exec     # with Maven
./gradlew -q run             # or with Gradle, which the folder brings
```

The JVM prints a few warnings first. They are harmless: one is about the Vector API, which Java still
calls incubating, the others about `sun.misc.Unsafe` in a library for checksums and, with some versions of
Maven, in Maven itself. Then you see:

```text
What changed between revision 1 and 3:
{"database":"shop","resource":"orders","old-revision":1,"new-revision":3,"diffs":[{"update":{"nodeKey":4,"path":"/[0]/price","type":"number","value":95}},{"update":{"nodeKey":5,"path":"/[0]/status","type":"string","value":"shipped"}}]}

The price in each revision:
{"revision":1,"price":100} {"revision":2,"price":95} {"revision":3,"price":95}

The price on 10 January
  as we knew it before the correction: 100
  as we know it now:                   95

The database is in /tmp/order-history8431071808430178268
```

Version 1.0.0-beta7 ends with one more line, `# [StorageProfile] dump called: …`. It means nothing; later
versions do not print it.

If you see `release version 25 not supported` or `SirixDB needs JDK 25`, set `JAVA_HOME` to the folder
of a JDK 25.

## The words

| Word | Meaning |
|---|---|
| Database | A folder on disk. |
| Resource | One JSON or XML document in a database, with its whole history. |
| Revision | The state of a resource after one commit. The first is 1. A commit never changes an older one. |
| Node key | The number of a value inside a document. A changed value keeps its key, so its history can be followed. |

## The steps

All of them are in [`OrderHistory.java`](examples/first-program/src/main/java/OrderHistory.java).

1. **Store.** `Databases.createJsonDatabase` creates the folder. `createResource` creates the document.
   A write transaction inserts the JSON text and commits revision 1.
2. **Change.** `replace json value of jn:doc('shop','orders')[0].price with 95` commits revision 2.
   Queries and updates are written in [JSONiq](https://www.jsoniq.org/).
3. **See what changed.** `jn:diff('shop','orders',1,3)` returns the difference of two revisions as JSON.
4. **Follow one field.** `jn:all-times(...)` returns the same value in each revision.
5. **Ask with both dates.** A price can be true from January on and still reach the database in March.
   `jn:open-bitemporal` takes two moments: when we knew it, and which day we ask about. The resource must
   know the two fields that hold the period; `validTimePaths("validFrom", "validTo")` names them when it
   is created.

## You have the whole new document

Often another program hands you the new version, and you want to know what is different. After
1.0.0-beta7 this is one call, without a query:

```java
// session: a JSON resource that holds {"id":1,"price":100,"status":"paid"}
String changes = JsonNewVersion.store(session, "{\"id\":1,\"price\":95,\"status\":\"shipped\"}");
```

It commits the text as the next revision and returns the difference in the format of step 3:

```text
{"database":"shop","resource":"orders","old-revision":1,"new-revision":2,"diffs":[{"update":{"nodeKey":3,"path":"/price","type":"number","value":95}},{"update":{"nodeKey":4,"path":"/status","type":"string","value":"shipped"}}]}
```

A field that keeps its name and its type keeps its history. The
[import identity rules](../spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change)
determine which array elements retain their history. A field that moved to another
place in its object is reported as `delete` and `insert`. If you know what to change, an update as in
step 2 is cheaper: this call reads both documents completely.

## XML

The same with a law of two sentences. One sentence changes, and the program reads what the law said
before ([`LawHistory.java`](examples/first-program/src/main/java/LawHistory.java)):

```bash
mvn -q compile exec:exec -Dexample=LawHistory     # or: ./gradlew -q run -Pexample=LawHistory
```

```text
Revision 1, 2026-12-29T05:41:51.287Z: Shops close at 20:00.
Revision 2, 2026-12-29T05:41:51.406Z: Shops close at 22:00.

At 2026-12-29T05:41:51.351122993Z the law said: Shops close at 20:00.

The database is in /tmp/law-history909469117536944906/laws
```

[`LawInForce.java`](examples/first-program/src/main/java/LawInForce.java) adds the difference and both
dates for XML. It needs a version after 1.0.0-beta7.

## In your own project

Two things, and nothing else:

1. **The dependency.** `io.sirix:sirix-query`. For 1.0.0-beta7 add `io.sirix:sirix-core` with the same
   version; later versions bring it along. A program that asks no queries needs `sirix-core` only.
2. **One JVM option when the program starts:** `--add-modules=jdk.incubator.vector`. Without it the first
   call that opens a database fails; after 1.0.0-beta7 the error names the option and where to put it.
   `--enable-native-access=ALL-UNNAMED` is recommended and removes a warning. There are no others.
   [Where to put them](operations.md#2-jvm-options) lists Maven, Gradle and test runs.

## Good to know

- **White space between XML elements is content.** Versions after 1.0.0-beta7 keep it, so in an indented
  document the first child of an element is often a line break. Look for the element you want, or load
  without such texts: `XmlShredder.dropWhitespaceOnlyText(reader)`. [What is kept](XML_FIDELITY.md) has
  the whole list.
- **Version 1.0 cannot erase data from old revisions.** Deleting a value creates a new revision without
  it; the old revisions keep it. To remove it from disk you have to drop or replace the whole resource, and
  its history goes with it. If you store personal data, read
  [Preparing for erasure](ERASURE_PREPARATION.md) before you create a resource.
- 1.0 is not released. Until then a new beta can need a new database.
- One process opens a database at a time, and a resource has one writer at a time. Readers do not wait
  for it.

## Where to go next

- [Time-travel queries](../README.md#time-travel-queries): dates, revisions, differences.
- [REST quickstart](QUICKSTART.md): the same over HTTP.
- [Transactions in Java](AGENT_QUICKSTART.md#jvm-explicit-transaction-ownership): the calls without a
  query language, and how to go back to an older revision.
- [A stranger's first hour](FIRST_HOUR.md): how this page came about, and what is still open.
