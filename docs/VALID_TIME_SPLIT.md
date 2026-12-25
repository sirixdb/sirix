# Change a record for a part of its valid time

Alice lived in Berlin from January to July. Now you learn that she was in Munich from March to June.
That is one fact, but it needs three records: Berlin, Munich, Berlin again. A **valid-time split**
does this in one step, and in one new revision:

| | Before | After |
| --- | --- | --- |
| January to March | Berlin | Berlin |
| March to June | Berlin | **Munich** |
| June to July | Berlin | Berlin |

The other operation, a **delete**, removes the record for the given time and keeps the rest. SQL calls
the two `UPDATE` and `DELETE … FOR PORTION OF`.

They exist for JSON and XML, in queries, in Java and over REST, and do the same everywhere:

| | JSON | XML |
| --- | --- | --- |
| Query | `jn:update-valid-time-portion`, `jn:delete-valid-time-portion` | `xn:update-valid-time-portion`, `xn:delete-valid-time-portion` |
| Java | `ValidTimeSplit.update`, `ValidTimeSplit.delete` | the same |
| REST | `POST /{database}/{resource}/valid-time/split` | the same |

Every example on this page is run by a test of this repository, in the order in which it stands here.
The [specification](../spec/VTP-valid-time-split.md) decides every detail that this page leaves out.

## Before you start

The resource has to know where its records keep the two bounds. You say so when you create it; the
examples below do. A record is

- in JSON an object in an array, with the bounds as two of its members;
- in XML an element below the document element, with the bounds as two attributes (`@validFrom`,
  recommended) or as two child elements (`validFrom`).

A bound is an instant such as `2026-03-01T00:00:00Z`. The start belongs to the record, the end does not. A
missing bound means that the record is valid without a start or without an end.

## JSON, in a query

```xquery
jn:store('crm', 'customers',
  '[{"id":"alice","city":"Berlin","validFrom":"2026-01-01T00:00:00Z","validTo":"2026-07-01T00:00:00Z"},
    {"id":"bob","city":"Hamburg","validFrom":"2026-01-01T00:00:00Z"}]',
  {"validFromPath": "validFrom", "validToPath": "validTo"})
```

Select the records, name the range, and say what changes:

```xquery
let $alice := for $r in jn:doc('crm','customers')[] where $r.id eq 'alice' return $r
return jn:update-valid-time-portion($alice, '2026-03-01T00:00:00Z', '2026-06-01T00:00:00Z',
                                    [{"op": "replace", "path": "/city", "value": "Munich"}])
```

The answer says which record became which pieces. The piece that changed keeps the node key, so the
history of the record goes on there; the others are new records:

```json
{"operation": "update", "baseRevision": 1, "revision": 2, "committed": true,
 "selected": 1, "affected": 1, "created": 2, "deleted": 0,
 "records": [
   {"nodeKey": 2, "from": "2026-01-01T00:00:00Z", "to": "2026-07-01T00:00:00Z",
    "portion": {"from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
    "pieces": [
      {"role": "leading", "nodeKey": 11, "from": "2026-01-01T00:00:00Z", "to": "2026-03-01T00:00:00Z"},
      {"role": "changed", "nodeKey": 2, "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
      {"role": "trailing", "nodeKey": 16, "from": "2026-06-01T00:00:00Z", "to": "2026-07-01T00:00:00Z"}]}]}
```

```xquery
for $r in jn:doc('crm','customers')[] return $r
```

```json
{"id":"alice","city":"Berlin","validFrom":"2026-01-01T00:00:00Z","validTo":"2026-03-01T00:00:00Z"}
{"id":"alice","city":"Munich","validFrom":"2026-03-01T00:00:00Z","validTo":"2026-06-01T00:00:00Z"}
{"id":"alice","city":"Berlin","validFrom":"2026-06-01T00:00:00Z","validTo":"2026-07-01T00:00:00Z"}
{"id":"bob","city":"Hamburg","validFrom":"2026-01-01T00:00:00Z"}
```

Bob leaves in October. `()` stands for no start or no end:

```xquery
let $bob := for $r in jn:doc('crm','customers')[] where $r.id eq 'bob' return $r
return jn:delete-valid-time-portion($bob, '2026-10-01T00:00:00Z', ()).affected
```

```json
1
```

## XML, in a query

```xquery
xn:store('people', 'customers',
  <customers>
    <customer id="alice" validFrom="2026-01-01T00:00:00Z" validTo="2026-07-01T00:00:00Z"><city>Berlin</city></customer>
  </customers>,
  {"validFromPath": "@validFrom", "validToPath": "@validTo"})
```

The patch has the same form. Its paths are steps from the record, without a slash in front: `city`,
`address/city` or `@status`.

```xquery
let $alice := for $r in xn:doc('people','customers')/customers/customer where $r/@id eq 'alice' return $r
return xn:update-valid-time-portion($alice, '2026-03-01T00:00:00Z', '2026-06-01T00:00:00Z',
                                    [{"op": "replace", "path": "city", "value": "Munich"}]).revision
```

```json
2
```

```xquery
for $r in xn:doc('people','customers')/customers/customer
return concat($r/city, ' from ', substring($r/@validFrom, 1, 10), ' to ', substring($r/@validTo, 1, 10), ';')
```

```json
Berlin from 2026-01-01 to 2026-03-01;
Munich from 2026-03-01 to 2026-06-01;
Berlin from 2026-06-01 to 2026-07-01;
```

## Reading at the instant of a split

`valid-at` counts the end of a record as part of it, `open-bitemporal` does not. So at the first of March
`valid-at` gives you two pieces and `open-bitemporal` one. **Use `open-bitemporal` if you want exactly
one answer.**

```xquery
for $r in jn:valid-at('crm', 'customers', xs:dateTime('2026-03-01T00:00:00Z'))
where $r.id eq 'alice' order by $r.validFrom return $r.city
```

```json
"Berlin" "Munich"
```

```xquery
for $r in jn:open-bitemporal('crm', 'customers', xs:dateTime('2099-01-01T00:00:00Z'),
                             xs:dateTime('2026-03-01T00:00:00Z'))
where $r.id eq 'alice' return $r.city
```

```json
"Munich"
```

The first time given to `open-bitemporal` is the transaction time: what the database knew then. A time in the
future means the newest revision. `xn:valid-at` and `xn:open-bitemporal` do the same for XML.

The old revision still says what you knew before the split:

```xquery
for $r in jn:doc('crm','customers', 1)[] return $r.city
```

```json
"Berlin" "Hamburg"
```

## Java

The method takes a write transaction without pending changes and the node keys of the records. It does
not commit; that is up to you. The patch can be compiled once and used many times.

```java
var portion = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
var patch = ValidTimeSplitPatch.forJson("[{\"op\": \"replace\", \"path\": \"/city\", \"value\": \"Munich\"}]");

try (var database = Databases.openJsonDatabase(path);
    var session = database.beginResourceSession("customers");
    var wtx = session.beginNodeTrx()) {
  wtx.moveToDocumentRoot();
  wtx.moveToFirstChild(); // the array
  wtx.moveToFirstChild(); // its first record
  long[] nodeKeys = {wtx.getNodeKey()};

  var result = ValidTimeSplit.update(wtx, nodeKeys, 0, nodeKeys.length, portion, patch);
  wtx.commit();
  System.out.println(result.toJson());
}
```

For XML the patch comes from `forXml` and the database from `openXmlDatabase`:

```java
var untilJune = ValidTimeRange.parse(null, "2026-06-01T00:00:00Z");

try (var database = Databases.openXmlDatabase(path);
    var session = database.beginResourceSession("customers");
    var wtx = session.beginNodeTrx()) {
  wtx.moveToDocumentRoot();
  wtx.moveToFirstChild(); // the document element
  wtx.moveToFirstChild(); // its first record
  long[] nodeKeys = {wtx.getNodeKey()};

  ValidTimeSplit.delete(wtx, nodeKeys, 0, nodeKeys.length, untilJune);
  wtx.commit();
}
```

If a call throws after it changed something, the transaction can only be rolled back. A split is never
half done, neither for later reads nor on disk.

## REST

These calls work against a server without authentication, such as the one of the
[quickstart](QUICKSTART.md). With authentication, an update needs the role `modify` and a delete the role
`delete`.

```bash
curl -s -X PUT 'http://localhost:9443/crm/customers?validFromPath=validFrom&validToPath=validTo' \
  -H 'Content-Type: application/json' \
  -d '[{"id":"alice","city":"Berlin","validFrom":"2026-01-01T00:00:00Z","validTo":"2026-07-01T00:00:00Z"}]'
```

```json
[{"id":"alice","city":"Berlin","validFrom":"2026-01-01T00:00:00Z","validTo":"2026-07-01T00:00:00Z"}]
```

The route wants node keys. A query finds them:

```bash
curl -s -X POST http://localhost:9443/ -H 'Content-Type: application/json' \
  -d '{"query": "for $r in jn:doc(\"crm\",\"customers\")[] where $r.id eq \"alice\" return sdb:nodekey($r)"}'
```

```json
{"rest": [2]}
```

`from`, `to` and `nodeKeys` are always required; `null` stands for no start or no end. A `delete` has no `patch`.

```bash
curl -s -X POST http://localhost:9443/crm/customers/valid-time/split \
  -H 'Content-Type: application/json' \
  -d '{"operation": "update", "nodeKeys": [2],
       "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z",
       "patch": [{"op": "replace", "path": "/city", "value": "Munich"}],
       "commitMessage": "late report of a move"}'
```

```json
{"operation": "update", "baseRevision": 1, "revision": 2, "committed": true,
 "selected": 1, "affected": 1, "created": 2, "deleted": 0,
 "records": [
   {"nodeKey": 2, "from": "2026-01-01T00:00:00Z", "to": "2026-07-01T00:00:00Z",
    "portion": {"from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
    "pieces": [
      {"role": "leading", "nodeKey": 7, "from": "2026-01-01T00:00:00Z", "to": "2026-03-01T00:00:00Z"},
      {"role": "changed", "nodeKey": 2, "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
      {"role": "trailing", "nodeKey": 12, "from": "2026-06-01T00:00:00Z", "to": "2026-07-01T00:00:00Z"}]}]}
```

If others write to the same resource, send the `ETag` of your last read as `If-Match`. The server then answers
412 and changes nothing if one of the named records changed since:

```bash
ETAG=$(curl -s -D - -o /dev/null http://localhost:9443/crm/customers | tr -d '\r' | sed -n 's/^etag: //Ip')
curl -s -X POST http://localhost:9443/crm/customers/valid-time/split \
  -H 'Content-Type: application/json' -H "If-Match: $ETAG" \
  -d '{"operation": "delete", "nodeKeys": [2], "from": "2026-05-01T00:00:00Z", "to": null}'
```

```json
{"operation": "delete", "baseRevision": 2, "revision": 3, "committed": true,
 "selected": 1, "affected": 1, "created": 1, "deleted": 1,
 "records": [
   {"nodeKey": 2, "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z",
    "portion": {"from": "2026-05-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
    "pieces": [
      {"role": "leading", "nodeKey": 17, "from": "2026-03-01T00:00:00Z", "to": "2026-05-01T00:00:00Z"}]}]}
```

A delete ends the record, so what is left of it has a new node key, as you see here.

For an XML resource only the paths in the patch differ. Creating a resource with `PUT` ignores the two valid-time
parameters for XML so far; create it with a query:

```bash
curl -s -X POST http://localhost:9443/ -H 'Content-Type: application/json' \
  -d '{"query": "xn:store(\"people\", \"customers\", <customers><customer id=\"alice\" validFrom=\"2026-01-01T00:00:00Z\" validTo=\"2026-07-01T00:00:00Z\"><city>Berlin</city></customer></customers>, {\"validFromPath\": \"@validFrom\", \"validToPath\": \"@validTo\"})"}' \
  -o /dev/null
curl -s -X POST http://localhost:9443/people/customers/valid-time/split \
  -H 'Content-Type: application/json' \
  -d '{"operation": "update", "nodeKeys": [2],
       "from": "2026-06-01T00:00:00Z", "to": null,
       "patch": [{"op": "replace", "path": "city", "value": "Munich"}]}'
```

```json
{"operation": "update", "baseRevision": 1, "revision": 2, "committed": true,
 "selected": 1, "affected": 1, "created": 1, "deleted": 0,
 "records": [
   {"nodeKey": 2, "from": "2026-01-01T00:00:00Z", "to": "2026-07-01T00:00:00Z",
    "portion": {"from": "2026-06-01T00:00:00Z", "to": "2026-07-01T00:00:00Z"},
    "pieces": [
      {"role": "leading", "nodeKey": 8, "from": "2026-01-01T00:00:00Z", "to": "2026-06-01T00:00:00Z"},
      {"role": "changed", "nodeKey": 2, "from": "2026-06-01T00:00:00Z", "to": "2026-07-01T00:00:00Z"}]}]}
```

## The patch

An array of operations, applied in order to every record that is split.

| `op` | Needs | Meaning |
| --- | --- | --- |
| `replace` | `path`, `value` | give something that exists another value |
| `add` | `path`, `value` | the same, and create it at the end of its parent if it does not exist |
| `remove` | `path` | remove something that exists |
| `test` | `path`, `value` | refuse the split if the value is another one |

- **JSON:** `path` is a JSON Pointer through members of objects, such as `/address/city`. A value is any
  JSON. Elements of arrays cannot be named; replace the whole array.
- **XML:** `path` is a list of steps, such as `address/city` or `address/@zip`; a name in a namespace is
  written `Q{uri}name`. A value is a string, and an element that gets one may hold nothing but text.
- The bounds cannot be patched. The range of the call decides them.

## Good to know

- **One call, one revision.** Name all records in one call. In a query a second split of the same resource
  is refused, so a loop over the records does not work, and neither does an update next to a split.
- **Records outside the range** are not touched. If none is affected, there is no new revision and
  `committed` is `false`.
- **Records that changed since your query read them** are refused, not overwritten.
- **Explicit commit.** A query context with explicit commit leaves the split in the open write transaction
  until you commit it. If you never do, the XML store drops it when it closes, while the JSON store commits it.
- **XML has no valid-time index yet.** `xn:valid-at` and `xn:open-bitemporal` read all records of the
  revision; JSON resources that a query or the REST API created have such an index.

## Errors

Nothing of a refused call is ever committed. Queries raise the code, Java throws a `ValidTimeSplitException` with it, and
REST puts it in front of the message:

| Code | Meaning | REST |
| --- | --- | --- |
| `VTP0001` | the range is empty: its end is not after its start | 400 |
| `VTP0002` | a bound of the range is not an instant with an offset | 400 |
| `VTP0003` | a bound stored in a record is not valid, or the record has neither bound | 422 |
| `VTP0004` | a node is not a record, or contains another selected one | 422 |
| `VTP0005` | the resource has no valid-time paths | 422 |
| `VTP0006` | the patch is malformed or names a bound | 400 |
| `VTP0007` | an operation of the patch does not apply to a record | 422 |
| `VTP0008` | the transaction has pending changes, or the query cannot give the split a revision of its own | 409 |
