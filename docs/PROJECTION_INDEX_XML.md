# What XML needs in projection indexes

State of 2 January 2027, before the disk format of 1.0 is fixed on 10 January. The rules are
[TXN-916](../spec/TXN-transactions-durability.md#txn-916--rows-and-cells-of-an-xml-projection) (rows and
cells) and [FMT-312](../spec/FMT-disk-format.md#fmt-312--column-flags-row-keys-and-labels-of-an-xml-projection) (stored bytes).

## Answer for the freeze

**No stored byte has to change its form.** An XML projection uses the definition, metadata, row group,
order label, fence, locator and dictionary bytes that JSON uses. Six things must be described now, because
they decide which of the existing bytes are written. FMT-312 describes them.

| Stored | Change of form | What is described now |
|---|---|---|
| Index definition | none | It holds the database type and each path step with its axis, namespace URI, prefix and local name. It is the authority on names. |
| Path texts in the projection's metadata | none | They carry the prefix and not the URI, so no reader may compare XML paths by them. |
| Column kinds | none | XML uses string (local, global, segment), long, double, boolean, dateTime and date. Kind 4, a set of strings, is free for repeated fields later: a new declaration would use it, no byte would change. |
| Row keys | none | The node key of the record element. |
| Order labels | none | A record inside a record has a label that begins with the outer one. The shorter label sorts first. |
| Column flags | none | `0x01`: a present cell without a value. `0x02`: for XML, a number whose text is not its plain form, for example ` 3 `, `007` or `1.50`. `0x04` on a double column: for XML the values were cast to `xs:double`. On a dateTime column `0x01` and `0x04` mean what they mean for JSON. |

`0x02` is the one new meaning. For JSON it says that a number was cut to a long or rounded to a double. XML never
stores such a number, so the bit would be unused there. Without it an index could not tell `1.50` from `1.5`,
and a query that prints or groups by the field would have to read the document for every number. The bit is
already carried in row groups, open tails, chunk batches and flag summaries.

## The commits that main needs before the freeze

The branch `claude/xml-projection-format-and-repairs` holds them for main, made again on top of the joined repairs at
38159d7d4f, each one tested without the ones after it. None of them holds a new function. This branch has the
same commits as a line of their own from 622ca44054, joined by a merge.

**The format**

| Here | For main | Content |
|---|---|---|
| d5bd9524c6 | 22e4636589 | FMT-312 (column flags `0x02` and `0x04`, row keys and order labels of XML) and TXN-916 with the tests of these rules: `XmlProjectionFormatTest`, `XmlNumberTextTest` and the cases of `ProjectionIndexXmlRowsTest`. It also corrects how a number is read from an XML text, because that decides which flags and values are written: `1d` and `0x1p3` are no numbers, `-0` and whole numbers beyond 2^53 are in no long column. |
| c674d04850 | c6a0ab5100 | FMT-312, one detail that the first text left out: a dateTime that ends in `Z` sets `0x01` and `0x04`, as for JSON. Text and tests only; the bytes written are the same. Its tests need the first commit and the repair of dates. |

**Repairs of faults that main has today**, one commit each. They build on the format commit, in this order.

| Here | For main | Fault |
|---|---|---|
| cf35dfd506 | 061672064e | A date in another form failed the edit. |
| 4c3ce2b840 | 8f5e4e29d9 | An element or a comment inserted in a field did not reach the index. |
| 3395c49d77 | 6dbdbc2d8d | A rename or a move that keeps a path class failed the edit or left a cell absent. |
| a76dfe903a | ff5efc00f3 | An index could not be created on a document without records. |
| 384c2f15fb | 90bedc5338 | A record inside a record failed the creation or had no row. |
| e9412d10a9 | 181ddb4557 | An edit of a record already built by an armed load failed the commit. |

fcbcfd86e0 adds the random histories that compare every revision with its document; it holds no change of code.

The joined repairs touch the same places, so merging this branch into them needs work by hand. One point is not seen from the
conflicts alone: there an XML writer asks `validateStructuralChange` before it counts a move or a rename, and the
listener refused during a load. The last repair in the column "For main" lets the edit through and gives the index up.

## What works

Each line is a case of
[ProjectionIndexXmlRowsTest](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIndexXmlRowsTest.java).
It runs once with the index created after the load and once with the index armed before the load, and
compares every revision with the rows computed from the document alone. The last column says what main did
at 622ca44054.

| What | Case | Before |
|---|---|---|
| Create after the load, load with the index armed | all | worked |
| Change a text or an attribute | `SET_TEXT`, `SET_ATTRIBUTE` | worked |
| Insert, remove an attribute, a field, a record | `INSERT_*`, `REMOVE_*` | worked |
| Move a record, a field, a record in or out | `MOVE_*` | worked |
| Rename a field element | `RENAME_FIELD` | worked |
| Rename an attribute to a field name | `RENAME_ATTRIBUTE` | wrong: the cell stayed absent |
| Rename one of several records, or an element to the record name | `RENAME_FROM_RECORD`, `RENAME_TO_RECORD` | worked |
| Rename the only record, or an element above the records | `RENAME_ONLY_RECORD`, `RENAME_ANCESTOR` | failed the edit |
| Replace a subtree | `REPLACE_SUBTREE` | worked |
| Texts that merge when the element between them goes | `TEXTS_THAT_MERGE` | worked |
| An element inserted in a field | `CHILD_IN_FIELD` | wrong: the old text stayed |
| A comment in a field | `COMMENT_IN_FIELD` | the cell was left without a value |
| Repeated field, field with children, empty field | `REPEATED_FIELD`, `FIELD_WITH_CHILDREN`, `EMPTY_FIELD` | worked |
| White space around a number | `SPACE_AROUND_NUMBER` | value right, the text was not marked |
| Not a number (`1d`, `0x1p3`) | `NOT_A_NUMBER` | wrong: taken as 1 and 8 |
| `-0` in a long column | `NEGATIVE_ZERO` | wrong: taken as 0 |
| More than 2^53 | `BEYOND_DOUBLE` | kept the exact long, but the document compares as double |
| A date in another form | `DATE_IN_ANOTHER_FORM` | failed the edit |
| Create without any record | `NO_RECORD_YET` | failed the creation |
| Records inside records | `NESTED_RECORDS` | failed the creation or the load |
| An edit that puts a record inside another | `NEST_A_RECORD` | wrong: the inner row was missing |
| Older revisions | every case | worked |
| Revert and truncation | `revertAndTruncationKeepTheIndexOfTheRevision` | worked |
| Several indexes at once | `severalIndexesAtOnce` | worked |
| Namespaces | `namespacesAreComparedByUri` | worked |

[XmlProjectionHistoryTest](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlProjectionHistoryTest.java)
runs random histories of edits under every versioning type, and compares every index after every commit with the
document and with an index built fresh. Before the changes 266 of 400 such histories were right for `/rs/r` and 117 of
400 for `//r`; now all are.

One case stops an index: an edit, in the same transaction as an armed load, of a record whose row the load has
already built. The commit succeeds, the index is marked unavailable, and queries read the document until it is
dropped and created again.

## Creating and finding

`xn:create-projection-index`, `xn:find-projection-index` and `xn:drop-projection-index` take the arguments of
the `jn:` functions ([QRY-911](../spec/QRY-query-execution.md#qry-911--creating-finding-and-dropping-an-xml-projection-index)).
The prefix is `xn:` and not `xml:`, because XML reserves that prefix; all XML functions have it.

```xquery
declare namespace o = "urn:orders";
let $doc := xn:doc('shop', 'orders')
let $index := xn:create-projection-index($doc, '/o:orders/o:order',
    ('/o:orders/o:order/@id', '/o:orders/o:order/o:total'), ('long', 'double'))
return sdb:commit($doc)
```

To build the index during the load, give `BasicXmlDBStore.create` a `ProjectionSpec`. REST, the command line and MCP
have no calls of their own for projection indexes, for JSON either: they run these functions as queries, with the
rights of a write.

## Which rows exist, and what a cell holds

One row for each element that the record path selects, in document order; a record inside a record has its own
row. Fields are attributes and elements below the record.

| The field | Cell |
|---|---|
| is missing | absent |
| is empty | present, with the empty text; not a number |
| is repeated | present without a value; the query reads the document |
| has child elements or mixed content | present without a value |
| contains comments or processing instructions | they do not count |
| has white space around a number | the number is there; its text comes from the document |
| has a namespace | URI and local name decide, the prefix does not |
| cannot be read as the declared type | present without a value; never an error |

With nested records the field of the outer record does not include the field of the inner one: for `//r` the field
`//r/n` is the child `n` of that record alone.

## What the document answers for untyped values

Measured on documents without an index. These are the answers an index has to give.

| Expression | Answer |
|---|---|
| `@id = 2` | compares as `xs:double`; ` 2 ` is equal |
| `@id = '2'` | compares the text; ` 2 ` is not equal |
| `s > 5` with the text `x` in one record | error FORG0001 |
| `@id eq '2'` | compares the text |
| `@id eq 2` | no match. XQuery asks for a type error here; the query engine gives none, and the index follows the engine |
| `s = 5` with several `s` | true when one of them is equal |
| `sum`, `avg`, `min`, `max` | as `xs:double`; error FORG0001 for a text that is no number |
| `order by @id` | by text: 1, 10, 2 |
| `group by`, `distinct-values` | by text |
| `data(@id)` | the text, unchanged |

## Queries that read the index

The rule is [QRY-912](../spec/QRY-query-execution.md#qry-912--xml-queries-answered-from-a-projection-index): the same
answer or the same error as without an index, and in every doubtful case the document.

The compiler looks for a path or a loop over the records of an index (`XmlProjectionStage`), writes the part that reads
them as a query over JSON-like rows, and hands that query to the detection and the kernels that JSON queries use. So
filters, aggregates, groups, sorting with a limit and reading a few fields have one implementation. The original
expression stays in the plan. `XmlProjectionReader` decides at run time, from the flags of the columns in the revision
that is read, whether the index can answer; if not, the original expression is evaluated.

What is read from the document although an index is there:

- a record path that is not written as the index declares it, for example `//r` with an index on `/rs/r`;
- a comparison, sum or sort on a column in which any cell is present without a value (FMT-312, `0x01`);
- a use of the text of a number column in which any text is not the plain form (`0x02`), for example grouping by `007`.
  The filters on such a whole-number column are read from the document too, although the value would do;
- sums of whole numbers that could exceed 2^53, because the document adds doubles;
- a sort with a limit when a selected record has no sort key;
- a query in a transaction that is open for writing.

`or` and `not` in a filter are answered from the index for a count, and for the other aggregates of a whole-number
column, when every compared column holds whole numbers. That is what the scan code takes today. Every other query with
such a filter reads the document.

A fault while reading an index is logged, and the query reads the document.

A plan costs work of its own, so the compiler makes one only where it can be of use. When the query names the resource
by literals, it first looks whether the revision has a projection index, as the optimizer for JSON does. A compiled
query that is kept and run again after the index was created therefore reads the document until it is compiled again.
For a document that comes from outside the query, such as an external variable, the plan is always made.

## Cost

Counted with callgrind for one query, load or commit, in a JVM with one compiler thread and the first compiler only, after
as many runs again that are not counted. The times of a shared machine would say nothing. `D` stands for
`xn:doc('db','r')`; the resource has 2,000 records. Page reads are those of the first query after the resource was
opened.

| Query, 2,000 records | Instructions | with the index | Allocated bytes | with the index | Page reads, cold | with the index |
|---|---:|---:|---:|---:|---:|---:|
| `count(D/rs/r[? s > 500 and n = "n3"])` | 177,353,097 | 2,881,826 | 6,832,664 | 212,884 | 26 | 10 |
| `sum(for $r in D/rs/r where $r/@id > 100 return $r/s)` | 198,137,594 | 3,765,784 | 7,509,920 | 249,661 | 30 | 10 |
| group by `n` with `count` and `sum(s)` | 335,799,386 | 5,575,710 | 12,802,496 | 216,888 | 26 | 10 |
| three fields of each record with `s > 500` | 305,601,527 | 40,375,243 | 12,057,727 | 2,334,018 | 30 | 9 |
| the five records with the largest `s` | 177,323,242 | 4,901,703 | 5,781,784 | 199,881 | 30 | 26 |
| `D/rs/r[? @id = 77]/t` | 78,386,204 | 2,664,365 | 2,934,409 | 161,224 | 30 | 16 |
| `avg(D/rs/r/d)` | 145,282,332 | 1,737,783 | 5,141,066 | 95,035 | 26 | 9 |

Three fields of each record cost the most with the index too, because the query builds an element for each record.

The same work on main and on this branch:

| Work | main | this branch | Difference |
|---|---:|---:|---:|
| JSON: filter and count | 1,287,368 | 1,289,272 | +0.15 % |
| JSON: filter and sum | 1,341,926 | 1,343,968 | +0.15 % |
| JSON: group by | 4,089,750 | 4,088,582 | -0.03 % |
| JSON: fields of each record | 102,485,564 | 102,507,425 | +0.02 % |
| JSON: sort with a limit | 4,170,021 | 4,171,407 | +0.03 % |
| JSON: load with an index | 146,523,313 | 146,199,467 | -0.22 % |
| JSON: update and commit with an index | 67,424,286 | 67,509,928 | +0.13 % |
| JSON: create an index | 459,635,060 | 460,599,968 | +0.21 % |
| XML without an index: load | 297,804,502 | 298,551,561 | +0.25 % |
| XML without an index: update and commit | 55,713,688 | 55,821,086 | +0.19 % |
| XML without an index: filter and count | 177,087,853 | 177,353,097 | +0.15 % |
| XML without an index: filter and sum | 197,545,764 | 198,137,594 | +0.30 % |
| XML without an index: group by | 335,440,438 | 335,799,386 | +0.11 % |
| XML without an index: fields of each record | 304,556,828 | 305,601,527 | +0.34 % |
| XML without an index: sort with a limit | 176,722,779 | 177,323,242 | +0.34 % |
| XML without an index: one record | 78,363,295 | 78,386,204 | +0.03 % |
| XML without an index: average | 145,095,474 | 145,282,332 | +0.13 % |

The same build gives counts up to 0.6 % apart for loads and up to 0.3 % for queries, and two hours later 0.7 % more for
the same query on main. So only counts taken side by side are compared. The JSON sort was counted again that way after
the scans had learned to sort doubles. The XML queries without an index ran
40 times (the filter 120, the query for one record 400), so the shorter ones hold some of the JVM's own compilation: over 40
runs the query for one record was 0.54 % apart too. To look for an index when a query is compiled takes 50,000
instructions.

## Proof

| What | How |
|---|---|
| Rows of every revision | `XmlProjectionHistoryTest`: random edits; each index after each commit against the document and an index built fresh |
| Queries | `XmlProjectionQueryTest`: 397 queries on 14 resources with and without an index, also with a parallel chain |
| Queries over histories | `XmlProjectionQueryHistoryTest`: random indexes, edits and queries; each answer against the same query on the document |
| Updates | `XmlProjectionUpdateQueryTest`: updates whose targets the index finds, against the same update without an index |
| A killed process | `XmlProjectionCrashRecoveryTest`: a writer killed while it commits; every revision left, and the commits after the recovery |
| Places that are split again and again | `XmlProjectionCrowdedPlaceTest`: order labels that are written again shorter, also for records inside records |
| Planted faults | the next section |

### Planted faults

PIT changed one operation at a time in the new and changed lines, and the tests named above had to notice.

| Code | Planted | Noticed |
|---|---:|---:|
| Fields and number texts (`XmlProjectionFields`, `XmlNumberText`) | 208 | 198 |
| `ProjectionIndexRowExtractor`, changed lines | 33 | 32 |
| `ProjectionBulkLoad`, changed lines | 31 | 25 |
| `ProjectionIndexChangeListener`, changed lines | 109 | 70 |
| `XmlProjectionStage` | 467 | 410 |
| `XmlRowTranslation` | 158 | 147 |
| `XmlGroupRows` | 54 | 52 |
| `XmlProjectionReader` | 154 | 137 |

The ones that were not noticed were read one by one. They fall into these groups:

- a limit moved by one where no value lies on it, for example a node key compared with 0;
- the query is left to the document or to a later way of its plan, so the answer stays right and costs more;
- a second check behind a first one: the kernels refuse a column of the wrong kind or with a missing value themselves;
- bookkeeping that no answer shows: messages, counters, the release of retired executors.

Where a fault could have changed a row or an answer, a test was added and the fault planted again by hand. That gave the
tests for records put into an earlier record during a load, for order labels written again shorter, for a field inside
another field, and for `//` below a record whose only field of that name lies in the record inside it. In all of them
the code was right. The counts above are from before these tests.

`SirixVectorizedExecutor` is too large for PIT, so 12 faults were planted in its changed lines by hand and 9 were
noticed. Of the other three, one is a second check and one a value that nothing reads. The third showed a real fault:
sorting a field as a double with a limit never used the index. That is repaired.
