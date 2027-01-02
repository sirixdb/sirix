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

They are a line of their own from 622ca44054, each one built and tested without the ones after it, and none of them
holds a new function. The branch `claude/projection-indexes-xml-dtjdvs` joins them by a merge.

**The format**

| Commit | Content |
|---|---|
| d5bd9524c6 | FMT-312 (column flags `0x02` and `0x04`, row keys and order labels of XML) and TXN-916 with the tests of these rules: `XmlProjectionFormatTest`, `XmlNumberTextTest` and the cases of `ProjectionIndexXmlRowsTest`. It also corrects how a number is read from an XML text, because that decides which flags and values are written: `1d` and `0x1p3` are no numbers, `-0` and whole numbers beyond 2^53 are in no long column. |
| c674d04850 | FMT-312, one detail that the first text left out: a dateTime that ends in `Z` sets `0x01` and `0x04`, as for JSON. Text and tests only; the bytes written are the same. It stands after the repairs below and the histories, and needs the first commit only. |

**Repairs of faults that main has today**, one commit each. They build on the format commit, in this order.

| Commit | Fault |
|---|---|
| cf35dfd506 | A date in another form failed the edit. |
| 4c3ce2b840 | An element or a comment inserted in a field did not reach the index. |
| 3395c49d77 | A rename or a move that keeps a path class failed the edit or left a cell absent. |
| a76dfe903a | An index could not be created on a document without records. |
| 384c2f15fb | A record inside a record failed the creation or had no row. |
| e9412d10a9 | An edit of a record already built by an armed load failed the commit. |

fcbcfd86e0 adds the random histories that compare every revision with its document; it holds no change of code.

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

The table follows with the last counts.

## Proof

| What | How |
|---|---|
| Rows of every revision | `XmlProjectionHistoryTest`: random edits; each index after each commit against the document and an index built fresh |
| Queries | `XmlProjectionQueryTest`: 325 queries on thirteen resources with and without an index, also with a parallel chain |
| Queries over histories | `XmlProjectionQueryHistoryTest`: random indexes, edits and queries; each answer against the same query on the document |
| Updates | `XmlProjectionUpdateQueryTest`: updates whose targets the index finds, against the same update without an index |
| A killed process | `XmlProjectionCrashRecoveryTest`: a writer killed while it commits; every revision left, and the commits after the recovery |
