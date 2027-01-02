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
| Column flags | none | `0x01`: a present cell without a value. `0x02`: for XML, a number whose text is not its plain form, for example ` 3 `, `007` or `1.50`. `0x04` on a double column: for XML the values were cast to `xs:double`. |

`0x02` is the one new meaning. For JSON it says that a number was cut to a long or rounded to a double. XML never
stores such a number, so the bit would be unused there. Without it an index could not tell `1.50` from `1.5`,
and a query that prints or groups by the field would have to read the document for every number. The bit is
already carried in row groups, open tails, chunk batches and flag summaries.

## What main gets wrong

[ProjectionIndexXmlRowsTest](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIndexXmlRowsTest.java)
compares every revision with the rows computed from the document alone. These cases are wrong at
622ca44054 and at 38159d7d4f, and need a repair of their own; none of them touches a stored byte:

- a date in another form fails the edit;
- an element inserted in a field leaves the old text, and a comment takes the value away;
- a rename or move that keeps a path class leaves wrong cells or fails the edit;
- an index cannot be created before the document has a record;
- records inside records are refused;
- an edit behind rows that an armed load has built fails the commit.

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
