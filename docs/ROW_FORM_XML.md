# The row form for XML: design

The row form of document pages ([ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md), [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md),
[FMT-260 to FMT-278](../spec/FMT-disk-format.md#fmt-260--row-page)) was built for JSON. This document says what it needs for XML, for stored
node hashes and for stored DeweyIDs (*labels* below). It decides nothing by itself: what is accepted here goes into the specification before code.

**State:** part 1 is the answer for the freeze of 10 January 2027.

## 1. What must be described now

**No byte of a JSON page and no byte of a shape of JSON changes.** Everything that XML, hashes and labels need fits into values that
a reader of today refuses: seven record kinds in a shape, two flags of the page header, one kind of listed value. The version byte, the order
of the existing fields, the row words, the columns and the shape-table page stay as they are.

So the freeze does not force a decision about XML: if nothing of this is in 1.0, a later release can add it under one `incompat` bit
([FMT-403](../spec/FMT-disk-format.md#fmt-403--compatibility-after-10)), and JSON pages keep their form. What is worth doing before the freeze in
any case is to **reserve the values by name** ([FMT-269](../spec/FMT-disk-format.md#fmt-269--room-left-in-the-row-form)), so that nobody takes them for something else. If a 1.0 writer
emits them, [FMT-404](../spec/FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure) wants them specified in full instead.

### The list

| # | Value | Where | Rule that changes | Effect on JSON bytes |
|---|---|---|---|---|
| 1 | page kind 22 is allowed for the document index of an XML resource | page | FMT-260 | none |
| 2 | record kinds `1` element, `2` attribute, `3` text, `7` processing instruction, `8` comment, `9` document root, `13` namespace | shape | FMT-261, FMT-266, FMT-268 rule for known kinds | none: kinds are refused today |
| 3 | the fields of these kinds in a stored shape, [below](#fields-of-the-xml-kinds-in-a-shape) | shape | FMT-266 | none |
| 4 | the division of XML records into rows | page | FMT-261, one rule for elements beside rules 1 to 7 | none: the rule names kind 1 only |
| 5 | value classes 3 to 7, 10 and 12 for kinds 2, 3, 7 and 8 | shape | FMT-263, FMT-266 | none: no new class |
| 6 | the path of a text or comment for the division into columns | page | FMT-262 *Columns* | none: both kinds have no path of their own |
| 7 | listed value `7`: the key of an attribute or namespace | page | FMT-262 *Listed values* | none: codes 0 to 6 are in use, 7 is refused |
| 8 | header flag `0x10`: the page has labels, and the section behind it | page | FMT-261 (one rule), FMT-262, FMT-268, FMT-269 | none without labels. With labels a JSON page is in the slotted form today |
| 9 | header flag `0x20`: the page has hashes, and the section behind it | page | FMT-262, FMT-268, FMT-269 | none without hashes. With hashes a JSON page is in the slotted form today |
| 10 | limits: what keeps the slotted form | choice | FMT-265 | the row *XML data, DeweyIDs or stored node hashes* gets shorter |

Header flags `0x40` and `0x80`, header bits 8 to 15 and 46 to 63, value classes 0 and 17 to 255, and all flags of a shape-table page stay free.

**The shape table does not learn of labels or hashes.** A shape is the same in a resource with and without them (points 8 and 9 say why), so neither
needs a field in a shape, a flag in the table or a setting. This is the part that could not have been repaired later without a second form
of the table, and it is not needed.

### Fields of the XML kinds in a shape

A record of a shape is a byte for the kind and then, as today, the fields that the kind has, in this order. New fields are in bold.

| Field | Bytes | Kinds |
|---|---|---|
| value class | 1 | 2, 3, 7, 8 |
| parent | varint | all but 9, not for the first record |
| right sibling, left sibling | varint each | 1, 3, 7, 8, not for the first record |
| first child, last child | varint each | 1, 9 |
| name key | signed varint | 1, 2, 7, 13: the key of the local name |
| path node key | signed varint | 1, 2, 7, 13 |
| child count | varint | 1, 9 |
| descendant count | varint | 1, 9 |
| **prefix key, URI key** | signed varint each | 1, 2, 7, 13 |
| **number of namespaces, number of attributes** | varint each | 1 |
| **key of each namespace, then of each attribute** | varint each | 1, in the order of the element; a link like the others: 1 listed, otherwise the zigzag form of the distance plus 2 |

An attribute and a namespace have a parent and no siblings: their link lanes say *none* when they are the root of a row.
A processing instruction has no children; a record that says otherwise is not one that the writer gives, and its page keeps the slotted form.
The order of attributes and of namespaces is the order of this list, which is the order of the element record.

### Listed value 7

The list of a page has one entry for each *listed* of a shape and each of its rows. An element can have several listed attributes, so a page can have
several entries with the same u16 (slot times 8 plus 7). They stand one after the other in the order of the element, namespaces first. All other
keys still ascend strictly. The limit of 7,168 entries becomes 16,383, which is what the 14 bits of the count hold; a page with more keeps the slotted form.

### Labels: flag `0x10`

A label (DeweyID) is a list of numbers, the *divisions*. Loading a document gives the children of a node the divisions s + 1, 2s + 1, 3s + 1 … behind those of the
node, where s is the sibling distance of the resource, 16 if nobody chose another. So the label of a record follows from the label of the root of its row.

*Derived label.* Let s be the *step* of the page. In a row, the first child of a record P has the label of P and s + 1 behind it; the first attribute has the label of P, 1 and s + 1;
the first namespace that of P, 0 and s + 1. Every further child, attribute or namespace of P in the row has the label of the one in front of it with s added to the last division.
A record with the parent of the root has the label of the last such record in front of it with s added to the last division.

*One more rule for rows.* On a page with labels, a record whose label is not the derived one starts a row. So every label is either derived
or that of a root, and no shape has to know a label.

*Section*, directly behind the listed values (and in front of the text width):

| Field | Bytes | Meaning |
|---|---|---|
| step | varint | s, even, 2 to 2^31 - 2 |
| number of prefixes | u16 | D, 1 to R |
| width of an offset | 1 | as in a dictionary of texts (FMT-262) |
| offsets | lane, D + 1 values | the same |
| prefixes | bytes | the encoded labels without their last division, in the order of first use |
| last divisions | descriptor | as a number column (FMT-262): base, divisor, width |
| words | lane, R values | for each row the number of its prefix, and above it the code of the last division |

A document root has the empty label and a removed marker has none; the word of their row is 0. A label that is not the encoded form of its divisions, or whose
prefix does not end at a whole byte (a division of 270,549,119 or more in front of the last), keeps the page in the slotted form.

### Hashes: flag `0x20`

A hash is stored for the kinds whose record stores one: 24, 25, 31, 52 and 53 in JSON, 1, 9 and 13 in XML ([TXN-909](../spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers)). A text, a number, an attribute and every
other leaf derives its hash from its fields when it is asked for, as today.

*Section*, behind the labels if there are any: 8 bytes for each record of the page that stores a hash, for each of the T shapes in turn, for its rows in row order,
within a row in the order of the shape. Its length follows from the shapes and the rows. The place of a hash is an addition and a multiplication, like that of a value.

The flag is set exactly when a hash of the page is not 0. Without the flag every stored hash is 0, which is what a resource without hashes has in its records.

### If it does not get into 1.0

Reserve by name in FMT-269, with a refusal that says the purpose: header flags `0x10` (labels) and `0x20` (hashes), listed value `7`, and the seven record kinds in a shape.
Ten values, no layout. That is all the freeze needs.
