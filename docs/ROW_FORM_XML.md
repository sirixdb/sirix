# The row form for XML: design

The row form of document pages ([ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md), [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md),
[FMT-260 to FMT-278](../spec/FMT-disk-format.md#fmt-260--row-page)) was built for JSON. This document says what it needs for XML, for stored
node hashes and for stored DeweyIDs (*labels* below), and [what that costs](#6-what-it-costs). The rules are in the specification; the reasons and the counts are here.

**State on 2 January 2027:** rows of XML are written, read, changed and kept over revisions on this branch, and the rows of both, XML and JSON, hold node hashes and labels.
This branch is a new function, so it is merged after the freeze of 10 January 2027 and after a full week of searching that finds no new lost or
wrong data. What the freeze needs of it is [a part of its own](#the-format-part). Parts 1, 4 and 5 were written before the code, and their sizes are estimates that were made with the encoder of that day. Part 6 counts what was built. Nothing here was timed.

In short:

- XML, labels and hashes fit without a changed byte of a JSON page or of the shape table.
- Labels are what matters most: every XML resource that a *query* creates has them, and the row form of JSON keeps such a resource slotted. In rows they
  cost 0.1 to 0.4 bytes a node in place of 3.7 to 7.1.
- No read of XML is slower than in main, and a commit of one changed record takes fewer instructions than in main and 59 to 96 % of the bytes of the slotted form ([part 6](#6-what-it-costs)).
- Rows save 31 % for DBLP-like records, and 27 to 53 % for records, plays and a fact book when labels are stored. **Without labels they save
  next to nothing for documents of text**, because rows keep a text as it is and the slotted form of XML compresses it. Bit 0 of a text
  descriptor, which is reserved already, would change that: 21 % less for the plays instead of 2 %.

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
| 4 | the division of XML records into rows, [part 3](#3-how-an-xml-record-becomes-a-row) | page | FMT-261, one rule for elements beside rules 1 to 7, and kind 9 in the rule of the document root | none: the rule names kinds 1 and 9 only |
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
keys still ascend strictly. The limit of 7,168 entries becomes 15,168: a page has at most 8,000 namespaces and attributes together, and one with more keeps the slotted form.

### Labels: flag `0x10`

A label (DeweyID) is a list of numbers, the *divisions*. Loading a document gives the children of a node the divisions s + 1, 2s + 1, 3s + 1 … behind those of the
node, where s is the sibling distance of the resource, 16 if nobody chose another. So the label of a record follows from the label of the root of its row.

*Derived label.* Let s be the *step* of the page. In a row, the first child of a record P has the label of P and s + 1 behind it; the first attribute has the label of P, 1 and s + 1;
the first namespace that of P, 0 and s + 1. Every further child, attribute or namespace of P in the row has the label of the one in front of it with s added to the last division.
A record with the parent of the root has the label of the last such record in front of it with s added to the last division.

*One more rule for rows.* On a page with labels, a record whose label is not the derived one starts a row. So every label is either derived
or that of a root, and no shape has to know a label.

The section stands behind the listed values: the step, the different labels of the roots without their last division, and for each row the number of its prefix and the code of its last division.
A text, comment, attribute or processing instruction of more than 1,023 bytes is in an overflow page as a whole and has no row. Its label is listed at the end of the section as it is: slot, length, bytes.
Without that list one long text would keep its page in the slotted form, and pages of articles have one nearly everywhere.
Its fields are in [FMT-262](../spec/FMT-disk-format.md#fmt-262--body-of-a-row-page), *Labels*. A label with a division of 270,549,119 or more, which ends within a byte, keeps the page in the slotted form.

### Hashes: flag `0x20`

A hash is stored for the kinds whose record stores one: 24, 25, 31, 52 and 53 in JSON, 1, 9 and 13 in XML ([TXN-909](../spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers)). A text, a number, an attribute and every
other leaf derives its hash from its fields when it is asked for, as today.

*Section*, behind the labels if there are any: 8 bytes for each record of the page that stores a hash, for each of the T shapes in turn, for its rows in row order,
within a row in the order of the shape. Its length follows from the shapes and the rows. The place of a hash is an addition and a multiplication, like that of a value.

The flag is set exactly when a hash of the page is not 0. Without the flag every stored hash is 0, which is what a resource without hashes has in its records.

### The format part

What has to be in main before 10 January 2027 is ten reserved values, by name and without a layout: header flags `0x10` (labels) and `0x20` (hashes), listed value `7`, and the
record kinds `1`, `2`, `3`, `7`, `8`, `9` and `13` in a shape. A 1.0 reader refuses each and says what it is for ([FMT-269](../spec/FMT-disk-format.md#fmt-269--room-left-in-the-row-form)).

| Commit | What it has | Who merges it |
|---|---|---|
| `468fa46f` *spec: reserve the values for XML, labels and hashes in the row form by name (FMT-269)* | the ten values in FMT-269, their refusals, and the tests of both | the branch of the row form for JSON, where it was made |

Main had no row form at all on 2 January 2027 (`622ca440`), so the ten values reach it together with FMT-260 to FMT-269 of that branch.

It holds no code of XML rows. Nothing else of this branch is needed for the freeze: no JSON page and no shape of JSON has another byte because of it. On this branch FMT-269 reserves only the flag of the labels,
because the seven kinds, the listed value and the flag of the hashes are in use here. So that text of FMT-269 must not go to main before the rows of XML do.

Repairs of faults that main has today: none so far. The one wrong read that the histories found, keys of listed attributes, was in the reader of XML rows, which main does not have.

## 2. What is neutral and what is bound to JSON

Counted in `io.sirix.page.row` before the work (45 files, 13,347 lines): seven classes named a record kind at all. *Before* is the state of the
branch for JSON, *for XML* what this branch did to it. No class was copied for XML.

| Part | Before | For XML |
|---|---|---|
| envelope, checksums, references (`RowPageImage`) | neutral | nothing |
| shape table, appender, credits, loader, page kind 23 | neutral: a shape is longs | `ShapeCodec` and `ShapeReader` write and read the new fields, by the bits of the kind |
| shape in memory (`ShapeEntry`, 4 longs a record) | neutral; 32 bits of the last long are free | the free bits say where the further fields of a record are, behind the records of its shape. A JSON shape has none |
| row words, gaps, revisions, listed values | neutral | listed value 7 |
| columns, packed columns, dictionaries | neutral: (path, class) | the path of a text is that of its parent |
| value classes | neutral | the text classes, for kinds 2, 3, 7, 8 |
| description of a kind (`RowRecordKinds`) | **the one table**, JSON kinds only | seven more entries, three more bits: only a parent; a qualified name; lists of attributes and namespaces |
| slotted image to records and back (`RowRecords`) | **JSON order of fields** | XML has another order of the same fields: the order becomes a part of the description |
| division into rows (`RowSplitter`) | the root by kind | the rule for elements |
| opener, fragments, merge, frame of row pages (`RowPageOpener`, `RowPage`) | neutral | sections for labels and hashes, only if the flag is set |
| cursor on a row (`RowRecord`) | neutral: link, count, name, path, text | prefix, URI, n-th attribute, label, hash |
| runs of a whole page (`RowLanes`) | one test for a named array | nothing |
| choice of the form (`RowFormChoice`) | neutral, but for hashes and labels | the two conditions go |
| writer (`NodeStorageEngineWriter`) | `documentPageForms` for JSON databases only | for both |
| cursor of the transaction | `JsonNodeReadOnlyTrxImpl` binds 13 node views to a row, `AbstractNodeReadOnlyTrx` is shared | the XML cursor does the same with 7 views. A stored hash is read from the row without a view |
| 13 node views in `node/json` | each has its own `bindRow`, `copyRow`, `referToRow` | the 7 views of `node/xml` have them too |
| scans and aggregates over regions | JSON paths | nobody asks them for XML |

So nearly all of it was shared as it stood. What had to be taken apart was `RowRecords` (order of the fields), `RowSplitter` (which kind starts a row)
and the two conditions of the choice; new are the 7 views of XML, the further fields of a shape (`ShapeExtension`) and the sections for labels and hashes.

## 3. How an XML record becomes a row

**A record** is an element with more than one child, with all that lies behind it in document order up to the next one: its attributes and
namespaces, its texts, the elements with at most one child (its *fields*) and their texts.

*Rule for elements.* An element starts a row if it has more than one child, or if four elements of the row in front of it have its path node key. The rules that
hold for JSON stay: a gap, a change of a revision, and a record whose parent is neither in the row nor that of its root start one as well.

It was chosen by counts, for the DBLP-like records and the plays of Shakespeare; bytes of pages and shape table against slotted pages:

| An element starts a row … | DBLP-like | plays, texts coded (see part 5) |
|---|---|---|
| always | 86.0 % | 88.6 % |
| if its path was in the row before | 73.7 % | 86.4 % |
| if it is that of the root of the row again | 100.0 % | - |
| with more than one child, or 1 of its path in front | 73.6 % | 84.1 % |
| the same with 2 | 70.0 % | 80.4 % |
| **the same with 4** | **68.8 %** | **79.4 %** |
| the same with 8 | 68.5 % | 81.5 % |
| only with more than one child, and its path was in the row before | 92.0 % | - |

| In the document | In the row |
|---|---|
| qualified name | three name keys in the shape: prefix, local name, URI, and the path node key. Equal names cost a row nothing |
| attribute, namespace | a record of its own as today, with a value and without siblings. The element lists their keys in its shape, in its order; the keys are at the same distance in every row, so they cost a row nothing |
| text, comment | a record with a value. Its column is that of the path of its parent if the parent is in the row, and the column of path 0 otherwise. The path is not stored: it follows from the shape |
| text between elements (`\n` and blanks), kept by default | the same. It is its parent's column, which has few different texts, so a code of 0 to 2 bits. The DBLP-like store has 241,000 of them |
| mixed content | texts and elements in turn, in the row of the paragraph. Hardly two paragraphs have one shape, so such a page keeps the slotted form unless it pays for its shapes |
| processing instruction | a record with a name and a value |
| empty element | a record with a child count of 0 and no links |
| date, time, number | a text that is a date or a time has its class as in JSON, and a column of whole numbers is packed. Both give back the exact text, which is checked when the page is written |
| text above the limit of a record | the record lies in an overflow page as today; the row page names it |
| document without repeated elements | the rows share no shape, the page does not pay for its shapes, and stays slotted ([FMT-265](../spec/FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits)) |

What keeps the slotted form: a text compressed with FSST under a page without its table, a processing instruction with a child, and a text record written in the general
form because it almost reaches the limit of 1,023 bytes (6 pages of 52 in XMark, 1 of 526 in the plays).

## 4. Hashes and labels

Which XML resources have them, from the code:

| Created by | Node hashes | Labels |
|---|---|---|
| `ResourceConfiguration` without settings, `XmlShredder` | none | no |
| REST, `PUT` and `POST` of a document | none, a parameter asks for them | no, a parameter asks for them |
| REST, a query | none | **yes** (`AbstractGetHandler`) |
| CLI `create` | none, an option asks for them | no, and there is no option |
| CLI `query`, query functions (`BasicXmlDBStore`) | none | **yes**, unless `-DstoreDeweyIds=false` |
| JSON, all of these | none | no; REST queries **yes** |

So hashes are rare, and labels are the normal case for XML that comes in through a query. Without labels in rows, the row form would not reach these resources.

What they cost, as bytes for each node of the store:

| | DBLP-like | fact book | plays | XMark | mixed text |
|---|---|---|---|---|---|
| labels in slotted pages | 3.75 | 4.67 | 4.75 | 7.14 | 4.40 |
| labels in rows, on the pages that have rows | 0.13 | 0.25 | 0.32 | 0.39 | - |
| hashes in slotted pages | 3.34 | 2.32 | 3.60 | 3.42 | 3.09 |
| hashes in rows, on the pages that have rows | 2.51 | 1.86 | 2.67 | 2.49 | - |

**Labels are derived** from the label of the root of the row ([part 1](#labels-flag-0x10)). For loaded documents the derived label is right for every record of a row, so only
the rows pay: the number of a prefix and the distance. An insert between two siblings gives a label that is not the derived one; that record starts a row.
A read of a label is the label of the root and one division for each step from it to the record, all found in the shape.

**Hashes are stored as they are**, 8 bytes for each element. They are the hash of a subtree and look like random numbers, so nothing makes them
smaller. To leave them out and compute them from the children was rejected: a read of one hash would walk the subtree, which today costs one load.
A leaf has no stored hash in either form.

## 5. What it saves

The estimate was made before the code. It loads each document into a real store (sliding snapshot, window 3), reads back every stored page, and runs the encoder of rows of that day over it, with the fields and the rule of
parts 1 and 3 patched in, the choice of FMT-265 and the accounts for shapes. Labels and hashes are added by their layout in part 1. What stores take that were
written in rows is in [part 6](#6-what-it-costs).

| Document | Nodes | Setting | Slotted pages | With rows | Shape table | Together | Pages with rows |
|---|---|---|---|---|---|---|---|
| DBLP-like, 20,000 records | 705,563 | plain | 5,411,449 | 3,558,758 | 162,826 | 68.8 % | 687 of 691 |
| | | labels | 8,053,870 | 3,647,406 | 162,826 | **47.3 %** | 690 of 691 |
| | | hashes | 7,770,330 | 5,333,487 | 162,826 | 70.7 % | 688 of 691 |
| plays of Shakespeare | 537,218 | plain | 5,267,781 | 5,077,050 | 108,097 | 98.4 % | 287 of 526 |
| | | labels | 7,820,935 | 5,203,227 | 183,766 | **68.9 %** | 522 of 526 |
| | | hashes | 7,203,808 | 6,480,137 | 168,223 | 92.3 % | 504 of 526 |
| fact book | 104,795 | plain | 555,760 | 552,658 | 6,796 | 100.7 % | 4 of 104 |
| | | labels | 1,045,318 | 544,918 | 213,678 | **72.6 %** | 94 of 104 |
| | | hashes | 798,727 | 752,602 | 40,890 | 99.3 % | 28 of 104 |
| XMark, scale 0.01 | 52,110 | plain | 817,063 | 806,672 | 10,298 | 100.0 % | 6 of 52 |
| | | labels | 1,189,017 | 1,053,435 | 74,072 | 94.8 % | 21 of 52 |
| | | hashes | 995,250 | 964,593 | 19,790 | 98.9 % | 12 of 52 |
| chapters of mixed text | 62,047 | plain | 1,442,580 | 1,442,388 | 6 | 100.0 % | 1 of 62 |
| | | labels | 1,715,622 | 1,715,445 | 6 | 100.0 % | 1 of 62 |
| | | hashes | 1,634,133 | 1,633,949 | 6 | 100.0 % | 1 of 62 |

The DBLP-like records and the mixed text are generated, with words of the plays; the others are the files of the tests. The stores are small, so the shape table weighs
more here than in a large store: it grows with the kinds of records and not with their number. A page is charged for a new shape only in part, as the accounts of FMT-265
expect others to use it, which is how the fact book can become 0.7 % larger.

**Why documents of text gain so little.** In rows, everything that is not text takes about one byte a node (plays: 502,000 bytes for 537,000 nodes). But the texts
are stored as they are, 4,446,000 bytes, and the slotted form compresses them together with its records. The row form can reach no more than
it does, unless its texts are coded:

| Texts that are not in a dictionary twice, bytes | as they are | coded with a symbol table for each page | general compression of a page (deflate, for comparison) |
|---|---|---|---|
| plays | 4,445,666 | 3,422,371 | 2,293,827 |
| mixed text | 1,465,652 | 1,012,178 | 762,649 |
| XMark | 668,131 | 460,009 | 346,879 |
| DBLP-like | 3,193,631 | 3,193,631 (no table pays) | 1,730,849 |

With the middle column the plays come to 79.4 %, XMark to 97.8 % and the mixed text to 100 %. Bit 0 of a text descriptor is reserved for exactly this, and one text can still be
read by itself. General compression would save more, but a read of one text would then unpack the page, as it does in the slotted form today.

## 6. What it costs

Counts, not times. *main* is commit `622ca440`, which has no rows; *slotted* is this branch with every page kept in the node form. The stores are generated documents of 2,000 entries
(instructions) and 3,000 entries (bytes): DBLP-like **records**, **plays**, and **mixed text**, sliding snapshot, window 3. Here every page that can be in rows is, whatever the choice
of FMT-265 would say. `XmlRowCounts` in the tests of `sirix-core` makes the numbers.

**Stored bytes** of a store after its load. Rows include their shape table.

| Store | Slotted | Rows | of these shapes | Rows / slotted |
|---|---:|---:|---:|---:|
| records | 482,504 | 322,456 | 6,024 | 0.67 |
| plays | 667,904 | 566,112 | 6,088 | 0.85 |
| mixed text | 781,960 | 761,832 | 15,400 | 0.97 |
| records, labels | 724,576 | 328,960 | 6,000 | 0.45 |
| plays, labels | 868,432 | 582,464 | 6,088 | 0.67 |
| mixed text, labels | 888,136 | 766,296 | 15,400 | 0.86 |
| records, hashes | 730,904 | 514,472 | 6,024 | 0.70 |
| plays, hashes | 845,368 | 698,368 | 6,088 | 0.83 |

**Stored bytes of a commit that changes one thing**, slotted / rows:

| Store | text | attribute | element | rename |
|---|---:|---:|---:|---:|
| records | 2,413 / 1,882 = 0.78 | 9,516 / 7,578 = 0.80 | 13,168 / 9,900 = 0.75 | 6,446 / 5,420 = 0.84 |
| plays | 3,613 / 3,131 = 0.87 | 10,922 / 9,596 = 0.88 | 16,168 / 13,591 = 0.84 | 7,253 / 6,544 = 0.90 |
| mixed text | 9,106 / 8,782 = 0.96 | 16,604 / 15,756 = 0.95 | 26,481 / 24,733 = 0.93 | 11,434 / 10,945 = 0.96 |
| records, labels | 3,035 / 1,948 = 0.64 | 12,363 / 7,851 = 0.64 | 17,637 / 10,459 = 0.59 | 7,674 / 5,581 = 0.73 |
| plays, labels | 4,377 / 3,243 = 0.74 | 13,168 / 10,010 = 0.76 | 19,960 / 14,292 = 0.72 | 8,416 / 6,738 = 0.80 |
| mixed text, labels | 10,256 / 8,889 = 0.87 | 18,499 / 16,075 = 0.87 | 29,871 / 25,338 = 0.85 | 12,630 / 11,118 = 0.88 |
| records, hashes | 8,625 / 6,334 = 0.73 | 17,232 / 13,187 = 0.77 | 17,888 / 13,592 = 0.76 | 12,550 / 9,880 = 0.79 |
| plays, hashes | 10,702 / 8,756 = 0.82 | 18,798 / 15,756 = 0.84 | 19,343 / 16,017 = 0.83 | 14,328 / 12,278 = 0.86 |

**Instructions of a read**, rows against main (a read of the same node, all levels of the compiler). Each read is below main:

| Store | move | links | name | children | attributes | text | label | record | walk |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| records | 0.59 | 0.62 | 0.57 | 0.57 | 0.61 | 0.79 | - | 0.87 | 0.64 |
| plays | 0.60 | 0.64 | 0.57 | 0.58 | - | 0.80 | - | 0.87 | 0.68 |
| mixed text | 0.63 | 0.70 | 0.59 | 0.60 | - | 0.81 | - | 0.92 | 0.75 |
| records, labels | 0.47 | 0.51 | 0.46 | 0.39 | 0.44 | 0.66 | 0.53 | 0.77 | 0.41 |
| plays, labels | 0.44 | 0.50 | 0.44 | 0.34 | - | 0.59 | 0.51 | 0.64 | 0.42 |
| mixed text, labels | 0.44 | 0.52 | 0.44 | 0.33 | - | 0.60 | 0.52 | 0.66 | 0.39 |

Part of this comes from the shared cursor and not from the rows: the same branch takes 0.43 to 1.03 of main on slotted pages too. Rows take more than the slotted pages of this branch for
`move`, `text` and `record` without labels (up to 1.35 times), and less for `walk`, `attributes` and `children`.

**Instructions of a commit that changes one thing, and of a load for each node**, rows against main. Counted with the first compiler only, where a count repeats exactly:

| Store | text | attribute | element | rename | load |
|---|---:|---:|---:|---:|---:|
| records | 0.50 | 0.85 | 0.80 | 0.64 | 1.01 |
| plays | 0.49 | 0.91 | 0.77 | 0.63 | 0.98 |
| mixed text | 0.61 | 0.82 | 0.77 | 0.66 | 0.97 |

With all levels of the compiler the commits come to 0.57 to 0.82, and those of records with labels to 0.55 to 1.00.

**Allocated bytes of a read**, slotted / rows:

| Store | move | links | name | children | attributes | text | label | record | walk |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| records | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 176 / 112 | 88 / 56 | - | 160 / 160 | 18 / 18 |
| plays | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | - | 100 / 62 | - | 154 / 154 | 25 / 25 |
| mixed text | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | - | 144 / 84 | - | 154 / 154 | 40 / 40 |
| records, labels | 136 / 0 | 136 / 0 | 136 / 0 | 378 / 0 | 856 / 112 | 224 / 56 | 239 / 103 | 296 / 160 | 229 / 18 |
| plays, labels | 136 / 0 | 136 / 0 | 136 / 0 | 481 / 0 | - | 236 / 62 | 238 / 126 | 290 / 154 | 207 / 25 |
| mixed text, labels | 136 / 0 | 136 / 0 | 136 / 0 | 444 / 0 | - | 280 / 84 | 235 / 123 | 290 / 154 | 221 / 40 |
| records, hashes | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 176 / 112 | 88 / 56 | - | 160 / 160 | 18 / 18 |
| plays, hashes | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | - | 100 / 62 | - | 154 / 154 | 25 / 25 |

A commit of one change allocates from 2 % less to 9 % more than in slotted pages, a load up to 6 % more. Both forms read the same number of pages.

**JSON**, against the branch this one is built on (`efc9faf5`, first compiler): a commit of one changed record takes as many instructions, a commit that touches many pages 0.18 % more and a load 0.20 % more.
Its reads take between 0.995 and 1.005 of the instructions of that branch, each counted for 2,000 records in random order. In the order of the document single kinds of moves differ by up to 1 % in both directions,
and not the same ones in each run. Its stored bytes are the same.

## 7. How it was searched for faults

**Random histories.** A long run with the product code of `3524dfab`. No record was wrong and none was lost:

| Run | What is random | What is compared | Seeds | Histories | Row pages |
|---|---|---|---:|---:|---:|
| `XmlRowPowerLossTest` | the changes of three commits; a power loss at each write and each force of the last commit, with none, all or some of the writes in flight applied, some of these in part | each node of each revision with the state that was recorded, then one more commit, and all once more | 320 | 1,280 | 81,390 |
| `XmlRowHistoryPropertyTest` | nine commits with inserts, removals, moves, changed names and values, a return to an older revision, large values, flushes within a transaction | each node of each revision with the same store in slotted pages, over each way to get to it | 900 | 3,600 | 102,413 |
| `HistoryMain` with `-Dxml=true -Drows=true` | 150 steps with commits, rollbacks, older revisions and new sessions | the store with a model in memory that shares no code with it | 40,000 | 40,000 | 290,653 |

The first two run each seed with all four versioning types and count that as four histories; the third takes one of them by its seed. In all three the seeds run through the forms of the pages (all rows, by turns, rows
on slotted fragments, slotted fragments on rows, and in the last two each page at random), labels and hashes on and off, and 1 to 4 revisions to restore (up to 5 in the third).

After that run the two faults below were repaired and the JSON branch was merged, which changed how a slotted page is read into rows. So all three ran again with other seeds on the merged state: three quarters with the product code of `77855577`,
the rest with the merge before it, which differs in the size of a reader and in one assertion only. Again no record was wrong and none was lost:

| Run | Seeds | Histories | Row pages |
|---|---:|---:|---:|
| `XmlRowPowerLossTest` | 192 | 768 | 48,883 |
| `XmlRowHistoryPropertyTest` | 360 | 1,440 | 41,028 |
| `HistoryMain` with `-Dxml=true -Drows=true` | 16,000 | 16,000 | 116,442 |

**Faults that were found.** Two, both in copies of records, both only if a second thread gives a page back while a copy reads it, and nothing wrong was stored by either. Both are repaired.

- The label of a copy was read by a loop that ends where a step has no parent. In the memory of another page that could be never, so `getDeweyID` did not come back; or the array for the label had up to 2 GB
  ([write-up](postmortems/xml-row-copy-label.md)).
- The copy of an element did not look after its read of the number of its attributes and namespaces whether the page was still open, so it could answer out of memory of another page
  ([write-up](postmortems/xml-row-copy-key-counts.md)).

**Planted faults.** PIT changed one thing at a time in the classes that the rows of XML share with those of JSON, and in the nodes of XML.

| Classes | Planted | Found by a test | Change no result |
|---|---:|---:|---:|
| `RowPageDirectory` | 1,077 | 1,067 | 10 |
| `RowRecords` | 514 | 506 | 8 |
| `ShapeReader`, `ShapeStore`, `ShapeCodec`, `ShapeExtension` | 519 | 511 | 8 |
| `RowSplitter` | 185 | 179 | 6 |
| `RowPageDecoder`, `RowComparison` | 226 | 221 | 5 |
| `RowLabels`, `RowLabelEncoder`, `LabelsBesideRows`, `QualifiedRecords` | 336 | 323 | 13 |
| `RowPage`, `RowPageOpener`, the methods that this branch changed | 303 | 299 | 4 |
| The six node classes of XML, the lines that this branch changed | 274 | 274 | 0 |

- `RowRecords` has the numbers of the merged state, the other classes those before the merge, which changed none of the other classes of the rows. What the repairs changed in `RowPage` was planted anew.
- Each fault that changes no result has an entry in `.github/mutation-dispositions.toml` that says why.
- Found by a test means that a test fails, or, for faults that make a loop endless, that it does not end. Faults that only make more work are found by `RowRecordWorkBudgetTest`, which counts loads and checks.
- In the first runs the tests missed 109 faults in six of the classes of the rows, which includes those that change no result, and 23 in the nodes. The tests that were missing are written from the specification: every changed byte of a record of XML is declined
  or comes back; names and paths at the ends of an `int`; labels up to their limits and damaged ones; a page full of rows, shapes and hashes; copies whose page goes while they read.
- The lines of the node classes that are older than this branch were not part of it. Many of their planted faults are found by no test of this list; the tests of the slotted form were not run against them.

## 8. What can be chosen differently

- **In 1.0 or not:** decided on 2 January 2027. The ten values are reserved, the function comes later. Without this branch labels and hashes also keep JSON resources slotted.
- **Labels on by default in queries:** decided on 2 January 2027, they stay on. They cost 3.7 to 7.1 bytes a node in slotted pages, and rows take that down to a few tenths.
- **Coded texts:** decided on 2 January 2027, not now. For documents of text they are worth more than the rest of this design without labels, and they would serve JSON as well. Bit 0 of the text descriptor stays reserved, a reader of 1.0
  refuses it (FMT-269), and the question comes up again after the week of searching.
- **The sibling distance of a resource** is stored and no insert uses it: every label is given with the distance 16. Decided on 2 January 2027: the field stays and no stored byte changes. To use it is a repair of its own, later.
- **The label of a record that is in an overflow page as a whole** is stored as it is. It could name a prefix as the labels of rows do and save some 10 bytes of it, beside an overflow page of more than 1,000.
- **The limit 4** of elements with one path: 2 gives fewer shapes, 8 longer rows; between them lie 3 % of the bytes.
