# How SirixDB stores documents as rows

This text explains, it does not decide: [FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page) are the rules, and they win wherever the two differ.

## In one minute

The row form is a new way to store JSON documents on disk and in memory. Objects that look alike share one description, called a *shape*. Each object then stores only what is different: its values. We call that a *row*.

- **Why:** without it, the same field names, links and types are stored again and again. A list of 100,000 contracts repeats them 100,000 times.
- **What it saves:** test data with contracts shrinks from 124.7 to 25.6 MB. Web analytics data shrinks from 88.9 to 60.8 MB. Long free texts hardly shrink, and such pages stay in the other form, the *slotted form*.
- **What stays the same:** every query gives the same answer. History, the two time axes and crash safety work as before.

**Slotted form** is the name of the page form that SirixDB used for every document page before there were rows, and still uses where rows do not pay: each record has a place of its own, a *slot*, with everything that belongs to it. What is built of the row form so far is in the [build notes](ROW_FORM_BUILD.md).

You do not need to know databases to follow this document. Each part starts simple and gets more exact. If the byte tables are too much, skip them; the text around them stands on its own.

## The basics

SirixDB cuts a document into small numbered pieces and never overwrites an old version. Five words are enough for the rest of this document.

| Word | What it means | Compare it with |
| --- | --- | --- |
| Node | One piece of a document: an object, a list, or a field with its value | One entry in a family tree |
| Node key | The number of a node. It never changes | A house number |
| Record | A node as it is stored: what it is, where it belongs, its value | An index card for that entry |
| Page | A package of up to 1,024 neighbouring records, read and written as one | A drawer of index cards |
| Revision | One saved state of the document. Old revisions stay readable | A dated photo of the whole cabinet |

The nodes form a tree. A record therefore knows its *parent*, its left and right *siblings*, and its first and last *child*. These are the links that hold the document together.

Two more words come later: *row* and *shape*. They are the new idea.

## What the slotted form repeats

In the slotted form every record describes itself completely. That is robust, but it says the same things over and over. Take a small list of contracts:

```json
[ {"id":101, "customer":"Meyer", "signed":"2026-01-05", "active":true},
  {"id":102, "customer":"Kurz",  "signed":"2026-01-07", "active":false},
  {"id":103, "customer":"Meyer", "signed":"2026-01-07", "active":true},
  {"id":104, "customer":"Meyer", "signed":"2026-01-12", "active":true} ]
```

Each contract becomes five records: the object and its four fields. For all of them SirixDB has to know the following.

| What a record says | Different for each contract? |
| --- | --- |
| Its kind: object, number field, text field, true/false field | No |
| Its field name and its path in the document | No |
| Its place inside the contract: "my parent is one step back" | No |
| How many children the object has | No |
| In which revision it was last changed | Mostly no |
| Where the next contract is | No, always five steps ahead |
| The value | Yes |

Only the last line really differs. The slotted form already folds away part of the repetition. It still keeps an entry for every single record, and it has to unpack the whole page before the first read.

## The idea: rows and shapes

Think of a paper form. The printed lines are the same on every sheet; only the handwriting differs. The *shape* is the printed form. A *row* is one filled-in sheet, without the print.

**A row is a run of neighbouring records that were changed together.** Every object starts a new row. So does a record that was changed in another revision than the one before it, a record that belongs to another part of the tree, and a record behind a gap. A long list of plain values is cut as well: once eight plain values stand side by side, each further one is a row of its own.

**A shape is everything rows have in common:** the kinds of the records, their names and paths, the links inside the row, the number of children, and the type of each value. Two rows have the same shape only if all of this is equal.

Each shape gets a number and is stored once for the whole resource. A page only says "this row has shape 1".

```mermaid
flowchart LR
    S["<b>Shape 1</b>, stored once<br/>id: whole number<br/>customer: text<br/>signed: date<br/>active: true or false"]
    R1["Row 1: 101, Meyer, 5 Jan 2026, true"]
    R2["Row 2: 102, Kurz, 7 Jan 2026, false"]
    R3["Row 3: 103, Meyer, 7 Jan 2026, true"]
    R4["Row 4: 104, Meyer, 12 Jan 2026, true"]
    R1 --> S
    R2 --> S
    R3 --> S
    R4 --> S
```

Names, types and the links between the fields stand in the shape. A row repeats none of them.

## A worked example: four contracts

The four contracts from above become 22 records, five rows and two shapes. The page takes 67 bytes. The JSON text without spaces has 265. A test holds this example to its bytes: `theFourContractsOfTheExplanationHaveTheseBytes` in [RowPageConformanceTest](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java).

### Step 1: number the nodes

| Node keys | What they are | Row |
| --- | --- | --- |
| 0, 1 | The document itself and the list | 0 |
| 2 to 6 | Contract 101: object, id, customer, signed, active | 1 |
| 7 to 11 | Contract 102 | 2 |
| 12 to 16 | Contract 103 | 3 |
| 17 to 21 | Contract 104 | 4 |

### Step 2: describe the shape once

Row 0 has a shape of its own, shape 0. The four contracts share shape 1. It lists five records. Links are written as distances, so "-1" means "one node back".

| Record | Kind | Name | Parent | Next | Previous | Type of value |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Object, 4 children |  | see the row | see the row | see the row |  |
| 2 | Number field | id | -1 | +1 | none | Whole number |
| 3 | Text field | customer | -2 | +1 | -1 | Text |
| 4 | Text field | signed | -3 | +1 | -1 | Date |
| 5 | True/false field | active | -4 | none | -1 | True/false |

Shape 1 takes 34 bytes, shape 0 takes 15. They are stored once, however many contracts follow. In the stored shape, a field name is its number in the names index, and a path is its number in the path summary. Both exist once per resource.

### Step 3: shrink the values

For each field the page looks for the shortest way to write its values.

| Field | How it is stored | Contract 101 | 102 | 103 | 104 | Bits per value |
| --- | --- | --- | --- | --- | --- | --- |
| id | Distance from the smallest, 101 | 0 | 1 | 2 | 3 | 2 |
| customer | Place in the page's own dictionary of values: 0 = Meyer, 1 = Kurz | 0 | 1 | 0 | 0 | 1 |
| signed | Days after the earliest, 2026-01-05 | 0 | 2 | 2 | 7 | 3 |
| active | 1 = true, 0 = false | 1 | 0 | 1 | 1 | 1 |

### Step 4: pack each row into one word

The four small numbers of a contract need 2 + 1 + 3 + 1 = 7 bits. They are pushed together, the first one at the right end. Contract 104 becomes `1 111 0 11`: active 1, signed 7, customer 0, id 3.

```mermaid
flowchart LR
    A["active<br/><b>1</b><br/>true"] --- B["signed<br/><b>1 1 1</b><br/>7 days after 5 Jan 2026:<br/>12 Jan 2026"]
    B --- C["customer<br/><b>0</b><br/>entry 0: Meyer"]
    C --- D["id<br/><b>1 1</b><br/>101 + 3 = 104"]
```

Four contracts need 28 bits, which is 4 bytes: `c0 8a 74 0f`. **That is all the page holds for sixteen values**, apart from the dictionary with the two names and a few bytes that say where counting starts.

### How it grows

The fixed part is paid once per page, so longer lists gain more. With 200 such contracts of five customers the page has 1,002 records in 671 bytes. The same JSON text has 13,188 bytes. (The test beside the first one has the 200 contracts.)

## The page, part by part

A row page is a short envelope followed by a body. The body goes from the general to the particular: how many rows, which shapes, where each row belongs, how values are packed, and at the end the values. These are all 67 bytes of the example, in stored order.

| Part | Question it answers | Bytes in the example | Size |
| --- | --- | --- | --- |
| Envelope | What kind of page is this, which one, from which revision? | `16 00 00 · 00 · 01` | 5 |
| Header | How many rows and shapes, where does the first row start? | `00 00 04 04 00 00 00 00` | 8 |
| Shape numbers | Which shapes occur here? | `00 00 00 · 01 00 00` | 6 |
| Row codes | Which shape does each row have? | `1e` | 1 |
| Link descriptors | From where do we count parents and siblings? | `01 01 01 · 01 05 05 · 01 05 fb` | 9 |
| Revision descriptors | From where do we count revisions? | `00 00 ff · 00 00 01` | 6 |
| Columns | How is each field packed? | `00 02 65 · 00 01 04 02 00 · 01 03 ea 4f · 00 01 00` | 15 |
| Row words | Parent, siblings and revisions of each row | `d8 5f` | 2 |
| Value words | The values of each row | `c0 8a 74 0f` | 4 |
| Dictionary | The texts that repeat | `50 09` + `MeyerKurz` | 11 |

Numbers of several bytes have their smallest byte first.

### The header

The header is a single 64-bit word, so one read tells the reader everything it needs to find the rest.

| Bits | Content |
| --- | --- |
| 0 to 7 | Flags: which optional parts follow |
| 8 to 15 | Free, must be zero |
| 16 to 25 | Number of rows, minus one |
| 26 to 35 | Number of shapes on this page, minus one |
| 36 to 45 | Place of the first record on the page |
| 46, 47 | Zero |
| 48 to 63 | Reserved: number of a compression dictionary |

### Optional parts

A part that a page does not need takes no space. A flag says when one is there.

- **Gaps:** where rows do not follow each other directly.
- **Listed values:** links and counts that do not fit into a shape because they lead too far.
- **Own texts:** texts that do not repeat. Each row keeps its own, side by side.
- **Overflow references:** values larger than 1,023 bytes live on a page of their own. The row page holds the reference, with a checksum.
- **Salt:** an additional random number that SirixDB can put on a page.

## The shape table

The shape table is the only place where shapes are stored, one table per resource. Row pages are unreadable without it, so its rules are strict.

- **Numbers are for ever.** Shapes are numbered 0, 1, 2 and so on. A saved number never gets another meaning, and a shape is never changed or deleted. Any page of any revision can rely on its numbers.
- **It only grows, and only when needed.** A save that brings no new shape does not touch the table at all.
- **It is saved before it is needed.** A row page never becomes visible without the shapes it names. If the machine crashes in between, neither exists.
- **It has its own versions.** Each revision points to the table as it was then. Older pieces of the table are shared, not copied.

### What a stored shape contains

First the number of records, then for each record these fields, as far as its kind has them:

1. The kind, 1 byte
2. The type of its value, 1 byte
3. Its links as distances: parent, next, previous, first child, last child
4. The numbers of its name and its path
5. How many children and how many descendants it has

The root of a row is the exception. Its parent and its neighbours differ from row to row, so they stand on the page and not in the shape.

### How it is stored

The table lives in the same file as the data, on pages of its own (page kind 23). The main page of each revision points to the newest table page, and that one lists the older ones.

In this example a second revision adds a shape for contracts with a note:

```mermaid
flowchart LR
    M1["Main page of revision 1<br/>knows shapes 0 and 1"] --> P1["First piece of the table<br/>0: document and list<br/>1: contract"]
    M2["Main page of revision 2<br/>knows shapes 0, 1 and 2"] --> P2["Second piece of the table<br/>2: contract with note"]
    P2 -- "older piece" --> P1
    D0["Page 0<br/>rows of shapes 0 and 1"] -. "numbers 0, 1" .-> P1
    D1["Page 1<br/>rows of shape 2"] -. "number 2" .-> P2
```

Row pages hold only the numbers. Reading a page of revision 1 never needs the second piece.

Small pieces are merged as the table grows. A table of *n* bytes is therefore read in at most *n* / 65,536 + 17 pages. In memory there is one table for all readers. Looking up a shape takes no lock and creates no objects.

## How values are stored

Every value comes back exactly as it was written, bit for bit. Within that rule the page takes the shortest way it can find. The type of a value is part of the shape, so the page itself never repeats it.

All values of one page that have the same path and the same type form a *column*. The column decides how they are packed.

| Kind of value | What the page stores |
| --- | --- |
| Whole number | The distance from the smallest value of the column |
| True or false | 1 or 0 |
| Date, or date with time | A whole number: days or seconds since 1970 |
| Time with milliseconds | One whole number made of two parts: the day, and the millisecond of that day |
| Text that repeats | A place in a small dictionary on the page |
| Text that does not repeat | The text itself, next to the other texts of its row |
| Decimal number with floating point | Its eight original bytes, as one number |
| Any other number, such as a very long one | Its original bytes, stored like a text |
| Value over 1,023 bytes | Nothing here. It is on an overflow page |
| Null | Nothing at all. The kind of the record already says it |

### Numbers

The page writes the smallest value once and then only distances. If all distances are multiples of a common number, it divides by that number as well. The values 1,000, 1,100 and 1,300 become 0, 1 and 3 with the note "start at 1,000, steps of 100". Each then needs 2 bits instead of 9. The note costs space as well, so the page takes this extra step only when it saves more than 40 bits over the whole column. Three values would not be enough, six are.

### Dates and times

Many JSON documents write dates as text, for example `2026-01-05`. That takes 10 bytes, but the day itself is one small number. SirixDB recognises five exact spellings and stores the number instead:

- `2026-01-05`
- `2026-01-05T10:30:00`
- `2026-01-05 10:30:00`
- `2026-01-05T10:30:00Z`
- `2026-01-05T10:30:00.250Z`

It does so only if writing the number back gives exactly the same text. A date like `2026-02-30`, a time like `24:00:00` or any other spelling stays an ordinary text. Nothing is corrected or guessed.

### Texts

If texts repeat on a page and it takes less space that way, the page keeps each text once in a dictionary. Otherwise each row keeps its own texts, one after the other, and its word on the page says where they end.

This dictionary is not the names index. The names index holds field names such as "customer", once for the whole resource. The dictionary on the page holds values such as "Meyer", only for this page. So a page can be read without looking anywhere else for its values, and its numbers stay tiny: one bit is enough for two customers.

## How the tree is put back together

Every link of every node can be computed; none is lost. There are three places where a link can stand.

| The link leads | Where it stands | Example |
| --- | --- | --- |
| To a record of the same row, or at most 64 nodes away | In the shape, as a distance | A field's parent is two steps back |
| From the first record of a row to its parent or neighbours | On the page, one small number per row | The next contract is five steps ahead |
| Anywhere else | In the list of exceptions on the page | The last entry of a list with 10,000 entries |

**Why the limit of 64?** Take a list to which every save adds one entry. The distance to its last entry changes each time. If that distance were part of the shape, every save would create a new shape, and the table would grow for ever. With the limit, such a list settles after a handful of shapes.

### The numbers for each row

For each row the page stores five small numbers: the parent of its first record, the next and the previous neighbour, the revision before the last change, and the revision of the last change. They are packed into one word, just like the values.

In the example all four contracts have the same parent, and the next contract is always five steps ahead. One bit per link is enough: "there is one" or "there is none". Both revisions are the same for all rows and take no bits at all. So each row needs 3 bits, and five rows fit into 2 bytes.

If a single row does not fit the pattern, it does not spoil it for the others. It is listed as an outlier, and the rest stays small.

## Reading a value

A row page is read exactly as it is stored; nothing is unpacked first. Suppose someone asks when contract 104 was signed. That is node 20.

1. **Find the page.** Node 20 lies in the first 1,024 nodes, so it is on page 0.
2. **Find the row.** A small table shows where rows start. Node 20 belongs to the row that starts at node 17.
3. **Find the shape.** The row has shape 1. Node 20 is three steps behind node 17, so it is the fourth record of the shape: field "signed", type date.
4. **Fetch the word.** The word of the fourth contract is `1 111 0 11`.
5. **Cut out the bits.** "signed" takes the three bits behind id and customer: `111`, which is 7.
6. **Turn it back.** 20,458 + 7 = 20,465 days after 1 January 1970. That is `2026-01-12`.

Every position follows from additions, and no other contract is read. The reader searches only for the exceptions: a link or a count that stands in the list of exceptions, or an outlier. Both lists are sorted and short.

### What opening a page costs

When a page comes from disk, SirixDB checks it once and adds a small table. The table depends on the number of rows, shapes and values in a shape, not on the number of records. Opening takes about 340,000 processor instructions instead of 4,020,000 for a page in the slotted form.

### What reading costs

The counts below are processor instructions for one read, not times. Fewer is better.

| What is read | Page at hand: slotted | Page at hand: rows | Random node: slotted | Random node: rows |
| --- | ---: | ---: | ---: | ---: |
| go to a node | 333 | 181 | 1,371 | 1,139 |
| go to it, then read four links, the number of children and both revisions | 1,167 | 548 | 2,204 | 1,623 |
| its name | 604 | 232 | 1,786 | 1,201 |
| a text | 749 | 641 | 1,972 | 1,653 |
| a time as text | 765 | 654 | 1,987 | 1,665 |
| a number | 551 | 311 | 1,695 | 1,322 |
| an object with all its fields | 4,063 | 1,693 | 5,102 | 2,688 |
| a copy of a node, of which one field is read | 615 | 415 | 1,057 | 819 |
| a copy of a node that is kept | 1,095 | 850 | 1,545 | 1,256 |

Every number is lower with rows. A *copy* is a node that is handed out on its own, without a place in the document that one walks through. It
notes where its record stands and reads a field when somebody asks. If the page has left the memory by then, it says so instead of
answering, so whoever keeps a copy for longer takes everything out of the page first. That is the last line. Moving through a document needs no
copies as long as it is only read.

On a page that is already at hand the reader gains most. It keeps the shape in memory. The next record of the same row is 32 bytes further on there, and the next row of the same shape differs only in its place. So most steps through a document read nothing from the page at all.

All links of a page are checked when it is opened. A link can therefore be computed when somebody asks for it, and most are never asked for.

These are counts. A timing on a quiet machine has to confirm them before the format is frozen. The complete tables, with the cases that gain least, are in the [build notes](ROW_FORM_BUILD.md#counts).

## Writing, and when a page keeps the slotted form

SirixDB chooses the form by itself. There is no option for it.

While a page is being changed, it has the slotted form in memory, because single records are easy to change there. The form for the disk is chosen when the page is saved. This choice is never final: the next save of the page decides again. The first change of a page of rows copies its records into the slotted form, once in a transaction.

**The rule:** a page gets the row form if that makes it no larger, including the new shapes it would need. Otherwise it keeps the slotted form. Both forms can stand side by side in one resource, and every reader understands both.

Pages keep the slotted form in these cases:

- Nothing repeats, so shapes would cost more than they save. The writer sees this after the first quarter of a page and stops there.
- Almost everything is long text that has much in common. The slotted form compresses that and rows do not (events of GitHub).
- The resource holds XML, or stores a hash or a sortable label for every node.
- The resource already has 65,536 shapes and the page would need another one.
- A record has an unusual form that the row form could not give back byte for byte.

The last point matters most. The code that packs a page either produces something from which every record comes back exactly, or it says no. It never stores a value that is only nearly right.

### What an update costs

A change stays as small as it was. If one field of one record changes, SirixDB saves that one record and not the page: about 60 to 90 bytes for it, where the slotted form needs about 300, plus the pages on the way to the root. A record with a new kind of value, another name or one more field needs another shape. That shape is
stored once, and all later records use it. Counted for five data sets, the four ways to keep versions, nine kinds of change and commits of 1, 200 and 5,000 records: each of the 540 commits stored less than the slotted form, between a tenth and 98 % of its bytes. Two hundred changes in a row give the same number of fragments as before, so a later read has no more
pieces to put together. A page does get larger while its records are changed one by one, because a changed field stands apart from its row, but it stays about as large as the slotted page at most, because the writer takes that form when it is smaller. The table is in [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md#what-an-update-costs).

A change with its commit also takes less work: 10 to 61 % of the instructions of the slotted form in every case that was counted. One thing can take a little more in a process that has just started: the first read after a commit, because Java prepares other methods for their first run. Once Java has warmed up, the five cases where this was worst take 2 to 13 % less than the slotted form. How long a commit takes in time has not been measured yet.

### Shapes that pay off together

One page alone sometimes cannot pay for a long shape. The web analytics data is an example: an entry has 105 fields, and only about ten entries fit on a page. Judged one by one, only 18 of the 20,725 pages of 200,000 entries would have become rows.

SirixDB therefore keeps a small account in memory for each wanted shape. Each declined page adds what it would have saved. When the account covers the price of the shape, the shape is stored, and all later pages use it. With this rule 20,578 of the 20,725 pages become rows. After a restart the accounts start at zero again. That can change the size of a file, but never an answer.

## Old versions and fragments

SirixDB keeps every revision without copying the whole document each time. When a few records change, it saves only a small piece of the page, a *fragment*. To read a page, the reader lays the newest fragments on top of each other.

**The newest word counts.** For each node, the newest fragment that says something about it decides. A changed row hides the older one. What is left of an older row stays readable as a shorter row.

**Deleting leaves a mark.** A deleted record becomes a "removed" mark without any fields. It tells the reader to ignore older fragments for this node. Runs of such marks are packed as rows too.

**Mixed forms are fine.** A fragment in the slotted form can lie on top of one in the row form, or the other way round.

Example: contract 102 is corrected in revision 2, and its field "active" changes to true. The field was now changed in another revision than its neighbours, so it starts a row of its own. The other three contracts keep their rows. Revision 1 still shows the old value, and revision 2 the new one.

## Safety

No record may be lost or changed by the new form. That is a requirement of its own in the specification, and it is tested harder than anything else.

### Crashes

Tests replay random histories: insert, change, delete, move, go back to an older revision, cut off revisions, close and reopen. A simple model outside the store knows the right answer at every moment. The power is "cut" at every write and every sync of a save. After each restart every revision is read completely and compared.

| Test run | Histories | Simulated crashes | Complete reads of a revision | Differences |
| --- | --- | --- | --- | --- |
| Packing code only | 5,400 | 87,510 | 888,317 | 0 |
| With real row pages in the store | 3,800 | 87,626 | 746,993 | 0 |
| With both forms mixed in the versions of one page | 3,040 | 69,648 | 594,544 | 0 |

### Damaged bytes

Every page has a checksum, which is compared when the page is read unless somebody has switched that off. So a flipped bit is noticed first. In addition the reader checks the structure of a page when it opens it: all numbers within their limits, all shapes known, all links leading to possible places, everything ending exactly where it should. Values are checked when they are read. A damaged page gives an error that names the page. It never gives a shorter or a wrong answer.

### Limits

| Limit | Value | What happens there |
| --- | --- | --- |
| Records per page | 1,024 | A new page starts, as in the slotted form |
| Shapes per resource | 65,536 | Pages that need a new one keep the slotted form |
| Records in all shapes together | 1,048,576 | The same |
| Size of a page body | 262,080 bytes | The page keeps the slotted form |
| Value on the page itself | 1,023 bytes | Larger values go to an overflow page |

Reaching a limit never makes a save fail.

### Room for later

The format has to last, so free places are planned in. Each one has a name, and the reader refuses it instead of guessing.

- A number for a trained compression dictionary
- Texts packed with a symbol table
- Times with microseconds, and times with a time zone
- Rows for XML, and for resources with a sortable label or a hash for every node: two flags of the page, seven kinds of record in a shape, and one kind of listed value
- Free flags in the page, in its envelope and in the shape table
- A version number on every page
- An additional compression layer around the whole page. It changes nothing inside

## What it saves

The gain depends on the data: large where objects repeat and hold numbers and dates, small where long texts dominate.

| Test data | Slotted form | Row form, shapes included | Saved |
| --- | --- | --- | --- |
| 100,000 contracts with history (SH1) | 124.7 MB | 25.6 MB | 79 % |
| 200,000 web analytics entries (ClickBench) | 88.9 MB | 60.8 MB | 32 % |
| 500,000 social media posts (JSONBench), whole store, texts packed | 203.8 MB | 116.4 MB | 43 % |

The first two lines are document pages only, without indexes, and before any further compression. Posts and web entries hold a lot of text. Without packed text columns the posts would save 0.8 % and stay in the slotted form.

## Sources

- [Specification of the row page, FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page)
- [Build notes with sizes, counts and choices](ROW_FORM_BUILD.md)
