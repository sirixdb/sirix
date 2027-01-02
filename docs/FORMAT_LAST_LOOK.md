# A last look at the storage format

Base: `0e82d80411`, 31 December 2026. The question: what in the 1.0 bytes would have to stay for years
although it is wrong, unnamed or closed to growth. The means: a reader written in Python from the
specification, [`tools/format-reader/`](../tools/format-reader/README.md), and stores written by the
engine. The first round changed no product code. The second repaired S1 and S2 in the engine, wrote the
missing text and proposes a form for S3.

**Answer.** The bytes themselves hold: every revision of every store read back equal, every byte of
every file has a meaning, and I found no case where the engine gives a wrong answer from undamaged
bytes. What is not ready is the record of them. Two things had to change before the freeze, and both have: the
corpus did not hold five forms that its inventory says it holds, and the inside of a record page was
written down nowhere but in the Java code.

## Contents

- [Where the reader's knowledge comes from](#where-the-readers-knowledge-comes-from)
- [Must change before the freeze](#must-change-before-the-freeze)
- [Should change](#should-change)
- [May stay](#may-stay)
- [Sentences that close the gaps](#sentences-that-close-the-gaps)
- [Where the bytes and the writer differed](#where-the-bytes-and-the-writer-differed)
- [The text alone](#the-text-alone)
- [The questions, structure by structure](#the-questions-structure-by-structure)
- [Limits a user can reach](#limits-a-user-can-reach)
- [Large files and large values](#large-files-and-large-values)
- [S1 and S2, the repair](#s1-and-s2-the-repair)
- [S4 to S6, the text](#s4-to-s6-the-text)
- [S3, the proposal](#s3-the-proposal)
- [Checked and found right](#checked-and-found-right)
- [Not checked](#not-checked)
- [Choices a maintainer could take differently](#choices-a-maintainer-could-take-differently)

## Where the reader's knowledge comes from

The reader was to be written from the specification alone. That holds with exceptions, which limit
what the reader proves:

- **Specification and the documents it points to:** superblock, root copies, revision records,
  envelope, reference blocks, HOT pages, node-history pages, change log, projections, temporal
  aggregates, checksums, codecs, the frame of a chunked record page.
- **Bytes of stores with known content**, where no document names the layout. Each such place is a
  gap of the specification and is listed below.
- **The Java writer, for the body of a record page.** `PageKind.encodeBody`, `stageEncodedHeap` and
  `writeInlineBody` were read before the reader was finished. Taken from there: the order of the
  sections (with the two sibling columns between the parent and the path column), the four-byte
  length in front of each column, and the ranges cut out of a record. For these the reader is no
  independent witness: an error shared by writer and specification would not show.
- **The source of the RoaringBitmap library**, for its internal serialized form (S3).
- **After the reader was finished** it was compared with the Java codecs. That added two key column
  forms and the 4-byte path numbers, which no store of mine held, one run count that is a varint and
  not a byte, and the checks of regions 8, 10 and 11, which only repeat what the records say.

No Java reader and no existing test reader was opened before that comparison. The readers in the
test tree are not independent of the engine: `StoredForms`, `NodeHistoryCensus`, `ParentPageStores`
and `CorpusReader` decode with its classes. Only `StoreFrames` has no import of the engine, and it
reads the page frames alone.

## Must change before the freeze

### M1. The corpus lacks five forms that its inventory lists

*Status: repaired on this branch, in test code only.*

FMT-405 wants a member for each form, and `everyMemberHoldsWhatTheInventorySays` checks it. The check
looked at the wrong byte. A column of node keys starts `[length: i32][form: u8][records: u16 BE]`.
`StoredForms.structuralColumn` took byte 6, the low byte of the number of records, for the form, which
is byte 4. For the column of paths, `[length: i32][0][form: u8][paths: u8]`, it took the number of
paths. A bit of a count then passed for a form.

What the 66 members hold, read with the independent reader:

| Form of a key column | Inventory said | Members that hold it |
|---|---|---|
| `0x01` none for all | `json-temporal-aggregate`, `xml-incremental` | 0 |
| `0x02` one key for all | the same | 0 |
| `0x04` each one more | `json-projection-of-inserts`, `xml-full` | 0 |
| `0x08` a bit for "as before" | `json-temporal-aggregate`, `xml-incremental` | 0 |
| `0x20` the codes as runs | the same | 0 |
| `0x10` a code for each | the same | 62 |

An ordinary document gives four of the five missing ones: an array of 2,500 numbers holds `0x02` from
its second page on. After the freeze the archives are never written again, so a later release could
have lost these forms and the corpus test would have stayed green, while the stores of users no
longer opened.

- **Failed before:** with the two offsets put right and nothing else,
  `everyMemberHoldsWhatTheInventorySays` reports 11 false statements of the inventory.
- **Change:** the two offsets; two members with one script, `json-key-columns` (default writer) and
  `json-sibling-key-columns` (columns for the siblings, the only way to form `0x01`); six rows of the
  inventory.
- **Closed in round 2:** no XML member held a form other than `0x10`. `xml-key-columns` (default writer) and
  `xml-sibling-key-columns` have one script with the same shapes in XML: 99 elements in each other, 2,500 empty elements in
  one, and groups of few and of 300 elements. Together they hold all seven forms; the default writer alone gives six of them, all
  but `0x01`. Both readers read them: 4 of 4 revisions each, and 13,136 records field by field.
  All members: 611 of 611 revisions.

### M2. The body of a record page is specified nowhere

*Status: written on this branch as FMT-250 to FMT-259 and FMT-292 to FMT-297. No byte changes.*

[DISK_FORMAT.md](DISK_FORMAT.md) named the parts in one paragraph; no document gave their order, their
fields, their byte order, or the forms of a column. No table gave the fields of a record kind. This is
the page that holds the documents. A second reader could not be written from the documents, and a
later release could not tell a rule from an accident of the writer.

| Requirement | Content |
|---|---|
| [FMT-250](../spec/FMT-disk-format.md#fmt-250--numbers-and-lanes-of-a-record-page) | integers, bitmaps, packed lanes |
| FMT-251, FMT-252 | the parts of the page in their order; the body in one piece and in chunks |
| FMT-253 | slot directory, templates, heap, what a record leaves out, DeweyIDs |
| FMT-254, FMT-255 | every form of a column of node keys and of path numbers |
| FMT-256 | values and names that stand in a region |
| [FMT-257](../spec/FMT-disk-format.md#fmt-257--the-region-table-and-region-kinds-a-reader-does-not-know) | the region table; an unknown region is stepped over, and why that never changes an answer |
| FMT-258, FMT-259, FMT-292 and FMT-293 | the content of each region |
| FMT-294 | records on overflow pages and what remains of them |
| FMT-295, FMT-296, FMT-297 | the fields of each record kind |

## Should change

### S1. Lengths of strings and arrays that are not compared with what remains

*Status: repaired on this branch, see [S1 and S2, the repair](#s1-and-s2-the-repair).*

FMT-246 asks it "for the length of a string […] in any page". With valid checksums and one changed
byte, these allocate by the stored number and end in `NegativeArraySizeException`. A large positive
number would allocate that much. In a compressed page the changed byte is not the length itself but
changes it on decoding:

| Store, page, changed byte | Field | Where it ends |
|---|---|---|
| random JSON store 1, record page 21336, 258 (compressed) | length of a string value | `StringNode`, the lazy read of the value |
| `json-values`, overflow page 13544, 20 (compressed) | length of the value of an object field | `NodeKind.OBJECT_NAMED_STRING`, `deserialize` |
| `json-values`, path summary page 16256, 30 | largest path number, 2^31 or more | `PathSummaryReader`, constructor |
| `json-values`, record page 14856, 875 (compressed) | level of a path | `PathSummaryReader#getPath` |

**Change:** compare before allocating, as `PageKind.readCount` does for metadata pages; and name the
last two fields in FMT-246. Reader only, no byte changes. The checksum hides this from random damage;
it shows with a faulty writer.

### S2. A second copy that is not compared

*Status: repaired on this branch, for the two heap sizes.*

The head of a record page stores the end of the heap and the bytes used in it, always equal (bytes 23
to 30 of the page image when its key takes one byte), and no reader compares them with anything: each
changed value was accepted. The number of records and the kind of each record also stand twice.
FMT-245 compares only key, revision and index type.

**Change:** one more clause in FMT-245: *refuse a head whose heap end and used bytes differ from each
other or from the size of the heap that follows.* If that is not wanted, the two fields should be
written as zero and be named reserved, so that a later release can use them.

### S3. Bytes that belong to the version of a library

*Status: built, and decided for by the project owner on 2 January 2027 under two conditions. The forms are
compared in [S3, the proposal](#s3-the-proposal), and the chosen one is measured in the engine in
[PACKED_GAPS.md](PACKED_GAPS.md).*

The postings of an index above the plain form (tag `ff`) and the live keys of a name page are the
*internal* serialization of `Roaring64Bitmap`, not the portable one. It contains a radix tree and
arrays of its bookkeeping. Example: name page at 23504 of a random JSON store, bytes 72 to 153: 82
bytes for 12 keys. The format of these bytes is what the pinned version of the library happens to
write; FMT-246 already notes that it allocates by them without a check.

**Change:** at least a sentence that fixes the byte layout by library version and class, and a golden
vector. The better change, a layout of our own or the portable form, changes bytes and needs a
decision before the freeze. The live keys of a name page were in every store exactly the keys of the
name records it points to, so they are stored twice.

### S4. The byte handlers are named, not specified

*Status: written, FMT-298 and FMT-299, see [S4 to S6, the text](#s4-to-s6-the-text).*

A resource with `deflate`, `lz4` or `encryptor` wraps every page and also the payload of the root
copies. No document says what they produce: the frame of the LZ4 stream, the zlib header, the segments
of the encrypted stream and its associated data, or what the order of the list means. Examples: `json-deflate`, `json-lz4`, `json-encrypted`. For encryption that is a question
of getting data back at all. **Change:** one requirement with three paragraphs; my `pipeline.py` has
the content.

### S5. Statements that contradict each other or the bytes

*Status: all seven texts are corrected. The tolerance of `hashFunction` is gone from the code too: only `XX3` is read.*

| Where | Says | On disk |
|---|---|---|
| DISK_FORMAT, *Endianness* | page and record scalars are little-endian; the checksum behind a root copy is not in the list of exceptions | big-endian, as FMT-107 says |
| DISK_FORMAT, projection section | a fence entry has 144 bytes, the order header 32 | 244 and 132, as SEGMENT_PROJECTION_INDEXES says, which also notes the contradiction |
| ROWSTORE_RANGED_DECODE_PLAN | the fields of a chunk are big-endian | little-endian |
| DISK_FORMAT, *Compatibility* of projections | what the previous release does with these stores | there is no earlier format |
| CONF, `hashFunction` | also accepts older spellings that contain `xx3` | a reader for older stores; the same line is in `ResourceConfiguration#deserialize` |
| FMT chapter and others, nine places | freeze on about 9 December 2026 | the date has passed |
| FMT-601, notes | the corpus has no temporal aggregate | it has two |

**Change:** correct the text, and drop the tolerance of `hashFunction`.

### S6. No table of the assigned numbers

*Status: written, [FMT-300](../spec/FMT-disk-format.md#fmt-300--assigned-numbers).*

FMT-201 says that identifiers are fixed, and refers to the code for them. No document lists the page
kinds, record kinds, index types or slots of the revision root with their numbers in one place, though
FMT-227 tells a later release to take "the next one". **Change:** one table each, generated from
`DeclaredForms`, which already reads them from the compiled code.

## May stay

| # | What | Where | Why it may stay |
|---|---|---|---|
| K1 | A region kind that the reader does not know is stepped over, not refused | FMT-245, clause 4; region table of a record page | Tried with every kind. If the records had left their values to the region, the read is refused ("elides a number the page has no region for"); if not, the answer is the same. No wrong answer. But the table of FMT-403 does not list it; sentence G9 does |
| K2 | The length word of a frame and the zeros between frames have no checksum | 4 bytes in front of each page | a changed length gives other bytes to the checksum of the parent, so it is found; the zeros carry nothing |
| K3 | Links that form a circle in undamaged pages | any link of a record | a walk of the document does not end: 217 of 23,560 changed bytes. Needs a faulty writer, since a checksum stops damage. A check for each step would cost every read |
| K4 | 8 bytes of salt, zero by default | bytes 33 to 40 of a record page | specified (FMT-206). A value that is not zero is no fault, so nothing can be refused |
| K5 | A page of node identifiers is written again by commits that do not change it | page kind 11, 28 bytes; 544 of 705 equal to the one before | its height says 1, though its only child is a record page. Costs 32 bytes a commit |
| K6 | Whole pages written again with the same bytes but for their references | name page 312 of 2,410, path summary 873 of 2,592, value and path indexes about 22 % | bytes per commit, not a fault of the format: a later writer may leave them out |
| K7 | Numbers that are no integers stand in the record and in region 11 | record page | deliberate, for scans. The second copy is what a scan answers from, so a fault of the writer in one of them would show as two answers. They agreed in all 51,412 values of the corpus |
| K8 | The key of an encrypted resource lies readable beside the data | `encryption/encryptionKey.json` | specified in CONF-113; a user may take encryption for more than it is |
| K9 | A crash between writing and renaming a change log leaves `diffFrom….json.tmp<n>` for good | `update-operations/`; crash stores 4 and 6 | small, never read. No document names the file, and a reopened resource with five more commits still had it |
| K10 | One comparison byte is stored twice in an inner index page, and the number of its children in 4 bytes for 2 to 32 | HOT inner page | 4 bytes a page |

## Sentences that close the gaps

Each is the smallest I found that let the reader go on without guessing. M2 needed more than a sentence;
its text is FMT-250 to FMT-259 and FMT-292 to FMT-297.

| # | Belongs to | Sentence |
|---|---|---|
| G1 | FMT-228 | The fields behind the references are, for a revision root: revision i32, largest node key i64, largest history key i64, time i64, height of the document and of the history tree u8 each, a flag and the text of the commit message (length i32), a flag, the user's name and the 36 characters of its UUID (length i32 each) |
| G2 | FMT-228 | A name page has behind its references: a count i32 and that many largest keys i64; a count and (index i32, next page key i64); a count and heights u8; a count and (length i32, bitmap of the live keys) |
| G3 | FMT-228 | A path summary page has a count and largest keys i64, and a count and heights u8. A page of node identifiers has one largest key i64 and one height u8, 1 when its child is a record page |
| G4 | FMT-107 | The payload of a root copy goes through the byte handlers like a page |
| G5 (in FMT-294) | FMT-216 | A record with a value on an overflow page is stored whole there, and once more in its page without the value |
| G6 (in FMT-258) | number region | Where a column spans 2^56 or more, its codes are the 64-bit values themselves and not distances (width 57 and above) |
| G7 (in FMT-295) | record kinds | The byte in front of a stored text is 1 when it is compressed: with the symbol table of the page in JSON, with zlib in XML |
| G8 | node history | The list of a node that was removed stays, and a change of its links alone adds no entry |
| G9 (in FMT-257) | FMT-403, first row of the table | … or a region of a record page that repeats what the records hold: no bit |
| G10 | FMT-101 | A crash can leave files `*.tmp<n>` in `update-operations/`; they are not part of the resource |
| G11 | DISK_FORMAT, change log | The digest `operations-sha256` is of these bytes: … (the "canonical typed representation" is not described, so my reader cannot check it) |
| G12 | value dictionaries | The rank record holds its second lane under its key plus one, without a reference; each lane ends with 14 zero bytes |
| G13 | FMT-248 | Links that form a circle in undamaged pages are not found; a walk of such a document does not end |

## Where the bytes and the writer differed

FMT-250 to FMT-259 and FMT-292 to FMT-297 were taken from the bytes and from my reader first and compared with the Java writer
afterwards. The two sources differed here. "Reader" is `tools/format-reader/` as round 1 left it.

| # | Place | The bytes and my reader said | The writer says | Which one the text follows |
|---|---|---|---|---|
| D1 | FMT-253, slot directory | this report: length in the low 10 bits, kind in the high 6. The reader itself had it right | kind in the low 6 bits, length in the high 10 | the writer; the report was wrong |
| D2 | FMT-251, heap end and heap used | two equal numbers of unknown meaning | the length of the heap in memory, with all that the page leaves out put back; not the stored length | the writer |
| D3 | FMT-258, encodings 4 and 5 | one block of numbers for each tag | one block for all tags | the writer. Every page of the corpus with these encodings has a single tag, where both are the same |
| D4 | FMT-259, encodings 0 and 1 | a number of tags | with bit 31 set, a list of tags whose texts are left out follows | the writer; no member has it |
| D5 | FMT-259, encoding 2, length code 3 without *plain* | refused | numbers of entries of a global dictionary | the writer; no member has it |
| D6 | FMT-259, times | the two forms with *plain*, one byte for form and width | also with a dictionary; form and width are uvarints | the writer |
| D7 | FMT-256, exceptions of the types | svarint | one plain byte | the writer. Both have one byte, and the reader did not use the value |
| D8 | FMT-256, exceptions of the widths of values and names | refused | the engine's reader takes them; its writer never makes one | the engine's reader; the note says so |
| D9 | FMT-252, a chunk without bytes | the checksum of no bytes | 0 | the writer |
| D10 | FMT-257, region kinds 2, 3, 6, 7 | never seen | declared, never written | both: assigned, without content |
| D11 | FMT-295, `children` | always there | there and 0 when the resource does not count them; in the raw form of FMT-296 it has no bytes then, but for kinds 52 and 53 | the writer; the members without counts agree |
| D12 | FMT-296, hash and children | one order for all forms | the raw form has `children` before `hash` in kinds 1, 24 and 25 and after it in kinds 52 and 53 | the writer; none of these is raw in the corpus |
| D13 | FMT-259, encodings 0 and 1, size of a dictionary | taken as it is | a negative size would mean a global dictionary that these encodings cannot name. The engine refuses such a text when it is read | refused |
| D14 | FMT-256, place of a value | a record with an exception for its place was not counted under its tag | it counts | the writer |

D3 to D9, D13 and D14 are repaired in the reader, each with a test on bytes written by hand; its test had passed
on all members with every one of them. Neither source alone would have shown them, so the text was then given to
[a third one](#the-text-alone).

## The text alone

FMT-250 to FMT-259 and FMT-292 to FMT-297 were given to an author who saw nothing but this text and the requirements it refers to: no
Java code, no `tools/format-reader/`, no other document. The author wrote a second decoder from it,
[`tools/record-page-decoder/`](../tools/record-page-decoder/README.md), and first a list of questions. Every
question counts as a gap of the text. After the repair the author read the new text again and changed the decoder where the
text now decides something.

**Result.** The decoder reads all 68 members: 2,911 record pages and 3,698 overflow pages, none refused. Compared with
`tools/format-reader/` it has the same 1,537,542 records with a field table, 13,059,454 fields one by one and DeweyIDs.

**What it found in the other two.**

| # | Place | What was wrong | Now |
|---|---|---|---|
| E1 | FMT-216, end of an LZ77 frame | the text did not name the empty token `00` behind a match that ends the frame; read to the letter it refuses 2,001 pages | written down, a reader takes both |
| E2 | FMT-293, region 11, bounds | exact in the text; one f64 further out for a tag with a decimal (632 of 712 tags) | written down |
| E3 | FMT-251, revision of a page | "the revision that wrote the page"; 1,185 first images of a page are one lower than their records | the meaning corrected, and what a reader must not do with it |
| E4 | FMT-256, types | "the first byte of the field"; it is 0 for a true boolean, and the derived form expects 0 for every text | written down for each form |
| E5 | FMT-295, *absent* | `uri` is 0 and not -1 in kinds 2 and 7, `previous` is 0 in the document records, `last` can be none beside a `first` | the column corrected |
| E6 | FMT-297, kinds 41 to 45 | nothing said how a value is found from its id or its id from the value, and that two hash functions are used | both ways described |
| E7 | `tools/format-reader/`, key column of form 4 | from -1 on it counts up; the reader took every key for "none". No document shows it, because reading one follows the first children and right siblings only | repaired with a test; found by comparing the fields |

**The questions.** The author asked 93: 70 before looking at a page (A), 13 with the pages (B), 10 while writing images by hand (C).

| Questions | About | Answer in the text |
|---|---|---|
| A1, A2 | numbers of the index types; the sub-trie of a page of type 15 | FMT-251 |
| A3, C1 | form of the length of the extension block | FMT-203, with an example |
| A4 to A7, B6 | longest varint, unused bits, wrap at 64 bits, part 16, -2^63 | FMT-250, FMT-251, FMT-258 |
| A8 to A14, C6 | heap in memory, seed and byte order of the checksum, parts without bytes, empty page | FMT-251, FMT-252 |
| A15, A16, B1 | end of an LZ77 frame | FMT-216 |
| A17 to A22 | offsets, zero hashes, width 0, last field, filling of a DeweyID | FMT-253 |
| A23 to A26, B13 | node before the first entry, empty runs, order of the paths | FMT-254, FMT-255 |
| A27 to A32, B4, B5, C2, C3 | tag of a slot without a path, distance of an exception, types and widths, how the field is put together | FMT-256 |
| A33, A34 | codec of an unknown region, two decoded lengths | FMT-257 |
| A35 to A39 | order of the tags, width of a lane | FMT-258 |
| A40 to A44, C4, C5 | tag of an array, sizes of dictionaries of times, ids of a global dictionary, calendar | FMT-259, FMT-297 |
| A45 to A49, B2, B7, B8 | which texts and numbers the regions 4, 8 and 11 have, bounds, lost scale | FMT-292 to FMT-294 |
| A50 to A54, C7 | `own` on an overflow page, its flag, remains | FMT-294 |
| A55 to A58, B9 | *absent*, empty compressed text, other forms | FMT-295 |
| A59 to A61, C8 | types, DeweyID and place of `children` in the raw form | FMT-296 |
| A62 to A66, B10, B12, C9 | fields of kind 16, key 0, blocks of values | FMT-297 |
| A12, A67 | LZ4 block, RoaringBitmap: public formats without a reference | with S4 and S3 |
| A68 | kind 35 stands on no record page | FMT-241 has it |
| A69, C10, A70, B3, B11 | the task or a confirmation; B3 is E3 | — |

**The second and the third reading.** After the second reading nine of the 93 were still open, two of them only for want of a public reference, and 13 points were new: six places where the
new text and the pages, or two requirements, contradicted each other (bounds of region 11, width 0, order of dictionary ids of
a sorted load, the unknown codec, the hash forms in FMT-403, the raw kinds), one sentence without a meaning, one in the
wrong place, and the way through the ordered prefix of a dictionary, which was missing. After the third reading none of these was
open; it asked three small ones (which arrays a reader can check, what kinds 42, 45 and 60 count, the count in the root of
a path summary against FMT-501), and they are answered in FMT-259, FMT-297 and FMT-501.

**The decoder by itself.** It maps all 7,418 ids of the dictionaries in the members to their values, and back: 1,215
by the hash tree and 6,203 by the ordered prefix. 2,625 checks on images written by hand cover forms that no member has, and
every cut of these images is refused. Written by nobody: the eight nodes of depth 3 to 10 of a hash tree.

**What is not compared.** `tools/format-reader/` keeps the bytes of a raw record, so for 7,994 raw records only kind and
DeweyID are compared. The author ran one command that listed the processes of the machine and so saw some file names of the engine;
nothing of it is in the decoder.

## The questions, structure by structure

*Room* asks for reserved bits or an extension block whose unknown values are refused by name. *Refuses*
is what the engine did when I wrote such a value and put every checksum right.

| Structure | Room | Bounds checked | Checksum | Refuses what 1.1 could write | Twice | Readable alone |
|---|---|---|---|---|---|---|
| Superblock | layout version, 3 zero bytes | yes | yes | yes, by its own tests | in both files, compared | yes |
| Root copy | three feature words, extension block | yes | yes | yes, by its own tests | two copies on purpose | yes |
| Revision record | none; the time and offset fill it | yes | yes | layout version | in the ring beside the root, on purpose | yes |
| Frame | none | yes | not the length word (K2) | — | no | yes |
| Envelope | version, four free flags, extension block | yes | parent | **yes**: version, each free flag and an unknown kind, for all page kinds the driver read | no | yes |
| Record page | flags, two flag bytes, codec, region kinds | most (S1) | parent | yes: flags and codecs by name; a region kind is stepped over (K1) | S2, K7 | no: an older fragment needs the newer ones |
| Overflow page | envelope | S1 | CRC32C in the reference | yes | G5 | needs its record for the kind |
| Reference block | form byte | yes | parent | yes | no | yes |
| Index leaf, inner page | envelope | yes | parent | yes for the envelope | K10 | side pages need the index type |
| Node history | envelope | yes | parent | yes | no | no: joined lists |
| Name, path, value-index page | slots | yes, but not inside Roaring bitmaps | parent | yes | live keys (S3) | heights are needed to read the children |
| Projection, aggregate, change log | versions, magics | yes in my reader | parent and own hashes | not tried by mutation | hash also in the descriptor | the descriptor is needed |
| Settings, catalogue | `extensions`, version | yes | yes (CONF-114) | yes by their tests | UUID, compared | yes |

"By its own tests" means that the repository has a test for it, which I did not judge anew.

## Limits a user can reach

| What | Limit of the bytes | Stated? | Tried |
|---|---|---|---|
| Revisions | 2^31 - 2 | FMT-247 | 520 |
| Nodes | i64 keys; the trees have six levels of 1,024 at most | no | 2.1 million |
| Length of a value | i32, and it is one page frame, so just below 2 GiB; less by what the engine can hold in one array | no | string of 700 MiB |
| Length of a name | i32 | no | 1,000,000 characters |
| Distinct names and paths | i32 | no | 70,000 names |
| Size of the data file | offsets are frames of 8 bytes in varints; no limit in the bytes | no | 38.7 GB, frame numbers above 32 bits |
| Older fragments of a page | 255, whatever restore window is set | VER chapter | 320 commits with a window of 400, all four types equal |
| Depth of a document | none in the bytes; the JSON parser refuses more than 255 | no | 100 |

**Change:** one table in the FMT chapter. A user meets the length of a value first, and should read it
there and not in an exception.

## Large files and large values

*Round 2. The driver and the stores are not in the repository; the reader is, and maps the data file since.*

**A file beyond 32 bits.** One store, written by the engine: 3,000 small objects, one string that every revision replaces by 60 MiB of
random text, and small changes of the objects before, between and at the end. An offset passes 32 bits at 4 GiB, a frame number
(offset / 8, what the pages hold) only at 32 GiB. The file has 38,701,851,784 bytes and 624 revisions; 555 revision
roots lie above 4 GiB, and 75 have a frame number above 32 bits.

| Revision | What it reads | Reader against engine |
|---|---|---|
| 1 | 15 pages, all below 4 GiB | equal |
| 71, the first behind 4 GiB | 16 pages, 4 above 4 GiB, 12 below | equal |
| 619 to 624 | 16 to 30 pages, 5 to 23 with a frame number above 32 bits, the others below 4 GiB | equal, all six |
| 617, a 60 MiB value above 32 GiB | 17 pages, 6 above 32 bits | read, both checksums right; the engine's text was not recorded |

So one document takes pages from both ends of the file, and varints and hashes hold there. The engine read the same revisions
in a new process.

The disk allows 30 GB, so the space of old values in the middle was given back with `fallocate --punch-hole`. The offsets are real and
were written by the engine; the revisions in the hole cannot be read any more, and the reader refuses them ("says 0 bytes").

The disk was once full by accident, at revision 486: the commit ended in an `IOException`. The reader read revision 485 as the last one,
and the engine opened the store there, went on, and wrote the remaining 139 revisions.

**Values above 64 MiB.** One string in an array, one revision for each size:

| Size | Text | Page frame, bytes | Engine | Reader, by SHA-256 |
|---|---|---|---|---|
| 65 MiB | random; repeating | 68,157,458 | equal | equal |
| 128 MiB | random | 134,217,747 | equal | equal |
| 200 MiB | random | 209,715,219 | equal | equal |
| 255 MiB | random; repeating | 267,386,899 | equal | equal |
| 256 MiB | random; repeating | 268,435,475 | equal | equal |
| 257 MiB | repeating | 269,484,051 | equal | equal |
| 260 MiB | random | 272,629,779 | equal | equal |
| 300 MiB | repeating | 314,572,819 | equal | equal |
| 700 MiB | random | 734,003,219 | equal | equal |

All of them are stored without compression, also text that repeats every 16 bytes: a page as large as these is written as it is.
So the limit of 268,435,456 bytes for a decoded block is never met by a value, and values above it can be read.

The format does not end here, the memory does. 700 MiB took a heap of 10 GiB and 6 GiB for the engine's own allocator, on a machine of
16 GB; with 3 GiB the allocator refused it by name. Larger values were not tried. With 5 GiB of heap, the revision with a value of 256 MiB or more was sometimes stored and the change list
that is written after it was not: the engine logs *"is durably committed, but post-commit cleanup failed"* with an `OutOfMemoryError`, and
`commit` returns. The revision is complete and right. That is not a matter of the format and nothing was changed.

## S1 and S2, the repair

**Requirement.** FMT-246 now holds for every length and number of entries inside a record, with the *end of the
record* as the bound, and names the largest path number and the level of a path. FMT-245 has a fifth clause: a
head that names two heap sizes, or another one than its records have, is refused.

**What was wrong, beyond the four places of S1.** The bound that some readers had was the end of the page. A
length that is only too large by a little then reached into the next record, and the value came back with bytes of a
neighbour and no message. The lengths of a record are now compared once, when its bytes come from the store: after the decode
of a page, after the expansion of a chunk, and for a side image. The bound is the end that the slot directory
states. A record in memory is read as before. The heap size is compared before the page is allocated by it.

**What was tried and given up.** The first form compared at each read of a value. A scan took 6 to 7 % more time. The second
handed the end of the record to the cursor with its position: 3 to 10 % more. Reads of a value are so short that one more
load shows. A comparison at the decode is made once for as many reads as follow.

**What failed before.** The new tests ran on the classes from before the change: 26 of the 40 fail, and in 11 of these nothing was
thrown. A property of the largest path number fails as well, because it needs a method that did not exist.

**Mutation lane** over the lines changed since the first step: 232 mutants, all detected in the last run, no disposition added. In the first run 46
survived, because the lane did not know the tests of the length check; they are associated now. The rest were missing tests and two small
gaps of the check itself: a DeweyID length above 0 in a record without bytes, and a path of level 0, were accepted.

**Suites.** Core: 1,844 classes, 28,039 tests, 204 skipped, none failed, the work budgets among them. It took two runs. The first ended after 1,242 classes,
when `GroupTableSpillPassPlanTest` stopped the worker with an `OutOfMemoryError`, which [the integration document](FORMAT_INTEGRATION.md)
describes for main as well; it passes alone, with and without the change. The second ran the other classes with `-PtestHeapMax=3g`. The budget tests of
the query module: 350 tests, none failed.

**Cost.** Two stores of 4,000 records each (32,001 nodes in JSON, 28,001 in XML), each store written before the change and read
by both versions. A point read moves to a random node and reads its value; a scan does the same in the order of the
keys; a cold pass clears every cache of the process and reads all nodes.

| Bytes allocated | Before | After |
|---|---|---|
| JSON, point read | 205.194 | 205.194 |
| JSON, node of a scan | 27.189 | 27.189 |
| JSON, cold pass | 1,002,290 | 1,002,291 |
| XML, point read | 223.036 | 223.036 |
| XML, node of a scan | 45.826 | 45.826 |
| XML, cold pass | 1,354,467 | 1,354,467 |

| Instructions (cachegrind, compiled code) | Before | After |
|---|---|---|
| JSON, point read | 2,145.5 | 2,145.4 |
| JSON, node of a scan | 546.7 | 547.6 |
| XML, point read | 1,436.2 | 1,436.3 |
| XML, node of a scan | 638.2 | 629.4 |
| XML, node of a cold pass | 2,439 | 2,536 |

| Time in ns, median (least) | Before | After |
|---|---|---|
| JSON, point read | 213.1 (193.7) | 204.4 (188.0) |
| JSON, node of a scan | 40.1 (38.6) | 40.2 (39.0) |
| XML, point read | 216.5 (185.8) | 196.5 (187.6) |
| XML, node of a scan | 40.1 (39.9) | 40.3 (40.2) |
| JSON, node of a cold pass | 260.3 (255.2) | 264.2 (261.6) |
| XML, node of a cold pass | 179.1 (178.5) | 191.1 (187.6) |

The two versions ran alternately on an idle machine, each time in a new process: 16 times for the scan of JSON, 5 times for the others. The others were
taken before the last change, which touches only big numbers. Point reads and
scans are level. A cold pass took 1.5 to 2.5 % more time in JSON and 5 to 7 % in XML, when all pages come from the page cache of
the operating system. *The number for XML did not come back with clean builds of both versions, and the check has another form now: see
[a cold read, measured again](#a-cold-read-measured-again).*

The first version also compared the length in the decoder that reads a number from memory. That cost a JSON scan 3 % of its time at 0.3 % more
instructions, so the comparison now stands only where a number comes from a record that no page decode has checked.

| Page reads (calls of `pread64`, bytes) of a whole process | Before | After |
|---|---|---|
| JSON, 2 and 12 cold passes | 986 (4,659,813), 1,686 (6,475,503) | the same |
| JSON, 100,000 point reads; as many nodes of a scan | 906 (4,465,907) each | the same |
| XML, 2 and 12 cold passes | 948 (4,128,458), 1,569 (5,737,613) | the same |
| XML, 100,000 point reads; as many nodes of a scan | 876 (3,955,200) each | the same |

So a cold pass is 70 reads in JSON and 62 in XML, and a point read or a scan of a store that is in memory
makes none.

A first form of the change cost 48 bytes for each JSON number of an object field: a larger method no longer let the compiler remove
a small object. That form is gone with the comparison at each read.

| Choice taken | Other choice | Its price |
|---|---|---|
| The two heap sizes stay in the head and are compared | write both as zero and reserve them | changes 8 bytes of each record page, and a later release could use them |
| One wrong length refuses its page, or its chunk | refuse the one record at its read | 3 to 10 % of a scan |
| The check stays at the decode of a page, 2 to 3 % of it, and a saving in the same decode pays for it | no check, and a sentence that a checksum is trusted | 2 to 3 % less at run time; a faulty writer gives wrong values without a message |
| The refusal is a `SirixIOException` that names page, record and field, as for other damage of a page | an exception of its own | every caller that names the page would have to change |

### A cold read, measured again

The rule for this step: no read becomes slower, limit 4 %, counts decide first, and the check alone at most 1 % more instructions if it is not paid for.

**Where the instructions of the check go.** Cachegrind over compiled code, a captured page of 1,000 nodes, the check called alone. A
part was found by leaving the others out.

| Instructions for each page of 1,000 nodes | First form | Now |
|---|---|---|
| XML: loop over the slot directory and the lengths | 16,500 | 38,100, with the load from the heap |
| XML: elements (429), their lists of attributes and namespaces | 29,100 | 7,200 |
| XML: attributes (286) | 17,200 | 0 |
| XML: texts (286) | 17,200 | 0 |
| XML: all kinds together | 69,100 | 48,200 |
| JSON: loop over the slot directory and the lengths | 16,500 | 37,100 to 38,000, with the load from the heap |
| JSON: numbers of an object field (250) | 16,200 | 4,000 |
| JSON: all kinds together | 48,900 | 41,100 |
| key columns | 0 | 0 |

The rows do not add up, because the kinds share code. In the first form the loop only asked whether a kind has a length; each kind then
went its own way to its first bytes. Now every record takes the same way: one load of its first bytes, one comparison with the bits of its template. The key
columns cost nothing in either form: a value, a name or a key that lies in a column is put back into its record by the decode, which compares its width.

**What was tried, in the order asked for.**

| Form | Instructions for each node, XML and JSON | |
|---|---|---|
| the first form | 69 to 74, 47 to 49 | each kind of record by itself |
| (a) inside the loop that puts the records together, one flag for the page | 100, 48 | slower: the loop has no registers left, and the time rose by 9 ns |
| (b) lengths in a column, several at once | not possible | a length lies in front of its value and not in a column. Several loads at once from places that do not follow each other are not available in Java without a copy |
| (c) sum and maximum only for DeweyIDs | no gain | the number of bytes of a DeweyID lies at the end of each record, so a sum needs the same load. In the common pass it costs 6 |
| a pass of its own with one comparison for each record, prepared for each template; only a record that looks unusual takes the precise check | 48, 41 | **chosen** |

With DeweyIDs the first form needed 245 instructions for each node, because such pages took the precise check for each record. This was the
really expensive case, and the first measurement did not have it. It is 54 now.

**What pays for it.** The decode worked out the widths of the structural keys from the template again for each record. It now does this once for
each template. That saves 80 to 135 instructions for each node, where the check costs 43 to 54.

| Instructions for each node of a page decode | Before S1 | First form | Now |
|---|---|---|---|
| XML | 1,241 | 1,315 | 1,186, 4 % less than before S1 |
| XML with DeweyIDs | 1,243 | 1,488 | 1,228, 1 % less |
| XML, 12 attributes for each element | 1,458 | 1,589 | 1,455, level |
| JSON | 1,535 | 1,582 | 1,479, 4 % less |
| JSON, arrays of strings | 1,045 | 1,088 | 1,017, 3 % less |

| Time in ns for each node of a cold pass, median (least) of 5 | Before S1 | First form | Now |
|---|---|---|---|
| XML | 192.4 (188.4) | 195.9 (187.8) | 183.1 (181.1), 5 % less than before S1 |
| XML with DeweyIDs | 237.7 (232.6) | 241.8 (239.9) | 227.7 (223.4), 4 % less |
| XML, 12 attributes for each element | 219.1 (218.4) | 220.4 | 210.8 (209.6), 4 % less, 2 runs only |
| JSON | 256.7 (255.7) | 258.2 (257.7) | 250.6 (246.1), 2 % less |
| JSON, arrays of strings | 185.8 (183.9) | 178.9 (171.8) | 172.6 (172.5), 7 % less, 3 runs |

Each version was built from a clean checkout, and they ran alternately. The 5 to 7 % for XML did not come back: with clean builds the first form was level
with the version before it. The earlier classes had been compiled one file at a time, and the order in which the compiler meets the methods alone moves a whole pass by 1 to 3 %.
That is why the counts above come from the parts and not from a whole pass.

An element with more keys than fit into eight bytes takes the precise check. In a store where every element has 12 attributes the
check costs 124 instructions for each node, 1,000 or so for each element, and the decode is level with the one before S1. That is the dearest case I found. **The check alone is
2.9 to 4.4 % of the instructions of a page decode, 8.5 % in that store, and so above the limit of 1 %. The decode with the check is not above the one without it, which is why it
stays at the read.**

**Two refusals more.** A record that names a template the page does not have was decoded with what an earlier page
had left behind under that number. A bit for a left out hash on a kind without one put a hash into another field. A template with a wrong number of fields or
with offsets out of order was not refused either. The checksum finds all of these first unless a writer stored them. They are refused now (FMT-253),
with `RecordPageTemplatesConformanceTest`.

**What the checksum does and does not do.** It is computed over the stored bytes at every read from the store, before the decode, and
is on by default. It proves that the bytes are the written ones. It cannot see a length that was wrong when the page was written. As the check stays at
the read, no wrong length is read without a message. The counts inside the bitmaps of live keys of a name page were an exception, as they belonged to
the format of a library; with S3 they are checked like the others (FMT-291).

## S4 to S6, the text

[FMT-298](../spec/FMT-disk-format.md#fmt-298--byte-handlers-order-deflate-and-lz4) says what `deflate` and `lz4` store and what the
order of the list means, [FMT-299](../spec/FMT-disk-format.md#fmt-299--the-encrypted-stream) the encrypted stream and its key file, and
[FMT-300](../spec/FMT-disk-format.md#fmt-300--assigned-numbers) lists every page kind, record kind, index type and slot of the
revision root with the free numbers. No byte and no product code changed.

**Report and reader were wrong about the order.** Round 1 said that the order of the list is the order of writing. The
stores of the corpus have one handler each, so nothing could contradict it. A store written with two showed it: the first
name is the *outermost* on disk, so `["encryptor", "deflate"]` deflates and then encrypts. The reader failed on both orders
and now reads them; `test_pipeline.py` fails on the reader of before.

**How it is checked.** `ByteHandlerBytesConformanceTest` undoes what the engine wrote with the ciphers of the
platform alone, written from the public text; `test_pipeline.py` goes the other way. `AssignedNumbersConformanceTest`
reads the table and compares each of its 256 cells with the code and with what a reader refuses. The public texts of LZ4
were read for this. Those of deflate, HKDF, HMAC, AES and the stream of Tink could not be reached from the
machine: their parameters are from the bytes and from the source of the library, and the addresses were not opened.

**Two things this showed, both left as they are:**

- Encryption does not bind a page to its place. The associated data is empty, so an intact encrypted page in the place of
  another one decrypts. Only checksums without a key find it.
- `["deflate", "encryptor"]` is accepted though it saves nothing, and a list that mixes `lz4` with a stream is
  refused with a message that speaks of a stream interface and not of the list.

| Choice taken | Other choice | Its price |
|---|---|---|
| The order stays as it is written today | the first name is the first one applied, as most would expect | a change of the writer and of the bytes of resources with two streams, possible only before the freeze |
| Associated data stays empty | the resource, the file and the frame number as associated data | a page can no longer be copied to another place without its key; 0 bytes more; changes every encrypted page |
| The heads of the chapters name no date for the freeze | a new date | only the maintainer knows it |

## S3, the proposal

*This is the proposal as it was accepted for a trial, with "today" for the form before the candidate. What was built differs in the directory, which
the test for one key and the writer need; its numbers are in [PACKED_GAPS.md](PACKED_GAPS.md).*

**What is stored today.** Every index cuts its lists into chunks of 65,536 node keys, so a stored list holds only values
from 0 to 65,535.

| Place | Bytes |
|---|---|
| a list of up to 64 keys | no RoaringBitmap at all: the packed column of FMT-235 |
| a list above 64 keys | `ff` and `Roaring64Bitmap#serialize` of RoaringBitmap 1.6.14: **64 bit, internal to the library**, never turned into runs |
| the same, too large for its leaf | the same bytes on a side page, a marker `fd` in the leaf |
| live keys of a name page, for each dictionary | an i32 length and the same internal form |
| the statistics of a path | `RoaringBitmap#serialize` after `runOptimize`: **32 bit, the published portable form**; not touched by this proposal |

The library has a portable 64-bit form as well, but `Roaring64Bitmap` does not write it. Its own form is a radix tree with
the bookkeeping of its arrays.

**The usual lists do not come here.** In the corpus 7,117 of the 7,268 lists that lie in a leaf have up to 64 keys, 6,615 of them one. The
packed column costs 2.3 bytes per list over all leaves, heads included, and 1.5 where every list has one key. None of the
three forms below gets near that for one key, so the column should stay in every case. The question is only about the 151
longer lists and the 418 bitmaps of live keys that are not empty.

**The three forms.**

- **(a)** as today.
- **(b)** the published format, [RoaringFormatSpec](https://github.com/RoaringBitmap/RoaringFormatSpec). Its 64-bit extension
  is a u64 count of 32-bit bitmaps and a u32 with the high bits before each. As a chunk needs no more than 16 bits, the 32-bit form is
  enough and is 12 bytes shorter.
- **(c)** a form of our own, *packed gaps*: a form byte; count − 1 and the first key as u16; then for each 128 gaps their width as u8, the
  least gap as a varint, and each gap minus the least in that width. Form byte 1 is a bitmap, taken when
  it is shorter. It is the technique that FMT-235 already uses for its columns.

**Bytes per list.** Three kinds of keys: gaps of 1 to 15 at random, consecutive keys, and keys at random below 10 million (1,000 keys then lie in 153
chunks, so these are 153 lists).

| Keys | Order | (a) today | (b) 64 bit | (b) 32 bit | (c) packed gaps |
|---|---|---|---|---|---|
| 1 | | 60 | 30 | 18 | 5 |
| 2 | gaps 1–15 | 62 | 32 | 20 | 7 |
| 10 | gaps 1–15 | 78 | 48 | 36 | 12 |
| 1,000 | gaps 1–15 | 2,058 | 2,028 | 2,016 | 521 |
| 100,000 | gaps 1–15 | 102,656 | 102,266 | 102,110 | 51,637 |
| 10 | consecutive | 78 | 48 | 36, as a run 15 | 7 |
| 1,000 | consecutive | 2,058 | 2,028 | 2,016, as a run 15 | 21 |
| 100,000 | consecutive | 16,500 | 16,440 | 16,416, as runs 30 | 1,576 |
| 10 | random | 600 | 300 | 180 | 50 |
| 1,000 | random | 10,874 | 6,284 | 4,448 | 2,805 |
| 100,000 | random | 208,874 | 204,284 | 202,448 | 121,119 |

The rows for 1, 2 and 10 keys show what the forms would cost there. An index stores such lists in the column, only live keys can be so
few.

Over the corpus:

| Bytes | (a) today | (b) 64 bit | (b) 32 bit | (c) packed gaps |
|---|---|---|---|---|
| the 151 lists above 64 keys, 47,282 keys | 103,473 | 98,792 | 96,980 | 16,630 |
| the 418 sets of live keys, 2,353 keys | 29,012 | 16,410 | 11,394, with runs 11,067 | 2,744 |

The first column of the second row also has the 62 empty sets.

**Work and allocation per list**, gaps of 1 to 15. Encoding starts from a sorted array and decoding ends in one, so (a) and
(b) include the building and the walking of the bitmap object. Instructions were counted with cachegrind after the
code was compiled.

| Keys | | (a) today | (b) 64 bit | (b) 32 bit | (c) packed gaps |
|---|---|---|---|---|---|
| 1 | encode: instructions, bytes allocated | 1,197, 368 | 1,259, 408 | 952, 240 | 356, 0 |
| | decode | 1,618, 928 | 1,733, 840 | 986, 488 | 373, 0 |
| 2 | encode, instructions | 1,778 | 1,995 | 1,246 | 689 |
| | decode, instructions | 2,108 | 2,621 | 1,239 | 677 |
| 10 | encode | 5,362, 1,312 | 4,597, 488 | 3,316, 320 | 2,065, 0 |
| | decode | 3,369, 944 | 4,353, 856 | 2,234, 504 | 1,356, 0 |
| 1,000 | encode | 300,345, 102,880 | 170,796, 7,016 | 83,537, 6,848 | 35,914, 0 |
| | decode | 69,806, 2,920 | 195,559, 2,832 | 51,109, 2,480 | 27,203, 0 |
| 100,000 | encode | 31.8 M, 10.2 M | 14.2 M, 569,008 | 8.5 M, 567,496 | 3.5 M, 0 |
| | decode | 8.0 M, 113,960 | 10.8 M, 112,816 | 5.6 M, 108,240 | 2.6 M, 0 |

The allocation of two keys is between those of one and ten.

**What the table does not say about (c).** The array it decodes into belongs to the caller. `NodeReferences` already has a form that
holds an array, so a reader that walks a list needs no bitmap, but the array has 8 bytes per key: 8,016 bytes
for 1,000 keys against 2,920 today, and 524,304 for a full chunk against about 9,000. Where a set is intersected or changed, as
in the writer that folds deltas into a list, a bitmap must still be built from the keys, which today comes ready from the bytes:
that is the encoding row of (a) for the build. A list with form byte 1 can be turned into a bitmap by word. A test of one key in a
long list has to walk half of a list in (c); in (b) it is a binary search. These have to be measured on the real paths before
the change is accepted.

**Who else can read it.**

| Form | Readers |
|---|---|
| (a) | the Java library, in the versions that keep this internal form. No specification. Our Python reader does it from the source of the library |
| (b) | the official libraries for Java, C and C++, Go and Rust, and others; written down publicly |
| (c) | whoever has our specification: 5 fixed bytes and one loop, about 20 lines. The reader needs the same loop for the columns of FMT-235 |

**Recommendation: (c), for the lists above 64 keys and for the live keys.**

1. (a) should not be frozen. It is the largest in every row, no document describes it, and a new version of the library may
   write other bytes. FMT-201 cannot promise a layout that we do not own.
2. (c) needs 16 % of the bytes of today in the corpus and half or less in every other row but the random ones, there 26 and 58 %. It has the
   fewest instructions and no allocation of its own, and a length can be checked before the first key is read. The
   price is a layout that we have to specify, test and maintain, and that no other tool knows. As nobody can read the page around the list without our
   specification either, that is worth little.
3. The live keys of a name page are the keys of the records of its dictionary; in every store of the corpus and in all
   random stores both sets were equal. So they are stored twice, and I first thought of leaving them out. They
   have a purpose, though: `Names` opens a dictionary by them without a walk over the numbers of all names that were ever
   removed (up to the largest number). They should stay, in form (c): 2,744 bytes instead of 29,012. These keys are not cut into chunks.
   A dictionary of more than 32,768 names passes 65,535, so here the first key has to be a varint and the count too.

If a list has to be readable by other tools, the second choice is (b) in 32 bit with `runOptimize`: a published format, less work than today, and
only 6 % fewer bytes in the corpus.

| Choice | Its price |
|---|---|
| (c), recommended | a requirement of its own, a writer, a reader, damage tests; the measurement of the folding writer and of the test of one key; new corpus |
| (b) 32 bit | about 80,000 bytes more than (c) in the corpus, allocation at each read; small change of code |
| (b) 64 bit | 12 bytes more for each list than 32 bit, for high bits that are always 0; the class that writes it takes more instructions to decode than today |
| (a) with a sentence and a golden vector | no work now; the library can never be updated without a check of its bytes, and a second reader has to copy the radix tree |

## Checked and found right

- **Content.** Every revision of every store equals the document that the engine or its recorded
  answers give:

  | Stores | Revisions equal |
  |---|---|
  | 66 members of the corpus | 597 of 597 |
  | 68 random JSON and XML stores of all four versioning types, with inserts, removals, renames, reverts, truncation and rollbacks | 2,075 of 2,075 |
  | 8 stores whose process was killed at a random moment | about 3,266 of 3,271; the rest are last commits whose text the driver had not yet written down |
  | 420,000 records, 2.1 million nodes | 4 of 4 |
  | 28 stores of special shapes, number widths, extremes and long fragment chains | all; one number with the exponent 30,000 is printed in another spelling |
  | 14 random projections | about 1.0 million cells, none missing, none extra |
  | 2 temporal aggregates | 1,334 of 1,334 groups |

- **Every byte is explained** in all of them: each page is named by a revision, every other byte is zero.
  After a kill, up to 8 pages and one revision record lay behind the last root copy; the next open
  removed them.
- **Checksums.** Each page is covered by the reference that names it, the root by its revision record.
- **Unknown values.** 162 targeted cases on `json-values`: every unknown page version, page kind,
  envelope flag and region codec that the driver read was refused with an error that names it.
- **Changed bytes with checksums put right.** 23,560 variants of four revisions in three stores: 9,139
  refused, 6,782 with another answer, 217 without an end (K3), 7,422 with the same answer. The last
  number is mostly pages the driver did not read, and the fields named in S2 and K4. I did not judge
  each of the other answers: a changed character of a text is another text and no fault.
- **Text files.** Checksums and member names of 176 databases.

## Not checked

- The row form, beyond that slot 14 and page kind 22 are free for it in the base.
- That a 1.0 *writer* refuses what a 1.1 wrote.
- Values between 700 MiB and 2 GiB, more than 2.1 million nodes.
- `operations-sha256` (G11); the hashes of nodes, which my reader reads and does not compute.
- Power loss. The kills were of a process, so the system still wrote what it had.
- Byte mutation of projections, aggregates, change logs and vector pages. Pages the driver did not
  read count as "same" in the runs, so these say nothing about them.
- Windows, ARM, and the platform's LZ4 and Deflate against the Java ones.
- Time on a real disk, and of queries. [The cost of S1 and S2](#s1-and-s2-the-repair) is timed on this machine for reads of nodes only.
- Mutation of the reader itself. Its test found one fault of the reader: it did not compare a revision
  root with the hash in its revision record. It does now, and all stores were read again.

## Choices a maintainer could take differently

| Choice taken | Other choice | Its price |
|---|---|---|
| M1 is repaired here, since it is test code and the archives are final after the freeze | report only | the corpus could be frozen with the false rows |
| Two small members were added | lengthen existing members | changes the files of members others may have compared |
| The test of the reader runs in the Python job of the CI, outside its coverage | leave it to be run by hand | it would stop working unnoticed |
| K1 stays | refuse unknown region kinds | a later release would need a feature bit for each new column, though the old reader answers right without it |
| Two members for the key columns of XML | only the name of an open gap | six forms that no XML store of the corpus showed |
| The reader maps the data file | read it whole | a file has to fit in memory |
| A path of level 0 is refused, and a DeweyID length in a record without bytes | accept both, as before | a wrong byte that no one names |

The choices of S1 and S2 stand [there](#s1-and-s2-the-repair), those of S3 [in the proposal](#s3-the-proposal).
