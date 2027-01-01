# Audit of the 1.0 on-disk format before the freeze

**Read:** `main` at `0f01d501e` and seven storage-format branches, on 2026-12-25. **Changed:** nothing
in the product by the audit itself; [section 0](#0-state-of-the-repairs) says what the repairs changed since. This page lists what would be regretted after the freeze, ranked, each with its
evidence, the smallest change and the cost. Byte counts come from stores built for this audit; there
are no timings in it. The one later commit on `main`, `919920878`, adds a planner and changes no storage code.
Requirements of the FMT chapter that only a branch defines are written *branch 228*, without the prefix,
because no chapter on `main` defines them yet.

A change is only *needed before the freeze* if a later release could not make it. FMT-403 already
allows additions: a new page kind, codec, record kind or extension entry behind an `incompat` bit. What
it does not allow is changing the meaning or width of a field that every 1.0 store already holds. So a
reader that is too tolerant is listed under *should be*, not under *must be*: the feature words cover it.

## 0. State of the repairs

The repairs are on the branch `claude/sirixdb-format-audit-repairs-ik2kqm`, on top of the integrated format.
Sections 1 to 7 stay as they were written against `main` and the single branches; where a repair differs
from the proposal, this table is right. Every item is one commit, or two when the archives of stored
examples had to be written again, and can be taken out alone. "Work" compares the code before and after the item.

| Item | State | Requirement | Bytes | Work | Not covered, and what differs from the proposal |
|---|---|---|---|---|---|
| M1 | done, last commits, for the maintainer to decide after the timing | FMT-249 | 8 per HOT child and overflow reference, and 8 per older fragment, once for each stored page instead of in every parent ([since 2026-12-29](FRAGMENT_CHECKSUMS.md)); 1 per record or node-history page with overflow references: +1.5 % in the test store below | one hash per page read from the file, see below | offsets in the side map of a HOT leaf (long postings, projection segments) stay without one: the content hash beside them is checked |
| M2 | done | FMT-502 | 0 to −3 per path and name | the same number of fields; a varint instead of four bytes | the count stops with an error at 2^63−1 |
| M3 | done | CONF-113 | settings file 775 → 774 bytes with the checksum of S2 | none in a read or commit | |
| M4 | settled by the merge | none needed | 0 | none | checked: `ChangeLogSlab.FORMAT` is 5 and `TemporalAggregateIndexes.FORMAT` is 6 |
| S1 | done, although it was not on the list of repairs: without it a page refused because of M1 would again be answered as "no record". The maintainer accepted the error on 2026-12-26 | FMT-248 | 0 | none on a page that can be read | |
| S2 | done | CONF-114 | 30 per file | one hash when a file is opened or written | the sidecar files of update operations and the publish record; a settings file changed by hand is refused |
| S3 | done | CONF-115 | 12 per catalogue | none in a read or commit | |
| S4 | done | FMT-245 | 0 | two int comparisons per page read from the file | the page key of HOT pages and older fragments (pull request 1672 adds that requirement) |
| S5 | done | FMT-246 | 0 | one comparison per stored length | the counts inside a RoaringBitmap of live keys; without a checksum a bitmap longer by one is not refused |
| S6 | done | FMT-503 | 4 plus the name, only for a freed entry that another name follows in its probe chain | the work of the probe, only for colliding names | pull request 1711 repairs the same fault in memory only; one of the two is needed |
| S7 | done | FMT-224 | −27 per revision root, −4 per name page, and one record page per store | one page less at creation | index type 2 and slot 1 stay retired; a test in pull request 1682 names the removed constant |
| S8 | done | FMT-305 | 0 per node, fewer nodes for long keys | one shift per key extraction and one addition per key byte; the vector path is unchanged | counts below |
| S9 | done | FMT-247 | 0 | one comparison per commit | the last revision is 2^31−2. Opening a resource holds the times and offsets of all revisions in arrays, so memory ends earlier |
| S10 | done with M3 | CONF-113 | `dbsetting.obj` 167 → 132 bytes, checksum included | none | |
| S11 | done | FMT-102 | 0 | two comparisons per opening | |

**S8, what it brings.** 60,000 names that share a prefix and differ in places far apart, in a NAME index.
Only NAME keys can be longer than 255 bytes; CAS keys end at 236.

| Built by | Prefix | Nodes | Height | Mean depth of a leaf |
|---|---:|---:|---:|---:|
| single insertions, before | 301 | 69 | 6 | 3.22 |
| single insertions, after | 301 | 14 | 2 | 1.91 |
| bulk build, before | 300 | 49 | 3 | 2.40 |
| bulk build, after | 300 | 33 | 2 | 2.00 |

**M1, what it costs.** Test store: 20,000 records with a CAS index and five commits of 200 changes, `SLIDING_SNAPSHOT`
with a window of 4.

| Store | Integrated format | With all repairs but M1 | With M1 |
|---|---:|---:|---:|
| page bytes | 1,768,509 | 1,768,119 | 1,795,258 (+1.5 %) |
| of it parents of HOT leaves (kind 13) | 7,895 | 7,895 | 17,557 |
| of it indirect pages (kind 4) | 21,229 | 21,229 | 38,607 |
| of it revision roots (kind 5) | 1,310 | 1,171 | 1,174 |

Instructions of the reading thread without the compiler, counted with callgrind on compiled code. Every operation starts
with empty caches and opens the database, because only a page that comes from the file is hashed.

| Operation | Without M1 | With M1 | Difference |
|---|---:|---:|---:|
| hash of 256, 4,096 and 32,768 bytes | | 1,512; 9,234; 66,890 | about 900 and 2.1 per byte |
| open a revision | 12,269,764 | 12,342,686 | +0.6 % |
| point read through a CAS index | 18,966,512 | 18,863,181 | −0.5 % |
| scan of the document | 612,425,870 | 614,601,442 | +0.4 % |
| group by one field | 643,240,111 | 648,231,814 | +0.8 % |

The point read cannot cost less with a hash more, so differences below about 1 % are not resolved by this
count. An estimate from the cost per byte: one HOT leaf and up to three older
fragments of about 3,000 bytes per page of the document are about 25,000 instructions, 0.1 to 0.2 %. A read of cached pages does no more hashing.

**A commit does.** It reads older fragments of index leaves from the file, and each of them is hashed. A commit of one
record in the store of orders hashes about 300 pages with 1.86 MB. That took 21 % more instructions than on main at first,
most of it because the library reads a memory segment through a virtual call for each 8 bytes. `SegmentXxh3` computes the
same XXH3-64 in a loop over the segment itself, for every page longer than 240 bytes and with or without M1:

| Commit to the store of orders | Main | With M1, hash of the library | With M1, own loop | Own loop, ordered search | And one key array for a rebuilt leaf |
|---|---:|---:|---:|---:|---:|
| 1 record, instructions | 34.93 million | 42.26 million (+21 %) | 36.48 million (+4.4 %) | 35.91 million (+2.8 %) | 35.94 million (+2.9 %) |
| 1 record after 700 commits | 31.43 million | 39.39 million (+25 %) | 33.47 million (+6.5 %) | 32.93 million (+4.8 %) | 33.11 million (+5.3 %) |
| 200 records, instructions | 770.1 million | 839.3 million (+9.0 %) | 819.7 million (+6.4 %) | 772.6 million (+0.3 %) | 753.8 million (−2.1 %) |
| 5,000 records, instructions | 8,545 million | not counted | 9,036 million (+5.7 %) | 8,756 million (+2.5 %) | 8,589 million (+0.5 %) |

The last two columns have another cause and are no repair of M1: a commit looked up each key of a leaf that leaves the versioning
window in the newer leaves, one search per key, and a search in packed keys (part 6) costs more than in main's leaves. The keys
ascend, so `HOTLeafPage.findEntryFrom` goes on behind the key before. A commit also rebuilds the leaves it changes from
their fragments, and made a key array and a search for each entry. It now allocates less than on main: one record
4,067,557 → 3,509,292 bytes, 200 records 76.9 → 65.9 MB, 5,000 records 2,036 → 1,972 MB.

The rest is the price of M1. After 700 commits one record takes 31.46 million instructions with the own loop when the hash is
not verified, and two million more when it is; with 200 records it is 7 of 820 million. The
table above was counted with the hash of the library, so the reads cost less now than it says.

Decoding a parent page allocated 16 bytes more for each older fragment it names, because the entry holds the
hash: 217,560 → 250,328 bytes for a full page with two fragments per reference. That is repaired on 2026-12-29:
the checksums of older fragments stand once, in the page that follows them ([design](FRAGMENT_CHECKSUMS.md)), and an
entry holds a revision and a key. A decode allocates 184,792 bytes.

*Can the hash be taken over bytes that are read anyway?* Yes. It covers the stored frame, which the reader loads
whole when it verifies; the one path that loads parts of a frame is used only with verification off.

*Do both ways cost the same?* The hash in the reference and the hash behind the length word cover the same
bytes of the same pages, so the work of a read is the same. They differ in bytes (0.04 % and 1.9 % against 0.15 % and 0.18 % in the two
stores of [M1](#m1-references-without-a-checksum)) and in what they find: only the first finds an old page at the right offset. The first is built.

*Timing.* Nothing here is a timing. The paired run is a stage of its own in the driver, old arm the commit
before M1:

```bash
bundles/sirix-benchmarks/scripts/format-integration-timing.sh <directory> checksums
```

A small trial of the stage with the kit for parent pages alone ran to its end on a shared cloud machine.

*To take it out:* first the commits that moved the checksums of older fragments into the pages
([FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md)); the steps below were tried without them. Then revert seven commits, newest first: "style: format of the new sources and tests" (which only moved lines;
format again afterwards), "perf: a fragment entry with its checksum takes no more memory",
"test(format): an overflow page of the background flush keeps its
checksum", "test(format): checksums of fragments read past the caches
and of projection fragments", "Expect the checksum form in the stored bytes of the kill-switch page", "Write both
fixture archives again for FMT-249" and "Store a checksum in every reference to a page", and take
`OwnedRecordPageChecksumConformanceTest` out of `.github/mutation-test-associations.toml`. Since the merge of
main one place conflicts: `VersioningType.olderFragmentKeys`. Keep the method and take main's
`new PageFragmentKeyImpl(newestFragment.getRevision(), reference.getKey(), ...)` for the newest fragment. This was tried
again on 2026-12-29: nothing of M1 is left in the main sources, they compile, and the 77 tests of the reference block, the
fragment chains and the [random histories](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) pass. With the first of the six
reverts, which came later, main and test sources compile too, and the reference block, the fragments and the histories pass.
The fixture archives conflict, as they must: write them again.
Tried once more on 2026-12-29 after main's #1733 and with the seventh revert: a second place conflicts,
`NodeStorageEngineReader.getSlottedValue`, where the newer side stays (these commits changed only a log line there). Main and test
sources compile, and 109 tests of the reference block, the stored references, the node histories and the random histories
of JSON and XML pass. Two rows of the [corpus inventory](../spec/FMT-corpus-inventory.md) then change
([how](FORMAT_INTEGRATION.md#taking-a-part-out)).

**The damage runs again,** same tool, seeds and trials as in [section 6](#6-the-damage-runs), over a store
that each build wrote itself:

| Run | Build | Trials | Refused or declined | Wrong answer, no message | Raw exception | No end, memory | Unchanged |
|---|---|---:|---:|---:|---:|---:|---:|
| every region, seed 11 | without M1 | 860 | 443 | 3 | 1 | 0 | 413 |
| | with M1 | 860 | 454 | **0** | 0 | 0 | 406 |
| kinds 1, 9 and 12, seed 77 | without M1 | 900 | 591 | 88 | 13 | 3 | 205 |
| | with M1 | 900 | 763 | **0** | 0 | 0 | 137 |
| kinds 1, 9, 12, 13 and 21, seed 99 | without M1 | 560 | 339 | 34 | 3 | 1 | 183 |
| | with M1 | 560 | 410 | **0** | 0 | 0 | 150 |
| every image, checksums off, seed 5 | without M1 | 360 | 123 | 12 | 5 | 1 | 219 |
| | with M1 | 360 | 110 | 9 | 7 | 0 | 234 |

*Why the column is not 0 without M1.* All 125 wrong answers with checksums on are in the pages that M1 is about: HOT leaves (kind 12),
older fragments of record and node-history pages (kinds 1 and 21) and overflow pages (kind 9). The damaged byte is a value, a key
or a member of a posting, and every value of it is a legal one, so no decoder can see it; the strict
decoders of S4 and S5 find only what contradicts itself. The reads without an end follow a changed neighbour key inside a
stored path node, which is legal in the same way. With checksums switched off by the user, M1 checks
nothing, and the same is true of the last two rows.

**Found on the way and not repaired.** None of the five comes from this branch. (1) `keyForName` of a read
transaction (`access/trx/node/AbstractNodeReadOnlyTrx.java#keyForName`) hashes the name and ignores collisions, so it
gives the key of the first of two colliding names. (2) A writer reports the name counts of the last commit
inside an open transaction. (3) `readRevisions` loads the time and offset of every revision when a resource is opened.
(4) `XmlDiffScriptPropertyTest` found an XML difference whose script cannot be applied ("Couldn't select node"), with
the seed 6355470259277203292: `<root><a><a/>x</a><a/></root>`, remove node 2, then move it. The integrated format without
the repairs fails on the same sample. (5) `getValueNode()` of an XML transaction throws a `ClassCastException` on a
text node (`access/trx/node/xml/XmlNodeReadOnlyTrxImpl.java#getValueNode`): `TextNode` is no `ImmutableValueNode`.

**Mutation lane.** On the lines that these repairs change, the lane makes 356 mutants of the core module. Its last run
killed 345. Six more, in `NodeHistoryFrame` and `HOTIndirectPage`, die in tests that this run did not select and that are
now named in `.github/mutation-test-associations.toml`; that was tried with the same changes made by hand. One is recorded as equivalent.
The lane stays red over four that no test reaches, in lines that the repairs only moved or formatted again: three in the
diagnostic log line of `getSlottedValue`, one in `getValueNode()` above. It also names four
older entries of `.github/mutation-dispositions.toml` as stale, for `mergeIntoStoredLeaf` and `NodeHistoryEncoder`; the
integrated format changed those methods, the repairs did not, so their claims are left to that branch.

## 1. Must be changed before the freeze

| # | What | Smallest change | Bytes | Work |
|---|---|---|---|---|
| M1 | Three kinds of page reference carry no checksum, so damage gives wrong answers | store the XXH3-64 of the page beside the key, as every other reference does | +8 per HOT child, older fragment and overflow reference, +1 per HOT child for the form byte: 0.04 % after a load, 1.9 % after 50 small commits | small in the writer (the hash is computed already), one hash per page read cold |
| M2 | The number of values of a path and of a name is an i32 that wraps; the store cannot be opened normally afterwards | write both as an unsigned variable-length long | 0 to −3 per path and per name | small |
| M3 | Settings name Java classes, and an encrypted store holds the absolute path of its key | stable names, and no path | 0 in the data file | small |
| M4 | Two branches give the change-log slab format number 5 two meanings | the later merge takes 6, or the two are merged as one form | 0 | none before the merge |

### M1. References without a checksum

*Where.* A reference whose page has no stored hash is read without a check and without a message:
`io/AbstractReader.java#verifyChecksumIfNeeded` ("No hash to verify"). No hash is stored for

- the children of a HOT indirect page: key and fragments only (`page/PageKind.java#HOT_INDIRECT_PAGE`);
- the older fragments of any page: revision and key only (`readPageFragments` of `SerializationType` on that `main`); in
  `rwto29` also those of the new node-history page (kind 21);
- the overflow references of a record page: key only. (Projection segments and long postings carry
  their own content hash and are safe.)

*Evidence.* One bit flipped per trial, checksums on, `main`; [section 6](#6-the-damage-runs) has every
region.

| Damaged page | Trials | Refused or declined | Wrong answer, no message | Raw exception | Out of memory or no end |
|---|---:|---:|---:|---:|---:|
| record page (kind 1) | 392 | 271 | 14 | 2 | 2 |
| HOT leaf (kind 12) | 392 | 282 | 43 | 2 | 0 |
| overflow page (kind 9) | 392 | 184 | 23 | 7 | 4 |
| record page, versioning `FULL` (no older fragments) | 200 | 121 | 0 | 0 | 0 |

The remaining trials changed no answer. The last row is the control: without older fragments no damage
of a record page gave a wrong answer, so the fragments are the cause. No page that its
parent always hashes gave a wrong answer with checksums on.

*Why it cannot wait.* The rule "checksums are verified on read" holds for most pages, so nobody will
look for the rest. A hash added later is missing in every page already written, and a 1.0 reader refuses
the new form. Four branch requirements also rely on it: *branch 234* and *235* (`4zqbxe`), *238* (`wo4htg`)
and *604* (`8e42tr`) leave out checks in a HOT leaf because "the page checksum protects it (FMT-202)".
For a HOT leaf that is not true today. *Branch 228* (`i1395`) even forbids a hash for a HOT child. And hash
form 2, reserved for ledger hashes (FMT-225), cannot cover these references, because they have no
hash-form byte. `docs/TAMPER_EVIDENCE_PLAN.md` names the fragments and assumes that HOT trees are hashed.

*Smallest change.* Use the reference form of ordinary pages: a hash-form byte per reference (or, with
*branch 228*, the one per block, where a HOT child then sets its hash bit) and eight bytes of hash, also in
each fragment entry and overflow reference. The writer has the value: it hashes every page it writes
(`io/filechannel/FileChannelWriter.java#writeSpilled`), and a reference that becomes a fragment entry still holds
it.

*Cost,* counted in a store of 100,000 records with a CAS, a PATH and a NAME index, `SLIDING_SNAPSHOT`:

| Store | Page bytes | HOT children | Older fragments | Overflow references | Added |
|---|---:|---:|---:|---:|---:|
| after the load | 7,013,731 | 299 | 4 | 0 | 2,723 (0.04 %) |
| after 50 commits of 20 changes | 23,256,538 | 6,745 | 47,092 | 0 | 437,441 (1.9 %) |

Reads hash each HOT leaf and each older fragment once when it comes from the file; pages in the cache
cost nothing. Whether that is measurable has to be timed (commands in [section 7](#7-commands)).

*The alternative* is eight bytes behind the length word of every page frame, seeded with the offset of
the frame: 0.15 % and 0.18 % in the same two stores, and it also covers the length word. It is cheaper
but it does not find an old page left at the right offset by a lost write, and it does not help ledger
hashes. Recommended: hashes in the references.

### M2. Counts that wrap

`PathNode.references` (`node/NodeKind.java#PATH`) and the occurrence count of a name
(`node/HashCountEntryNode.java#incrementValue`) are i32, and are incremented without a check
(`index/path/summary/PathNode.java#incrementReferenceCount`). One more value than 2,147,483,647 on one path writes
−2,147,483,648 without an error, and reading the path summary back then fails with
`references must be >= 0!`. This was run with the production
classes on a record whose count was set to the limit, not by storing two billion values. A path is one entry per
*distinct* path, so all rows of a table count on the same one: 21 times the 100 million rows of the
documented ClickBench import are enough, and an array of numbers needs far fewer bytes. The child and
descendant counts beside it are already 64 bits wide.

*Change.* Write both with the unsigned variable-length form already used in the same record, hold them as
`long`, and add an exact increment. A path with fewer than 2^28 values takes 1 to 4 bytes instead of 4.

### M3. Settings that name code and places

- `persistenter` holds `io.sirix.node.NodeSerializerImpl` and `byteHandlerClasses` holds the class of
  each handler. They are read with `Class.forName` (`access/ResourceConfiguration.java#deserialize`),
  and CONF-102 fixes the names. Renaming or moving a class after 1.0 then makes every store
  unreadable, another implementation has to imitate Java names, and a file decides which class is
  loaded and constructed. FMT-201 replaced enum ordinals by stable ids for the same reason.
- An encrypted resource stores the absolute path of its own directory as the place of the key
  (`io/bytepipe/ByteHandlerKind.java#ENCRYPTOR`). An encrypted database that was moved to another
  directory no longer opens (`No file for encryption key found`), although the key
  moved with it. A backup restored to another place would meet the same refusal.

*Change.* `"persistenter": "default"`, handler names `deflate`, `lz4`, `encryptor`, and no path (the key
lies in the resource; an external path may stay as an explicit option). No byte of a page changes.

### M4. One number, two formats

`8e42tr` and `wo4htg` both raise `ChangeLogSlab.FORMAT` from 4 to 5. In the first it means the old
layout with narrower timestamps, in the second the column layout of *branch 237*. Each branch is right alone;
if both merge, git reports a conflict in the layout but not in the number. Also, *branch 239* of `wo4htg`
refers to a leaf mode of FMT-210 that `4zqbxe` removes. Requirement numbers and page kind 21 do not
collide.

## 2. Should be changed before the freeze

| # | What | Evidence | Smallest change | Cost |
|---|---|---|---|---|
| S1 | An unreadable overflow page makes a value disappear, or a read never ends. A defect of the reader, not of the format, but 1.0 should not ship with it | `access/trx/page/NodeStorageEngineReader.java#lookupSlotOrCached`, `access/trx/page/NodeStorageEngineReader.java#lookupSlotWithGuard` and `index/path/summary/PathSummaryReader.java#moveTo` catch the error and answer "no record"; the constructor of `PathSummaryReader` then loops for ever. Seen from a single bit in a length word (`length of kind 9`) and in an image | pass the error on | 0 bytes |
| S2 | The resource settings, `dbsetting.obj` and the index catalogue have no checksum | one bit of every byte of each file flipped: 17 of 834, 115 of 168 and 138 of 1,125 were accepted in silence (a few are harmless, such as `tRue`). Among them the restore window, the valid-time paths, the incarnation id, the database id, and paths of index definitions. Two in the catalogue gave wrong answers (an index id changed, so the index reads as empty) | a last member or attribute with the XXH3-64 of the text before it | about 30 bytes per file |
| S3 | The index catalogue ignores attributes and elements it does not know, and `dbsetting.obj` checks its names with `assert` only | the same runs: a misspelled `validTimeFormat` is accepted; `access/DatabaseConfiguration.java#parseConfigFile`. FMT-403 promises the opposite for settings | refuse unknown names; give the catalogue a version attribute | about 12 bytes per catalogue |
| S4 | Unknown bits that FMT-403 says are refused are accepted: structural flag `0x40` of a record page (`page/PageKind.java#deserializeSlottedPage`), bits 3 to 7 of the record-page header flags, negative reference counts (`deserializeReferencesPage4` of `SerializationType` on that `main`, read as "no reference"), one region kind twice in a table. The page key, revision and index type that a page carries are not compared with what was asked for (a record page compares its key only with its other fragments), so nothing in an intact page from another place gives it away | by reading, and by flipping each byte of the page heads with checksums off: revision, index type, the second key, header flags and salt of a record page, key and revision of a HOT leaf, and key, revision and height of a HOT node changed no answer; the feature words make it repairable later | refuse them | 0 bytes |
| S5 | Lengths are used before they are checked: commit message (`page/PageKind.java#REVISIONROOTPAGE`), the arrays of the name and path-summary pages (`page/PageKind.java#deserializeMaxNodeKeys`), node-history lists | with a checksum that matches or is off, one flipped bit gave `OutOfMemoryError` in pages of kinds 2, 5, 6 and 12 and in the node history; with checksums **on** in two record-page fragments and one overflow page (M1) | compare with the bytes that remain | 0 bytes |
| S6 | A freed name slot gives one name two keys. `Aa` and `BB` collide; delete every `Aa`, insert `BB`: the document then holds `BB` as key 2113 and as 2112, and the lookup by name finds only the second | run with the public API; described as a known limitation in `index/name/Names.java#addCount`, which says that the repair needs a mark in the stored dictionary | state in the specification that a count of 0 marks a slot that was used, and stop removing the entry. The bytes for it exist | one dictionary entry per deleted name |
| S7 | Structures that nothing uses: the changed-nodes tree (slot 1 of the revision root, i64 maximum, level byte, an empty tree at creation) and `numberOfArrays` of the name page | `access/trx/page/StorageEngineWriterFactory.java#createStorageEngineWriter` creates the tree; no code adds or reads a record. `page/PageKind.java#NAMEPAGE` | drop them and retire slot 1 and index type 2 | −27 bytes per revision root (10 % of it), −4 per name page |
| S8 | A HOT node whose key bits lie more than 8 bytes apart cannot use key bytes behind 255, because its positions are one byte each and count from the start of the key. Long common prefixes (URLs) then give small nodes and more pages | `index/hot/page/HOTIndirectPage.java#createFoldedNode`, `index/hot/HOTIncrementalInsert.java#prepareCompatibleChild` | count the positions from the first used byte, which the node already stores as `mostSignificantBitIndex` | 0 bytes |
| S9 | Nothing refuses the revision 2^31. At the 330 to 570 commits per second of the published benchmarks that is 44 to 75 days of commits without a pause | revision numbers are i32 in the root page, the fragment entries, the tail-log entries and the node history | refuse the commit with a message, and state in FMT that the field is to be read as unsigned later | 0 bytes |
| S10 | `dbsetting.obj` stores the absolute path of the database, which nothing reads | `access/DatabaseConfiguration.java#serialize`, comment in `access/DatabaseConfiguration.java#parseConfigFile` | drop the member | shorter |
| S11 | The two offsets at 24 and 32 of the superblock are written and hashed but not compared (known gap of FMT-102) | `io/Superblock.java`, `validate` | compare them | 0 bytes |

## 3. May stay

| What | Why it may stay |
|---|---|
| Rest of the superblock and beacon slots, end of the tail-log ring, padding behind a page: written as zero, never checked | every one of the 960 flips there changed nothing. No meaning can ever be given to them without a new layout version (FMT-403), so there is nothing a check would protect |
| Key, revision, index type and counts stored twice in a record page (about 21 bytes) | decided in `DISK_FORMAT.md` section 5 |
| i32 length of a page frame (2 GiB) | pages are bounded far below it |
| 1,024 slots per record page and references per indirect page; 64 record kinds in the compact directory | raw slots carry the kind as a whole byte (FMT-225) |
| Mixed byte order (section 4, question 4) | fixed on every machine; only untidy |
| Page kinds without a version byte of their own (`PathStats`, some records) | the page envelope and the feature words version them |

## 4. The six questions

**1. Decisions that cannot be changed later, and which of them have no measurement or reason.** Fixed
for ever by FMT-403: the superblock, beacons and tail log, the 32-byte revision record, the frame prefix
and its alignment, and the meaning of every field of an existing page, record and slot. Most have their
reason in FMT or in a study. Without one:

- which references carry a checksum (M1): the code calls hashes in fragments a "future improvement"
  (`access/trx/page/NodeStorageEngineReader.java#loadHOTPageFragments`), and no text weighs the cost;
- i32 for the counts of M2, beside 64-bit counts in the same record;
- one-byte key positions in HOT nodes (S8);
- the forms of the open branches. Their bytes are counted, and their paired timings have a script each,
  but on 2026-12-25 the branches record no result: temporal aggregates (`8e42tr`), change log (`wo4htg`), projection
  integers (`8pwz8h`), node history (`rwto29`), HOT leaf sections (`4zqbxe`). The compact reference block
  (`i1395`) is marked "proposed and not decided";
- FMT-208 asks for a frozen corpus of stores. It does not exist yet, so after the freeze nothing would
  notice a changed byte except the golden pins.

**2. Can every structure grow?**

| What | Limit | Set by | Growth |
|---|---|---|---|
| file size | 2^63 bytes | i64 offsets in references, revision records, tail log | enough |
| nodes, pages | 2^63 | variable-length i64 keys; 8 levels of 1,024 | enough |
| values per path, uses per name | 2^31 − 1 | i32 | **no (M2)** |
| revisions | 2^31 − 1 | i32 in five structures | as unsigned later (S9) |
| page kinds, index types | 128, 128 | signed id byte | enough; 7, 14 retired, 20 and 14 reserved |
| record kinds | 64 in the directory, 256 as raw slots | 6 bits; one byte | enough |
| record inside a page | 1,023 bytes | 10 bits of the compact directory | longer values go to overflow pages |
| older fragments of a page | 255 | u8 | refused by the writer |
| templates of a record page | 255 | u8 | falls back to plain records |
| indexes of one type | 1,024 | references of the index page | a deeper tree needs an `incompat` bit |
| HOT leaf | 512 entries, 65,536 bytes, u16 lengths | leaf header | long postings and segments go to side pages |
| HOT node | 32 children, height 255, key bits below 2^15 | u8 height, i16 bit index | key bytes above 255: S8 |
| rows of a projection | 2^24 groups of at most 1,024 rows (1.7 · 10^10) | slot number; fences start at 2^42 | refused above it |
| names | 2^32 keys, linear probing | i32 key from `String.hashCode` | S6 |
| page flags, extension entries | 7 bits, 255 tags | page envelope | enough |
| feature words | 24 core bits in each of three | uber page | enough |
| checksum | hash-form byte per reference | FMT-207 | **not for the references of M1** |
| codec | one id byte; Zstandard has id 5 | FMT-220 | enough |
| encryption | one key per resource; three tags and a bit reserved | FMT-222, FMT-223 | enough; key path M3 |
| erasing single records | record kinds 46 and 47, page kind 20, bits and tags reserved | FMT-225 | enough. An erased page changes its bytes, so its parents' hashes no longer match; the reserved redaction bit makes older readers refuse such a store |
| branches of a history | not reserved | the revision number is the position in one file | possible later with a required extension entry on the revision root for the parent revision and an `incompat` bit. No byte is needed now |

**3. Bytes without a reader, bytes the writer does not promise, padding.** Without a reader: the
structures of S7, the path of S10, the two offsets of S11, the most significant bit index of a
single-mask HOT node (read and dropped, `page/PageKind.java#HOT_INDIRECT_PAGE`), and the duplicates of section 3.
Accepted without a promise: S3 and S4. Padding is not checked (section 3 says why it may stay); the
superblock spare bytes and the reserved word of the tail log are checked, as FMT-226 asks. The heads of
record pages and HOT pages carry keys, revisions and, in HOT nodes, a height that reads ignore (S4).

**4. The same thing encoded in two ways.** None of these gives a wrong answer; each costs a reader in
another language one more rule. The smallest useful step is one table of the primitives in FMT.

- Byte order: scalars of pages are little-endian. Big-endian are checksums, the compact directory and
  the lengths in it, the Roaring bitmaps of the name page, headers of the temporal aggregates, the head
  of a change-log slab, and the ordinals of postings.
- Variable-length integers: at least three definitions, only some of which refuse a longer spelling of
  the same number.
- Bit lanes: the branches add six descriptions of "width, base, packed values" (*branch 228, 233, 237, 240,
  241, 601*), with different heads and different padding rules. Each was measured for its own data. If two
  of them can share one, it has to happen before the freeze.
- Versions: i32 in the change-log slab on `main`, a variable-length integer in `wo4htg`, one byte in the
  projection structures, starting at 0 in some and at 1 in others.
- Checksums: behind the content (beacon), beside the reference (pages), in the marker (postings), in the
  descriptor (projection segments).

**5. Damaged bytes.** See [section 6](#6-the-damage-runs). In short: superblocks, beacons, revision
records and every page that its parent hashes are safe: refused, or repaired from the second copy. The
wrong answers, endless loops and huge allocations that remain come from the three references of M1, from
S1, and from the files of S2.

**6. Byte order, page size, locale, time zone, processor.** No dependence found in persisted bytes.
Scalars name their byte order; the native-order accesses (`node/SegmentAccess.java`,
`index/projection/ProjectionVectorKernels.java`, `index/hot/cache/HOTLookupKey.java`) work on memory only.
Offsets use the constants 4,096 and 8, not the page size of the machine. Text is UTF-8; upper and lower
case use `Locale.ROOT`; times are UTC microseconds. Vector kernels compute what is stored, not how. Two
remarks: the settings files are read and written with the default charset of the process
(`access/ResourceConfiguration.java#requireSupportedBinaryEncoding`, `access/DatabaseConfiguration.java#serialize`), which is UTF-8 unless
`file.encoding` is set, so name UTF-8 there; and index paths are stored as the text that the query
library prints, so a change of its quoting would change the catalogue.

## 5. Order of work

1. M1, together with the decision on *branch 228*, because both change the same bytes. 2. M2 and M3. 3. M4 when
the second of the two branches merges. 4. S1 and S5, which are defects whatever the format says. 5. S2, S3,
S6, S7 and S8, each of which changes bytes and is cheap now. 6. The timings of the branches. 7. The frozen
corpus of FMT-208, after the last change.

## 6. The damage runs

[`FormatDamageFuzz`](../bundles/sirix-core/src/test/java/io/sirix/fuzz/FormatDamageFuzz.java) builds one
store (700 records, five revisions, overflow values, Dewey IDs, node history, every index kind and a
temporal aggregate), damages one place, opens the store as a new process would, and compares what the
document, path summary, history, index and aggregate reads answer in each revision. It knows only the
frame layout, so the same source ran on all seven branches.
For `i1395` the store was built again with a wait for the aggregate after every commit, because the first
build had merged two revisions of it; the tool now always waits. "Declined" means that an index gave no answer and
the query reads the document instead.

**`main`, checksums on.** Main and derived resource together.

| Region | Trials | Refused | Declined | Wrong answer | Raw exception | No end, memory | Unchanged |
|---|---:|---:|---:|---:|---:|---:|---:|
| superblock | 48 | 28 | 20 | 0 | 0 | 0 | 0 |
| beacon | 24 | 0 | 0 | 0 | 0 | 0 | 24 |
| unused bytes and tail-log ring | 120 | 0 | 0 | 0 | 0 | 0 | 120 |
| revision records | 32 | 4 | 4 | 0 | 0 | 0 | 24 |
| HOT leaf (12) | 484 | 282 | 34 | 46 | 16 | 0 | 106 |
| HOT leaf (12), length word | 24 | 16 | 5 | 0 | 0 | 0 | 3 |
| overflow page (9) | 392 | 184 | 0 | 23 | 7 | 4 | 174 |
| overflow page (9), length word | 12 | 2 | 0 | 0 | 0 | 2 | 8 |
| pages always hashed by their parent (kinds 2, 4, 5, 6, 8, 10, 11, 13, 16 to 19) | 388 | 263 | 39 | 0 | 0 | 0 | 86 |
| pages always hashed by their parent (kinds 2, 4, 5, 6, 8, 10, 11, 13, 16 to 19), length word | 228 | 110 | 28 | 0 | 0 | 0 | 90 |
| record page (1) | 484 | 271 | 0 | 14 | 2 | 2 | 195 |
| record page (1), length word | 24 | 8 | 0 | 0 | 0 | 0 | 16 |

**All builds, checksums on.** Images of the three page kinds of M1 (and page kind 21), both resources. The seeds are the same, so a branch that does not change a page is damaged at the same places as `main`.

| Build | Trials | Refused or declined | Wrong answer | Raw exception | No end, memory |
|---|---:|---:|---:|---:|---:|
| main | 460 | 211 | 22 | 17 | 1 |
| temporal aggregates (`8e42tr`) | 460 | 245 | 30 | 5 | 0 |
| change log (`wo4htg`) | 460 | 212 | 21 | 17 | 1 |
| projection integers (`8pwz8h`) | 460 | 211 | 22 | 17 | 1 |
| node history (`rwto29`) | 552 | 259 | 31 | 16 | 0 |
| HOT leaf sections (`4zqbxe`) | 460 | 207 | 29 | 13 | 1 |
| compact references (`i1395`) | 460 | 203 | 23 | 17 | 1 |
| unchanged HOT pages (`5gzf18`) | 460 | 214 | 23 | 17 | 1 |

**All builds, checksums off.** What the decoders find alone, over the images of every page kind.

| Build | Trials | Refused or declined | Wrong answer | Raw exception | No end, memory |
|---|---:|---:|---:|---:|---:|
| main | 360 | 107 | 12 | 13 | 4 |
| temporal aggregates (`8e42tr`) | 345 | 111 | 10 | 19 | 1 |
| change log (`wo4htg`) | 360 | 106 | 12 | 13 | 4 |
| projection integers (`8pwz8h`) | 360 | 107 | 12 | 13 | 4 |
| node history (`rwto29`) | 375 | 111 | 12 | 13 | 1 |
| HOT leaf sections (`4zqbxe`) | 360 | 106 | 12 | 13 | 3 |
| compact references (`i1395`) | 360 | 100 | 16 | 18 | 2 |
| unchanged HOT pages (`5gzf18`) | 360 | 111 | 11 | 14 | 4 |

## 7. Commands

The tool, from the repository root, with the class path and JVM options of the `:sirix-core:test` task in
`CP` and `OPTS`:

```bash
FUZZ="java $OPTS -cp $CP io.sirix.fuzz.FormatDamageFuzz"
$FUZZ dir=/tmp/fuzz trials=1 only=nothing                      # build the store once
for i in 0 1 2 3; do $FUZZ dir=/tmp/fuzz trials=12 seed=11 part=$i/4 out=/tmp/fuzz/$i.tsv & done; wait
$FUZZ dir=/tmp/fuzz trials=300 seed=77 'only=image_of_kind_(1|9|12)'
$FUZZ dir=/tmp/full versioning=FULL trials=200 seed=77 'only=image_of_kind_(1|9|12)'
$FUZZ dir=/tmp/off checksums=off trials=15 seed=5 'only=(derived_)?image.*'
$FUZZ dir=/tmp/fuzz trials=1200 seed=3 'sweep=file_ressetting.obj'
```

On a branch, compile `FormatDamageFuzz.java` against the classes of that branch. Each build got 12 trials
per region (seed 11) and 80 for the images of kinds 1, 9, 12, 13 and 21 (seed 99) with checksums on, and
15 per image kind (seed 5) with checksums off; `main` got 300 more for kinds 1, 9 and 12 (seed 77).

M1 needs a paired timing
([CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict)) once it is built on a
branch: `main` against the branch, cold and warm reads through an index and through pages with older
fragments, and small commits. Two branches already have scripts for these paths:
`hot-leaf-timing.sh` (`4zqbxe`) and `parent-page-timing.sh` (`i1395`), for example

```bash
SIRIX_BENCH_LEDGER=<ledger> bundles/sirix-benchmarks/scripts/parent-page-timing.sh <main SHA> <branch SHA> <output directory>
```
