# Checksums of older page fragments

Status: built on a branch, not merged and not decided by a maintainer. The rules are
[FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block) to FMT-230 and
[FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum); this document says why
they hold, where each checksum comes from, what was counted and which choices are open. The proposal
came from a measurement of stores with 400 small commits.

## What changes

A page that changes is stored as a fragment, and a read needs up to *w* - 1 older fragments beside the
newest one, the *head* (w is the restore window). Until now the parent page named the key **and the
checksum** of every fragment of every child, and it is written again in every commit that changes one
child. The eight bytes of one checksum of one old fragment were stored again in each of these commits.

Now each checksum stands once.

```text
before   parent r9:  child A  key(r9) sum(r9)  key(r7) sum(r7)  key(r4) sum(r4)     child B ...
after    parent r9:  child A  key(r9) sum(r9)  key(r7)          key(r4)             child B ...
         page A r9:  kind V0 flags|0x40  2 sum(r7) sum(r4)  body
```

- The parent keeps the checksum of the head, and the keys and revisions of all fragments. A reader
  still knows every offset after reading the parent, so it asks for all fragments at once.
- The head keeps the checksums of its older fragments behind its envelope: one byte with their number,
  then eight bytes each, newest first. Envelope flag `0x40` says that they are there.
- Hash form 3 of a reference block says "a checksum for the head, none for older fragments". Form 1
  said "for both" and is refused.

A parent becomes smaller by 8 bytes for each older fragment of each child. A page with c older fragments
becomes larger by 1 + 8·c bytes.

## Why nothing that was detected is missed

Write *S(x)* for the checksum of the stored image of page *x*. The checksum covers every byte of the
image: envelope, checksum list and body.

1. *Head.* The parent has S(head), as before.
2. *Older fragment.* The head has S(older i). The list lies inside of the image that S(head) covers. A
   reader compares S(head) before it reads the list, so the S(older i) it takes from there is the one
   that was written, exactly as sure as the one it took from the parent before.
3. *Order.* Head first, then the older ones. All readers already did it in this order: the head decides
   whether older fragments are needed at all. No read waits for one more page. Only the comparison of an
   older fragment waits for the head, not its transfer.

So for a reader that starts at a parent:

| Damage | Detected by |
|---|---|
| a byte of the head, its checksum list included | S(head) in the parent |
| a byte of an older fragment | S(older i) in the head |
| the head replaced by an older version of the same page (*stale*), or by a valid page of another place (*swapped*) | S(head) in the parent |
| an older fragment replaced by a stale or a swapped page | S(older i) in the head |
| a fragment that another store or an earlier use of the same offset left there | the same two |
| a parent and a head that do not belong together, with a list that is missing, too short or too long | the comparison of the two numbers, named, and also with verification off |

**A page that is read alone.** Nobody could ever verify a page without the reference to it: its checksum
is not in the page. That stays. What changes is who can verify an *older* fragment. Before, it was the
parent of the head. Now it is the head, and so are three other places as before: when the fragment was
the head itself, a parent of that revision named it, and that parent is still in the file.

| Reader | Where its checksums come from |
|---|---|
| history of one record | each revision is opened by its own root; root, parents, head and older fragments are compared on the way down as in any read |
| page tools and a walk over the references of a store | the walk reaches a head through its parent and the older fragments through the list of the head; it has read the head before it needs them |
| a walk over the frames of the file, without references | nothing to compare with, as before. The page can be decoded: its list has its own length |
| backup | copies bytes and compares none, as before. A read of the copy compares as a read of the original |
| a column scan that takes the columns alone | reads the whole image when verification is on, and compares it; the list comes from that image |

**With verification switched off** nothing is compared, as before. The numbers of the two lists are.

## Where the checksums come from

One rule covers all cases. A writer that changes a page has read its head H through a reference R.

- If the new page names H as its first older fragment, its list is S(H), taken from R, followed by as many
  entries of the list of H as the new page names further fragments.
- If it names the fragment that H itself names (DIFFERENTIAL between two full pages), its list is that of H.
- If it names none, it has no list.

No checksum is ever computed from bytes that were read. A fragment that was damaged after it was written
can therefore not get a fresh checksum that makes the damage valid.

| Versioning type | Page kinds | What the new page names | List of the new page |
|---|---|---|---|
| FULL, every window | 1, 12, 21 | nothing | none |
| DIFFERENTIAL, w = 1 | 1, 12, 21 | nothing, each page is full | none |
| DIFFERENTIAL, w > 1, H is full | 1, 12, 21 | H | S(H) |
| DIFFERENTIAL, w > 1, H is a delta | 1, 12, 21 | the full page H names | the list of H, one entry |
| DIFFERENTIAL, the turn of a full page | 1, 12, 21 | nothing | none |
| INCREMENTAL, w = 1 | 1, 12, 21 | nothing | none |
| INCREMENTAL, record pages, w > 1 | 1, 21 | H and the first w - 2 of H; a full page too, which keeps its older entries (VER-305) | S(H), then the first w - 2 of H |
| INCREMENTAL, HOT leaves, w > 1 | 12 | the same until w - 1 are named; then a full page and nothing | the same; none |
| SLIDING_SNAPSHOT, w = 1 | 1, 12, 21 | nothing | none |
| SLIDING_SNAPSHOT, w > 1 | 1, 12, 21 | H and the first w - 2 of H. The oldest one falls out, what only it held is stored again | S(H), then the first w - 2 of H |
| every type, a window above 256 | 1, 12, 21 | at most 255 | at most 255 (VER-307) |

What can happen to a chain besides a commit:

| Event | Effect on the lists |
|---|---|
| *cut* by the window | the last entries are not taken over. The fragments that stay are the same as before |
| *restart* by a full page | the new page has no list; the next one starts with S(full page) |
| *split or merge* of a HOT leaf | the halves are new pages with all their entries: no older fragments, no list |
| an unchanged page in a commit that writes its parent | the new parent copies the reference: same key, same checksum, same keys of older fragments. The page is not written, its list stands |
| *flush before the commit* (a large transaction) | the page is written with the list of the committed chain. If the transaction changes it again, it reads its own page back as the head, takes the committed fragments through the list of that page, and builds the new list from them. The flushed version is in no list |
| *spill file* | the frame is copied into the data file byte for byte, its list with it |
| *revert* | the new revision starts from the root of the old one. The references of the old revision name the old heads, whose lists describe their chains. A page that is changed then gets S(old head) first |
| *truncation* | cuts the file behind a revision. Fragments point backward (TXN-617), so all fragments of a kept head are kept, and its list stays right. No list is written |
| *crash and recovery* | the same cut |
| *copy* of a store, backup, restore | bytes stay bytes. An export and import writes a new store |
| a cached page | keeps its list in memory with its frame. A page that is put together from several fragments for a writer keeps the list of its head |

## What it means for tamper evidence

[TAMPER_EVIDENCE_PLAN.md](TAMPER_EVIDENCE_PLAN.md) needs a hash that covers every byte a revision can
reach. The store is still such a graph: root, parents, head, and from the head to its older fragments. An
older fragment is one step further away from the root than before, and each step hashes the hash of the next
one. With a 32-byte digest instead of XXH3-64 the proof for a record needs the root, the parents, the
head and the older fragments it was put together from; these are the pages it needed before.

- The digest of a revision covers the older fragments of a page although the revision did not write them.
- Each digest of an older fragment would cost 32 bytes in each parent and each commit in the old form.
  It costs them once now.
- Hash form 2, reserved for the digest, then has to say the same as form 3: the head alone. The list of
  a page needs the wider entry as well. The `incompat` bit 3 of FMT-225 announces both.
- Erasing a fragment changes its digest. Before, all parents that named it had to be written again; now the
  one head that names it, and what stands above that head. The redirect page reserved in FMT-225 is not
  affected.

## What was counted

The base is commit `143e8279e`, the joined format before this change. Nothing here is a timing.

### Bytes of whole stores

400 small commits on three sets, restore window 3; all pages of the store.

| Store | Versioning type | Before | After | |
|---|---|---:|---:|---:|
| Web analytics (ClickBench) | SLIDING_SNAPSHOT | 30,254,103 | 25,861,709 | -14.5 % |
| | INCREMENTAL | 31,442,204 | 27,050,629 | -14.0 % |
| | DIFFERENTIAL | 28,593,222 | 26,496,760 | -7.3 % |
| the same with two value indexes | SLIDING_SNAPSHOT | 42,251,990 | 37,696,371 | -10.8 % |
| JSONBench | SLIDING_SNAPSHOT | 21,524,828 | 19,835,814 | -7.8 % |
| | INCREMENTAL | 32,310,866 | 30,622,669 | -5.2 % |
| | DIFFERENTIAL | 23,285,810 | 22,699,563 | -2.5 % |
| GitHub events | SLIDING_SNAPSHOT | 52,109,586 | 48,201,452 | -7.5 % |
| | INCREMENTAL | 60,297,740 | 56,398,874 | -6.5 % |
| | DIFFERENTIAL | 54,944,850 | 53,185,673 | -3.2 % |
| all three | FULL | | | the same bytes |
| Orders, 100,000 records, 20 commits | SLIDING_SNAPSHOT | 55,485,973 | 55,444,740 | -0.1 % |
| One load of 100,000 lines of JSONBench | SLIDING_SNAPSHOT | 38,439,802 | 38,445,759 | **+0.015 %** |

The parent pages of the first store fall from 17,546,267 to 13,097,750 bytes. The proposal expected 16 %, 9 % and 5.5 %; it
counted other builds of the stores.

**The load is the one place that stores more:** 5,957 bytes in 38.4 MB, the same in three runs. A load writes about 665 pages with
one older fragment, the empty page that the creation of the resource left, and their parents once. So a checksum in the page
saves nothing there, and the byte with the number of checksums is extra. Without that byte a page with older fragments could
not be decoded without its parent, so it stays ([choices](#choices)).

### One commit

Store of 100,000 orders with value, path and name indexes, SLIDING_SNAPSHOT, window 3. Instructions of the writing thread
from callgrind. *Simple* is the simple compiler of the JVM alone: slower code, but the same code in each run, so a difference of 0.1 %
is one. *Optimised* is what runs in production; two runs of it differ by about 1 %.

| Records in the commit | Bytes allocated | Instructions, simple | Instructions, optimised | Cache misses, first and last level |
|---|---:|---:|---:|---:|
| 1 | 3,480,721 → 3,413,674 | 134.30 → 134.43 million | 34.75 → 34.51 and 34.74 → 34.32 million | 789,011 → 786,513; 74,870 → 73,860 |
| 1, after 700 commits | 3,780,960 → 3,711,866 | 118.14 → 116.88 million | 36.58 → 36.68 and 36.66 → 36.38 million | 840,774 → 838,962; 77,226 → 76,118 |
| 200 | 96,616,950 → 95,817,891 | 2,392 → 2,385 million | 746.4 → 746.0 million | 10.39 → 10.35 million; 600,526 → 599,223 |
| 5,000 | 2,022,772,520 → 2,021,262,184 | not counted | 5,728 → 5,718 million | 195.6 → 193.7 million; 3.25 → 3.23 million |

In the young store the simple compiler counts 0.1 % more for one record: some 300 older pages bring lists that are read and not used,
and each read of eight bytes is a call in that code. The optimising compiler turns it into one load, and there each pair shows fewer.

Forced writes are the same: whole processes with 40 and 120 commits of one record make 127 and 375 in both builds, with
594 writes in place of 596 and 1,799 in place of 1,803 (`strace`).

**The hashes of older pages after 700 commits do not go.** A commit reads some 300 older fragments of index leaves from the
file, and each of them is still compared once: that is what finds the damage. What goes is the hashing of the longer parents. Counted with
the simple compiler, with the comparison on and off: the hashes of a late commit cost 21.4 million instructions before and 19.8
million now. With the comparison off, which is not the default, a commit takes 0.35 % more, 97.06 against 96.72 million: the
lists of the older pages are read and not used.

*Repaired on the way.* The first version allocated 1 to 95 kB more for each commit, because a checksum array for each page costs more
than an entry of a fragment list lost. Now an entry holds a revision and a key and no identifiers (40 → 24 bytes), a fragment list is made
in its final size, setting the identifiers of the children of an index node makes no list, and the side map of an index leaf starts with
2 entries and not 16.

With verification switched off, a scan reads the first 256 bytes of a page and its column table. A long list made it read the whole page:
26 of 32 fragments with restore window 32. The first read now grows with the restore window from window 6 on, by 8 bytes for each
revision, and all 32 are read in part as before ([write-up](postmortems/2026-12-30-checksum-list-in-front-of-a-bounded-read.md)).

### Reads

Store of web analytics with 400 commits, SLIDING_SNAPSHOT, window 3; mean of the same random records in both stores.
*Cold* begins with empty caches and an open resource.

| Read | Allocated bytes | Read calls | Bytes read | Instructions, million | Misses of the first cache |
|---|---:|---:|---:|---:|---:|
| Cold, revision 1 | 150,336 → 150,273 | 13.10 → 13.10 | 22,572 → 22,573 | 8.467 → 8.465 | 40,174 → 40,282 |
| Cold, revision 200 | 323,316 → 313,012 | 15.82 → 15.77 | 34,201 → 28,976 | 12.01 → 11.98 | 55,335 → 55,185 |
| Cold, revision 401 | 367,683 → 349,119 | 16.27 → 16.27 | 42,077 → 32,601 | 11.73 → 11.64 | 56,980 → 57,232 |
| History of one record, 20 revisions | 5,307,657 → 4,939,228 | 173.87 → 173.87 | 650,849 → 464,697 | 82.65 → 81.57 | 427,262 → 419,664 |
| Scan of the newest revision | 2,918,441 → 2,901,306 | 139.55 → 139.55 | 262,355 → 253,026 | 246.44 → 246.69 | 640,664 → 637,820 |
| Warm open and read, revision 401 | 45,105 → 45,114 | 0 | 0 | 0.04078 → 0.04075, simple compiler | the same |
| Warm read | 25,531 → 25,534 | 0 | 0 | 0.001875 → 0.001874 | 20 → 20 |

Read calls and bytes are counted with the merging of reads over gaps switched off. By default it is on, and a reader also
loads what lies between two pages less than 64 KB apart. That goes either way with the places of the pages: 89,173 → 72,640
bytes for a record of revision 200 and 650,920 → 512,929 for the history, but **42,077 → 80,415 bytes for revision 401** and
270,421 → 308,565 for the scan, with no more calls. A commit of this store wrote 75 KB
and now writes 64 KB, so the fragments of neighbouring commits fall under the limit. Two small pages in one merged run take two
read calls, as many as two single reads, so the merging gains nothing there. The base does the same for every store with
commits that small. The rule is not changed here, because it was set for the segments of a projection
([choices](#choices)). The two
warm rows differ by the capacity of one array list. Allocations are those without the optimising compiler; instructions are
those of the optimising one with merging on. With the simple compiler and merging off, one scan and one
history together take 1,262.1 → 1,261.5 million.

A cached parent page of 1,024 references with two older fragments each takes 184,792 bytes in place of 217,560; the largest parent
of that store 151,864 in place of 170,424.
Decoding and comparing it takes 568,248 instructions in place of 676,498.

### Allocation per operation

Bytes, exact, the same in each run (without the optimising compiler).

| Operation | Before | After | Held by |
|---|---:|---:|---|
| An entry in a fragment list | 40 | 24 | `ReferenceBlockWriteAllocationBudgetTest` |
| Decoding a parent of 1,024 references, no older fragments | 86,488 | 86,488 | the same |
| ... with 2 older fragments for each | 217,560 | 184,792 | the same |
| ... with 31 | 2,060,760 | 1,020,376 | the same |
| Writing a parent page | 0 | 0 | the same |
| Setting the identifiers of the children of a decoded index node | 1 list | 0 | the same |
| Writing the checksum list of a page; comparing its length; stepping over it | - | 0 | `OlderFragmentChecksumsAllocationBudgetTest` |
| Decoding a page with c older fragments: its list | - | 16 + 8 · c | the same |
| Making the list of a page that follows another | - | 16 + 8 · c | the same |
| Side map of an index leaf that is decoded or copied | 16 places | 2, or the size of the copied one | `HOTLeafSideTrailerDecodeTest`, `OlderFragmentChecksumsAllocationBudgetTest` |
| Whole commits and reads | | | in the tables above |

No existing work or allocation budget was widened.

## Proof that nothing is lost

`io.sirix.durability` writes random histories (inserts, updates, removals, moves, reverts, truncations, reopenings) and keeps a model outside of
the store. After every commit it opens the store with empty caches and reads *every* revision back, by the cursor, by key and through each
index. JSON and XML, four versioning types, windows 1, 2, 3 and 8.

| Run | Histories | What was compared |
|---|---:|---|
| histories, seeds 100, 200, 300 (JSON), 100, 200 (XML), first build | 144 + 160 | 203,537,024 answers |
| seeds 400, 500, 600 (JSON), 400, 500 (XML), final build | 144 + 160 | 209,058,880 answers |
| power loss at every write and sync, the write in flight lost, applied and torn; first build | 48 + 48 | 22,574 crashed stores |
| the same, final build | 64 + 64 | 29,714 crashed stores |

One change came after these runs: the length of the first read of a scan with verification switched off. The runs verify, so they do not use it.

After a crash the store recovers, all its revisions are read, it takes one more step, and all are read again. No answer was wrong in any
of them.

`FragmentReplacementTest` takes the 377 fragments that reads of the two newest revisions need in its stores, of all three page kinds, heads and older ones of
chains with up to 8 pages, and does this to each:

| Damage | Tried | Refused |
|---|---:|---:|
| one byte changed, anywhere in the page | 4,524 | 4,524 |
| one byte of the checksum list changed | 318 | 318 |
| replaced by another fragment of the same page, older or newer | 958 | 958 |
| replaced by a valid page of another place | 2,030 | 2,030 |

`OlderFragmentChecksumsColumnReadTest` does the same to a chain of which a scan reads only the columns.

A read that needs the page ends with the corruption error; none gave an answer. In the default suite the same tests run with fewer damages.

**One error on close.** In the final build one of the 128 histories with power losses (JSON, DIFFERENTIAL, window 1, seed 600)
ended when it was closed with "Derived maintainer did not stop", at once and not after the 30 seconds that the code waits. All answers up to
there were right, and the same 32 histories of seed 600 ran again without it. The base branch has since met the same error on other machines,
explained it and repaired it (its commit `4def09dc`): a thread that ends has the state "terminated" a moment before the JVM forgets
it, and the close asked for the second. That fits an error that comes at once. The runs here were made without the repair.

### Mutation of the changed lines

174 mutants of the changed lines, in two parts on `fe5b1e16`: 168 killed, one timed out, five survived the lane, none without a verdict.

- Two survivors change when a copied index leaf makes its side map. Only an allocation test sees that, and those run outside the lane:
  `OlderFragmentChecksumsAllocationBudgetTest` fails on both.
- Three are equivalent: two bounds that no input reaches, and one comparison of numbers that always differ there.

All five are in `.github/mutation-dispositions.toml`, the first two with their counterfactual runs. The five older entries for `splitTo`,
`splitToWithInsert` and `recomputePrefix` were read again, because these methods now reset `discBitCount`; their guards are unchanged.

A run before that had killed 150. Behaviour tests were added for 21 of the others: the refusal of the writer to store a page without its list
(at the commit, ahead of it, and from the spill file), heads that are read as whole pages, the prepared column reader, a page that was
written ahead and changed again, a leaf in the slot of a merged away one, the size of the side map of a copy, and each width of the routing
index. Each of the 21 was put into the code by hand and fails one of them.

Two remarks for whoever joins this. The parts were judged with the `pr_mutation.py` of main (`d2b4de4c`). The older one of this branch
reports 20 mutants as measured by no part; these are mutants that PIT's own filters leave out (accessors of a record, `return null` made null, the step of a loop), which main's version knows. And the entry for
`AbstractHOTIndexWriter.mergeIntoStoredLeaf` was stale before this change: the merge of main moved its index from 207 to 209.

## What must be timed on a quiet machine

The kits of parts and the count of a commit, with the base of this change as the old arm:

```bash
BEFORE_CHECKSUMS=143e8279e bundles/sirix-benchmarks/scripts/format-integration-timing.sh <directory> checksums
```

- a commit of 1, 200 and 5,000 records, on a new store and after 700 commits;
- cold and warm point reads of the oldest, a middle and the newest revision, the history of a record, a scan;
- one load, the only case that stores more;
- cold reads of the newest revision with `-Dsirix.filechannel.coalesceGapBytes=0` and without, see [reads](#reads).

## Choices

A maintainer could decide each of these differently.

| Choice | Taken | Price of the other one |
|---|---|---|
| the number of checksums stands in the page | yes, one byte | without it, 1 byte less for each stored fragment, but no page with older fragments can be decoded without its parent: no page tool, no walk over frames, no probe of a header. A list that does not fit the reference would show only as a damaged body |
| hash form 3 and not 1 | 3 | reuse of 1 keeps one number free, but a store of the development form before this change would be read as damaged instead of refused by name |
| envelope flag `0x40` | the highest free one | `0x10` and `0x20` were free in all three kinds too. `0x04` is reserved for a second compression layer |
| the list of an older fragment | ignored | a reader could compare it with the list of the head, for the types that take entries over. It would find a writer's mistake and no damage that the checksum misses, and costs a comparison for each fragment |
| merging of reads over gaps up to 64 KB | unchanged | leave out runs of two small pages: up to 64 KB less copied from the page cache for a cold read, but a pair of large pages would take four read calls in place of two. To be timed, with `-Dsirix.filechannel.coalesceGapBytes=0` as the other arm |
| the list a writer makes for a new page | a new array, 16 + 8 · c bytes | write it from the reference and the list of the older page without an array: the page that is written then has to keep both alive until it is stored. An entry of a fragment list is smaller by more than the array takes |
| checksums of the older fragments behind an extension block | yes, block first | the other order saves nothing, and every reader of the shared envelope would have to know the flag |

## What a branch that joins this must know

State of 2026-12-30. Tried with `git merge-tree` against `claude/row-form-writer-3rk4ar` (`745b4587`),
`claude/sirixdb-valuepage-refactor-ma8sq2` (`a3e4b912`) and the base, `claude/sirixdb-format-main-integration-eze5x5`, which went on
from `143e8279` to `71826f2d`. Both other branches contain that state of the base.

**The base.** Take this branch's side of every conflict. In `ReferenceBlock` and `NodeHistoryFrame` the base only added
`@SuppressWarnings` with a reason in front of `readFragments` and `read`: put them back, with the signature of this branch. In
`CompactReferenceBlockStrictTest`, `CompactReferenceBlockTest` and `StoredXmlHistoryTest` it tidied tests that this branch changed or moved.
`.github/mutation-test-associations.toml` keeps the tests of both sides. Without a Git conflict: `StoredHistoryPowerLossTest` needs the import of
`ArrayList` again. Joined this way in a separate tree, core and query compile with their tests, and the 108 tests of the
checksum lists, the reference blocks and the XML histories pass. The whole suites were not run on that joined state.

**For every branch**

- `PageFragmentKeyImpl` has two parts, revision and key. A call with four, or a test that puts the checksum of an older fragment into
  an entry, does not compile. A fixture that makes a chain by hand has to call `setOlderFragmentChecksums` on the head, or the read is
  refused.
- Whoever reads the head of a chain compares its list with the reference (`OlderFragmentChecksums.requireOfHead`) *before* it gives the
  checksums to the references of the older fragments. A new reader of fragments that omits this reads them unchecked.
- Whoever makes the page that follows another sets its list with `OlderFragmentChecksums.ofSuccessor`, while the reference still has the key
  and the checksum of the head. A copy that is written in place of the same page takes the list over; a page without older
  fragments has none. `OlderFragmentChecksums.requireStorable` refuses a wrong count before the page is written.
- Hash form 3 of a reference block replaces form 1. Overflow references use form 4, a four-byte CRC32C of the stored image. This saves four bytes per reference. HOT side-map descriptor checksums retain their existing form.
- Stores written by the other branch cannot be read. Golden pins and archives with a chain have to be made again.

**The row form is joined** on `claude/row-form-writer-3rk4ar`: page kind 22 has the flag and the list, and all places of the table below are done. One place was
not in the table. A scan of a page with several fragments began with the oldest fragment where the page before it had rows there, so that fragment would have been read
before anybody knew its checksum. It begins with the head now; in a page whose head is slotted and whose oldest fragment is rows, the columns of the
head are read for nothing. The table stays as a list of what depends on the checksums.

**The row form (page kind 22)** conflicts, besides the base, in three places of `NodeStorageEngineReader` and one each of
`NodeStorageEngineWriter`, `PageKind` and `VersioningType`. Page kind 22 is stored in fragments, so it needs the list too, and Git shows no conflict where that is missing:

| Place on that branch | What it needs |
|---|---|
| `RowPageImage`: allowed flags, size, `write`, `readFront` | flag `0x40` and the list behind the extension block and in front of the page key, with `flag`, `write` and `read` of `OlderFragmentChecksums`; its bytes belong to the size of the image. Without it `readFront` refuses such a page as one with an unknown flag, or the writer loses the list and the next read is refused |
| `RowPageImage.renumber`, used when a spilled page is copied | the list is stepped over and copied; it is final when the page is spilled |
| the choice of the form in `PageKind` | the flag is set for the slotted form, as here, and for the row form in the image; the size that decides between them has the same list on both sides, so it cannot change the choice |
| `opened` in `NodeStorageEngineReader` | both: `requireChecksumsOfHead` first, then the shapes. Damage is refused before the shape table is looked up |
| `readRegionsOrKeepRows` in `NodeStorageEngineReader`, two calls | `requireChecksumsOfHead` on the columns it returns, before an older fragment is read; a page of rows that it keeps is checked where `readOrTakeRows` hands it out. Without it a query over columns reads the older fragments unchecked, and no test that reads whole pages sees it |
| `encodeSpilledPage` in `NodeStorageEngineWriter` | `OlderFragmentChecksums.requireStorable` in front of the write; the hunk of this branch only added that line |
| `VersioningType` | keep both methods, they are independent |
| `FragmentReplacementTest`, `OlderFragmentChecksumsReadTest` | page kind 22 as a fourth kind |

**The storage base** conflicts, besides the base, in one import of `NodeStorageEngineWriter` and in the list of
`.github/mutation-test-associations.toml` (keep both sides of each), and in the tests of `io.sirix.durability` and
`StoredHistoryPowerLossTest`. Both branches made the XML history usable for power losses there; take the files of the storage base. Nothing
in them knows the checksum lists.
