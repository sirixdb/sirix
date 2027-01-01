# Parent pages that store only what changed

Status: counted, not built, and not decided by a maintainer. No code of this repository reads or writes
the form described here. It is the candidate for the flag that
[FMT-221](../spec/FMT-disk-format.md#fmt-221--reserved-indirect-page-reference-form-flag) reserves, `0x01` of an indirect page
([FMT-231](../spec/FMT-disk-format.md#fmt-231--owner-link-form-of-an-indirect-page),
[FMT-232](../spec/FMT-disk-format.md#fmt-232--read-cost-of-owner-links),
[VER-306](../spec/VER-versioning-bitemporal.md#ver-306--owner-liveness)). This document says what it would
save, what it would cost in the worst place, which form is the best one, and what the flag has to be able
to say so that it can come after the freeze.

## In short

- A commit of a few records writes each parent page above them again, whole. In the store with 400 small
  commits of web analytics (ClickBench) that is half of all bytes: 853,318 references are stored, 7,601 of
  them had changed.
- The best form is **one complete older version, and one page with all changes since it**, with a new
  complete page after at most 7 pages of changes. That store falls from 25.9 to 14.8 MB (57 %), GitHub
  events to 82 %, JSONBench to 90 %.
- It costs one page more for each level of the tree in a cold read, requested together with the first
  one, never a step after another. A cold read fetches 2 % to 9 % more bytes of parents.
- **Recommendation:** build it after 1.0, not before the freeze. The reserved flag, the fragment list of
  a reference and the checksum list of a page ([design](FRAGMENT_CHECKSUMS.md)) say all it needs. A 1.0
  store stays valid as it is.

## How it was counted

The three sets of 400 small commits that [FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md) names were
written by this build. A program outside this repository parsed each indirect page of a store, found the
version before it, and computed the exact size the page would have in each form below. For the form of
today the computed size of every page was compared with the stored one; all are equal. Reads were played
on these pages: which pages a lookup, a scan or a comparison needs, and their bytes. The instructions come
from callgrind, for the largest parent page of the ClickBench store (1,024 references, 18,743 bytes), the
checksum included.

The model covers the indirect pages of the documents and the other record trees (kind 4). The parents of
an index (kind 13) are 0.6 MB of 37.7 MB in the store with two value indexes and are left as they are.
Leaf pages are the same in every form.

## The forms

*w* is the number of versions one read may need at most, the newest included.

| Form | A page that is not complete stores | A cold lookup reads |
|---|---|---|
| **F** | does not exist; the form of today | 1 page for each level |
| **C**, chain | the references that changed since the version before it | the newest and all older ones up to the complete one, at most w |
| **D**, one owner | the references that changed since the last *complete* version | the newest and the complete one, at most 2 |
| **O**, owner for each slot | the references that changed since the version before it, and for each other slot the number of the version that holds it ([FMT-231](../spec/FMT-disk-format.md#fmt-231--owner-link-form-of-an-indirect-page) as it stands) | the newest, then the one it names, at most 2 |

In C and D the parent of the page lists the older versions as it lists the older fragments of a record
page (FMT-228), so a reader knows all offsets and asks for all pages at once. In O the reader learns from
the first page which second one it needs: one step after another.

A page is stored complete when the changes take more than a quarter of the complete page.

## Bytes of the stores

All pages of a store, SLIDING_SNAPSHOT, restore window 3. *Base* is the format before the checksums of
older fragments moved into the pages.

| Form | ClickBench | JSONBench | GitHub events |
|---|---:|---:|---:|
| base | 30,254,103 | 21,524,828 | 52,109,586 |
| F, today | 25,861,709 | 19,835,814 | 48,201,452 |
| C, w = 2 (D and O are the same) | 19,417,228 | 18,615,248 | 43,240,448 |
| C, w = 4 | 16,196,690 | 18,009,750 | 40,765,474 |
| D, w = 4 | 16,260,183 | 18,049,807 | 40,817,499 |
| O, w = 4 | 16,361,984 | 18,040,178 | 40,887,540 |
| C, w = 8 | 14,612,668 | 17,717,088 | 39,538,251 |
| **D, w = 8** | **14,769,007** | **17,845,766** | **39,690,749** |
| O, w = 8 | 14,903,571 | 17,773,686 | 39,755,299 |
| D, w = 16 | 14,177,905 | 17,838,938 | 39,292,956 |
| D, w = 32 | 14,173,780 | 17,838,938 | 39,386,256 |

D ends its win at w = 16, because the page of changes grows with each commit until a quarter of the
complete page. From 8 to 16 it is 0 % to 4 %.

**With and without the change of this session.** The two overlap: a page of changes repeats few checksums,
so moving them saves less once parents are stored as changes.

| ClickBench, all pages | checksums in the parent | checksums in the page |
|---|---:|---:|
| F | 30,195,936 | 25,861,709 (-14.4 %) |
| D, w = 2 | 21,578,052 | 19,417,228 (-10.0 %) |
| D, w = 4 | 17,355,991 | 16,260,183 (-6.3 %) |
| D, w = 8 | 15,383,867 | 14,769,007 (-4.0 %) |

For JSONBench and GitHub events with D, w = 8, the change of this session saves 1.6 % and 1.4 %. The left
number of the first row is computed too; the stored one is 30,254,103, the difference are index parents and
root pages, which the model leaves alone.

**Other versioning types**, ClickBench, D, w = 8, against F: INCREMENTAL 58.9 %, DIFFERENTIAL 62.5 %, FULL
72.9 %; GitHub events FULL 92.4 %; JSONBench INCREMENTAL 93.4 %; ClickBench with two value indexes 70.2 %.

## Reads and commits

ClickBench, whose tree has two levels of parents; the other two have one. Pages and bytes are those of
parents, with empty caches.

| | F | C2, D2 | C4 | D4 | C8 | **D8** | O8 |
|---|---:|---:|---:|---:|---:|---:|---:|
| One record, any revision: pages | 2.00 | 2.50 | 3.49 | 2.75 | 5.45 | **2.87** | 2.87 |
| bytes | 14,936 | 15,013 | 15,167 | 15,113 | 15,504 | **15,232** | 15,184 |
| steps one after another | 2.00 | 2.00 | 2.00 | 2.00 | 2.00 | **2.00** | 2.87 |
| the worst one: pages | 2 | 3 | 5 | 3 | 9 | **3** | 3 |
| Scan of one revision: pages | 3.00 | 3.62 | 4.79 | 3.76 | 10.85 | **4.85** | 10.76 |
| bytes | 17,780 | 17,809 | 17,876 | 17,818 | 18,693 | **18,207** | 20,376 |
| Compare two neighbours: pages | 5.91 | 6.46 | 8.25 | 7.16 | 11.60 | **7.49** | 11.91 |
| bytes | 32,867 | 17,119 | 17,122 | 17,162 | 17,454 | **17,397** | 19,262 |
| Compare revisions 200 apart: pages | 6.00 | 7.21 | 10.94 | 8.53 | 17.35 | **9.12** | 17.85 |
| bytes | 32,909 | 32,965 | 33,369 | 33,243 | 34,228 | **33,542** | 36,808 |
| Parents written by a commit: bytes | 36,524 | 18,496 | 9,534 | 9,714 | 5,124 | **5,566** | 5,851 |

*Opening an old revision* reads its root page, which none of these forms changes, and no parent. The first
read in it costs what the first row says: the list of older versions is as short for an old revision as
for the newest one.

**A comparison** of two neighbours in C or D may skip the complete page: when both pages of changes name
the same owner, the two of them hold every difference. The table does not count that; it would leave two
pages of a few hundred bytes for each level instead of three.

### Reads over many revisions

One record in each of 100 neighbouring revisions, one record after another; the cache holds decoded parents
and drops the least recently used one. Bytes of parents read for each record:

| Cache | F | C2, D2 | D4 | C8 | **D8** |
|---|---:|---:|---:|---:|---:|
| ClickBench, 1 MB | 1,810,106 | 932,978 | 495,076 | 275,591 | **295,535** |
| 4 MB | 1,810,106 | 932,978 | 495,076 | 6,890 | **7,388** |
| 16 MB | 45,253 | 23,324 | 12,377 | 6,890 | **7,388** |
| GitHub events, 1 MB | 1,499,319 | 775,062 | 413,347 | 231,438 | **252,065** |
| 4 MB | 1,499,319 | 775,062 | 10,334 | 5,786 | **6,302** |
| JSONBench, 1 MB | 356,631 | 189,250 | 109,761 | 1,637 | **40,439** |

So sharing does make them cheaper, and by more than the stores shrink. The number of pages read is the same
(200 and 201 for ClickBench at 1 MB), but most of them are a few hundred bytes. The complete page is
kept once in memory for up to 8 revisions, so all 100 revisions fit into 4 MB; the form of today needs
16 MB for them.

### Instructions and memory

| One parent page of ClickBench | F | page of 7 changes | D8 for 8 revisions, for each |
|---|---:|---:|---:|
| Verify and decode, instructions | 557,988 | 16,609 | 84,000 |
| allocated, and held while it is cached, bytes | 151,752 | 1,656 | 20,400 |
| Encode and hash, instructions | 873,388 | 22,040 | 128,000 |

A cold read of one record verifies and decodes 3 % more for each level: the page of changes. A commit saves
about 740,000 instructions for each large parent it writes. A warm lookup looks at the page of changes first
and then at the complete one. FMT-232 already asks for the remedy: the reference that was found is kept in
the slot of the newer page, so the second lookup is the one of today.

## The worst places

1. **A cold read of one record**: one page more for each level. The two requests go out together, so it is
   no step more; on a device without parallel requests it is one read more for each level.
2. **A cold scan of one revision**: 4.85 instead of 3 parent pages, beside 40,000 records in some 140 reads.
3. **A tree whose parents change everywhere.** Then the pages are complete and the form costs nothing, by
   the rule of the quarter.
4. **One damaged complete page** takes up to 8 revisions of the same subtree with it instead of one. The
   checksums find it as before; a backup is what repairs it, as before. This is the price of storing a
   reference once, the same that record pages pay in every versioning type but FULL.
5. **Truncation, revert, erasure**: an owner is older than the page that names it, so a cut behind a revision
   keeps it (VER-306, TXN-617). Erasing a page changes its reference in the complete page and in every page
   of changes that holds it.

## The best form

Form D with w = 8.

- C saves 1 % more of the store and reads up to 9 pages where D reads 3.
- O saves the same as D, and adds a step for each level. A slot array for the owners costs a scan as many
  pages as C.
- With w = 16 the store of ClickBench is 4 % smaller, the others 0 % and 1 %, and twice as many revisions
  hang on one page.
- The rule for a new complete page is the one of DIFFERENTIAL for records (VER-304 and the table in
  [FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md#where-the-checksums-come-from)): the changes hold everything
  since the complete page, so the list never has more than one entry. It does not depend on the versioning
  type of the resource.

## What the reserved flag must be able to say

| Statement | Where the form of 1.0 can already say it |
|---|---|
| "This page holds only the references that differ from an older version" | envelope flag `0x01` of an indirect page. A 1.0 reader refuses it by name (FMT-221) |
| which older version | the reference to the page, in the parent above or in the root: a head and one older fragment, revision and key (FMT-228). The writer of 1.0 lists fragments for record pages and index leaves only; the bytes are the same for every child |
| the checksum of the older version | the list behind the envelope, flag `0x40` (FMT-249). The rule is the one for pages with fragments; an indirect page of 1.0 refuses the flag |
| "a child that the older version has is gone" | a reference without a key, one byte (FMT-228). A slot that is in the page wins over the older version, also when it is empty |
| "this store may hold such pages" | a new `incompat` bit, published with the first commit that writes one (FMT-403) |

So `0x01` needs no field of its own, and one meaning is enough: *absent slots are in the older version*.
The sketch in FMT-231 puts the key and the checksum of the owner into the page. That would be a second way
to say what the fragment list and the checksum list say, and it would cost the step that this form avoids.
Whoever builds it should replace the sketch.

**No second format.** A complete page is an FMT-228 page, byte for byte. A 1.0 store needs no conversion:
its parents are all complete, and the first later commit can name one of them as the older version. The
reader has one more rule, not one more decoder.

## Choices

| Choice | Recommended | Price of the other one |
|---|---|---|
| before or after the freeze | after | before: 1.0 stores with many small commits would be 10 % to 43 % smaller from the start, but the walk of every reader, writer, page tool and recovery over parents changes just before the freeze, with a new loss proof |
| form | D | C: 1 % smaller, up to 9 pages for a cold read of two levels. O: a step more for each level |
| w | 8 | 4: the store of ClickBench 10 % larger, half as many revisions on one page. 16: 0 % to 4 % smaller |
| parents of indexes (kind 13) | leave them | at most 1.5 % of the store with two value indexes; they are searched by their bits, so a page of changes would need a merge first |
| the change of this session, if D comes anyway | keep it | without it, D8 is 1.4 % to 4 % larger, and D needs a place for the checksum of the owner |

## Not counted

Time; the instructions of a warm lookup in two pages; the merge a writer needs before it changes a page
again; XML stores; trees with three levels of parents.
