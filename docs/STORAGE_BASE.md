# The storage base

The second of three landings of the 1.0 format: what stands between the [joined format](FORMAT_INTEGRATION.md) and the
row form. This page records what was joined, where the parts met, the counts of the whole against `main` `6257a6bfa` and
the joined format `143e8279e`, and the proof that nothing is lost. The layouts are owned by the
[format chapter](../spec/FMT-disk-format.md); each part has its own document. Everything is counted; no time was measured.

## Parts

In the order of their merges.

| Part | Requirements | Head | Document |
|---|---|---|---|
| Value page: symbol tables and whole values of projections in slot 15 | FMT-274 to FMT-277 | `5894f7233` | [VALUE_PAGE.md](VALUE_PAGE.md) |
| Data integrity: a value is stored exactly or refused, and every name is indexed | TXN-921, JAPI-303 and postmortems | `00574c016` | [half surrogates](postmortems/half-surrogate-pair.md), [removed names](postmortems/removed-name-gap.md) and the others of that branch |
| Path summary: a flush keeps pages that go on changing | TXN-314 | `9d42da2ff` | [postmortem](postmortems/flush-stores-records-again.md) |
| Checksums of older fragments in the page that follows them | FMT-249 | `015c7c201` | [FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md) |
| Joined format, as it went on | | `43d70d7c9` | [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md) |
| Overflow references: CRC32C in four bytes, frame numbers of a shared width | FMT-249 | `82a9028b7` | [FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md) |

No requirement had to take another number: FMT-274 to FMT-277 are free on `main`.

## Where the parts met

| Place | Decision |
|---|---|
| Names (format, data integrity) | The store keeps the place of a removed name as the format branch does. The count of a name is found by its key in the dictionary and not by its hash, and is a `long` |
| `NodeStorageEngineWriter` (value page, checksums, path summary) | All three; they change different steps of a commit |
| `XmlShredder`, `BasicJsonDBStore` (data integrity, main #1735) | Main opens a source late, so that a failed creation names its cause. Each source is still read as strict UTF-8 |
| Pages below the value page (value page, checksums) | No code was needed: they are record pages and indirect pages, and the value page carries the checksums of its two sub-tries as any parent does. [ValuePageFragmentChecksumsTest](../bundles/sirix-core/src/test/java/io/sirix/format/ValuePageFragmentChecksumsTest.java) damages and replaces each of them |
| Hand-written images of a value page (value page, checksums) | A reference with a checksum has the hash form 3; the form 1 is refused |
| Random histories (all) | One model for JSON and one for XML. They draw symbol tables, whole values, Dewey IDs, text compression and record moves, which the data integrity branch repaired |

## Counts

One JSON store of 2,000 records with a number and a text, a value index on the number, the path and the name index, loaded
in one commit and followed by 20 commits of 100 changes; sliding snapshot with a restore window of three. *Plain* stores its texts as
they are, *symbol tables* compresses them, *projection* has one over both fields that keeps whole texts. "Main" is `6257a6bfa`,
"joined" `143e8279e`, "now" this branch. Each count is for one operation.

### Instructions

Counted with callgrind on the calling thread, with the simple compiler alone, so that the code is the same in every run. Where a cell
has two numbers, they are two runs: commits differ by up to 5 % from one to the next.

| Operation | Store | Main | Joined | Now | Against main |
|---|---|---:|---:|---:|---:|
| Point read | Plain | 4,321 | 4,320 | 4,321 | 0.0 % |
| Point read | Symbol tables | 5,292 | 5,292 | 5,292 | 0.0 % |
| Point read | Projection | 4,320 | 4,320 | 4,321 | 0.0 % |
| Moves through all records | Plain | 17,766,719 | 17,766,715 | 17,766,945 | 0.0 % |
| Scan of all values | Plain | 24,960,400 | 24,961,195 | 24,961,308 | 0.0 % |
| Scan of all values | Symbol tables | 26,900,241 | 26,900,230 | 26,900,351 | 0.0 % |
| Scan of all values | Projection | 24,960,232 | 24,960,435 | 24,961,612 | 0.0 % |
| Range of a value index | Plain | 2,033,618 | 1,707,293 | 1,692,333 | −16.8 % |
| New reader and one read | Plain | 35,587 | 35,155 | 33,087 | −7.0 % |
| New reader and one read | Symbol tables | 43,933 | 43,540 | 42,044 | −4.3 % |
| New reader and one read | Projection | 35,636 | 35,325 | 35,180 | −1.3 % |
| Open, one read | Plain | 1,073,554 | 1,066,576 | 1,064,522 | −0.8 % |
| Open, one read | Symbol tables | 1,081,479 | 1,076,047 | 1,073,725 | −0.7 % |
| Open, one read | Projection | 1,074,566 | 1,065,913 | 1,066,530 | −0.7 % |
| Empty caches, one read | Plain | 37,324,152 | 36,364,093 | 36,296,791 | −2.8 % |
| Empty caches, one read | Symbol tables | 40,954,681 | 39,709,462 | 39,745,499 | −3.0 % |
| Empty caches, one read | Projection | 37,331,411 | 34,687,391 | 34,643,817 | −7.2 % |
| Commit of 1 change | Plain | 53,949,874 | 48,640,040 | 46,745,402 | −13.4 % |
| Commit of 1 change | Symbol tables | 54,526,129 | 49,981,888 | 49,019,083 | −10.1 % |
| Commit of 1 change | Projection | 59,473,732 | 53,652,473 | 52,778,161 | −11.3 % |
| Commit of 100 changes | Plain | 308,535,042 | 278,688,135, 282,557,905 | 291,956,060, 281,032,911 | −5.4 % |
| Commit of a new name | Plain | 117,249,765 | 106,461,087 | 101,412,691 | −13.5 % |
| Commit of 100 new texts | Symbol tables | 333,708,528 | 327,350,764 | 332,840,804 | −0.3 % |
| Commit of 100 new texts | Projection | 338,251,107 | 301,114,025 | 290,846,711 | −14.0 % |

Moves and scans take 110 to 1,380 instructions more than on main in 17.8 and 25 million, 0.006 % at most.

### Allocation

Bytes of the calling thread, exact and the same in each run, with the simple compiler.

| Operation | Store | Main | Joined | Now | Against main |
|---|---|---:|---:|---:|---:|
| Point read | Plain | 115 | 115 | 115 | 0.0 % |
| Point read | Symbol tables | 243 | 243 | 243 | 0.0 % |
| Point read | Projection | 115 | 115 | 115 | 0.0 % |
| Moves through all records | Plain | 2,208 | 2,208 | 2,208 | 0.0 % |
| Moves through all records | Symbol tables | 2,208 | 2,208 | 2,208 | 0.0 % |
| Moves through all records | Projection | 2,208 | 2,208 | 2,208 | 0.0 % |
| Scan of all values | Plain | 304,896 | 304,896 | 304,896 | 0.0 % |
| Scan of all values | Symbol tables | 560,912 | 560,912 | 560,912 | 0.0 % |
| Scan of all values | Projection | 304,896 | 304,896 | 304,896 | 0.0 % |
| Range of a value index | Plain | 85,799 | 85,799 | 85,799 | 0.0 % |
| Range of a value index | Symbol tables | 85,799 | 85,799 | 85,799 | 0.0 % |
| Range of a value index | Projection | 85,799 | 85,799 | 85,799 | 0.0 % |
| New reader and one read | Plain | 3,448 | 3,352 | 3,248 | −5.8 % |
| New reader and one read | Symbol tables | 4,512 | 4,416 | 4,520 | +0.2 % |
| New reader and one read | Projection | 3,448 | 3,352 | 3,432 | −0.5 % |
| Open, one read | Plain | 115,882 | 97,322 | 97,218 | −16.1 % |
| Open, one read | Symbol tables | 117,114 | 98,386 | 98,650 | −15.8 % |
| Open, one read | Projection | 116,178 | 97,554 | 97,762 | −15.9 % |
| Empty caches, one read | Plain | 85,150 | 85,134 | 81,790 | −3.9 % |
| Empty caches, one read | Symbol tables | 88,592 | 88,512 | 86,248 | −2.6 % |
| Empty caches, one read | Projection | 86,270 | 86,182 | 83,270 | −3.5 % |
| Commit of 1 change | Plain | 662,603 | 650,310 | 642,638 | −3.0 % |
| Commit of 1 change | Symbol tables | 671,358 | 658,199 | 650,080 | −3.2 % |
| Commit of 1 change | Projection | 988,618 | 973,886 | 958,996 | −3.0 % |
| Commit of 100 changes | Plain | 8,571,632 | 8,529,074 | 8,487,728 | −1.0 % |
| Commit of 100 changes | Symbol tables | 8,579,486 | 8,537,502 | 8,496,174 | −1.0 % |
| Commit of 100 changes | Projection | 9,099,466 | 9,054,575 | 9,002,800 | −1.1 % |
| Commit of a new name | Plain | 1,080,396 | 1,078,786 | 1,075,274 | −0.5 % |
| Commit of a new name | Symbol tables | 1,089,167 | 1,087,831 | 1,083,256 | −0.5 % |
| Commit of a new name | Projection | 1,122,066 | 1,120,573 | 1,112,740 | −0.8 % |
| Commit of 100 new texts | Plain | 7,519,929 | 7,504,894 | 7,502,038 | −0.2 % |
| Commit of 100 new texts | Symbol tables | 11,709,539 | 11,697,388 | 11,691,576 | −0.2 % |
| Commit of 100 new texts | Projection | 8,595,056 | 8,580,672 | 8,535,354 | −0.7 % |

### Bytes stored by a commit

The mean of 48 commits, by the end of the written data.

| Operation | Store | Main | Joined | Now | Against main |
|---|---|---:|---:|---:|---:|
| Commit of 1 change | Plain | 16,916 | 16,561 | 16,086 | −4.9 % |
| Commit of 1 change | Symbol tables | 19,496 | 19,135 | 18,636 | −4.4 % |
| Commit of 1 change | Projection | 20,677 | 20,280 | 19,756 | −4.5 % |
| Commit of 100 changes | Plain | 39,791 | 35,968 | 35,254 | −11.4 % |
| Commit of 100 changes | Symbol tables | 54,183 | 50,369 | 49,638 | −8.4 % |
| Commit of 100 changes | Projection | 44,320 | 40,441 | 39,686 | −10.5 % |
| Commit of a new name | Plain | 15,659 | 15,039 | 14,916 | −4.7 % |
| Commit of a new name | Symbol tables | 22,032 | 21,408 | 21,268 | −3.5 % |
| Commit of a new name | Projection | 15,783 | 15,144 | 14,973 | −5.1 % |
| Commit of 100 new texts | Plain | 32,008 | 31,142 | 31,141 | −2.7 % |
| Commit of 100 new texts | Symbol tables | 35,529 | 34,655 | 34,630 | −2.5 % |
| Commit of 100 new texts | Projection | 60,199 | 59,241 | 59,113 | −1.8 % |

### Pages read

A read with empty caches loads one name page less in a plain store, and the value page in place of the name page in the other two. Reads
with warm caches load none. Commits load the same pages as on main, with the exception below.

### What costs more than on main

| Operation | Main | Now | Why |
|---|---:|---:|---|
| New reader in a store with symbol tables, bytes allocated | 4,512 | 4,520 | The reference to the value page in the revision root |
| Commit of new texts under a projection, pages read | 44.3 | 45.3 | The value page is a page of its own; such a commit loads the name page as before |
| Moves and scans, instructions | 17,766,719, 24,960,232 | 17,766,945, 24,961,612 | 0.001 % and 0.006 % |
| An overflow page read from a mapped file, or written through a compressing byte handler: bytes allocated by its checksum | 0 | 64 | The CRC32C of the JDK takes a `ByteBuffer`, so the memory segment needs a view. A read from a file channel and a write without compression allocate nothing |

What the parts list for their own kits stays true: [value page](VALUE_PAGE.md#counts),
[checksums](FRAGMENT_CHECKSUMS.md#what-was-counted), with the bytes that a cold read of the newest revision copies when reads over small gaps
are merged (42,077 → 80,415 against the joined format, with the same read calls), and [the joined format](FORMAT_INTEGRATION.md#what-costs-more-than-on-main).

## Reads over small gaps

A reader that wants several pages at once reads neighbours in one go and copies the gap between them. The limit for the
gap is 64 KB (`sirix.filechannel.coalesceGapBytes`), set for the segments of a projection. This section counts what another
limit does; **nothing is changed yet**.

**Parents are never read that way.** They are read one by one, each level when the level above it is known. In 600 cold reads
and 5 scans, each page of a merged read was a record page; with indexes some were leaves of an index. So a limit for parents alone changes nothing. What
the limit moves outside of projections are the **older fragments** of a record page or of an index leaf, and the counts below are for those: the
stores have no projection.

Each store has 400 small commits, a number of changed records each. Sliding snapshots have a restore window of 3, incremental ones of 8. *Newest* and *old* (revision 200) read one random record
with empty caches, the mean of 200; *scan* reads all values with empty caches. A cell has read calls / bytes copied.

| Store | Read | 0 | 4 KB | 8 KB | 16 KB | 32 KB | 64 KB |
|---|---|---:|---:|---:|---:|---:|---:|
| Sliding snapshot, 100 records, 1 for each commit | newest | 14.1 / 17,752 | 13.7 / 20,064 | 13.6 / 20,511 | 13.6 / 20,511 | 13.6 / 22,150 | 13.4 / 27,946 |
|  | old | 13.9 / 16,850 | 13.9 / 17,022 | 13.9 / 17,022 | 13.8 / 19,369 | 13.8 / 22,886 | 13.6 / 74,208 |
|  | scan | 51 / 88,896 | 48 / 93,581 | 47 / 97,629 | 47 / 97,629 | 47 / 116,906 | 45 / 186,574 |
| Sliding snapshot, 1,000 records, 2 | newest | 13.8 / 14,665 | 12.8 / 14,897 | 12.8 / 14,897 | 12.8 / 15,068 | 12.8 / 15,733 | 12.8 / 15,908 |
|  | old | 13.5 / 14,164 | 12.5 / 14,396 | 12.5 / 14,396 | 12.5 / 14,567 | 12.5 / 15,052 | 12.5 / 15,052 |
|  | scan | 285 / 563,270 | 285 / 566,666 | 284 / 565,540 | 284 / 574,186 | 282 / 611,660 | 282 / 646,530 |
| Sliding snapshot, 1,000 records, 10 | newest | 15.4 / 19,906 | 15.4 / 19,906 | 15.4 / 19,871 | 15.4 / 19,906 | 15.4 / 23,205 | 15.3 / 25,206 |
|  | old | 15.3 / 18,597 | 15.3 / 18,597 | 15.3 / 18,597 | 15.3 / 18,745 | 15.3 / 20,698 | 15.3 / 22,641 |
|  | scan | 431 / 851,460 | 431 / 851,460 | 431 / 851,374 | 430 / 850,931 | 426 / 1,093,938 | 422 / 1,280,253 |
| Sliding snapshot, 1,000 records, 20 | newest | 19.5 / 21,666 | 19.5 / 21,701 | 19.5 / 21,701 | 19.5 / 21,701 | 19.5 / 21,701 | 17.3 / 83,602 |
|  | old | 15.4 / 19,819 | 15.4 / 19,819 | 15.4 / 19,819 | 15.4 / 19,819 | 15.4 / 19,819 | 15.2 / 27,966 |
|  | scan | 629 / 953,795 | 629 / 954,238 | 630 / 954,921 | 629 / 953,795 | 629 / 953,795 | 605 / 1,601,343 |
| Incremental, 100 records, 1 | newest | 11.8 / 17,872 | 11.8 / 17,872 | 11.6 / 18,619 | 11.2 / 20,127 | 10.8 / 26,047 | 10.6 / 30,606 |
|  | old | 25.7 / 46,347 | 25.7 / 46,345 | 25.2 / 47,757 | 24.1 / 53,613 | 21.3 / 108,195 | 15.0 / 271,384 |
|  | scan | 51 / 112,536 | 51 / 112,536 | 48 / 120,347 | 45 / 132,913 | 40 / 197,026 | 36 / 288,216 |
| Incremental, 1,000 records, 5 | newest | 16.2 / 27,232 | 16.2 / 27,267 | 16.2 / 27,232 | 16.2 / 27,830 | 16.1 / 29,420 | 16.0 / 37,507 |
|  | old | 14.7 / 19,666 | 14.7 / 19,666 | 14.7 / 19,749 | 14.7 / 20,235 | 14.6 / 24,345 | 14.5 / 37,707 |
|  | scan | 739 / 1,675,546 | 739 / 1,675,546 | 739 / 1,676,229 | 736 / 1,714,010 | 727 / 1,929,480 | 711 / 2,625,734 |

Instructions of the calling thread for one read, in thousands, with the simple compiler alone. The kernel's own work, the
copying among it, is not in them.

| Store | Read | 0 | 4 KB | 8 KB | 16 KB | 32 KB | 64 KB |
|---|---|---:|---:|---:|---:|---:|---:|
| Sliding snapshot, 100 records, 1 for each commit | newest | 60,032 | 60,037 | 60,041 | 60,039 | 60,050 | 60,051 |
|  | old | 59,701 | 59,700 | 59,703 | 59,704 | 59,705 | 59,725 |
|  | scan | 374,997 | 375,250 | 375,230 | 375,233 | 375,330 | 375,074 |
| Sliding snapshot, 1,000 records, 20 | newest | 65,830 | – | – | 65,831 | – | 65,832 |
|  | old | 65,571 | – | – | 65,570 | – | 65,570 |
|  | scan | 3,601,605 | – | – | 3,601,599 | – | 3,601,646 |
| Incremental, 100 records, 1 | newest | 57,058 | 55,815 | 57,056 | 55,816 | 55,813 | 55,815 |
|  | old | 148,225 | 148,225 | 151,827 | 148,224 | 148,247 | 148,243 |
|  | scan | 396,537 | 387,874 | 396,591 | 396,416 | 387,728 | 387,697 |

The limit does not move them: the largest difference inside one mode is 0.1 %. A run falls into one of two modes about 2 % apart (at
the incremental store the 0 and 8 KB cells of *newest*, 8 KB of *old*, and 0, 8 and 16 KB of *scan* are in the upper one); a
limit repeated went from one to the other, so the mode is an event of the virtual machine and not of the limit.

Index leaves and commits: a range of a value index in a store with 400 commits of one record takes 532.1 calls and 565 KB
with 0 and with 16 KB, and 529.1 calls and 697 KB with 64 KB. A commit of one record reads 25,613, 25,613 and 25,095 bytes in the store with 20
records for each commit, and 24,885, 25,455 and 32,669 with incremental versions.

**Proposal: 16 KB for the older fragments; the segments of a projection keep 64 KB.** Up to 16 KB a saved call mostly costs less than 6 KB of
copying, 13 KB at most in a scan; the one worse case saves 0.09 calls for 2.5 KB. No read copies more than 18 % over the 0 column. From 16
to 32 KB a saved call costs 13 to 61 KB, from 32 to 64 KB 23 to 233 KB, and that is where the 84 KB for one record of the newest revision
come from. With 0 the calls come back that small commits save almost for free: one call in fourteen for 230 bytes with two records for each
commit.

**To be timed:** 16 KB against 64 KB, with `-Dsirix.filechannel.coalesceGapBytes=16384`. The stores above have no projection, so the
switch that exists is enough. The price of leaving 64 KB: four times the bytes for a cold read of one record where a commit writes about 60 KB. The price
of 16 KB: up to nine calls more for a cold read of an old revision with a long chain (24.1 against 15.0), which counts on a disk that has to be waited for.

## Proof that nothing is lost

The [random histories](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) of `io.sirix.durability` and the power losses of
`StoredHistoryPowerLossTest` ran on the program code of this branch, each with the four versioning types and the restore
windows 1, 2, 3 and 8. After every step the store is opened again and every revision is compared whole with the model outside: by the cursor, by key,
and through the name, path, value, valid time, projection, change log, aggregate and vector indexes.

| What ran | Seeds | Size | Wrong |
|---|---|---:|---:|
| Histories: JSON over all indexes, JSON values, XML | 41000, 12 for each setting | 672 histories, 213.6 million answers | 0 |
| The same, 300 records and 15 steps | 46000, 6 for each setting | 336 histories, 2,276.9 million answers | 0 |
| A crash at every write and every sync, with a value page | 42000, 3 for each setting | 14,284 crashed stores | 0 |
| The same without one | 43000, 3 for each setting | 14,096 crashed stores | 0 |
| Both again | 45000, 4 for each setting | 37,308 crashed stores | 0 |

A crashed store must open at the last complete commit or the one that was being written, with each revision whole.

The table is of the program code after the last repairs of the writer (the checksums on a reused page, the key of a projection value, and
the refusals before the automatic commit). The same proof with other seeds passed on the code before them, with 65,437 crashed stores.

The whole core and query suites, the allocation budgets, the MCP tests and the REST tests without a network passed on the same program code.

### The last steps, 30 December

After the table above came the refusals of all changing calls before they change anything, the merge of the joined format with the aggregate
leaves of 4,128 bytes, and the merge of its limit for large values on the heap. What has run since:

| What ran | On | Result |
|---|---|---|
| Core suite, 27,571 tests in 1,551 classes (97 skipped) | `425414138` | no fault of the program; one test of allocation failed [beside a mock](postmortems/allocation-test-beside-mocks.md) and runs in a clean process now |
| Core classes that the merge of the limit touches, 4,294 tests in 169 classes | the merged head | passed |
| Query suite, 6,785 tests in 473 classes (34 skipped) | the merged head | passed |
| Clean processes of core and query, 476 tests; MCP, 165; REST without a network, 1,259 | the merged head | passed |
| The proof, full size, new seeds | the merged head | 0 wrong, see below |
| Mutation lane over all lines since `f1eddc979` | the merged head and the repairs that the lane led to | done, no mutant left, see [the mutants](#mutants-of-the-added-lines) |
| Core tests of XML, projections, DeweyIDs and node transactions, 7,781 tests (3 skipped); 178 allocation tests in clean processes | after the last repair | passed |

The proof on the merged head has the sizes of the table above:

| What ran | Seeds | Size | Wrong |
|---|---|---:|---:|
| Histories: JSON over all indexes, JSON values, XML | 51000, 12 for each setting | 672 histories, 207.5 million answers | 0 |
| The same, 300 records and 15 steps | 56000, 6 for each setting | 336 histories, 2,195.7 million answers | 0 |
| A crash at every write and every sync, with a value page | 52000, 3 for each setting | 13,956 crashed stores | 0 |
| The same without one | 53000, 3 for each setting | 14,032 crashed stores | 0 |
| Both again | 55000, 4 for each setting | 37,176 crashed stores | 0 |
| Histories with 12,000 bytes for large values | 57000, 4 for each setting | 224 histories, 71.8 million answers | 0 |
| Both kinds of crash with 12,000 bytes for large values | 58000, 1 for each setting | 9,214 crashed stores | 0 |

The aggregates are part of the JSON histories, and their leaves of up to 4,128 bytes with them. The limit for large values
([MEM-204](../spec/MEM-memory-pool.md#mem-204--stored-overflow-records-have-a-heap-budget)) is an eighth of the heap, and the histories never
reach it. The last two rows therefore ran with a build whose limit is 12,000 bytes: it took a value out of the heap more than 188,000 and
102,000 times, and every revision was whole.

### The final form, 31 December

After the table above came the [shorter overflow references](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum) with CRC32C, and `main` at
`834756bda`. The proof ran on `661230fe2`, from a fresh checkout for each command, with JDK 25.0.5.1:

| What ran | Seeds | Size | Wrong |
|---|---|---:|---:|
| A crash at every write and every sync, with and without a value page | 45000, 4 for each setting | 256 histories, 37,308 crashed stores | 0 |
| The same with a value page | 42000, 3 for each setting | 96 histories, 14,164 crashed stores | 0 |
| The same without one | 43000, 3 for each setting | 96 histories, 14,096 crashed stores | 0 |
| Histories: JSON over all indexes, JSON values, XML | 41000, 12 for each setting | 672 histories, 213,631,928 answers | 0 |
| The same, 300 records and 15 steps | 46000, 6 for each setting | 336 histories, 2,276,943,496 answers | 0 |

Damage, with 12 damages for each fragment (`FragmentReplacementTest`, `ValuePageFragmentChecksumsTest`, `OverflowChecksumConformanceTest` and the
tests of the page formats, 294 tests):

| What was damaged | How often | Answered |
|---|---:|---:|
| One changed byte in one of 377 page fragments, in chains of up to 8 | 4,524 | 0 |
| One changed byte in the list of checksums that a fragment holds | 318 | 0 |
| A fragment replaced by an intact older or newer one of the same page | 958 | 0 |
| A fragment replaced by an intact page of another place | 2,030 | 0 |
| The value page and its older fragments: a damaged list, another intact page in its place | 58, 335 | 0 |
| Two overflow pages: each of their bytes; 32 bursts of each length from 1 to 32 bits; a cut end; the other page in its place | all, 2,048, 2, 2 | 0 |

A damage counts as found when the read is refused. The tests also refuse a wrong width, a frame number of 0 or beyond the largest offset, the retired hash form,
and a checksum of 0 that does not match. The suites ran on the same program code with the tests that the mutation lane led to:

| Suite | Tests | Classes | Skipped | Failed at the end |
|---|---:|---:|---:|---:|
| Core | 28,120 | 1,589 | 97 | 0 |
| Core, tests that need a process of their own | 390 | 20 tasks | 0 | 0 |
| Query | 6,841 | 482 | 34 | 0 |
| Query, tests that need a process of their own | 25 | 6 tasks | 1 | 0 |
| REST without Docker | 1,550 | 100 | 16 | 0 |

The REST tests that need Docker and Keycloak did not run here. The suites ran in many small processes; the classes that needed more heap or a property of the
build ran again through Gradle.

The full core suite showed 14 tests in four classes that wrote pages by hand with overflow references no commit writes: an offset that is no multiple of
eight, or no offset at all. The writer or the reader refuses both now. The tests give those pages a place first (`OverflowPagePlaces`), and one
expected image has the new bytes. The two archives of the format tests are written again, because the old ones hold the retired form.
The REST suite showed that `openapi.yaml` of `main` promised 500 for a JSON body of `PUT` that is not well-formed, where this branch answers 400 since it stores
numbers exactly; the document and its test say 400 now.

## Mutants of the added lines

The mutation lane ran over the lines that this branch adds to the joined format and over the repairs that came after it.

| Module | Mutants | Killed | Endless loop, stopped | Equivalent or killed out of the lane, with an entry | Killed by hand |
|---|---:|---:|---:|---:|---:|
| Core | 862 | 827 | 17 | 12 | 6 |
| Core, the lines of the repairs | 11 | 11 | 0 | 0 | 0 |
| Query | 86 | 84 | 0 | 0 | 2 |
| REST | 33 | 31 | 2 | 0 | 0 |
| MCP | 4 | 4 | 0 | 0 | 0 |

"Killed by hand" means that the mutant was put into the code and a test of the suites fails with it, which the lane did not say itself:

- PIT ran out of memory on three mutants that lose the checksums of older fragments (`PageKind`, `VersioningType`);
  `OlderFragmentChecksumsWireTest` and `ValuePageFragmentChecksumsTest` fail for them.
- It had not chosen the test of `CASKeySerializer.truncates` (two mutants); the lane knows it now.
- A probe of an ordered dictionary without its separator array gave the same answers and searched the whole prefix.
  `OrderedPrefixProbeEqualsHashProbeTest` now looks at the range as well.
- PIT 1.30.2 cannot instrument `SirixVectorizedExecutor` (`Too many operations`, the class is too large for it) and reports each changed
  line there as not covered; `CollidingFieldNamesQueryTest` fails for both mutants.

The lane first left five mutants of the repairs alive: the tests covered the refused calls and not the accepted ones, which count and
publish the pending mutation. `HalfSurrogatePairTest`, `XmlImportExactnessTest` and `ValuePageStoreConformanceTest`
cover both sides now.

### All lines since `f1eddc979`, on the merged head

| Module | Changed lines | Mutants | Killed | Endless loop or wait, stopped | With an entry | Left |
|---|---:|---:|---:|---:|---:|---:|
| Query | 365 | 64 | 63 | 1 | 0 | 0 |
| REST, tests without Docker | 98 | 13 | 12 | 1 | 0 | 0 |
| MCP | 55 | 9 | 9 | 0 | 0 | 0 |
| CLI | 66 | 11 | 10 | 0 | 1 | 0 |
| Core | 4,072 | 1,523 | 1,503 | 5 | 15 | 0 |

- The first run left nine mutants of the query module alive. They showed cases without a test, and no wrong answer: a request for a
  single function of a single field (`TemporalAggregateSingleFunctionTest`); a refused name conflict with the writer on the document, or
  with a writer that the call opened itself, and the node that a replacement returns (`XmlNameConflictTest`). One case had a test that the
  lane did not know (`TemporalAggregateDerivedLagTest`).
- The endless waits of the query module and REST are the effect of the mutant: a released document that is never let go, and a request that never gets an answer.
- The first run of the core module stopped before its first mutant. A static mock of `DeweyIDEncoder` made the allocation tests behind it
  fail; [the post-mortem](postmortems/allocation-test-beside-mocks.md) says how the test counts the calls now.
- The entry of the CLI is a mutant that a test outside the lane kills. The 15 entries of the core are equivalent mutants: the same
  answers and refusals, and at most one more step or one more row in memory, once for a call. Each has its reason in
  `.github/mutation-dispositions.toml`.
- The core module has 51 changed files. The lane over all of them at once finished 11 of its 49 parts in five hours, because each mutant
  met every test that reaches its line. The numbers above are from smaller runs of the same lane on the code after the last repair: every
  changed file, against the tests that belong to it. A mutant that such a run killed is killed by the whole suite as well. A mutant
  that it left was run against further tests of its requirement.
  What this is not: one complete run of the lane. `pr_mutation.py dispositions --check` finds a living mutant for each of the 15 entries, and
  withholds its judgement because the reports are not from one complete run. The lane of the continuous integration still has to give it.
- An older entry, for the log line in `NodeStorageEngineReader`, pointed to a place that a new parameter had moved. It is confirmed at its new place.
- Of the five stopped mutants of the core, four count without end in `TemporalAggregatePacking`, and one looks for a parent without end in
  `JsonNodeTrxImpl`. Two of the killed ones ran out of memory in the same way.
- The core run showed cases without a test: the aggregate parts and the merge of their summaries, the checks and counts that every call of
  the two writers makes first, the place where a copied JSON node may stand, two HOT leaves whose union has exactly the largest size, the
  release of an overflow page when its slot is written again, and the lending of a chunk by the page that holds it. Each has a test now.
- It also found one wrong answer: an XML import with a comment or a processing instruction before its root element
  [stood in the wrong place](postmortems/xml-import-sibling-placement.md) when it was asked for as a sibling. It is repaired.
- And one wrong count: a move or a new name in an XML document, refused while a projection was loading, had
  [counted as a change before it was refused](postmortems/xml-refused-move-count.md). JSON already asked first. XML does now, at the price of
  one pass over the listeners of the indexes for each move or new name.
- Two pieces of code went because nothing depended on them: a second count of the lanes in `TemporalAggregateParts`, and a second store of
  a renumbered node in `XmlDeweyIDManager`, which the merge had brought back.

### The lines of the shorter overflow references, 31 December

The two commits that brought CRC32C and the frame numbers changed 362 lines in 16 files of the core. The lane makes 167 mutants of them; 165
are killed, none left, and two have an entry: with exactly eight bytes left in a source, a number is read byte by byte instead of with one load.

- The runs were small ones, as above: the changed classes against the tests of their requirement.
- The first run left 19 alive. No wrong answer was among them, but cases without a test, which have one now: an offset without a frame number, a
  checksum of another algorithm or one wider than four bytes, a page of another kind that asks for CRC32C (`OverflowReferenceRulesTest`,
  `RAMStorageContractTest`, `FileChannelWriterEmptyPipelineTest`); a frame number read from an array with other bytes right behind it
  (`BytesInReadUnsignedLongTest`); which pages the background writer marks for CRC32C (`AsyncFlushFailurePathTest`); and what the refusal of
  a cut-off node-history page says.
- A test of the store in memory had asked for the first page behind its array. Offsets in steps of eight had moved that page, so the test no longer
  met it. It asks for the right one again.

## SonarQube

The lines that this branch adds to the joined format `43d70d7c9` were analysed with the rules of the profile *Sonar way*, by the analysers
of SonarQube run by hand (Java 9.0, its data flow rules 8.24, Kotlin 3.14); the server of the project has not seen them yet. There is
no remark of the type bug or vulnerability, no `int` arithmetic that is passed on as `long` and no unused part.

The product code of the core and the query module compiles to the same instructions as before. Remarks that stay:

| Rule | Where | Why it stays |
|---|---|---|
| Nested ternary (S3358) | `OlderFragmentChecksums.mismatch`, `NumberText.text`, `asType` of the two floating point items | The instructions would change for a matter of style |
| Empty blocks (S108), a nested `try` (S1141), nested `if` (S1066), a caught `Error` (S1181), long methods (S3776) | the checks before a change in `JsonNodeTrxImpl` and `XmlNodeTrxImpl`, `HOTIncrementalInsert` | Style; the code was read and proved in this form |
| Depth of the hierarchy (S110) | `XmlNameConflictException` | It is a refusal like the others and has their parent |
| One call in a lambda (S5778), a method reference (S1612), no assertion (S2699) | `XmlNameConflictTest`, `RefusedMutationTest`, `AbstractNodeTrxImplTest` | Style; each case of `RefusedMutationTest` has its assertions in the call that it makes |
| Useless assignment (S4165) | `NodeStorageEngineReader.close`, `mostRecentValuePages` | True, and the same instruction question; it runs once for each reader |

Narrow suppressions have their reason beside them. Most are for methods whose splitting would change what the compiler inlines on a hot
path or in a flush (S3776). The others are single places (S107, S110, S127, S1181, S1452, S4838, S5164, and S1068, S2093 and S5778 in tests).

## Open

- **Time.** Nothing was timed. A quiet machine must still show that commits, cold reads and scans are not slower; the script of
  the [checksums](FRAGMENT_CHECKSUMS.md) takes the joined format as its base.
- **Segment dictionaries with a restore window**: [a defect of `main`](#segment-dictionaries-with-a-restore-window), written down and not repaired.
- **The gap of merged reads**: [16 KB is proposed for the older fragments](#reads-over-small-gaps) and has to be timed.
- **The row form** has the list of checksums in its own page kind since the two were joined on `claude/row-form-writer-3rk4ar`:
  [what a branch that joins this must know](FRAGMENT_CHECKSUMS.md#what-a-branch-that-joins-this-must-know).

## Segment dictionaries with a restore window

With `sirix.projection.segmentDict` on (it is off by default) and a versioning type that keeps fragments, a store that was just
loaded cannot be read. `main` `6257a6bfa` does the same.

This test in `io.sirix.index.projection` passes with FULL and fails with DIFFERENTIAL, INCREMENTAL and SLIDING_SNAPSHOT, on `main` and on this
branch. It is not in the suite, because the defect is not repaired here.

```java
@ParameterizedTest
@EnumSource(VersioningType.class)
void aLoadIsReadBack(final VersioningType versioning, @TempDir final Path directory) {
  System.setProperty(SegmentDictionaryLane.ENABLED_PROPERTY, "true");
  System.setProperty("sirix.projection.globalDict", "never");
  final boolean chunked = ChunkedBodyConfig.setEnabledForTesting(true);
  final String json = IntStream.range(0, 3_000)
                               .mapToObj(i -> "{\"t\":\"a text that comes back " + i % 50 + "\"}")
                               .collect(Collectors.joining(",", "[", "]"));
  final IndexDef texts = IndexDefs.createProjectionIdxDef(parse("/[]", JSON), List.of(parse("/[]/t", JSON)),
      List.of(Type.STR), 0, IndexDef.DbType.JSON);
  Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("d")));
  try (var database = Databases.openJsonDatabase(directory.resolve("d"))) {
    database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
    try (var session = database.beginResourceSession("r")) {
      try (var writer = session.beginNodeTrx(2_048, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final JsonIndexController indexes = session.getWtxIndexController(writer.getRevisionNumber());
        indexes.createProjectionIndexAtLoadStart(texts, writer, 3_000);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
      }
      Databases.clearGlobalCaches();
      try (var reader = session.beginNodeReadOnlyTrx()) { // fails here
        assertTrue(reader.moveToFirstChild() && reader.moveToFirstChild() && reader.moveToFirstChild());
        assertEquals("a text that comes back 0", reader.getValue());
      }
    }
  } finally {
    ChunkedBodyConfig.setEnabledForTesting(chunked);
    System.clearProperty(SegmentDictionaryLane.ENABLED_PROPERTY);
    System.clearProperty("sirix.projection.globalDict");
  }
}
```

It fails with `SirixIOException: record page 0 carries a global-dictionary tag (2) but is being expanded EAGERLY, where no dictionary is
reachable`.

**Cause.** The load writes record pages whose string columns hold numbers of a segment dictionary in place of the texts. Only the lazy
way of reading a page can turn them back, because only there a reader is at hand that finds the dictionary. FULL takes that way. The other types read
the fragments of a page in `NodeStorageEngineReader.getPageFragments`, which expands each of them at once and without a dictionary;
`PageKind.refuseGlobalTagsOnEagerPath` then refuses the page rather than answer wrongly. `SegmentDictionaryLane.bind` refuses to start for
one such case, bodies without chunks, and does not look at the versioning type.

**What a repair can choose.** `bind` refuses the load for every type but FULL: small, and the switch is then of no use for the default
type. Or the reader of fragments gets the dictionary: the switch works everywhere, and the combining of fragments has to carry the numbers.
The load writes the dictionary as it does with FULL, so a repaired reader should be able to read such a store; that was not tried. Until then it
has to be loaded again without the switch.
