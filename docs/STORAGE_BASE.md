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
| Joined format, as it went on | | `71826f2d8` | [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md) |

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

What the parts list for their own kits stays true: [value page](VALUE_PAGE.md#counts),
[checksums](FRAGMENT_CHECKSUMS.md#what-was-counted), with the bytes that a cold read of the newest revision copies when reads over small gaps
are merged (42,077 → 80,415 against the joined format, with the same read calls), and [the joined format](FORMAT_INTEGRATION.md#what-costs-more-than-on-main).

## Proof that nothing is lost

The [random histories](FORMAT_INTEGRATION.md#proof-that-nothing-is-lost) of `io.sirix.durability` and the power losses of
`StoredHistoryPowerLossTest` ran on the program code of this branch, each with the four versioning types and the restore
windows 1, 2, 3 and 8. After every step the store is opened again and every revision is compared whole with the model outside: by the cursor, by key,
and through the name, path, value, valid time, projection, change log, aggregate and vector indexes.

| What ran | Seeds | Size | Wrong |
|---|---|---:|---:|
| Histories: JSON over all indexes, JSON values, XML | 9000, 12 for each setting | 672 histories, 216.9 million answers | 0 |
| The same, 300 records and 15 steps | 12000, 6 for each setting | 336 histories, 2,321.6 million answers | 0 |
| A crash at every write and every sync, with a value page | 2000, 3 for each setting | 13,930 crashed stores | 0 |
| The same without one | 3000, 3 for each setting | 13,968 crashed stores | 0 |
| Both again | 5000, 4 for each setting | 37,262 crashed stores | 0 |

A crashed store must open at the last complete commit or the one that was being written, with each revision whole.

The whole core and query suites and the REST tests without a network passed on the same program code.

## Open

- **Time.** Nothing was timed. A quiet machine must still show that commits, cold reads and scans are not slower; the script of
  the [checksums](FRAGMENT_CHECKSUMS.md) takes the joined format as its base.
- **Mutation lane.** It ran for each part on its own branch, not for the joined whole. The recorded disposition for
  `AbstractHOTIndexWriter.mergeIntoStoredLeaf` no longer fits the code since a merge from `main` and has to be reviewed again.
- **Segment dictionaries with a restore window.** With `sirix.projection.segmentDict` on (it is off by default) and a versioning type that keeps
  fragments, a load writes record pages that a read then refuses, with an error that names the page. `main` `6257a6bfa` does the
  same. The switch needs either a refusal at the load, as it has for bodies without chunks, or a reader for such fragments. The price of leaving it: a store
  loaded that way has to be loaded again.
- **The row form** has the list of checksums in its own page kind since the two were joined on `claude/row-form-writer-3rk4ar`:
  [what a branch that joins this must know](FRAGMENT_CHECKSUMS.md#what-a-branch-that-joins-this-must-know).
