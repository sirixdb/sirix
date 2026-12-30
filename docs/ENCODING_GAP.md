# What encoding is still missing before the 1.0 format is frozen

A measurement on real stores, written so that the freeze can be decided. It changes no byte of the product
format. Every form named here was written from the pages of real stores and read back, value by value, unless
the text says otherwise.

- [Answer](#answer)
- [Stores and data](#stores-and-data)
- [1. Where the bytes are](#1-where-the-bytes-are)
- [2. The mark](#2-the-mark)
- [3. Candidates](#3-candidates)
- [4. Cost of reads and commits](#4-cost-of-reads-and-commits)
- [5. Store sizes with the forms combined](#5-store-sizes-with-the-forms-combined)
- [6. The list](#6-the-list)
- [7. Proposed layouts](#7-proposed-layouts)
- [8. What the build showed](#8-what-the-build-showed)
- [Choices](#choices)
- [Not measured](#not-measured)
- [How to get the numbers again](#how-to-get-the-numbers-again)

MB is 10^6 bytes. Work is counted, not timed.

## Answer

Four encodings save 5 % of a whole store or more on at least one set, and no read or commit that was counted
costs more than today:

1. **Numbers that are stored as texts, packed as numbers**: decimals with a scale (bit 1 of a text descriptor,
   reserved by FMT-269) and texts that are whole numbers. 17 % of the GSOD store, 4.6 % of ClickBench (5.9 % when the
   dead records of section 1 are gone). The value part of a read falls to between a fifteenth and three quarters of today's.
2. **Identifiers packed in the bits of their letters**: 27 % of the JSONBench store, together with the choice of the
   row form that it makes possible; nothing on the other sets. A comparison costs an eighteenth. Reading the text costs a little less than
   today, because the page writes the texts out when it is opened ([what the build showed](#8-what-the-build-showed)).
3. **The checksum of an older fragment kept in the page behind it**, not again and again in the parent. 16 %, 9 % and
   5.5 % of the three stores with 400 small commits, 0.1 % to 2 % of stores that were loaded.

4. **Zstandard over the body of a row page, on disk only** (flag `0x04`, codec 5): 7 % to 47 % of a store together with the first
   two, for bodies of 1 kB and more. This was in the second class at first, because it makes the opening of a row page about 10 % dearer. Against
   today's main the whole cold opening costs a third to a twenty-sixth of the instructions and fewer bytes, for loaded pages, small ones and merges
   of three fragments, and with that lower bound fewer lines too ([the count](#a-cold-opening-against-todays-main)). Held pages do not change.

The first three are decided. The first two are built, as FMT-278 of the branch `claude/row-form-packed-columns-7iynk3`; another session builds the third. Everything else is smaller than 5 %, makes a read dearer, or both. The largest of these has a place already:

- A parent page that stores only the references that changed (FMT-231, flag `0x01`): **59 %** of the ClickBench store
  with 400 small commits, for one more page in a cold read.

`STRATEGY.md` allows such a trade only as a persisted setting that is off by default, so it does not have to hold up the
freeze.

## Stores and data

| Set | Source | What was stored |
|---|---|---|
| SH1 | `BitemporalGenerateMain t100k`, `events.jsonl` 27,254,390 B, 234,884 events | 100,000 contracts with projections, change log, valid time, aggregates |
| ClickBench | first 200,000 rows of `hits_compatible/hits.json.gz` | 100,000 rows of 105 fields |
| JSONBench | `bluesky/file_0001.json.gz`, 135,176,827 B | 500,000 posts |
| GSOD (decimals) | NOAA GSOD 2023, first 420 stations, 44,913,843 B of NDJSON | 90,000 rows |
| GitHub events (irregular) | first 66,000 events of `2024-01-15-15.json.gz` | 60,000 events |
| Law (XML, mostly text) | Income Tax Act `I-3.3.xml`, 12,587,001 B | the act |
| XML data | `10mb.xml` of `sirix-examples` | the file |

Every set but SH1 was loaded and then got 20 commits of 200 changes (500 for JSONBench): updates, inserts and deletes.
SH1 has the history of its generator. Three more groups of stores have a **long history**: 10,000 records of
ClickBench, JSONBench or GitHub events, then 400 commits of 5 changes, for each of the four versioning types. They were
written in rows only. "GitHub in rows" and "JSONBench in rows" are further stores for which the writer was made to take
the row form, because today it keeps most of these documents slotted.

## 1. Where the bytes are

The sum of each store is the size of its file without the zeros behind the last page.

| Store | Used, MB | Largest positions |
|---|---|---|
| SH1 contracts | 117.6 | projection overflow 24.0 %, rows 21.6 %, CAS 12.3 %, change log 12.2 %, other overflow (posting lists) 9.9 %, projection leaves 7.9 %, valid time 5.3 %, node history 3.3 %, parents 2.5 % |
| SH1 derived aggregates | 22.8 | temporal aggregate leaves 99 % |
| ClickBench | 84.0 | rows 47.7 %, other overflow 22.0 % (see below), CAS 8.6 %, parents 7.3 %, names 4.9 %, projection overflow 4.6 %, projection leaves 2.5 % |
| JSONBench | 255.4 | slotted documents 68.8 %, CAS 10.7 %, projection overflow 4.7 %, projection leaves 4.6 %, other overflow 4.6 %, names 2.6 %, parents 2.3 % |
| GSOD | 17.7 | rows 30.0 %, CAS 27.4 %, projection overflow 17.8 %, parents 11.2 %, projection leaves 9.9 % |
| GitHub | 176.3 | slotted documents 59.6 %, other overflow 29.5 % (see below), CAS 3.1 %, names 2.5 %, parents 1.8 % |
| Law | 21.0 | slotted documents 95.8 % |
| XML data | 39.7 | slotted documents 97.9 % |
| ClickBench, 400 small commits | 26.7 | **parents of record pages 65.5 %**, rows 20.4 %, path summary 5.1 %, names 2.9 % |
| JSONBench, 400 small commits | 18.8 | rows 68.6 %, parents 22.8 %, path summary 4.5 % |
| GitHub, 400 small commits | 71.3 | rows 55.1 %, parents 19.8 %, other overflow 11.5 %, shape table 6.2 %, path summary 4.5 % |

**A defect of the writer, not of the format.** Most of the *other overflow* pages of GitHub (about 50 MB), ClickBench
(18 MB) and JSONBench (11 MB) are path-summary records that an import with asynchronous flushes stores again at
each flush, about 700 at a time, each on its own page. Nothing reads the older ones. The cause is probably the
way a full path-summary page moves records to overflow pages (`KeyValueLeafPage`); it was not looked for further. No
encoding helps here. It should be repaired whatever is decided about this document, and shares of these three stores
are smaller than they should be until then.

**What a parent page consists of.** In the ClickBench store with 400 commits a parent page takes 7.5 kB, is written 5.8
times per commit, and 3.3 of its 367 references are new.

| Part, SLIDING_SNAPSHOT | ClickBench | JSONBench | GitHub |
|---|---|---|---|
| all, bytes | 17,472,248 | 4,288,191 | 14,130,564 |
| checksums | 11,229,728 | 2,781,680 | 8,905,472 |
| of these, of older fragments | 4,403,184 | 1,747,584 | 3,944,224 |
| keys of the newest fragments | 3,273,453 | 421,292 | 2,400,598 |
| revisions and keys of older fragments | 2,835,730 | 1,060,615 | 2,732,878 |

## 2. The mark

The same values in the best encoding of Parquet for each column, one row group, without and with Zstandard.

| Set | Best encodings, MB | With Zstandard, MB | Documents of the store today, MB |
|---|---|---|---|
| GSOD | 1.30 | 0.95 | 5.3 |
| ClickBench 100k | 14.2 | 5.5 | 40.7 |
| JSONBench 500k | 79.5 | 43.0 | 177.8 |
| GitHub 60k | 86.4 | 26.8 | 105.4 |
| SH1 events | 1.59 | 1.38 | 25.5 |

For the two XML files Zstandard level 3 over the whole file gives 1.8 MB (law) and 3.5 MB (data).

The mark does not store node keys, links between nodes, the revision of each node, any older revision, checksums, or
indexes, and it cannot return one value without opening a column chunk. It says how much the *values* weigh. It is not
a goal for the store.

## 3. Candidates

Sizes are bytes of all row bodies of a store, all revisions.

### Texts and numbers in rows

| Form | GSOD | ClickBench | JSONBench in rows | GitHub in rows |
|---|---|---|---|---|
| today | 5,193,869 | 39,626,512 | 175,619,242 | 157,861,081 |
| **numbers, layout 7.1** | 2,116,125 | 35,736,295 | 175,619,218 | 157,057,082 |
| **numbers and letters, layouts 7.1 and 7.2** | 2,113,059 | 35,735,515 | 107,957,224 | 152,319,121 |
| *packed*: a wider form of both, see below | 2,108,036 | 34,558,713 | 94,637,345 | 122,579,590 |
| FSST, a table per page | 5,193,640 | 33,277,183 | 123,014,123 | 67,297,610 |
| FSST, one table for the resource | 5,099,716 | 29,143,450 | 121,914,062 | 83,022,996 |
| FSST, a table per path | 5,099,620 | 24,523,822 | 113,249,655 | 62,880,964 |
| FSST per path, only entries of page dictionaries | 5,100,364 | 26,656,678 | 171,787,314 | 153,903,288 |
| packed, and FSST per path | 2,037,535 | 23,963,053 | 88,442,499 | 62,083,581 |

*Packed* also takes texts of several lengths, a common end, texts without a byte boundary between them, and texts with other letters for each
place. It shows what is left behind the proposed layouts: 13.3 MB of JSONBench and 30 MB of GitHub in rows. The cost of reading it was not
counted, so it is not in the first class.

SH1 has nothing to gain here: its body stays at 24,595,192 bytes in every form, and outliers, runs and
neighbour differences for its numbers save 2 % to 3 % of the 13.8 MB that its columns take.

- **Decimals** (c). 59 % of the GSOD bodies, which are 17 % of the store. A column may mix scales.
- **Whole numbers written as texts** (e). `WatchID`, `URLHash`, `RefererHash`, `UserID`, `FUniqID` and a few more fields of ClickBench: 3.9 MB of
  84.0. When the dead path-summary records are gone that is 5.9 % of the store.
- **Letters in bits** (e). A CID has 32 different letters, so 5 bits each. In JSONBench `cid` goes from 41.9 to 23.2 MB,
  `subject/uri` from 27.0 to 16.7, `subject/cid` from 22.7 to 12.7, `did` from 21.6 to 10.0. With other letters for each
  place `subject/uri` would come down to 9.0. A page whose texts have two lengths keeps them as they are.
- **One table for the resource** (a) is weaker than one per path on ClickBench, JSONBench and GitHub, because fields
  differ more than pages. A table per page is 6 % to 9 % behind the table per path on JSONBench and GitHub, and useless
  on small fragments (below).
- **A dictionary with coded entries** (a) helps only where texts repeat inside of a page, which is ClickBench. For
  identifiers, each seen once, it does nothing.
- **A dictionary of whole texts for the resource** (`GlobalValueDictionary`) gives 12.9 MB for the texts of ClickBench
  against 17.1 with FSST per path, but 96.0 of 164.9 MB for JSONBench, whose texts seldom repeat; the packed form
  gives 87.1 there. Every value costs one more lookup in another page, which on a cold path is a page read. Not
  recommended for rows.
- **A value class for each value** (class 16, d). GitHub has 7,440 shapes. 6,925 remain (-7 %) when shapes that
  differ only in the class of a value are one, and 4,518 when text, null and number are one too. ClickBench: 290 to
  286. GSOD: 153 to 153. Not worth it.

### The shape table

GitHub in rows is where it hurts: 12.4 MB, 5.2 % of that store, and the resource **reaches the limit of 1,048,576 entries
in all**, after which new shapes stay slotted. Zstandard makes 0.22 MB of it, because neighbouring shapes are nearly
the same. All flags of a shape-table page are free and the table is read once per opening, so a denser form can come
later. The limit cannot be told from the size, and a later release can only raise it with an `incompat` bit. In the store that the
writer makes today the table has 27 kB.

### Descriptors of columns

A page of ClickBench describes 79 columns on average, in 6.1 MB in all. Naming the usual descriptor in the shape table
saves 3.8 MB, 4.5 % of the store, on ClickBench and next to nothing elsewhere, and opening a page then needs the shape
table for one more thing. Below the line.

### Zstandard over a page (b)

A page keeps the form when it saves 20 %. Level 3; the dictionary has 64 KB and was trained on pages of the first load.

| Row bodies | Plain | Zstandard | With dictionary | FSST per path, then both | Packed, then both |
|---|---|---|---|---|---|
| GSOD | 5,193,869 | 3,303,170 | 2,742,318 | 2,727,708 | 1,609,395 |
| ClickBench | 39,626,512 | 25,602,264 | 14,826,245 | 12,988,668 | 14,468,623 |
| JSONBench in rows | 175,619,242 | 103,164,932 | 85,524,396 | 98,562,011 | 81,705,103 |
| GitHub in rows | 157,861,081 | 36,579,558 | 27,215,831 | 47,130,799 | 28,304,415 |
| SH1 | 24,595,192 | 24,590,440 | 23,507,871 | | |

**FSST and Zstandard work against each other.** With the dictionary, plain texts beat texts coded per path on JSONBench
by 13 % and on GitHub by 42 %. The release notes of CedarDB say the same: do not use FSST for strings when general
compression is on. Letters in bits lose little under Zstandard and win on JSONBench.

Other pages, Zstandard and then with a dictionary: SH1 change log 14.32 to 8.03 / 7.88 MB; SH1 aggregates 22.47 to 17.73 /
16.47; SH1 projection leaves 9.27 to 6.02 / 4.31; SH1 CAS 14.35 to 13.92 / 11.79; JSONBench CAS 27.3 to 21.4 / 21.0;
JSONBench projection leaves 11.8 to 4.2 / 4.6; GSOD CAS 4.83 to 3.79 / 3.39. Valid time, node history and the numbers of projections
do not pass the 20 % rule in any useful amount.

### Small fragments and long histories

Most pages after the load are small: in the ClickBench store with 400 commits 1,460 of 2,219 later row pages have less than 128
bytes, and together they are 5 % of the bytes. *Packed* is the wider form. Later pages only, SLIDING_SNAPSHOT:

| Bytes | ClickBench | JSONBench | GitHub |
|---|---|---|---|
| plain | 1,407,615 | 9,505,970 | 12,568,453 |
| packed, and FSST per path | 917,276 | 4,845,005 | 4,959,597 |
| Zstandard | 0.97 MB | 5.73 MB | 3.31 MB |
| Zstandard with dictionary | 0.56 MB | 4.47 MB | 2.37 MB |

- An FSST table in the page is useless below 1 kB. A table outside of the page works at every size.
- Zstandard alone pays from 1 to 2 kB, with a dictionary from 0.5 to 1 kB. Below 512 bytes it never pays.
- So the choice belongs to the page, as FMT-265 and the 20 % rule already have it.
- The versioning type changes how much there is to encode, not which form wins. Later row pages of ClickBench, plain and
  with dictionary, in MB: FULL 5.76 / 2.18, DIFFERENTIAL 2.43 / 0.98, INCREMENTAL 1.66 / 0.64, SLIDING_SNAPSHOT 1.41 / 0.56.
- A cold read unpacks every fragment, so with a window of 3 the cost of section 4 comes up to three times.

### Parent pages (i)

| Parents of record pages, bytes | Today | Checksums of older fragments elsewhere | Checksums of 4 bytes | Only what changed (FMT-231) |
|---|---|---|---|---|
| ClickBench, 400 commits, SLIDING_SNAPSHOT | 17,472,248 | 13,117,464 | 11,857,384 | 1,831,006 |
| the same, INCREMENTAL | 17,486,809 | 13,132,025 | 11,871,945 | 1,832,520 |
| the same, DIFFERENTIAL | 13,771,073 | 11,682,993 | 9,303,453 | 1,401,143 |
| the same, FULL | 10,231,486 | 10,231,486 | 6,818,214 | 967,231 |
| JSONBench, 400 commits | 4,288,191 | 2,599,535 | 2,897,351 | 1,063,587 |
| GitHub, 400 commits | 14,130,564 | 10,243,380 | 9,677,828 | 1,695,454 |
| ClickBench | 6,129,852 | 5,709,028 | 4,132,556 | 1,616,240 |
| JSONBench | 5,912,467 | 4,951,587 | 4,024,747 | 3,070,279 |
| GSOD | 1,983,538 | 1,603,474 | 1,331,110 | 1,130,914 |
| GitHub | 3,221,309 | 2,824,445 | 2,181,081 | 1,271,027 |
| SH1 | 2,923,554 | 2,843,874 | 1,950,554 | 2,923,554 |

These four columns are computed from the references of the stored pages. No page was written in these forms. In the last column a page
names one complete older page, and a new complete one is written when the changes reach an eighth of its size.

### XML (h)

A form with a column for each property of a node, over all pages of the first load, read back:

| Bytes | Law | XML data |
|---|---|---|
| slotted, as today (LZ inside) | 4,490,800 | 8,995,427 |
| slotted, Zstandard / with dictionary | 3,886,182 / 3,663,990 | 6,226,619 / 6,015,647 |
| columns | 8,295,264 | 9,675,666 |
| columns, Zstandard / with dictionary | 3,278,807 / 2,850,811 | 5,512,258 / 4,958,410 |

Columns alone are larger than today, because prose needs a general compressor. With Zstandard they save 27 % to 37 % of the
documents, at the price of a dearer cold read. A row form for XML is a new page kind and can come later. Leaving out
inner nodes, stored hashes and DeweyIDs in such rows were not measured.

### Postings of SH1 (i)

Long posting lists of SH1 stand on overflow pages as Roaring bitmaps. The keys rise by the size of a record, so the steps are
nearly equal. In blocks of 128 packed steps 10.87 MB become 6.12 MB: 4.0 % of the contracts, 3.2 % of all SH1 resources.
Below the line. A new tag of the payload can come later.

## 4. Cost of reads and commits

Counted with callgrind on the thread that does the work, after compilation, on pages of the real stores. Instructions of the counting loop
(about 100) are taken off. "Today" is the way through the cursor less the move to the node, so it has everything a
read does. The kernels of the new forms get the place of the value; finding it takes an estimated 60 to 100
instructions more, which the table does not have.

### One value on a held page

| Value | Today | New form | Lines missed in L1, today / new | Allocated, today / new |
|---|---|---|---|---|
| decimal, GSOD `TEMP` | 655 | **43** | 2.1 / 0.7 | 192 B / 40 B |
| 19 digits, ClickBench `WatchID` | 386 | **276** | 0.7 / 0.7 | equal |
| digits, `URLHash` | 373 | **279** | 0.7 / 0.7 | equal |
| `cid`, 59 letters, 8 at a time | 496 | 627 | 1.4 / 1.4 | equal |
| `cid`, 16 at a time (128-bit vectors) | 496 | **429** | 1.4 / 1.4 | equal |
| `Title`, 229 B, FSST | 405 | 2,574 | 3.0 / 3.0 | equal |
| `text` of a post, 102 B, FSST | 498 | 1,831 | 1.8 / 1.8 | equal |

With the 60 to 100 instructions a CID costs about 490 to 530 against 496. **That is a tie, not a gain**, and a build has to show it. The build showed that it does
not hold: see [section 8](#8-what-the-build-showed), which replaces these estimates for held pages.

### Equality with a given text

| Text | Today | New form | Allocated, today / new |
|---|---|---|---|
| `cid` | 556 | **31** | 80 B / 0 |
| `WatchID` | 451 | **15** | 80 B / 0 |
| `URLHash` | 434 | **21** | 80 B / 0 |

A read that compares packs the constant once and then compares bits. Coded FSST texts can be compared in the same
way when all texts of a column have the same table.

### A random key

The move to the node costs 1,370 to 1,550 instructions and 15 to 19 lines, whatever the form. The value costs 513 (`cid`),
408 (`WatchID`) and 637 (`TEMP`) today, with 5 lines, and 633 (8 letters at a time), 280 and 43 in the new forms, with 1 to 2. FSST: `URL`, 77 bytes, 408
today and about 1,440.

**FSST is dearer wherever a text leaves the page:** a text on a held page costs 3 to 6 times as much as today for the value alone.
The kernel decodes in one pass into the array of the caller, eight codes per load. The 29 % of the
prototype was for a store of other texts and one table per column; it does not get better. A cache of the last decoded text helps only a read that
asks for the same text twice.

### Opening a page

A row page costs 303,436 instructions to open. Unpacking Zstandard before that costs 31,525 with a dictionary for an average ClickBench page
of 2.8 kB (+10 %), 68,191 without, and 159,253 with a dictionary for a GitHub page of 28 kB. Every fragment pays it. That is dearer than a plain
row page. It is not dearer than today's main, as the next section shows.

Packed columns make opening cheaper: fewer bytes to read and check, and the page keeps its columns as they are.

### A cold opening against today's main

The table above compares two row pages. "Slower than today" means today's main, so the whole opening was counted on both sides: the same records
in a store written and read by main (`b04b5164`, slotted pages with their LZ) and in one of the branch with rows. The caches are empty; a page is found, all its fragments are read
from the file, checked, decoded and joined, and the first text is returned. What finding the reference costs is not in the numbers.

*Load* is a page of the first load with one fragment, *small* the only fragment of a page that a commit of a few changes began, *merge* a page of three fragments.
Each cell has **instructions / lines missed in the first cache / bytes read from the file** for one opening. 160 pages of each sort, for *small* all there are (51, 10 and 77).

| Set | Page | Fragments read | Main | Rows, plain | Rows, Zstandard | Rows, Zstandard with dictionary |
|---|---|---|---|---|---|---|
| GitHub | load | 1 | 5,476,289 / 9,561 / 16,494 | 432,390 / 5,217 / 27,162 | 621,348 / 5,901 / 6,627 | 587,869 / 6,262 / 5,749 |
| GitHub | small | 1 | 483,223 / 1,806 / 2,462 | 88,807 / 1,536 / 3,000 | 129,739 / 1,591 / 868 | 109,989 / 1,621 / 643 |
| GitHub | merge | 3 | 6,537,197 / 16,182 / 18,272 | 615,871 / 7,448 / 26,547 | 806,547 / 7,961 / 7,056 | 775,906 / 8,473 / 6,150 |
| JSONBench | load | 1 | 4,362,381 / 7,095 / 15,422 | 169,093 / 2,426 / 15,323 | 350,098 / 3,312 / 9,026 | 302,048 / 3,598 / 8,507 |
| JSONBench | small | 1 | 134,592 / 1,326 / 1,156 | 42,678 / 1,291 / 611 | 65,494 / 1,459 / 448 | 56,618 / 1,467 / 380 |
| JSONBench | merge | 3 | 4,442,727 / 13,839 / 22,158 | 430,695 / 4,796 / 15,553 | 607,381 / 5,462 / 9,403 | 568,940 / 5,919 / 8,924 |
| ClickBench | load | 1 | 4,195,042 / 4,670 / 4,299 | 127,635 / 1,424 / 2,905 | 203,479 / 1,649 / 1,879 | 159,585 / 1,614 / 1,130 |
| ClickBench | small | 1 | 541,182 / 1,626 / 1,875 | 84,355 / 1,481 / 732 | 112,049 / 1,518 / 536 | 96,083 / 1,536 / 336 |
| ClickBench | merge | 3 | 6,235,977 / 12,283 / 5,974 | 351,057 / 2,727 / 3,339 | 429,108 / 2,783 / 2,202 | 386,886 / 2,923 / 1,364 |

**In instructions and in bytes a row page with Zstandard costs less than main in every one of these cases, with a dictionary and without; in lines in all but one.** The one is the small page of
JSONBench, with 1,467 lines against 1,326 (without a dictionary 1,459). There are ten such pages in the store, of 611 bytes each, and the native code alone is 170 lines. The same pages are read.

So the second layer **belongs into the first class with one bound: a body of less than 1 kB stays plain.** Then that page costs 1,291 lines, 42,678 instructions and 611 bytes, and every
case passes the rule of this document. The bound costs 50 kB of the ClickBench store with 400 small commits (0.2 %), 9 kB of that of JSONBench and 24 kB of that of GitHub.

- The last two columns are the opening of the plain row page and the unpacking of its fragments, counted one after the other and added. A real reader reads fewer bytes, so it costs a little less.
- *Allocated bytes for one opening*, main and then rows: load 3,688 and 1,711 for GitHub, 3,144 and 1,556 for JSONBench, 3,378 and 1,441 for ClickBench; merge 63,515 and 6,617, 50,855 and 6,591, 83,067 and 5,964; small 2,834 and 1,395,
  2,853 and 1,579, 2,839 and 1,532. Zstandard adds none if a reader keeps its buffer and its native context.
- Not in the table, for it has nothing to do with the second layer: to begin reading a revision allocates more with rows than on main, 277 against 172 kB for GitHub and 257 against 222 kB for ClickBench, and less for JSONBench (55 against 95 kB).
- *How exact.* For the small pages every revision was begun and every reference found before the counting started; twelve rounds are within 2 % in instructions and 5 % in lines, and the table has the
  middle one. For the other two the way to the page was counted alone and taken away; two counts of that differ by 2 % in instructions and 7 % to 10 % in lines.
- A dictionary is loaded once per resource and reader; that is not in the table.
- **Held pages stay as they are.** Unpacking gives the same body that is held today, before the page is held. No accessor, no table and no byte of a held page changes, so navigation cannot.

*Commits.* The same pages, written: put into a new page, which was counted alone and taken away, and then encoded. The rows are encoded without trying the slotted form first.

| Set | Page | Main | Rows, plain | Zstandard on top, level 1, without / with dictionary |
|---|---|---|---|---|
| GitHub | load | 7,423,316 / 35,684 | 2,588,910 / 11,076 | 502,671 / 2,493 · 649,915 / 6,849 |
| GitHub | small | 800,836 / 5,974 | 266,737 / 936 | 119,470 / 1,114 · 83,150 / 1,519 |
| JSONBench | load | 5,484,373 / 25,450 | 2,406,980 / 8,982 | 606,115 / 7,956 · 815,908 / 10,157 |
| JSONBench | small | 201,671 / 2,489 | 72,643 / 611 | 85,236 / 759 · 51,802 / 1,319 |
| ClickBench | load | 5,011,794 / 15,298 | 2,037,728 / 5,745 | 203,351 / 1,989 · 151,942 / 4,513 (level 3) |
| ClickBench | small | 737,310 / 4,165 | 283,181 / 879 | 89,556 / 713 · 47,262 / 1,491 (level 3) |

A commit is cheaper too, **but not with every level**: level 3, which the sizes of this document use, misses 20,869 lines for a loaded page of JSONBench and 41,140 with a dictionary, and then the commit misses more lines than main's.
Level 1 costs 1 % of the bytes on JSONBench and 3 % to 5 % on GitHub. So the level is 1. And the writer has to know that rows will win before it makes the slotted form, or it pays for both.

### Encoding a page in a commit

One page of 11,564 bytes of JSONBench in rows with six columns to pack:

| | Instructions | L1 lines missed | Allocated |
|---|---|---|---|
| today | 1,207,166 | 8,127 | 744 B |
| without the texts of the packed columns | 928,705 | 7,300 | 744 B |
| looking at the columns and packing them | 181,093 | 4 | 34 B |
| **new, the sum of the last two** | **1,109,798 (-8 %)** | 7,304 | 778 B |

The 34 bytes are the counted form's own and have to go: an encoder has its memory per thread. Zstandard with a dictionary costs 118,728
instructions for a ClickBench page of 2.8 kB, and 674,424 for a GitHub page of 28 kB.

### Parent pages

- *Checksums of older fragments elsewhere:* the same pages are read; the parent is smaller; the page that is written takes 8 bytes
  for each older fragment, once. The checksum of an older fragment can be compared only after the newest one has been read
  and checked. All fragments are still requested together, because the parent keeps their keys.
- *Only what changed:* one page more in a cold read per level (FMT-232). A commit writes 0.8 kB where it writes 7.5 kB.

### Memory of a held page

A page is held as it is stored, so its body shrinks with the form: for JSONBench in rows from 9.1 to 5.6 kB on average, GSOD to 41 %,
ClickBench with FSST to 62 %. The table of values beside the body does not change with these forms; by the earlier study it is larger than the body for ClickBench.
One FSST table takes up to 2 kB, so a store with 200 paths needs up to 0.4 MB once per reader that opens the resource.

## 5. Store sizes with the forms combined

Computed from the bytes of each page, not added from single savings. *In place* is the three encodings of the first class. *Everything* adds
Zstandard with a dictionary where a page saves 20 %, the wider packed form, and FSST where it still helps; it needs settings that cost
latency. The last column takes the dead path-summary records away.

| Store, MB | Now | In place | Everything | Everything, defect repaired |
|---|---|---|---|---|
| SH1, all resources | 146.7 | 146.6 | about 120 | |
| ClickBench | 84.0 | 79.7 (-5 %) | 50.3 (-40 %) | 32.3 |
| JSONBench | 255.4 | 185.0 (-28 %) | 137.2 (-46 %) | 126.2 |
| GSOD | 17.7 | 14.2 (-20 %) | 11.1 (-37 %) | |
| GitHub | 176.3 | 175.9 | 93.5 (-47 %) | 44.0 |
| Law | 21.0 | 21.0 | 19.5 (-7 %) | |
| XML data | 39.7 | 39.7 | 29.3 (-26 %) | |

JSONBench and GitHub are written slotted today, with LZ inside. Packed columns make the row form of JSONBench smaller than that (108 MB against 178),
so FMT-265 would choose rows. For GitHub the rows stay larger (154 against 105 MB) and nothing changes until rows
have a second layer.

## 6. The list

### Before the freeze

| Order | Encoding | Saves of a whole store | Reads and commits | Format bytes | If it waits | Work and risk |
|---|---|---|---|---|---|---|
| 1 | Decimals and whole numbers written as texts | GSOD 17 %, ClickBench 4.6 % (5.9 % without the dead records), others 0 | every counted read cheaper, no more lines | bit 1 of a text descriptor and what follows it | possible: bit 1 is reserved. Pages written until then keep the old form, and a store needs an `incompat` bit | small; encoder, reader, damaged pages |
| 2 | Letters in bits | JSONBench 27 %, others 0 | a whole read costs 1 % to 4 % fewer instructions than main and no more lines, without vectors; encoding -8 % | one more bit of a text descriptor, now free | possible, but no bit is named for it; the slotted pages of such a store stay | built; the texts are written out when a page is opened |
| 3 | Checksum of an older fragment in the page behind it | with 400 small commits 16 %, 9 % and 5.5 %; after a load 0.1 % to 2 % | no page more; fewer bytes in each commit | reference block (FMT-228) and envelope of every page kind that has fragments | possible under flag `0x01` of a parent; pages written until then have no checksum to offer, so parents carry both forms | medium; touches record pages, HOT leaves and all four versioning types |
| 4 | Zstandard over a row page, level 1, where a body has 1 kB and a page saves 20 %; with a trained dictionary per resource or without | 7 % to 47 % with 1 and 2 | every cold opening that was counted costs less than main, by a factor of 3 to 26 in instructions; commits too, at level 1; held pages untouched | flag `0x04` and codec 5 of FMT-260 and FMT-269; the number of the dictionary is in the envelope | possible under the flag; pages written until then stay plain, and GitHub's stay slotted | medium to large: a native library for every platform or a decoder of our own, the place of the dictionaries, their training, and erasure |

### After the freeze, room is reserved

| Encoding | Saves | Why not now | Room |
|---|---|---|---|
| Parent with only what changed | 59 %, 17 % and 17 % with small commits | one page more in a cold read | FMT-231, flag `0x01` |
| FSST, one table per path | ClickBench 19 %, GitHub 23 %, with letters in bits JSONBench 35 % | a text costs 3 to 6 times as much | bit 0 of a text descriptor |
| Denser shape table | 5.1 % of GitHub in rows, 0.02 % of the store as written today | not worth it for today's stores | all flags of page kind 23 |
| XML in columns with Zstandard | 27 % to 37 % of XML documents | a cold read costs more | a new page kind |
| Zstandard for change log, aggregates, projection and CAS leaves | up to 5.4 % of the SH1 contracts | a cold read costs more | codec 5 where a page has a codec field; else a page flag |
| Posting lists in packed steps | SH1 3.2 % | below 5 % | a new payload tag |

What a store loses by waiting: its older pages stay as they are, for no commit rewrites them. A 1.0 engine refuses a store as soon as it uses one
of them (FMT-403).

### Not worth it

- A class for each value (class 16): 7 % fewer shapes.
- An FSST table in each page: useless for small fragments, and never better than a table per path.
- FSST together with Zstandard: larger than Zstandard alone on JSONBench and GitHub.
- A dictionary of whole texts for rows: one more lookup per value, and only ClickBench gains.
- Outliers, runs and neighbour differences for numbers in rows: 2 % to 3 % of the columns.
- Descriptors in the shape table: 4.5 % of ClickBench, nothing elsewhere.

### Is anything of that size left?

*Before the freeze* ends when no candidate is left that saves 5 % of a store and makes no read or commit dearer. For each kind of page:

| Page | Left of that size, after the three above |
|---|---|
| Rows | none whose read was counted and is not dearer. FSST and Zstandard save more, but cost a read; the wider packed form saves another 5 % of JSONBench and its read has to be counted first |
| Slotted JSON documents | none; their gain is the row form |
| Slotted XML documents | none without a dearer read. Hashes and DeweyIDs were not measured |
| Parents of record pages | none that keeps 8-byte checksums and the number of page reads |
| Parents of HOT leaves | none; at most 1.2 % of a store |
| CAS, path and name leaves | none found. Identifiers in the keys of JSONBench would give about 2.5 % of the store with letters in bits (estimated) |
| Projection leaves and overflow | none; the numbers are dense, the keys need the second layer |
| Change log | none in place. The second layer gives 5.4 % of the contracts |
| Aggregates | none in place. The second layer gives 3.2 % of all SH1 resources |
| Valid time, node history | none; under 1 % |
| Posting lists on overflow pages | none; 3.2 % at most |
| Shape table | none in stores as written today |
| Path summary and names | none in place. Names are at most 4.9 % of a store, the path summary at most 5.1 %; what they lose with a dictionary belongs to the second layer |

## 7. Proposed layouts

Proposals for the specification. 7.1 and 7.2 are built, with the changes that [section 8](#8-what-the-build-showed) names; where they differ, FMT-278 counts. 7.3 is another session's.

### 7.1 Numbers in a text column (bit 1)

For FMT-262 and FMT-269. A text descriptor with bit 1 set describes a *text column of numbers*. Bit 0 and bit 2 are zero: it has no symbol table and no own
texts.

| Field | Bytes | Meaning |
|---|---|---|
| descriptor | u16 | bit 1 set; bit 3 divisor; bits 4-5 lg of the base; bit 7 page dictionary; bits 8-14 the width of a number; every other bit zero |
| entries | u16 | only with bit 7: the number D of different values, 1 to 1,023 |
| scale | 1 | class 9 only: the largest scale of the column, 0 to 63 |
| scale bits | 1 | class 9 only: the number z of bits for the scale of a value, 0 to 6 |
| base | 2^lg | the smallest number |
| divisor | u32 | only with bit 3, as in a number column |

The number stands in the value words where the code of a text stands today. With bit 7 the value words have the place of the value, in bits(D - 1) bits, and the numbers stand as a lane
where the dictionaries stand, in the order of first use. For class 9 the low z bits of a number are the largest scale minus the scale of the value. The bits above
are the unscaled value minus the base, divided by the divisor.

A writer MUST use the form when it is shorter than the other forms of the column and every value of the page in this column is, for class 9, tag 5
of FMT-219 in its shortest form, with a scale of 0 to 63 and an unscaled value of 64 bits; for class 3, a text that is
the shortest decimal spelling of a 64-bit integer: no plus sign, no leading zero, not `-0`. All others keep today's form. So
every number and every spelling comes back byte for byte.

A reader MUST refuse a width that does not hold z bits, a z of more than 6 or larger than its scale allows, a difference that leaves 64
bits, and bits 0 and 2 beside bit 1.

### 7.2 Letters in bits (bit 6, now free)

| Field | Bytes | Meaning |
|---|---|---|
| descriptor | u16 | bit 6 set; bit 7 page dictionary; every other bit zero |
| entries | u16 | only with bit 7: the number D of different texts, 1 to 1,023 |
| length | u16 | the length of every text of the column |
| common | u8 and the bytes | the start that all texts share |
| alphabet | u8 r, then r pairs of u8 | runs of letters, first and last, ascending; together at most 64 letters |

w is bits(number of letters - 1), at least 1. The letter with rank k in the alphabet has code k. The codes of a text follow each other from the lowest bit on, and each text starts at a
whole byte. Text i starts at i times its size, so it needs no offset. The lane of texts stands where the dictionaries stand, in column order. Without bit 7 the value
words have nothing for the column and the place of a text is the rank of its value in the column. With bit 7 they have the place in bits(D - 1) bits. A writer takes the shorter one.

A writer MUST use the form when all texts of the column have one length, at least 8, no byte above 127, at most 64 letters behind the common start in at most 8 runs, and when it is shorter. It
closes the smallest gaps between runs while w stays the same, so that a read has fewer runs to add.

A reader MUST refuse runs that touch, overlap or fall, a length below the common start, a lane that leaves the body, and an alphabet of more than 64 letters. A code that names no letter is damage.

*Worth a try in the build:* a constant part in the middle, such as `/app.bsky.feed.post/` between the two identifiers of `subject/uri`. By the number of its letters that field would
fall from 16.7 to about 9 MB, 3 % of the JSONBench store, and the letters to unpack from 57 to 37. This is an estimate.

*To be settled in the build:* the reader loads 16 bytes at a time, so the memory of a page needs 16 readable bytes behind the lane. The kernel uses
128-bit vectors on every machine (CONV-310). `GapProposal` in the test sources writes and reads both
layouts with one difference: it marks decimals with bit 15, because a column alone does not know its class.

### 7.3 Checksum of an older fragment

For FMT-228 and FMT-249.

- Hash form 3 of a reference block: `hash` is stored for the newest fragment of a child, and `fhash` for none. Form 1 goes (FMT-404). Form 2 stays reserved.
- A page that is stored as a fragment with c older ones has, behind the flags of its envelope, their c checksums of 8 bytes each, newest first. A flag of the
  envelope says that they are there; c is the count in the reference.
- A reader compares the newest fragment with the parent, then each older fragment with the newest, and decodes no byte of a page before its checksum was compared. A missing or a surplus checksum is damage.
- The checksum of the newest page covers those of the older ones, so what is detected stays the same.

## 8. What the build showed

7.1 and 7.2 are product code on the branch `claude/row-form-packed-columns-7iynk3`: requirement FMT-278 there, and *Packed text columns* in its `docs/ROW_FORM_BUILD.md`.
Three things came out differently from the proposal:

- **No kernel for letters ties with main without vectors.** The best one takes about 37 instructions for eight letters, and main copies eight bytes with one or two. So a page
  writes the texts of its packed columns out behind the body before the first value is read, each different text once, and a held read copies as main does. Decimals (class 9) stay packed, because
  reading them is cheaper than main as they are. The price is paid by the opening and by the memory of the page, not by a held read; both stay far below main.
- **A constant in the middle of the texts is part of 7.2.** It costs nothing at reading, because the texts are written out. That is the `subject/uri` of a like.
- **A constant is compared as bytes in a column of letters**, at a fixed distance from row to row; in a column of numbers and in a dictionary it is coded once and then compared as a number.

*Whole reads on a held page*, instructions / lines missed in the first cache, main and then the build. Compiled once, without vectors in the kernel, the harness of about 400 instructions on both sides.

| Text | One record after the other, main | build | Random order, main | build |
|---|---|---|---|---|
| 8 letters | 1,042 / 4.09 | 849 / 2.05 | 2,038 / 16.42 | 1,501 / 13.38 |
| 24 letters | 1,056 / 4.60 | 957 / 2.54 | 2,052 / 16.81 | 1,608 / 13.67 |
| 59 letters | 1,082 / 5.76 | 1,059 / 3.73 | 2,078 / 17.85 | 1,710 / 14.82 |
| 128 letters | 1,076 / 7.89 | 891 / 5.78 | 2,072 / 20.39 | 1,542 / 16.63 |
| a whole number | 1,060 / 4.53 | 967 / 2.49 | 2,056 / 16.84 | 1,618 / 13.91 |

The build is `1356e807`, which has the new reader of rows from the writer's branch; with the scans merged too the instructions are the same within five and the random order touches up to 0.7 lines more. Each number is the mean of three to five runs, with a first cache of 32 kB and 64 ways, so that the addresses of a run count less.
**Every packed form takes fewer instructions and fewer lines than main in both orders.** With the first reader of rows the random order was a tie.

A read allocates at least 40 bytes less than on main. Equality and the read as a string are below main for each form, too. Texts that are **not** packed are not covered by this: with the
same harness a plain text in a row costs 1,145 / 3.83 where main has 1,087 / 5.78, one record after the other, **which is 58 instructions more**, and 1,796 / 15.74 against 2,083 / 17.89 in random order.

*Opening and commit of the same pages with packed columns*, by the real writers, are in `docs/ROW_FORM_BUILD.md` of that branch: of main's instructions the opening takes 7 % and 12 % for a loaded page, 13 % and 16 % for a merge and 35 % and 16 % for a page of a small commit (JSONBench and ClickBench, with the readers for scans merged), and a commit 41 % to 51 %; always with fewer lines.

*Whole stores by the real writers*, bytes used of the data file, without indexes (GSOD has a value index and a column).

| Store | Main | Rows without packed columns | Rows with them | Against main |
|---|---:|---:|---:|---:|
| GSOD, 90,000 rows | 27,782,043 | 13,848,531 | **9,425,947** | -66 % |
| ClickBench, 100,000 rows | 91,868,387 | 63,048,698 | **59,090,970** | -36 % |
| JSONBench, 500,000 posts | 203,770,147 | 195,033,674 | **116,431,682** | -43 % |
| GitHub, 60,000 events | 167,886,083 | 162,912,603 | **162,906,963** | -3 % |
| ClickBench, 400 small commits | 35,711,907 | 26,707,107 | **26,169,963** | -27 % |
| JSONBench, 400 small commits | 22,737,443 | 18,852,026 | **13,209,336** | -42 % |
| GitHub, 400 small commits | 56,403,163 | 52,133,308 | **52,086,844** | -8 % |

These stores have other settings than those of section 1, so compare within a line. SH1, the law and the XML data were not written again: by section 5 the forms save 0.1 % of SH1 and nothing of the other two.

## Choices

| Choice | Recommendation | Price of the other one |
|---|---|---|
| The second layer before the freeze | yes, by the rule: no counted read or commit is dearer than on main | after the freeze: the flag is reserved, but the stores keep the plain pages they have, and GitHub's events stay slotted |
| Smallest body with a second layer | 1 kB | with none, the stores with 400 small commits are 0.05 % to 0.2 % smaller, and opening a page of a few hundred bytes misses a tenth more lines than main |
| Level of Zstandard | 1 | level 3 saves 1 % to 5 % more and makes the commit of a loaded page miss more lines than main |
| Which of the first class to build | the repair of the import defect first, then 1 and 2 before the freeze, in this order; 3 only if FMT-231 is not planned for the release after 1.0, because it saves most of the same bytes | without 3 the stores with many small commits stay 5 % to 16 % larger until FMT-231 |
| Checksums of 4 bytes | no | 21 %, 7 % and 6 % of the stores with small commits, 1 % to 4 % of the others. A damaged page is missed once in 4 * 10^9 and not once in 2 * 10^19 |
| Texts of packed columns on a held page | written out before the first value is read | decoding them at each read saves the memory and the work of the opening, and makes every read of such a text dearer than on main |
| Letters in bits as a form of its own | yes | waiting for FSST or Zstandard gives similar sizes for JSONBench (114 and 86 against 108 MB of documents), but a read pays for them |
| Zstandard: with a dictionary or without | with one per resource, trained from the first load, versioned and appended, never overwritten | without: 26 against 15 MB of documents for ClickBench, and twice the instructions to unpack |
| Place of trained dictionaries, symbol tables per path, whole texts | further sub-tries of the planned ValuePage below the revision root | a slot of the revision root for each |
| FSST: table per path or per resource | per path, as records under the number of the path and the table; the column descriptor names the table | one per resource is up to 32 % larger (GitHub), but a page names one table |
| FSST beside Zstandard | a resource has one of them, not both | larger than Zstandard alone where identifiers and addresses rule |

**Erasure.** A symbol table or a trained dictionary contains pieces of stored texts, and pages that use it cannot be read without it. To erase a value for good, one has
to rewrite every page that names the table, and then drop the table. One table per path limits that to the pages of a path; one per resource means every page with texts; a trained dictionary
means every compressed page. A table that no page names any more can go, so a page has to name its table and the store has to be able to count that. Decimals, whole numbers and letters in bits stay
inside of the page: an alphabet holds letters and no pieces. The common start of a column is a piece, but in the page itself.

## Not measured

- FSST with sorted dictionaries and common starts cut away (FSST+), and FSST with an optimal parse.
- Prefix filters, `LIKE` and length over a column. By its form, the length is known without decoding for decimals, whole numbers and letters; for FSST only if it is stored; and `LIKE` over FSST has to
  decode each text.
- The read of the wider packed form: several lengths, or an alphabet for each place. A constant part in the middle is built.
- Form 7.3 at all.
- XML rows with stored hashes and DeweyIDs, or without inner nodes that can be worked out.
- Vector decoding of FSST. The kernel here works on 64-bit words.
- Time. All costs are counts.

The statements about CedarDB, FSST+ and OptFSST come from summaries of a web search and the task, not from the papers and pages themselves, which could not be reached from where this was measured:
[string compression in CedarDB](https://cedardb.com/blog/string_compression/), [FSST+](https://homepages.cwi.nl/~boncz/msc/2025-YanLannaAlexandre.pdf), [OptFSST](https://arxiv.org/pdf/2607.11271).

### Tests that fail on the branch this one started from

`storageEpochStoreIdentityTest` and `ShapeTableAllocationBudgetTest` fail on this branch and in the same way on the untouched head `7ffabfff` of the writer's branch. Both concern the writer.

## How to get the numbers again

`GapStores` in `bundles/sirix-query/bench/encoding-gap` writes the stores. `GapCensus` (test sources of `sirix-core`, package `io.sirix.page.row`) counts them and can write out the images of all pages. `GapForms` (with `-Dgap.proposal=true` the layouts of section 7),
`GapColdOpens`, `GapColdCommits` and `GapColdUnpack` count cold openings, commits and the second layer; the first two are compiled against main too.
`GapShapes`, `GapXml` and `GapPostings` write and read back the forms; `GapCosts` runs one operation for callgrind or counts its allocation. `forms_zstd.py`, `kinds_zstd.py`, `fragment_sizes.py`,
`parents.py` and `parquet_mark.py` work on the files of these programs. `GapFormsPropertyTest` and `GapProposalPropertyTest` check the forms and kernels against arbitrary values.

Sources of the data: `https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz`,
`https://clickhouse-public-datasets.s3.amazonaws.com/hits_compatible/hits.json.gz`, `https://storage.googleapis.com/data.gharchive.org/2024-01-15-15.json.gz`,
`https://noaa-gsod-pds.s3.amazonaws.com/2023/`, `https://gitlab.com/projectx-test/laws-lois-xml/-/raw/main/eng/acts/I-3.3.xml`.
