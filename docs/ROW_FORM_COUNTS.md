# The row form: every read, axis, commit and load against main

This is the table for the timing on a quiet machine ([Timing it](ROW_FORM_BUILD.md#timing-it)): what each operation costs in counts, so that a time which
disagrees with its count can be looked at first. Reads, axes, scans, commits and loads were counted on 2 January for three states, the cold reads on 1 January for the joined state: page kinds 22 and 23 on top of the joined format, the storage base and the joined repairs.

- **Main** is `622ca4405`, **before** this branch at `10856d0ad`, **after** the product code of `468fa46f4`, the last change of it. The cold reads are of `aa29328a9` and `085304aa6`, those of all 60 queries again at `f71ee4032`, of Supply History 1 at `465ed3888`, and all 60 once more at `d3988b29e`: the same pages in every query.
- **Rows** is this branch with row pages, **slotted** this branch with pages that keep their slots.
- A cell is instructions / L1 data misses for one operation, in compiled code (callgrind; the first cache for data has 48 KB in 12 ways). Below 1.00 is cheaper than main.
- 287 of the 288 ratios of reads and axes are below 1.00. The other, `ancestor` in a write transaction on ClickBench, is level with main ([counts](#reads-and-axes)).
- Each read ran 600 times 2,048 reads before its count, an axis 12 times over a store or 300 times over a page (1,200 in a write transaction on ClickBench, 600 on JSONBench), and the opening of a page 300 times. With too few rounds a part still runs in code of the first compiler: `links` on a slotted page had 1.63 of main after 60 rounds and has 0.91 after 600.
  Axes of a whole store change by 2 to 3 % with five times as many rounds.
- The queries of ClickBench, JSONBench and Supply History 1 stand in [Scans](ROW_FORM_BUILD.md#scans), their cold page reads [below](#cold-reads).

## What is dearer than on main

| Operation | Main | This branch | |
|---|---:|---:|---|
| Load of records that share no shape, a page, top compiler | 15.94 M | 16.22 M | +1.8 %. Whether a record shares its shape can only be known from its fields; the writer looks at the first 64 of a page (it was 256, and +4.4 % counted the same way) |
| Load of GitHub events, a page, top compiler | 18.69 M | 18.91 M | +1.2 %, counted on 31 December with the look at 256 |
| ClickBench Q36 warm, 300 runs before | 4.01, 4.14 and 4.19 M | 4.14 to 4.35 M | 0 to +4 %, four processes of this branch and three of main. 59,000 instructions ask the path summary whether a field lies below an array (QRY-208, rule 10), which main does not ask; 30,000 read the records of rows that no lane decides |
| Bytes of a cold query, ClickBench and JSONBench | | | +70 to 100 kB for each query, for the newest page of the shape table |
| First read after a commit, one record, code of the first compiler | 0.13 to 7.9 M | 0.12 to 0.79 M | 43 of 266 counts are above main, most by less than 15 %, two repeated ones by 3 and 5 % in the middle; all together 0.54. Warmed up, the worst five are at 0.87 to 0.98: the excess is the first run of methods in the JVM ([why](ROW_FORM_BUILD.md#what-an-update-costs)) |
| The commit alone, `FULL`, 200 or 5,000 records with a value of another type | | | +18 to +37 %; with its change 0.46 to 0.57 of main |
| L1 data misses of a load, one count | 115 to 167 k | 141 to 174 k | 1 to 22 % more. Single counts do not repeat; see [What a commit costs](ROW_FORM_BUILD.md#what-a-commit-costs) |

Not dearer any more:

- `time` of the record that the cursor holds, which had +70 instructions (719 and 789): 0.84 of main now. Its 20 characters are still made when it is read, 260 instructions; what was saved are questions about the class of the value and a decoding of UTF-8 ([write-up](postmortems/a-stored-time-read-dearer-than-its-text.md)).
- Supply History 1 Q4 warm (+0.5 % on 31 December) is level with main: 10.44 to 11.20 million instructions in four processes, main 10.42 to 10.92, with 10 page reads and 19. A count of 1 January that said 7 % below was made after too few runs.
- The publication of one changed record of the temporal aggregates, which had +12 and +23 % with leaves of four chunks, is 7 % below main with five chunks: 3.20 and 3.45 million instructions with 1,500 rows, 10.72 and 11.57 million with 20,000, the mean of 100
  publications after 800 others, at 24 and 32 % of the bytes.
- Opening a reader allocated 3,184 bytes, and 2,776 of an XML resource; both keep to the 2,728 of `ReaderStateAllocationBudgetTest` now.
- No cold query reads more pages than main.

The [first queries of a process](ROW_FORM_BUILD.md#the-first-query-of-a-process) were not counted again; on 31 December the first was 1 % below main and those after 12 runs 6 to 12 % below.

## What is dearer than in the joined format

Counted at `29f3ed63d`, the row form on the joined format of 31 December without the joined repairs, and not again for the joined state.

- **Warm queries of ClickBench:** 13 of the 43 take 1 to 4 % more instructions in every count, by the mean and by the least of the runs: Q4, Q10, Q13, Q19, Q20, Q21, Q23, Q27, Q36, Q37, Q38, Q41 and Q42; Q36 is the highest (1.02 to 1.03 by the mean, 1.04 to 1.05 by the
  least). The sum is 0.8 to 0.9 % higher. Against main only Q36 is above 1 %. JSONBench (1.003 in sum) and Supply History 1 (0.97) have no such query.
- Where it goes, for Q20 from one profiled process of each arm, runs 3 to 6, the thread of the query alone: 10.80 to 11.19 million. The collector, which walks the compiled methods, takes 0.19 of it, other native code 0.07 and the code of the JDK 0.22; the code of SirixDB and
  Brackit takes 0.15 less. That is one process, not a proof of the cause.
- **Cold queries:** first-level misses 1.04 times those of the joined format for ClickBench and JSONBench, with 0.84 and 0.91 of the instructions. Supply History 1 Q8 allocates 1.28 times as much.
- **First-level misses of single reads**, all with fewer instructions: `record-kept` at a random key under FULL 11.37 to 12.77; `descendant` on one page of ClickBench in a write transaction 4.57 to 4.70.
- **The first commit of a process that makes slotted pages**, 1.4 times the instructions, paid once ([numbers](#commits-of-1-200-and-20000-records)).
- No read, axis, commit or load took more instructions than in the joined format in the tables of that state ([as they were](https://github.com/sirixdb/sirix/blob/d44ca1df9/docs/ROW_FORM_COUNTS.md)).

## Sizes of whole stores

| Store | Main | Before | Now | Now / main |
|---|---:|---:|---:|---:|
| ClickBench, 20,000 rows | 11,244,667 | 8,389,947 | **8,391,283** | 0.75 |
| JSONBench, 60,000 events | 21,159,209 | 14,130,196 | **14,130,196** | 0.67 |
| Supply History 1, the small store | 11,532,699 | 3,904,061 | **3,876,533** | 0.34 |
| Supply History 1, 100,000 contracts | 453,782,009 | 144,382,309 | **144,030,725** | 0.32 |

Bytes of all files up to the last one written, without the room that a file has in reserve. The writer chooses the form. *Before* is the row form on the joined format of 31 December.
The main of 31 December (`6257a6bfa6`, 15 merges earlier) had 6,696,703 for the small store, and the joined format on today's main has 5,977,447. Why main grew was not looked into; most of it is in the resource of the contracts.

## Cold reads

What a query reads from the files with every cache empty. A cell is page reads / read calls / thousands of bytes. A page read is one request of the engine for a page or for several that lie together, as
`EngineWorkCounters` counts it; a read call is one that the process makes, with its opening of the resource; the bytes are those of the calls (`/proc/self/io`). Three runs of a query give the same numbers, and both arms the same answer.

- **Main** is `aa29328a9`, **before** the row form on the joined format of 31 December (`518fe3314` and `dfeadfd5b`, aggregate leaves of two chunks), **now** this branch.
- **No query reads as many pages as on main.** ClickBench and JSONBench are two below main each, Supply History 1 Q8 is at a quarter.
- **Bytes are above main in ClickBench and JSONBench**, by 70 to 100 kB for each query: the newest page of the shape table, 108 kB for ClickBench, is read with the first row page (FMT-268). The large store of Supply History 1 reads
  fewer bytes in every query, the small one in all but Q8 (+23 %).
- Read calls are above main in ClickBench Q0 (32, 30), and in four queries of the small Supply History 1 and three of the large one, by 1 to 7.
- The document had 262 page reads for Q8 and 47 for main before. That count could not be repeated here: the same commits give 327 on the small store of this table, and 155 for main.

### Supply History 1, 100,000 contracts

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q1 | 108 / 269 / 346 | 106 / 271 / 213 | **102** / 271 / 207 | 0.94 |
| Q2 | 97 / 240 / 297 | 95 / 243 / 189 | **87** / 242 / 179 | 0.90 |
| Q3 | 108 / 269 / 346 | 106 / 271 / 213 | **102** / 270 / 207 | 0.94 |
| Q4 | 1,220 / 2,257 / 32,784 | 1,208 / 2,134 / 26,734 | **1,192** / 2,118 / 26,718 | 0.98 |
| Q5 | 1,147 / 2,015 / 3,737 | 1,149 / 1,967 / 2,304 | **1,095** / 1,967 / 2,228 | 0.95 |
| Q6 | 633 / 941 / 4,074 | 567 / 893 / 1,705 | **532** / 832 / 1,741 | 0.84 |
| Q7 | 47 / 156 / 263 | 38 / 156 / 117 | **37** / 154 / 124 | 0.79 |
| Q8 | 1,733 / 3,351 / 43,499 | 4,183 / 7,593 / 9,240 | **473** / 901 / 10,752 | 0.27 |
| Q9 | 894 / 1,695 / 20,795 | 879 / 1,576 / 16,984 | **865** / 1,560 / 16,899 | 0.97 |
| Q10 | 1,376 / 2,285 / 28,271 | 1,348 / 2,192 / 22,241 | **1,340** / 2,192 / 22,231 | 0.97 |
| Q11 | 61 / 183 / 282 | 53 / 185 / 134 | **48** / 181 / 135 | 0.79 |
| Q12 | 942 / 1,760 / 22,302 | 952 / 1,743 / 17,945 | **940** / 1,735 / 17,932 | 1.00 |
| all | 8,366 / 15,421 / 156,996 | 10,684 / 19,224 / 98,019 | **6,813** / 12,423 / 99,352 | 0.81 |

### Supply History 1, the small store

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q1 | 59 / 175 / 151 | 54 / 177 / 97 | **50** / 176 / 91 | 0.85 |
| Q2 | 65 / 181 / 142 | 61 / 182 / 110 | **53** / 182 / 98 | 0.82 |
| Q3 | 59 / 175 / 151 | 54 / 177 / 97 | **50** / 176 / 91 | 0.85 |
| Q4 | 141 / 315 / 610 | 151 / 328 / 429 | **135** / 311 / 411 | 0.96 |
| Q5 | 435 / 693 / 913 | 440 / 653 / 548 | **386** / 653 / 471 | 0.89 |
| Q6 | 540 / 829 / 1,871 | 473 / 761 / 964 | **429** / 730 / 1,057 | 0.79 |
| Q7 | 48 / 159 / 241 | 41 / 162 / 104 | **34** / 155 / 181 | 0.71 |
| Q8 | 155 / 326 / 1,333 | 327 / 561 / 1,287 | **69** / 217 / 1,643 | 0.45 |
| Q9 | 112 / 308 / 431 | 121 / 319 / 314 | **107** / 302 / 287 | 0.96 |
| Q10 | 137 / 341 / 605 | 134 / 337 / 404 | **126** / 334 / 388 | 0.92 |
| Q11 | 62 / 187 / 260 | 56 / 190 / 120 | **45** / 182 / 192 | 0.73 |
| Q12 | 123 / 284 / 498 | 133 / 299 / 343 | **121** / 291 / 329 | 0.98 |
| all | 1,936 / 3,973 / 7,206 | 2,045 / 4,146 / 4,819 | **1,605** / 3,709 / 5,238 | 0.83 |

### JSONBench, 60,000 events

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q1 | 18 / 45 / 62 | 20 / 45 / 138 | **16** / 42 / 134 | 0.89 |
| Q2 | 59 / 122 / 344 | 61 / 122 / 414 | **57** / 120 / 410 | 0.97 |
| Q3 | 61 / 123 / 238 | 63 / 124 / 308 | **59** / 121 / 304 | 0.97 |
| Q4 | 30 / 64 / 230 | 32 / 65 / 304 | **28** / 63 / 300 | 0.93 |
| Q5 | 54 / 112 / 622 | 56 / 113 / 696 | **52** / 110 / 692 | 0.96 |
| all | 222 / 466 / 1,497 | 232 / 469 / 1,860 | **212** / 456 / 1,839 | 0.95 |

### ClickBench, 20,000 rows

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q0 | 12 / 30 / 38 | 14 / 36 / 138 | **10** / 32 / 135 | 0.83 |
| Q1 | 47 / 77 / 126 | 49 / 79 / 221 | **45** / 74 / 217 | 0.96 |
| Q2 | 48 / 80 / 134 | 50 / 80 / 227 | **46** / 76 / 223 | 0.96 |
| Q3 | 47 / 77 / 142 | 49 / 78 / 237 | **45** / 74 / 233 | 0.96 |
| Q4 | 47 / 77 / 142 | 49 / 78 / 237 | **45** / 74 / 233 | 0.96 |
| Q5 | 48 / 79 / 166 | 50 / 80 / 261 | **46** / 76 / 258 | 0.96 |
| Q6 | 46 / 75 / 124 | 48 / 76 / 219 | **44** / 72 / 216 | 0.96 |
| Q7 | 47 / 77 / 126 | 49 / 79 / 221 | **45** / 74 / 217 | 0.96 |
| Q8 | 48 / 79 / 150 | 50 / 80 / 244 | **46** / 76 / 241 | 0.96 |
| Q9 | 50 / 84 / 161 | 52 / 84 / 252 | **48** / 80 / 248 | 0.96 |
| Q10 | 47 / 77 / 142 | 49 / 79 / 237 | **45** / 74 / 233 | 0.96 |
| Q11 | 48 / 79 / 142 | 50 / 80 / 237 | **46** / 76 / 233 | 0.96 |
| Q12 | 48 / 79 / 166 | 50 / 80 / 261 | **46** / 76 / 258 | 0.96 |
| Q13 | 49 / 81 / 184 | 51 / 82 / 279 | **47** / 78 / 275 | 0.96 |
| Q14 | 49 / 81 / 171 | 51 / 82 / 265 | **47** / 78 / 262 | 0.96 |
| Q15 | 47 / 77 / 142 | 49 / 78 / 237 | **45** / 74 / 233 | 0.96 |
| Q16 | 49 / 81 / 184 | 51 / 82 / 279 | **47** / 78 / 275 | 0.96 |
| Q17 | 55 / 89 / 154 | 57 / 90 / 249 | **53** / 86 / 246 | 0.96 |
| Q18 | 50 / 83 / 227 | 52 / 84 / 322 | **48** / 80 / 319 | 0.96 |
| Q19 | 47 / 76 / 125 | 49 / 77 / 220 | **45** / 73 / 217 | 0.96 |
| Q20 | 68 / 119 / 378 | 70 / 119 / 473 | **66** / 115 / 469 | 0.97 |
| Q21 | 71 / 122 / 937 | 73 / 123 / 1,033 | **69** / 120 / 1,030 | 0.97 |
| Q22 | 91 / 163 / 1,629 | 93 / 163 / 1,725 | **89** / 159 / 1,721 | 0.98 |
| Q23 | 83 / 148 / 571 | 85 / 148 / 666 | **81** / 144 / 662 | 0.98 |
| Q24 | 69 / 119 / 343 | 71 / 120 / 424 | **67** / 116 / 421 | 0.97 |
| Q25 | 63 / 107 / 260 | 65 / 108 / 340 | **61** / 104 / 336 | 0.97 |
| Q26 | 69 / 119 / 343 | 71 / 120 / 424 | **67** / 116 / 421 | 0.97 |
| Q27 | 73 / 127 / 434 | 75 / 128 / 529 | **71** / 124 / 526 | 0.97 |
| Q28 | 73 / 127 / 1,020 | 75 / 127 / 1,116 | **71** / 123 / 1,112 | 0.97 |
| Q29 | 47 / 77 / 133 | 49 / 78 / 225 | **45** / 74 / 222 | 0.96 |
| Q30 | 51 / 85 / 192 | 53 / 86 / 290 | **49** / 82 / 286 | 0.96 |
| Q31 | 51 / 85 / 348 | 53 / 86 / 447 | **49** / 82 / 443 | 0.96 |
| Q32 | 49 / 81 / 306 | 51 / 82 / 405 | **47** / 79 / 402 | 0.96 |
| Q33 | 51 / 84 / 205 | 53 / 85 / 300 | **49** / 81 / 296 | 0.96 |
| Q34 | 51 / 84 / 205 | 53 / 85 / 300 | **49** / 81 / 296 | 0.96 |
| Q35 | 47 / 77 / 137 | 49 / 78 / 238 | **45** / 74 / 234 | 0.96 |
| Q36 | 53 / 88 / 220 | 55 / 89 / 315 | **51** / 85 / 311 | 0.96 |
| Q37 | 53 / 88 / 228 | 55 / 89 / 323 | **51** / 85 / 319 | 0.96 |
| Q38 | 48 / 78 / 155 | 50 / 79 / 250 | **46** / 75 / 246 | 0.96 |
| Q39 | 54 / 90 / 246 | 56 / 91 / 341 | **52** / 87 / 337 | 0.96 |
| Q40 | 46 / 75 / 124 | 48 / 76 / 219 | **44** / 72 / 216 | 0.96 |
| Q41 | 46 / 75 / 124 | 48 / 76 / 219 | **44** / 72 / 216 | 0.96 |
| Q42 | 46 / 75 / 124 | 48 / 76 / 219 | **44** / 72 / 216 | 0.96 |
| all | 2,282 / 3,831 / 11,608 | 2,368 / 3,876 / 15,668 | **2,196** / 3,703 / 15,511 | 0.96 |

## Reads and axes

Counted on 2 January. *Main* is `622ca4405`. *Before* is this branch at `10856d0ad`, *after* with the repair of the reads of a time, main at `622ca4405` and the reserved values in it: the product code of `468fa46f4`, which has not changed since. *Slotted* is *after* with pages that keep their slots.

**287 of the 288 ratios against main are below 1.00,** the next highest are 0.99 (`level-order`, axes, ClickBench, read transaction, one page) and 0.98 (`millis:string`, every way to read a value, on the page that the cursor holds).

**One is not: `ancestor` in a write transaction over the whole store of ClickBench, 1.05 in the table below.** More counts put it level with main: main took 4,418, 4,484, 4,564, 4,606 and 4,643 instructions for each node (mean 4,543), this branch 4,486, 4,608, 4,622 and 4,699 (mean 4,604, +1.3 %), and two counts of main alone differ by 5 %. It is the one axis that leaves its page in every walk, for the array and the root on the first page and back. A writer looks for a page that it has not changed twice in each move and makes an object of the record, in both forms, and this is most of what the axis takes. In a read transaction the same axis is at 0.58.

| What | Operations | After / main | After / before |
|---|---:|---:|---:|
| Reads on the page that the cursor holds | 28 | 0.33 to 0.95 | 0.75 to 1.05 |
| Reads of a whole page in the order of its keys | 28 | 0.35 to 0.89 | 0.87 to 1.07 |
| Reads at a random key | 28 | 0.41 to 0.90 | 0.86 to 1.11 |
| Reads at a random key, FULL versioning | 28 | 0.36 to 0.95 | 0.86 to 1.00 |
| Opening a page | 1 | 0.05 to 0.05 | 1.00 to 1.00 |
| Every way to read a value, on the page that the cursor holds | 53 | 0.61 to 0.98 | 0.78 to 0.99 |
| Axes, Supply History 1, read transaction, the whole store | 9 | 0.36 to 0.58 | 0.90 to 1.00 |
| Axes, Supply History 1, read transaction, one page | 9 | 0.37 to 0.74 | 0.87 to 1.00 |
| Axes, Supply History 1, write transaction, the whole store | 9 | 0.78 to 0.96 | 1.00 to 1.02 |
| Axes, Supply History 1, write transaction, one page | 9 | 0.79 to 0.94 | 0.97 to 0.99 |
| Axes, ClickBench, read transaction, the whole store | 9 | 0.34 to 0.60 | 0.89 to 1.09 |
| Axes, ClickBench, read transaction, one page | 9 | 0.33 to 0.99 | 0.91 to 1.12 |
| Axes, ClickBench, write transaction, the whole store | 9 | 0.84 to 1.05 | 0.98 to 0.98 |
| Axes, ClickBench, write transaction, one page | 9 | 0.79 to 0.97 | 0.98 to 1.02 |
| Axes, JSONBench, read transaction, the whole store | 9 | 0.38 to 0.59 | 0.84 to 0.97 |
| Axes, JSONBench, read transaction, one page | 9 | 0.41 to 0.82 | 0.91 to 1.13 |
| Axes, JSONBench, write transaction, the whole store | 9 | 0.78 to 0.91 | 0.98 to 0.99 |
| Axes, JSONBench, write transaction, one page | 9 | 0.75 to 0.89 | 0.97 to 0.99 |
| Axes between revisions, one page | 7 | 0.77 to 0.84 | 0.87 to 0.99 |
| Axes between revisions, the whole store | 7 | 0.76 to 0.84 | 0.93 to 0.98 |

*After / before* goes up and down by a tenth between runs of one build, because the compiler puts small methods in place in one process and calls them in another. Where a group was above 1.00, the count was repeated with more rounds or the methods were compared one by one: copies of nodes (`record-name`, `record-text`, `record-children`) had 1.05 to 1.07 after 200 rounds and have
0.99 to 1.00 after 600, and take 0 to 5 instructions less when the same methods are put in place. Two counts of the old build on one page of ClickBench in a write transaction differ by 8 to 10 %. `links` and `fields` are above in one order of the keys and below in another.

### Reads on the page that the cursor holds

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `move:NULL_VALUE` | 301 / 0.39 | 219 / 0.33 | 215 / 0.31 | 0.71 | 0.98 | 260 / 0.36 |
| `move:OBJECT_NAMED_ARRAY` | 301 / 0.35 | 224 / 0.39 | 222 / 0.43 | 0.74 | 0.99 | 242 / 0.34 |
| `text` | 784 / 1.85 | 631 / 1.46 | 640 / 1.44 | 0.82 | 1.02 | 670 / 1.88 |
| `record-kept` | 1,217 / 3.23 | 983 / 2.92 | 972 / 2.94 | 0.80 | 0.99 | 1,093 / 2.89 |
| `record-boolean` | 661 / 2.87 | 630 / 2.47 | 630 / 2.53 | 0.95 | 1.00 | 533 / 2.55 |
| `time` | 779 / 1.95 | 808 / 1.53 | 651 / 1.46 | 0.84 | 0.81 | 668 / 2.04 |
| `record-name` | 807 / 3.17 | 527 / 2.83 | 535 / 2.90 | 0.66 | 1.01 | 678 / 2.83 |
| `move:OBJECT_NAMED_BOOLEAN` | 306 / 0.44 | 222 / 0.34 | 217 / 0.37 | 0.71 | 0.98 | 266 / 0.68 |
| `name` | 661 / 0.33 | 284 / 0.37 | 277 / 0.32 | 0.42 | 0.97 | 553 / 0.35 |
| `move:OBJECT_NAMED_STRING` | 490 / 0.67 | 230 / 0.37 | 221 / 0.36 | 0.45 | 0.96 | 356 / 0.48 |
| `move:BOOLEAN_VALUE` | 299 / 0.32 | 221 / 0.36 | 216 / 0.33 | 0.72 | 0.98 | 241 / 0.34 |
| `record-time` | 928 / 3.78 | 858 / 3.52 | 808 / 3.51 | 0.87 | 0.94 | 806 / 3.59 |
| `number` | 566 / 0.55 | 365 / 0.47 | 348 / 0.34 | 0.62 | 0.96 | 426 / 0.53 |
| `move:OBJECT` | 302 / 0.36 | 222 / 0.35 | 217 / 0.36 | 0.72 | 0.98 | 244 / 0.40 |
| `record` | 713 / 3.06 | 554 / 2.73 | 555 / 2.74 | 0.78 | 1.00 | 583 / 2.71 |
| `links` | 1,275 / 0.50 | 585 / 0.32 | 558 / 0.49 | 0.44 | 0.96 | 1,167 / 0.46 |
| `record-previous` | 754 / 3.08 | 588 / 2.72 | 591 / 2.79 | 0.78 | 1.01 | 624 / 2.69 |
| `move:STRING_VALUE` | 325 / 0.34 | 220 / 0.34 | 215 / 0.32 | 0.66 | 0.98 | 276 / 0.36 |
| `record-changed` | 757 / 3.14 | 593 / 2.83 | 593 / 2.81 | 0.78 | 1.00 | 629 / 2.80 |
| `move:OBJECT_NAMED_OBJECT` | 312 / 0.46 | 232 / 0.40 | 226 / 0.37 | 0.72 | 0.97 | 253 / 0.36 |
| `move:OBJECT_NAMED_NULL` | 290 / 0.32 | 217 / 0.41 | 218 / 0.50 | 0.75 | 1.00 | 252 / 0.37 |
| `move` | 398 / 0.33 | 236 / 0.32 | 228 / 0.35 | 0.57 | 0.97 | 310 / 0.33 |
| `fields` | 4,055 / 0.36 | 1,785 / 0.33 | 1,334 / 0.35 | 0.33 | 0.75 | 3,523 / 0.34 |
| `move:OBJECT_NAMED_NUMBER` | 436 / 0.39 | 230 / 0.40 | 242 / 0.63 | 0.55 | 1.05 | 319 / 0.38 |
| `move:NUMBER_VALUE` | 300 / 0.31 | 245 / 0.64 | 215 / 0.32 | 0.72 | 0.88 | 241 / 0.31 |
| `record-number` | 845 / 3.18 | 656 / 2.83 | 661 / 2.85 | 0.78 | 1.01 | 716 / 2.81 |
| `record-children` | 701 / 3.56 | 565 / 3.26 | 562 / 3.18 | 0.80 | 0.99 | 571 / 3.18 |
| `record-text` | 926 / 3.72 | 808 / 3.44 | 810 / 3.39 | 0.88 | 1.00 | 800 / 3.41 |

### Reads of a whole page in the order of its keys

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `move:NULL_VALUE` | 358 / 0.43 | 210 / 0.32 | 198 / 0.34 | 0.55 | 0.94 | 302 / 0.31 |
| `move:OBJECT_NAMED_ARRAY` | 360 / 0.48 | 217 / 0.44 | 209 / 0.41 | 0.58 | 0.96 | 284 / 0.41 |
| `text` | 901 / 1.97 | 641 / 1.46 | 617 / 1.43 | 0.68 | 0.96 | 767 / 1.97 |
| `record-kept` | 1,208 / 3.75 | 888 / 2.93 | 872 / 2.92 | 0.72 | 0.98 | 1,090 / 3.37 |
| `record-boolean` | 655 / 2.93 | 583 / 2.57 | 580 / 2.57 | 0.89 | 0.99 | 619 / 2.56 |
| `time` | 896 / 2.10 | 721 / 1.54 | 639 / 1.48 | 0.71 | 0.89 | 765 / 2.16 |
| `record-name` | 799 / 3.19 | 480 / 2.82 | 480 / 2.84 | 0.60 | 1.00 | 758 / 2.84 |
| `move:OBJECT_NAMED_BOOLEAN` | 378 / 0.63 | 214 / 0.40 | 202 / 0.40 | 0.53 | 0.94 | 284 / 0.50 |
| `name` | 751 / 0.38 | 273 / 0.33 | 261 / 0.33 | 0.35 | 0.95 | 616 / 0.37 |
| `move:OBJECT_NAMED_STRING` | 517 / 0.46 | 219 / 0.66 | 200 / 0.63 | 0.39 | 0.91 | 384 / 0.38 |
| `move:BOOLEAN_VALUE` | 354 / 0.31 | 210 / 0.33 | 202 / 0.44 | 0.57 | 0.96 | 279 / 0.35 |
| `record-time` | 920 / 3.87 | 807 / 3.50 | 756 / 3.48 | 0.82 | 0.94 | 879 / 3.49 |
| `number` | 606 / 0.63 | 337 / 0.40 | 311 / 0.43 | 0.51 | 0.92 | 458 / 0.69 |
| `move:OBJECT` | 357 / 0.33 | 214 / 0.38 | 201 / 0.36 | 0.56 | 0.94 | 281 / 0.34 |
| `record` | 705 / 3.59 | 472 / 2.79 | 471 / 2.70 | 0.67 | 1.00 | 580 / 3.21 |
| `links` | 1,259 / 0.99 | 524 / 0.37 | 560 / 0.43 | 0.45 | 1.07 | 1,174 / 0.90 |
| `record-previous` | 744 / 3.55 | 506 / 2.73 | 510 / 2.79 | 0.68 | 1.01 | 708 / 3.20 |
| `move:STRING_VALUE` | 386 / 0.31 | 211 / 0.32 | 199 / 0.37 | 0.52 | 0.94 | 322 / 0.36 |
| `record-changed` | 748 / 3.61 | 510 / 2.80 | 511 / 2.83 | 0.68 | 1.00 | 711 / 3.23 |
| `move:OBJECT_NAMED_OBJECT` | 368 / 0.41 | 222 / 0.36 | 211 / 0.40 | 0.57 | 0.95 | 292 / 0.42 |
| `move:OBJECT_NAMED_NULL` | 356 / 0.33 | 216 / 0.41 | 206 / 0.38 | 0.58 | 0.95 | 302 / 0.34 |
| `move` | 401 / 0.48 | 185 / 0.33 | 161 / 0.35 | 0.40 | 0.87 | 313 / 0.43 |
| `fields` | 4,046 / 0.67 | 1,685 / 0.35 | 1,778 / 0.33 | 0.44 | 1.06 | 3,528 / 0.88 |
| `move:OBJECT_NAMED_NUMBER` | 478 / 0.40 | 198 / 0.34 | 180 / 0.39 | 0.38 | 0.91 | 345 / 0.36 |
| `move:NUMBER_VALUE` | 356 / 0.34 | 212 / 0.33 | 200 / 0.35 | 0.56 | 0.94 | 279 / 0.32 |
| `record-number` | 828 / 4.11 | 598 / 2.83 | 593 / 2.83 | 0.72 | 0.99 | 787 / 3.26 |
| `record-children` | 693 / 3.56 | 511 / 3.21 | 510 / 3.21 | 0.74 | 1.00 | 658 / 3.21 |
| `record-text` | 922 / 3.90 | 765 / 3.44 | 761 / 3.40 | 0.83 | 0.99 | 879 / 3.43 |

### Reads at a random key

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `move:NULL_VALUE` | 1,333 / 8.03 | 731 / 2.00 | 685 / 2.07 | 0.51 | 0.94 | 624 / 2.51 |
| `move:OBJECT_NAMED_ARRAY` | 1,338 / 8.07 | 736 / 2.10 | 693 / 2.22 | 0.52 | 0.94 | 611 / 2.64 |
| `text` | 1,991 / 10.87 | 1,196 / 5.41 | 1,164 / 5.32 | 0.58 | 0.97 | 1,086 / 6.19 |
| `record-kept` | 1,636 / 10.61 | 1,388 / 9.90 | 1,338 / 10.15 | 0.82 | 0.96 | 1,402 / 8.67 |
| `record-boolean` | 1,086 / 8.61 | 1,019 / 6.87 | 979 / 6.90 | 0.90 | 0.96 | 838 / 6.75 |
| `time` | 1,987 / 11.17 | 1,362 / 5.25 | 1,177 / 5.42 | 0.59 | 0.86 | 1,083 / 6.53 |
| `record-name` | 1,211 / 9.03 | 920 / 5.34 | 881 / 5.48 | 0.73 | 0.96 | 1,001 / 7.23 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,355 / 8.37 | 733 / 2.10 | 712 / 2.42 | 0.53 | 0.97 | 603 / 2.59 |
| `name` | 1,836 / 8.61 | 793 / 1.96 | 749 / 2.09 | 0.41 | 0.94 | 932 / 4.06 |
| `move:OBJECT_NAMED_STRING` | 1,604 / 8.60 | 732 / 1.96 | 691 / 2.23 | 0.43 | 0.94 | 710 / 4.07 |
| `move:BOOLEAN_VALUE` | 1,332 / 7.98 | 738 / 2.06 | 694 / 2.18 | 0.52 | 0.94 | 606 / 2.65 |
| `record-time` | 1,340 / 10.28 | 1,249 / 8.18 | 1,154 / 8.35 | 0.86 | 0.92 | 1,128 / 8.56 |
| `number` | 1,699 / 8.79 | 897 / 4.02 | 852 / 4.06 | 0.50 | 0.95 | 779 / 4.27 |
| `move:OBJECT` | 1,335 / 8.09 | 730 / 2.01 | 686 / 2.07 | 0.51 | 0.94 | 622 / 2.77 |
| `record` | 1,135 / 9.49 | 946 / 6.24 | 902 / 6.29 | 0.79 | 0.95 | 896 / 7.51 |
| `links` | 2,271 / 11.56 | 1,201 / 3.29 | 1,182 / 3.26 | 0.52 | 0.98 | 1,503 / 6.02 |
| `record-previous` | 1,176 / 9.67 | 980 / 6.83 | 941 / 7.08 | 0.80 | 0.96 | 938 / 7.60 |
| `move:STRING_VALUE` | 1,367 / 8.10 | 734 / 2.08 | 691 / 2.22 | 0.51 | 0.94 | 645 / 2.56 |
| `record-changed` | 1,177 / 9.63 | 986 / 6.97 | 948 / 7.11 | 0.81 | 0.96 | 944 / 7.69 |
| `move:OBJECT_NAMED_OBJECT` | 1,345 / 8.11 | 761 / 2.30 | 698 / 2.15 | 0.52 | 0.92 | 611 / 2.55 |
| `move:OBJECT_NAMED_NULL` | 1,343 / 8.18 | 736 / 2.06 | 687 / 2.08 | 0.51 | 0.93 | 623 / 2.54 |
| `move` | 1,427 / 9.27 | 735 / 2.01 | 690 / 2.14 | 0.48 | 0.94 | 639 / 3.00 |
| `fields` | 5,035 / 14.84 | 1,932 / 2.20 | 2,145 / 2.35 | 0.43 | 1.11 | 3,741 / 10.25 |
| `move:OBJECT_NAMED_NUMBER` | 1,570 / 8.50 | 730 / 1.97 | 689 / 2.17 | 0.44 | 0.94 | 667 / 3.99 |
| `move:NUMBER_VALUE` | 1,334 / 8.05 | 733 / 2.07 | 685 / 2.04 | 0.51 | 0.93 | 601 / 2.52 |
| `record-number` | 1,241 / 8.97 | 1,051 / 7.52 | 1,008 / 7.59 | 0.81 | 0.96 | 1,029 / 7.18 |
| `record-children` | 1,124 / 9.62 | 951 / 5.96 | 911 / 6.40 | 0.81 | 0.96 | 879 / 7.80 |
| `record-text` | 1,336 / 10.02 | 1,209 / 8.41 | 1,170 / 8.53 | 0.88 | 0.97 | 1,123 / 8.16 |

### Reads at a random key, FULL versioning

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `move:NULL_VALUE` | 1,293 / 7.80 | 724 / 2.17 | 684 / 2.24 | 0.53 | 0.94 | 643 / 2.49 |
| `move:OBJECT_NAMED_ARRAY` | 1,295 / 7.83 | 726 / 2.18 | 684 / 2.26 | 0.53 | 0.94 | 620 / 2.46 |
| `text` | 1,950 / 10.51 | 1,224 / 6.28 | 1,229 / 6.58 | 0.63 | 1.00 | 1,107 / 6.03 |
| `record-kept` | 1,595 / 10.31 | 1,521 / 11.71 | 1,479 / 11.72 | 0.93 | 0.97 | 1,400 / 8.45 |
| `record-boolean` | 1,036 / 8.14 | 1,018 / 6.74 | 985 / 6.95 | 0.95 | 0.97 | 839 / 6.63 |
| `time` | 1,946 / 10.76 | 1,358 / 5.25 | 1,164 / 5.39 | 0.60 | 0.86 | 1,106 / 6.40 |
| `record-name` | 1,167 / 8.72 | 917 / 5.74 | 887 / 5.60 | 0.76 | 0.97 | 993 / 7.12 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,317 / 8.12 | 749 / 2.47 | 709 / 2.59 | 0.54 | 0.95 | 623 / 2.49 |
| `name` | 1,795 / 8.38 | 788 / 2.16 | 746 / 2.28 | 0.42 | 0.95 | 953 / 3.96 |
| `move:OBJECT_NAMED_STRING` | 1,561 / 8.33 | 729 / 2.24 | 688 / 2.35 | 0.44 | 0.94 | 742 / 4.14 |
| `move:BOOLEAN_VALUE` | 1,294 / 7.83 | 725 / 2.18 | 691 / 2.33 | 0.53 | 0.95 | 619 / 2.44 |
| `record-time` | 1,291 / 9.76 | 1,248 / 8.04 | 1,167 / 8.44 | 0.90 | 0.94 | 1,120 / 8.32 |
| `number` | 1,658 / 8.55 | 896 / 4.05 | 855 / 4.33 | 0.52 | 0.95 | 796 / 4.12 |
| `move:OBJECT` | 1,295 / 7.83 | 724 / 2.08 | 684 / 2.20 | 0.53 | 0.94 | 619 / 2.45 |
| `record` | 1,090 / 9.11 | 939 / 6.19 | 910 / 6.33 | 0.83 | 0.97 | 894 / 7.33 |
| `links` | 2,248 / 11.06 | 1,304 / 4.97 | 1,274 / 5.20 | 0.57 | 0.98 | 1,500 / 5.82 |
| `record-previous` | 1,130 / 9.21 | 1,021 / 8.67 | 991 / 8.93 | 0.88 | 0.97 | 936 / 7.42 |
| `move:STRING_VALUE` | 1,326 / 7.90 | 727 / 2.20 | 684 / 2.20 | 0.52 | 0.94 | 663 / 2.49 |
| `record-changed` | 1,135 / 9.29 | 1,025 / 8.65 | 995 / 8.84 | 0.88 | 0.97 | 942 / 7.53 |
| `move:OBJECT_NAMED_OBJECT` | 1,303 / 7.85 | 735 / 2.18 | 695 / 2.29 | 0.53 | 0.95 | 632 / 2.50 |
| `move:OBJECT_NAMED_NULL` | 1,300 / 7.94 | 726 / 2.17 | 685 / 2.27 | 0.53 | 0.94 | 640 / 2.43 |
| `move` | 1,386 / 8.81 | 729 / 2.19 | 689 / 2.12 | 0.50 | 0.94 | 657 / 3.19 |
| `fields` | 5,015 / 14.37 | 1,935 / 2.36 | 1,823 / 2.49 | 0.36 | 0.94 | 3,863 / 10.22 |
| `move:OBJECT_NAMED_NUMBER` | 1,528 / 8.27 | 724 / 2.14 | 688 / 2.35 | 0.45 | 0.95 | 684 / 3.83 |
| `move:NUMBER_VALUE` | 1,294 / 7.82 | 726 / 2.20 | 683 / 2.20 | 0.53 | 0.94 | 619 / 2.40 |
| `record-number` | 1,197 / 8.64 | 1,049 / 7.42 | 1,015 / 8.03 | 0.85 | 0.97 | 1,022 / 7.08 |
| `record-children` | 1,081 / 9.28 | 947 / 5.92 | 917 / 6.04 | 0.85 | 0.97 | 878 / 7.64 |
| `record-text` | 1,293 / 9.72 | 1,253 / 9.24 | 1,222 / 9.59 | 0.95 | 0.98 | 1,117 / 8.07 |

### Opening a page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `open` | 4,229,829 / 8,980.65 | 192,336 / 818.05 | 191,445 / 846.26 | 0.05 | 1.00 | 4,073,951 / 9,041.62 |

### Every way to read a value, on the page that the cursor holds

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `millis:bytes` | 616 / 1.06 | 713 / 1.02 | 603 / 1.06 | 0.98 | 0.85 | – |
| `day:copy` | 581 / 0.45 | 539 / 0.42 | 484 / 0.37 | 0.83 | 0.90 | – |
| `millis:copy` | 579 / 0.33 | 667 / 0.33 | 550 / 0.38 | 0.95 | 0.82 | – |
| `zulu:equals-not` | 657 / 1.79 | 706 / 1.77 | 553 / 1.11 | 0.84 | 0.78 | – |
| `name:move` | 398 / 0.56 | 292 / 0.56 | 264 / 0.57 | 0.66 | 0.90 | – |
| `day:equals` | 672 / 1.62 | 618 / 1.53 | 554 / 1.03 | 0.82 | 0.90 | – |
| `item-0:move` | 402 / 0.30 | 283 / 0.36 | 252 / 0.31 | 0.63 | 0.89 | – |
| `blank:bytes` | 619 / 1.13 | 673 / 1.09 | 576 / 1.12 | 0.93 | 0.86 | – |
| `at:move` | 392 / 0.37 | 284 / 0.37 | 256 / 0.41 | 0.65 | 0.90 | – |
| `open:boolean` | 415 / 0.43 | 423 / 0.25 | 396 / 0.34 | 0.95 | 0.94 | – |
| `item-1:move` | 403 / 0.33 | 281 / 0.30 | 252 / 0.34 | 0.63 | 0.90 | – |
| `large:string` | 942 / 1.72 | 706 / 1.70 | 695 / 1.64 | 0.74 | 0.99 | – |
| `count:string` | 822 / 1.46 | 614 / 1.44 | 598 / 1.43 | 0.73 | 0.97 | – |
| `zulu:move` | 391 / 0.36 | 285 / 0.45 | 255 / 0.40 | 0.65 | 0.89 | – |
| `name:bytes` | 645 / 1.48 | 584 / 1.51 | 516 / 1.50 | 0.80 | 0.88 | – |
| `zulu:equals` | 677 / 1.91 | 721 / 1.91 | 576 / 1.26 | 0.85 | 0.80 | – |
| `item-1:equals-not` | 685 / 1.15 | 703 / 1.73 | 555 / 1.18 | 0.81 | 0.79 | – |
| `item-0:string` | 819 / 2.13 | 766 / 1.46 | 665 / 1.51 | 0.81 | 0.87 | – |
| `blank:move` | 393 / 0.45 | 281 / 0.33 | 252 / 0.31 | 0.64 | 0.90 | – |
| `blank:string` | 761 / 2.18 | 836 / 1.56 | 716 / 1.46 | 0.94 | 0.86 | – |
| `day:bytes` | 610 / 1.01 | 573 / 1.01 | 542 / 1.03 | 0.89 | 0.95 | – |
| `zulu:copy` | 580 / 0.35 | 633 / 0.31 | 517 / 0.32 | 0.89 | 0.82 | – |
| `count:number` | 696 / 0.69 | 497 / 0.65 | 462 / 0.64 | 0.66 | 0.93 | – |
| `millis:equals` | 669 / 1.78 | 755 / 1.75 | 646 / 1.12 | 0.97 | 0.85 | – |
| `day:equals-not` | 665 / 1.55 | 623 / 1.67 | 552 / 1.01 | 0.83 | 0.89 | – |
| `price:number` | 1,053 / 3.46 | 662 / 1.89 | 644 / 1.88 | 0.61 | 0.97 | – |
| `price:string` | 1,083 / 3.38 | 847 / 1.82 | 666 / 1.77 | 0.61 | 0.79 | – |
| `item-1:equals` | 768 / 1.12 | 715 / 1.78 | 568 / 1.09 | 0.74 | 0.79 | – |
| `day:move` | 401 / 0.49 | 284 / 0.36 | 260 / 0.45 | 0.65 | 0.91 | – |
| `day:string` | 753 / 1.93 | 741 / 1.39 | 689 / 1.45 | 0.91 | 0.93 | – |
| `name:string` | 760 / 2.20 | 766 / 1.49 | 669 / 1.50 | 0.88 | 0.87 | – |
| `name:equals-not` | 658 / 1.85 | 538 / 1.17 | 513 / 1.25 | 0.78 | 0.95 | – |
| `millis:equals-not` | 657 / 1.80 | 745 / 1.79 | 603 / 1.23 | 0.92 | 0.81 | – |
| `blank:equals` | 677 / 1.93 | 714 / 1.78 | 582 / 1.20 | 0.86 | 0.81 | – |
| `at:equals-not` | 661 / 1.84 | 704 / 1.78 | 562 / 1.22 | 0.85 | 0.80 | – |
| `at:equals` | 677 / 1.91 | 715 / 1.78 | 585 / 1.23 | 0.86 | 0.82 | – |
| `item-0:equals-not` | 690 / 1.23 | 540 / 1.21 | 509 / 1.18 | 0.74 | 0.94 | – |
| `blank:copy` | 581 / 0.38 | 634 / 0.35 | 519 / 0.30 | 0.89 | 0.82 | – |
| `item-0:bytes` | 667 / 1.05 | 549 / 1.05 | 483 / 1.04 | 0.72 | 0.88 | – |
| `millis:move` | 392 / 0.37 | 282 / 0.33 | 251 / 0.25 | 0.64 | 0.89 | – |
| `name:equals` | 677 / 1.91 | 585 / 1.26 | 555 / 1.26 | 0.82 | 0.95 | – |
| `large:number` | 726 / 0.80 | 508 / 0.78 | 475 / 0.88 | 0.65 | 0.93 | – |
| `item-1:string` | 820 / 2.17 | 830 / 1.44 | 710 / 1.42 | 0.87 | 0.85 | – |
| `item-1:bytes` | 668 / 1.10 | 672 / 1.05 | 564 / 1.06 | 0.85 | 0.84 | – |
| `name:copy` | 586 / 0.53 | 539 / 0.51 | 491 / 0.49 | 0.84 | 0.91 | – |
| `at:bytes` | 624 / 1.20 | 673 / 1.07 | 576 / 1.08 | 0.92 | 0.85 | – |
| `blank:equals-not` | 663 / 1.87 | 706 / 1.81 | 565 / 1.27 | 0.85 | 0.80 | – |
| `zulu:bytes` | 617 / 1.14 | 674 / 1.08 | 570 / 1.17 | 0.92 | 0.85 | – |
| `zulu:string` | 757 / 2.16 | 833 / 1.54 | 708 / 1.40 | 0.94 | 0.85 | – |
| `at:string` | 766 / 2.28 | 837 / 1.51 | 720 / 1.57 | 0.94 | 0.86 | – |
| `item-0:equals` | 746 / 1.16 | 574 / 1.12 | 544 / 1.10 | 0.73 | 0.95 | – |
| `millis:string` | 762 / 2.23 | 866 / 1.50 | 748 / 1.53 | 0.98 | 0.86 | – |
| `at:copy` | 587 / 0.44 | 637 / 0.39 | 525 / 0.43 | 0.89 | 0.82 | – |

### Axes, Supply History 1, read transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 814 / 0.89 | 382 / 0.19 | 378 / 0.19 | 0.46 | 0.99 | – |
| `preceding` | 1,285 / 0.61 | 608 / 0.18 | 561 / 0.12 | 0.44 | 0.92 | – |
| `preceding-sibling` | 932 / 1.04 | 406 / 0.23 | 390 / 0.28 | 0.42 | 0.96 | – |
| `following` | 1,606 / 0.60 | 603 / 0.12 | 583 / 0.12 | 0.36 | 0.97 | – |
| `post-order` | 1,719 / 0.64 | 724 / 0.12 | 721 / 0.13 | 0.42 | 1.00 | – |
| `ancestor` | 1,654 / 2.44 | 1,004 / 0.34 | 960 / 0.35 | 0.58 | 0.96 | – |
| `descendant` | 793 / 0.60 | 429 / 0.09 | 388 / 0.10 | 0.49 | 0.90 | – |
| `following-sibling` | 803 / 0.95 | 360 / 0.21 | 348 / 0.21 | 0.43 | 0.96 | – |
| `child` | 804 / 1.12 | 359 / 0.35 | 355 / 0.36 | 0.44 | 0.99 | – |

### Axes, Supply History 1, read transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 698 / 0.66 | 596 / 0.60 | 517 / 0.61 | 0.74 | 0.87 | – |
| `preceding` | 1,279 / 1.66 | 673 / 0.89 | 600 / 0.97 | 0.47 | 0.89 | – |
| `preceding-sibling` | 907 / 0.96 | 380 / 0.68 | 354 / 0.55 | 0.39 | 0.93 | – |
| `following` | 1,569 / 1.35 | 624 / 0.50 | 580 / 0.53 | 0.37 | 0.93 | – |
| `post-order` | 1,825 / 0.78 | 868 / 0.46 | 758 / 0.56 | 0.42 | 0.87 | – |
| `ancestor` | 1,346 / 1.96 | 746 / 1.62 | 723 / 1.57 | 0.54 | 0.97 | – |
| `descendant` | 880 / 0.97 | 461 / 0.51 | 459 / 0.53 | 0.52 | 1.00 | – |
| `following-sibling` | 769 / 0.74 | 323 / 0.57 | 316 / 0.61 | 0.41 | 0.98 | – |
| `child` | 878 / 2.39 | 454 / 1.73 | 399 / 1.59 | 0.45 | 0.88 | – |

### Axes, Supply History 1, write transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 2,712 / 3.80 | 2,191 / 2.78 | 2,206 / 2.78 | 0.81 | 1.01 | – |
| `preceding` | 5,426 / 6.66 | 4,351 / 5.51 | 4,347 / 5.50 | 0.80 | 1.00 | – |
| `preceding-sibling` | 3,769 / 5.16 | 3,022 / 3.90 | 3,039 / 3.91 | 0.81 | 1.01 | – |
| `following` | 7,259 / 9.29 | 5,644 / 7.72 | 5,676 / 7.73 | 0.78 | 1.01 | – |
| `post-order` | 7,477 / 9.32 | 5,881 / 7.74 | 5,909 / 7.74 | 0.79 | 1.00 | – |
| `ancestor` | 4,555 / 5.93 | 4,291 / 4.71 | 4,372 / 4.72 | 0.96 | 1.02 | – |
| `descendant` | 2,621 / 3.55 | 2,086 / 2.67 | 2,100 / 2.67 | 0.80 | 1.01 | – |
| `following-sibling` | 3,044 / 4.37 | 2,427 / 3.24 | 2,440 / 3.23 | 0.80 | 1.01 | – |
| `child` | 3,028 / 4.54 | 2,433 / 3.38 | 2,449 / 3.38 | 0.81 | 1.01 | – |

### Axes, Supply History 1, write transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 2,612 / 4.07 | 2,479 / 3.45 | 2,454 / 3.45 | 0.94 | 0.99 | – |
| `preceding` | 5,176 / 7.44 | 4,344 / 6.44 | 4,272 / 6.46 | 0.83 | 0.98 | – |
| `preceding-sibling` | 3,682 / 5.63 | 3,024 / 4.47 | 2,975 / 4.47 | 0.81 | 0.98 | – |
| `following` | 6,902 / 9.80 | 5,603 / 8.31 | 5,485 / 8.33 | 0.79 | 0.98 | – |
| `post-order` | 7,661 / 10.37 | 6,256 / 8.66 | 6,137 / 8.66 | 0.80 | 0.98 | – |
| `ancestor` | 5,276 / 8.33 | 4,648 / 7.07 | 4,502 / 7.04 | 0.85 | 0.97 | – |
| `descendant` | 3,331 / 5.58 | 2,764 / 4.16 | 2,724 / 4.11 | 0.82 | 0.99 | – |
| `following-sibling` | 2,950 / 4.65 | 2,399 / 3.96 | 2,364 / 3.62 | 0.80 | 0.99 | – |
| `child` | 3,028 / 6.14 | 2,485 / 4.57 | 2,456 / 4.63 | 0.81 | 0.99 | – |

### Axes, ClickBench, read transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 828 / 0.71 | 357 / 0.17 | 391 / 0.17 | 0.47 | 1.09 | – |
| `preceding` | 1,303 / 0.73 | 521 / 0.16 | 530 / 0.21 | 0.41 | 1.02 | – |
| `preceding-sibling` | 769 / 0.73 | 332 / 0.23 | 300 / 0.18 | 0.39 | 0.90 | – |
| `following` | 1,613 / 0.67 | 587 / 0.15 | 550 / 0.15 | 0.34 | 0.94 | – |
| `post-order` | 1,801 / 0.68 | 683 / 0.15 | 695 / 0.15 | 0.39 | 1.02 | – |
| `ancestor` | 1,676 / 2.45 | 1,116 / 0.35 | 998 / 0.35 | 0.60 | 0.89 | – |
| `descendant` | 812 / 0.65 | 338 / 0.15 | 365 / 0.14 | 0.45 | 1.08 | – |
| `following-sibling` | 738 / 0.71 | 310 / 0.17 | 283 / 0.17 | 0.38 | 0.91 | – |
| `child` | 756 / 0.93 | 323 / 0.32 | 299 / 0.33 | 0.40 | 0.93 | – |

### Axes, ClickBench, read transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 1,253 / 10.08 | 1,177 / 11.63 | 1,238 / 11.69 | 0.99 | 1.05 | – |
| `preceding` | 1,371 / 1.42 | 556 / 0.92 | 561 / 0.92 | 0.41 | 1.01 | – |
| `preceding-sibling` | 749 / 0.62 | 294 / 0.59 | 279 / 0.56 | 0.37 | 0.95 | – |
| `following` | 1,625 / 0.73 | 559 / 0.46 | 538 / 0.41 | 0.33 | 0.96 | – |
| `post-order` | 1,780 / 0.65 | 671 / 0.49 | 700 / 0.54 | 0.39 | 1.04 | – |
| `ancestor` | 1,462 / 2.07 | 732 / 1.59 | 816 / 1.52 | 0.56 | 1.12 | – |
| `descendant` | 838 / 0.62 | 348 / 0.52 | 342 / 0.41 | 0.41 | 0.98 | – |
| `following-sibling` | 725 / 0.52 | 283 / 0.62 | 258 / 0.48 | 0.36 | 0.91 | – |
| `child` | 908 / 2.62 | 428 / 1.75 | 413 / 1.79 | 0.45 | 0.96 | – |

### Axes, ClickBench, write transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 2,678 / 3.64 | – | 2,288 / 2.89 | 0.85 | – | – |
| `preceding` | 5,175 / 7.07 | 4,483 / 5.93 | 4,406 / 6.10 | 0.85 | 0.98 | – |
| `preceding-sibling` | 2,798 / 3.85 | – | 2,406 / 3.08 | 0.86 | – | – |
| `following` | 7,162 / 9.68 | 6,126 / 8.86 | 5,995 / 8.88 | 0.84 | 0.98 | – |
| `post-order` | 7,353 / 9.73 | – | 6,210 / 8.94 | 0.84 | – | – |
| `ancestor` | 4,418 / 5.90 | – | 4,622 / 4.99 | 1.05 | – | – |
| `descendant` | 2,595 / 3.60 | 2,238 / 2.87 | 2,199 / 2.87 | 0.85 | 0.98 | – |
| `following-sibling` | 2,635 / 3.70 | 2,275 / 2.93 | 2,236 / 2.95 | 0.85 | 0.98 | – |
| `child` | 2,647 / 3.97 | 2,296 / 3.16 | 2,253 / 3.12 | 0.85 | 0.98 | – |

### Axes, ClickBench, write transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 4,032 / 17.59 | 3,966 / 17.81 | 3,895 / 16.68 | 0.97 | 0.98 | – |
| `preceding` | 5,663 / 8.23 | 4,601 / 6.86 | 4,582 / 6.92 | 0.81 | 1.00 | – |
| `preceding-sibling` | 2,882 / 4.30 | 2,381 / 3.78 | 2,357 / 3.44 | 0.82 | 0.99 | – |
| `following` | 7,397 / 10.06 | 5,868 / 9.26 | 5,871 / 9.25 | 0.79 | 1.00 | – |
| `post-order` | 7,758 / 10.30 | 6,238 / 9.38 | 6,211 / 9.39 | 0.80 | 1.00 | – |
| `ancestor` | 5,651 / 8.40 | 4,915 / 7.88 | 4,993 / 7.98 | 0.88 | 1.02 | – |
| `descendant` | 2,763 / 4.13 | 2,236 / 3.33 | 2,246 / 3.36 | 0.81 | 1.00 | – |
| `following-sibling` | 2,714 / 4.09 | 2,181 / 3.21 | 2,192 / 3.25 | 0.81 | 1.00 | – |
| `child` | 2,843 / 5.83 | 2,286 / 4.42 | 2,319 / 4.77 | 0.82 | 1.01 | – |

### Axes, JSONBench, read transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 783 / 1.75 | 433 / 0.57 | 418 / 0.56 | 0.53 | 0.97 | – |
| `preceding` | 1,413 / 1.04 | 737 / 0.32 | 639 / 0.26 | 0.45 | 0.87 | – |
| `preceding-sibling` | 1,348 / 1.86 | 597 / 0.63 | 579 / 0.73 | 0.43 | 0.97 | – |
| `following` | 1,479 / 1.10 | 595 / 0.20 | 555 / 0.21 | 0.38 | 0.93 | – |
| `post-order` | 1,594 / 1.01 | 731 / 0.21 | 683 / 0.21 | 0.43 | 0.93 | – |
| `ancestor` | 1,285 / 1.83 | 784 / 0.27 | 752 / 0.27 | 0.59 | 0.96 | – |
| `descendant` | 767 / 0.98 | 445 / 0.20 | 373 / 0.20 | 0.49 | 0.84 | – |
| `following-sibling` | 985 / 1.77 | 472 / 0.61 | 445 / 0.62 | 0.45 | 0.94 | – |
| `child` | 908 / 1.73 | 452 / 0.75 | 434 / 0.73 | 0.48 | 0.96 | – |

### Axes, JSONBench, read transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 871 / 0.94 | 685 / 0.77 | 715 / 0.78 | 0.82 | 1.04 | – |
| `preceding` | 1,473 / 1.88 | 783 / 0.80 | 716 / 0.41 | 0.49 | 0.91 | – |
| `preceding-sibling` | 1,511 / 2.33 | 628 / 1.00 | 662 / 1.38 | 0.44 | 1.06 | – |
| `following` | 1,521 / 1.67 | 608 / 0.37 | 625 / 0.37 | 0.41 | 1.03 | – |
| `post-order` | 1,757 / 1.15 | 815 / 0.41 | 848 / 0.35 | 0.48 | 1.04 | – |
| `ancestor` | 922 / 0.98 | 474 / 0.64 | 478 / 0.64 | 0.52 | 1.01 | – |
| `descendant` | 887 / 1.14 | 426 / 0.48 | 483 / 0.48 | 0.54 | 1.13 | – |
| `following-sibling` | 1,082 / 2.20 | 469 / 0.84 | 487 / 0.84 | 0.45 | 1.04 | – |
| `child` | 1,077 / 3.21 | 551 / 1.83 | 538 / 1.81 | 0.50 | 0.98 | – |

### Axes, JSONBench, write transaction, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 2,720 / 5.36 | 2,318 / 4.11 | 2,295 / 4.10 | 0.84 | 0.99 | – |
| `preceding` | 6,448 / 9.49 | 5,275 / 8.53 | 5,179 / 8.47 | 0.80 | 0.98 | – |
| `preceding-sibling` | 6,588 / 10.95 | 5,274 / 9.64 | 5,166 / 9.39 | 0.78 | 0.98 | – |
| `following` | 7,330 / 11.17 | 5,885 / 10.01 | 5,768 / 9.99 | 0.79 | 0.98 | – |
| `post-order` | 7,538 / 11.20 | 6,078 / 9.98 | 5,978 / 9.95 | 0.79 | 0.98 | – |
| `ancestor` | 3,955 / 5.51 | 3,663 / 4.64 | 3,606 / 4.65 | 0.91 | 0.98 | – |
| `descendant` | 2,614 / 4.41 | 2,176 / 3.66 | 2,138 / 3.66 | 0.82 | 0.98 | – |
| `following-sibling` | 4,198 / 7.50 | 3,458 / 6.29 | 3,424 / 6.28 | 0.82 | 0.99 | – |
| `child` | 3,859 / 6.74 | 3,108 / 5.62 | 3,035 / 5.59 | 0.79 | 0.98 | – |

### Axes, JSONBench, write transaction, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `level-order` | 3,115 / 4.50 | 2,832 / 3.98 | 2,771 / 3.91 | 0.89 | 0.98 | – |
| `preceding` | 6,905 / 10.60 | 5,401 / 10.10 | 5,296 / 9.24 | 0.77 | 0.98 | – |
| `preceding-sibling` | 7,644 / 12.55 | 5,793 / 11.52 | 5,708 / 11.35 | 0.75 | 0.99 | – |
| `following` | 7,668 / 11.73 | 5,851 / 10.71 | 5,769 / 10.62 | 0.75 | 0.99 | – |
| `post-order` | 8,408 / 12.13 | 6,482 / 11.18 | 6,397 / 11.05 | 0.76 | 0.99 | – |
| `ancestor` | 3,931 / 5.64 | 3,018 / 5.16 | 2,940 / 5.09 | 0.75 | 0.97 | – |
| `descendant` | 3,633 / 5.81 | 2,810 / 5.14 | 2,747 / 5.17 | 0.76 | 0.98 | – |
| `following-sibling` | 4,743 / 8.40 | 3,699 / 7.52 | 3,628 / 7.46 | 0.76 | 0.98 | – |
| `child` | 4,313 / 8.34 | 3,281 / 7.12 | 3,226 / 7.49 | 0.75 | 0.98 | – |

### Axes between revisions, one page

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `first` | 10,897 / 84.24 | 8,976 / 64.80 | 8,433 / 60.72 | 0.77 | 0.94 | 8,539 / 66.28 |
| `past` | 9,364 / 90.96 | 8,195 / 71.05 | 7,829 / 72.93 | 0.84 | 0.96 | 7,750 / 66.02 |
| `previous` | 10,075 / 70.58 | 9,652 / 70.18 | 8,440 / 60.08 | 0.84 | 0.87 | 8,596 / 65.21 |
| `all-times` | 9,344 / 114.23 | 8,168 / 101.95 | 7,815 / 102.69 | 0.84 | 0.96 | 7,725 / 94.50 |
| `future` | 9,408 / 91.47 | 8,231 / 71.55 | 7,860 / 70.58 | 0.84 | 0.95 | 7,777 / 73.35 |
| `next` | 14,630 / 116.48 | 11,508 / 89.86 | 11,398 / 95.93 | 0.78 | 0.99 | 15,506 / 120.04 |
| `last` | 10,356 / 76.12 | 9,026 / 61.56 | 8,642 / 63.04 | 0.83 | 0.96 | 8,629 / 67.27 |

### Axes between revisions, the whole store

| Operation | Main | Before | After | After / main | After / before | Slotted |
|---|---:|---:|---:|---:|---:|---:|
| `first` | 11,144 / 86.20 | 9,228 / 73.66 | 8,953 / 73.73 | 0.80 | 0.97 | 8,760 / 75.11 |
| `past` | 9,579 / 95.86 | 8,189 / 77.37 | 8,028 / 79.78 | 0.84 | 0.98 | 7,839 / 76.21 |
| `previous` | 11,127 / 86.41 | 9,241 / 73.11 | 8,922 / 70.13 | 0.80 | 0.97 | 8,904 / 76.24 |
| `all-times` | 9,558 / 117.95 | 8,229 / 102.98 | 8,036 / 104.42 | 0.84 | 0.98 | 7,835 / 95.70 |
| `future` | 9,630 / 94.96 | 8,251 / 78.71 | 8,069 / 76.18 | 0.84 | 0.98 | 7,872 / 73.46 |
| `next` | 15,094 / 134.87 | 12,381 / 104.30 | 11,458 / 101.50 | 0.76 | 0.93 | 10,146 / 95.33 |
| `last` | 12,095 / 99.57 | 10,090 / 82.44 | 9,809 / 84.60 | 0.81 | 0.97 | 9,594 / 86.47 |

## Scans, warm

Millions of instructions of the thread of the query, the least of six runs after 15 others; 3,002 rows of ClickBench and 6,000 posts of JSONBench, each answer compared. The queries of Supply History 1 were not counted again. *Before* and *after* read the same store.

| Query | Main | Before | After | After / main | After / before |
|---|---:|---:|---:|---:|---:|
| ClickBench Q0 | 7.2 | 7.1 | 7.0 | 0.98 | 0.99 |
| ClickBench Q1 | 37.4 | 24.3 | 22.6 | 0.60 | 0.93 |
| ClickBench Q2 | 38.3 | 29.6 | 29.1 | 0.76 | 0.98 |
| ClickBench Q3 | 36.3 | 28.0 | 26.8 | 0.74 | 0.96 |
| ClickBench Q4 | 240.7 | 94.3 | 92.8 | 0.39 | 0.98 |
| ClickBench Q5 | 239.1 | 102.6 | 100.5 | 0.42 | 0.98 |
| ClickBench Q6 | 477.4 | 185.7 | 179.9 | 0.38 | 0.97 |
| ClickBench Q7 | 117.1 | 58.4 | 57.2 | 0.49 | 0.98 |
| ClickBench Q8 | 70.7 | 44.7 | 43.3 | 0.61 | 0.97 |
| ClickBench Q9 | 208.1 | 104.1 | 97.0 | 0.47 | 0.93 |
| ClickBench Q10 | 99.3 | 49.6 | 49.2 | 0.50 | 0.99 |
| ClickBench Q11 | 102.9 | 55.0 | 54.7 | 0.53 | 1.00 |
| ClickBench Q12 | 114.1 | 62.1 | 60.7 | 0.53 | 0.98 |
| ClickBench Q13 | 123.2 | 66.9 | 65.0 | 0.53 | 0.97 |
| ClickBench Q14 | 128.7 | 68.0 | 64.9 | 0.50 | 0.95 |
| ClickBench Q15 | 44.5 | 29.6 | 28.8 | 0.65 | 0.97 |
| ClickBench Q16 | 142.9 | 76.7 | 81.7 | 0.57 | 1.07 |
| ClickBench Q17 | 252.6 | 105.9 | 103.2 | 0.41 | 0.97 |
| ClickBench Q18 | 173.7 | 101.8 | 99.3 | 0.57 | 0.98 |
| ClickBench Q19 | 40.0 | 24.5 | 24.0 | 0.60 | 0.98 |
| ClickBench Q20 | 252.2 | 92.1 | 88.3 | 0.35 | 0.96 |
| ClickBench Q21 | 55.1 | 56.0 | 50.1 | 0.91 | 0.90 |
| ClickBench Q22 | 114.6 | 56.9 | 56.4 | 0.49 | 0.99 |
| ClickBench Q23 | 56.9 | 38.2 | 37.3 | 0.66 | 0.98 |
| ClickBench Q24 | 112.3 | 58.4 | 57.2 | 0.51 | 0.98 |
| ClickBench Q25 | 117.8 | 59.4 | 58.7 | 0.50 | 0.99 |
| ClickBench Q26 | 119.5 | 62.1 | 60.3 | 0.50 | 0.97 |
| ClickBench Q27 | 78.7 | 69.9 | 63.2 | 0.80 | 0.90 |
| ClickBench Q28 | 156.4 | 134.9 | 134.4 | 0.86 | 1.00 |
| ClickBench Q29 | 396.6 | 374.3 | 364.9 | 0.92 | 0.97 |
| ClickBench Q30 | 130.0 | 67.4 | 66.5 | 0.51 | 0.99 |
| ClickBench Q31 | 122.9 | 64.5 | 61.8 | 0.50 | 0.96 |
| ClickBench Q32 | 54.0 | 38.6 | 39.4 | 0.73 | 1.02 |
| ClickBench Q33 | 67.2 | 68.0 | 61.8 | 0.92 | 0.91 |
| ClickBench Q34 | 68.6 | 47.2 | 47.0 | 0.69 | 1.00 |
| ClickBench Q35 | 52.8 | 41.5 | 39.8 | 0.75 | 0.96 |
| ClickBench Q36 | 182.7 | 93.9 | 92.4 | 0.51 | 0.98 |
| ClickBench Q37 | 185.1 | 104.1 | 103.0 | 0.56 | 0.99 |
| ClickBench Q38 | 278.6 | 128.1 | 124.1 | 0.45 | 0.97 |
| ClickBench Q39 | 77.0 | 45.4 | 43.2 | 0.56 | 0.95 |
| ClickBench Q40 | 258.7 | 111.5 | 109.1 | 0.42 | 0.98 |
| ClickBench Q41 | 261.7 | 123.7 | 120.5 | 0.46 | 0.97 |
| ClickBench Q42 | 220.4 | 108.8 | 106.4 | 0.48 | 0.98 |
| JSONBench Q1 | 79.9 | 57.4 | 57.7 | 0.72 | 1.00 |
| JSONBench Q2 | 131.6 | 97.5 | 96.4 | 0.73 | 0.99 |
| JSONBench Q3 | 117.8 | 85.8 | 86.4 | 0.73 | 1.01 |
| JSONBench Q4 | 71.3 | 49.0 | 48.7 | 0.68 | 0.99 |
| JSONBench Q5 | 73.4 | 50.9 | 50.4 | 0.69 | 0.99 |

## Commits and loads

Millions of instructions and thousands of L1 data misses of the thread that writes, for a small change by commit, for the others by page of 1,024 nodes that the commit or the load writes. The changes are in the
count. Code of the first compiler tier, so that it does not depend on when the second one is ready. The programs ran 30 rounds before the count; the table of 31 December had other rounds, so only the two columns of one row compare.

| Data | Work | Main | Before | After | After / main | After / before |
|---|---|---:|---:|---:|---:|---:|
| Supply History 1 | commit of a small change | 80.48 / 177.0 | 21.16 / 162.0 | 20.13 / 158.1 | 0.25 | 0.95 |
| Supply History 1 | commit of a change on every page | 47.38 / 31.0 | 13.01 / 20.5 | 13.02 / 20.6 | 0.27 | 1.00 |
| Supply History 1 | commit of a change of every tenth record | 48.96 / 36.1 | 14.74 / 24.1 | 14.74 / 24.5 | 0.30 | 1.00 |
| Supply History 1 | load | 59.94 / 123.7 | 52.20 / 126.0 | 52.21 / 161.0 | 0.87 | 1.00 |
| JSONBench | commit of a small change | 50.12 / 162.4 | 21.55 / 157.5 | 21.61 / 160.9 | 0.43 | 1.00 |
| JSONBench | commit of a change on every page | 44.16 / 39.7 | 18.30 / 32.8 | 18.30 / 32.8 | 0.41 | 1.00 |
| JSONBench | commit of a change of every tenth record | 45.17 / 43.7 | 19.70 / 35.2 | 19.68 / 35.6 | 0.44 | 1.00 |
| JSONBench | load | 64.99 / 149.7 | 61.60 / 161.7 | 61.58 / 159.8 | 0.95 | 1.00 |
| generated contracts | commit of a small change | 42.06 / 164.8 | 16.03 / 154.2 | 15.76 / 151.4 | 0.37 | 0.98 |
| generated contracts | commit of a change on every page | 44.12 / 33.1 | 14.90 / 24.6 | 14.87 / 24.5 | 0.34 | 1.00 |
| generated contracts | commit of a change of every tenth record | 46.40 / 40.2 | 20.32 / 32.0 | 20.31 / 31.8 | 0.44 | 1.00 |
| generated contracts | load | 60.65 / 142.3 | 54.88 / 147.8 | 54.88 / 157.3 | 0.90 | 1.00 |
| fields of their own | load | 61.90 / 165.8 | 59.80 / 167.7 | 59.77 / 163.8 | 0.97 | 1.00 |

### Commits of 1, 200 and 20,000 records

One transaction sets that many numbers, drawn at random from the whole store, and commits. Each cell is for one commit: millions of instructions / thousands of first-level misses / KB allocated / bytes added to the store. Counted at `29f3ed63d`, the row form on the joined format without the joined repairs, and not again for the joined state; first compiler tier, each
form in a store of its own. For one record 40 commits after 400, for 200 records 6 after 12, for 20,000 records 3 after 6: whole windows of the sliding snapshot, for every third commit carries the records that leave the window and writes 5 to 18 times the bytes of the
others.

| Data | Records | Main | Joined format | This branch | Instructions against joined | against main |
|---|---:|---:|---:|---:|---:|---:|
| generated contracts | 1 | 82.5 / 206 / 1,192 / 13,021 | 84.0 / 203 / 1,177 / 13,021 | 49.8 / 153 / 1,056 / 8,376 | 0.59 | 0.60 |
| generated contracts | 200 | 4,619 / 4,578 / 16,252 / 274,264 | 4,769 / 4,829 / 15,898 / 274,264 | 2,238 / 3,364 / 5,022 / 213,400 | 0.47 | 0.48 |
| generated contracts | 20,000 | 10,118 / 24,803 / 128,814 / 398,688 | 10,260 / 23,687 / 102,530 / 398,688 | 8,660 / 20,326 / 63,691 / 371,702 | 0.84 | 0.86 |
| JSONBench | 1 | 91.2 / 222 / 1,586 / 19,760 | 93.4 / 222 / 1,567 / 19,760 | 57.4 / 176 / 1,423 / 12,619 | 0.61 | 0.63 |
| JSONBench | 200 | 5,820 / 7,127 / 19,617 / 831,467 | 5,976 / 7,051 / 19,192 / 831,467 | 3,023 / 5,544 / 6,261 / 451,428 | 0.51 | 0.52 |
| JSONBench | 20,000 | 15,644 / 32,830 / 141,681 / 1,831,928 | 15,988 / 31,164 / 115,247 / 1,831,928 | 10,502 / 25,454 / 67,898 / 1,110,653 | 0.66 | 0.67 |

On the generated contracts the commit that carries writes as many bytes as in the joined format (866,918 and 867,032), for its pages stay slotted; the two others write a quarter less.

**The first commits of a process.** The third commit of 20,000 records in a fresh process, with both compilers, takes 5.24 thousand million instructions on the generated contracts, 3.76 in the joined format: it is the first that makes slotted pages, so their code is still interpreted
there. The first three commits together take 9.87 against 10.47, and the compilers 93 against 64 in this one count of each. By a recording of the compilations the second compiler works 19.7 seconds against 20.8, so nothing says that the whole of it grows. It is paid once in a
process.

The small change of the table above is another one (a smaller store and fewer pages on the way to the root), so the two do not compare with each other.

### Stored bytes of an update

What one commit of 1, 200 and 5,000 changed records adds to the store, main `622ca4405` → rows: the data pages, *+* the page of the shape table, and the pages above them. The cases and their result are in [What an update costs](ROW_FORM_BUILD.md#what-an-update-costs).

| Data, versioning, change | 1 record: data pages | pages above | 200 records: data pages | pages above | 5,000 records: data pages | pages above |
|---|---:|---:|---:|---:|---:|---:|
| contracts, FULL, number | 4,993 → 4,601 + 9 | 2,372 → 1,329 | 236,773 → 220,704 + 61 | 18,192 → 3,893 | 236,515 → 236,515 + 0 | 39,163 → 12,661 |
| contracts, FULL, text | 4,997 → 4,591 + 9 | 2,373 → 1,329 | 237,248 → 220,757 + 59 | 18,187 → 3,893 | 223,589 → 223,589 + 0 | 38,928 → 12,661 |
| contracts, FULL, other size | 5,392 → 4,612 + 9 | 2,372 → 1,329 | 255,949 → 220,800 + 61 | 18,192 → 3,893 | 238,163 → 238,163 + 0 | 39,163 → 12,661 |
| contracts, FULL, other type | 19,053 → 8,810 + 9 | 3,629 → 2,337 | 700,104 → 229,805 + 59 | 19,411 → 4,912 | 716,872 → 357,752 + 203 | 19,869 → 10,928 |
| contracts, FULL, record at the end | 10,203 → 9,067 + 9 | 3,348 → 2,305 | 17,515 → 15,304 + 64 | 3,885 → 2,432 | 207,811 → 185,717 + 64 | 17,152 → 5,264 |
| contracts, FULL, record in the middle | 14,953 → 13,347 + 9 | 3,348 → 2,305 | 258,467 → 233,960 + 51 | 3,885 → 2,432 | 688,339 → 666,475 + 0 | 17,152 → 5,267 |
| contracts, FULL, record deleted | 28,383 → 8,839 + 10 | 3,329 → 2,293 | 654,917 → 210,352 + 72 | 19,763 → 4,861 | 151,408 → 49,752 + 384 | 18,320 → 6,328 |
| contracts, FULL, field renamed | 5,036 → 4,605 + 9 | 3,385 → 2,337 | 240,496 → 220,888 + 61 | 19,179 → 4,901 | 238,045 → 238,045 + 0 | 40,163 → 13,680 |
| contracts, FULL, field added | 13,997 → 13,124 + 75 | 3,596 → 2,574 | 247,267 → 231,429 + 93 | 3,491 → 2,416 | 324,032 → 319,651 + 13 | 5,155 → 2,757 |
| contracts, INCREMENTAL, number | 303 → 57 + 3 | 2,493 → 1,370 | 89,925 → 76,789 + 72 | 17,000 → 4,880 | 95,992 → 88,464 + 11 | 31,163 → 12,875 |
| contracts, INCREMENTAL, text | 328 → 65 + 3 | 2,493 → 1,371 | 91,381 → 77,611 + 72 | 16,997 → 4,880 | 101,163 → 95,589 + 13 | 31,125 → 12,893 |
| contracts, INCREMENTAL, other size | 312 → 65 + 3 | 2,493 → 1,371 | 96,381 → 76,947 + 72 | 17,000 → 4,880 | 95,061 → 91,592 + 11 | 31,163 → 12,880 |
| contracts, INCREMENTAL, other type | 3,993 → 3,599 + 4 | 3,786 → 2,439 | 250,560 → 84,717 + 75 | 18,131 → 5,835 | 361,435 → 225,651 + 205 | 15,813 → 9,147 |
| contracts, INCREMENTAL, record at the end | 7,126 → 6,158 + 11 | 3,459 → 2,373 | 10,781 → 8,659 + 11 | 3,936 → 2,437 | 200,381 → 178,344 + 11 | 17,195 → 5,299 |
| contracts, INCREMENTAL, record in the middle | 7,463 → 6,223 + 11 | 3,527 → 2,397 | 104,712 → 87,816 + 75 | 4,843 → 2,717 | 342,509 → 310,701 + 11 | 18,717 → 5,883 |
| contracts, INCREMENTAL, record deleted | 7,881 → 2,427 + 14 | 3,474 → 2,386 | 222,109 → 72,157 + 88 | 18,392 → 5,827 | 18,448 → 8,080 + 112 | 17,584 → 6,600 |
| contracts, INCREMENTAL, field renamed | 303 → 57 + 3 | 3,511 → 2,409 | 91,571 → 76,848 + 75 | 17,912 → 5,832 | 98,509 → 89,133 + 29 | 32,085 → 13,837 |
| contracts, INCREMENTAL, field added | 6,679 → 6,049 + 73 | 3,761 → 2,656 | 100,539 → 88,235 + 91 | 4,395 → 2,659 | 192,648 → 190,989 + 13 | 6,104 → 3,115 |
| contracts, DIFFERENTIAL, number | 1,859 → 1,570 + 11 | 2,451 → 1,363 | 89,867 → 75,755 + 59 | 15,712 → 3,915 | 95,952 → 88,072 + 11 | 25,003 → 12,043 |
| contracts, DIFFERENTIAL, text | 1,877 → 1,571 + 12 | 2,451 → 1,363 | 91,357 → 76,584 + 56 | 15,701 → 3,915 | 101,544 → 95,784 + 13 | 24,968 → 12,059 |
| contracts, DIFFERENTIAL, other size | 1,999 → 1,578 + 11 | 2,451 → 1,363 | 96,381 → 75,984 + 59 | 15,712 → 3,915 | 95,299 → 91,445 + 11 | 25,003 → 12,048 |
| contracts, DIFFERENTIAL, other type | 6,806 → 3,046 + 13 | 3,459 → 2,172 | 250,467 → 83,069 + 59 | 16,792 → 4,824 | 350,947 → 221,861 + 64 | 15,787 → 10,536 |
| contracts, DIFFERENTIAL, record at the end | 4,023 → 3,177 + 11 | 3,248 → 2,223 | 11,403 → 9,395 + 45 | 3,883 → 2,389 | 201,696 → 179,776 + 45 | 17,149 → 5,245 |
| contracts, DIFFERENTIAL, record in the middle | 5,897 → 4,764 + 11 | 3,289 → 2,242 | 103,707 → 86,971 + 61 | 4,232 → 2,507 | 405,539 → 373,256 + 11 | 17,811 → 5,523 |
| contracts, DIFFERENTIAL, record deleted | 10,211 → 3,171 + 14 | 3,311 → 2,244 | 228,019 → 73,125 + 75 | 16,979 → 4,827 | 18,448 → 8,072 + 112 | 17,736 → 6,728 |
| contracts, DIFFERENTIAL, field renamed | 1,875 → 1,571 + 12 | 3,237 → 2,165 | 91,101 → 75,824 + 61 | 16,560 → 4,805 | 98,507 → 88,800 + 29 | 25,861 → 12,939 |
| contracts, DIFFERENTIAL, field added | 5,415 → 4,676 + 73 | 3,320 → 2,284 | 99,387 → 85,869 + 91 | 3,752 → 2,413 | 183,877 → 180,536 + 13 | 5,445 → 2,816 |
| contracts, SLIDING, number | 303 → 57 + 3 | 2,493 → 1,370 | 95,283 → 76,157 + 59 | 16,080 → 4,763 | 99,469 → 91,952 + 11 | 21,587 → 12,755 |
| contracts, SLIDING, text | 328 → 65 + 3 | 2,493 → 1,371 | 94,136 → 76,083 + 56 | 16,064 → 4,763 | 101,976 → 96,387 + 13 | 21,229 → 12,773 |
| contracts, SLIDING, other size | 312 → 65 + 3 | 2,493 → 1,371 | 101,336 → 76,437 + 59 | 16,080 → 4,763 | 99,416 → 95,952 + 11 | 21,587 → 12,760 |
| contracts, SLIDING, other type | 2,002 → 1,523 + 4 | 3,527 → 2,203 | 245,637 → 81,029 + 59 | 17,080 → 5,592 | 232,027 → 204,779 + 72 | 15,632 → 8,955 |
| contracts, SLIDING, record at the end | 4,040 → 3,171 + 11 | 3,306 → 2,263 | 10,781 → 8,661 + 11 | 3,880 → 2,376 | 200,381 → 178,347 + 11 | 17,139 → 5,240 |
| contracts, SLIDING, record in the middle | 4,313 → 3,228 + 11 | 3,374 → 2,286 | 102,285 → 86,299 + 61 | 4,787 → 2,659 | 340,789 → 308,965 + 45 | 18,661 → 5,824 |
| contracts, SLIDING, record deleted | 2,093 → 1,669 + 14 | 3,376 → 2,276 | 220,349 → 71,424 + 91 | 17,165 → 5,651 | 18,448 → 8,080 + 112 | 17,584 → 6,600 |
| contracts, SLIDING, field renamed | 303 → 57 + 3 | 3,280 → 2,177 | 95,453 → 76,221 + 61 | 16,832 → 5,560 | 101,907 → 92,523 + 29 | 22,357 → 13,571 |
| contracts, SLIDING, field added | 3,874 → 3,152 + 71 | 3,391 → 2,301 | 98,992 → 81,995 + 93 | 4,248 → 2,507 | 157,003 → 155,331 + 67 | 5,957 → 2,963 |
| events, FULL, number | 2,039 → 829 + 3 | 3,244 → 1,828 | 146,493 → 63,712 + 72 | 26,395 → 5,139 | 146,275 → 110,893 + 48 | 45,771 → 16,792 |
| events, FULL, text | 2,041 → 824 + 9 | 3,245 → 1,829 | 146,405 → 63,912 + 77 | 26,381 → 5,139 | 146,373 → 111,016 + 64 | 42,333 → 16,795 |
| events, FULL, other size | 2,052 → 827 + 3 | 3,244 → 1,828 | 149,997 → 63,613 + 72 | 26,395 → 5,139 | 152,283 → 131,832 + 48 | 45,771 → 16,792 |
| events, FULL, other type | 10,197 → 1,271 + 11 | 4,632 → 2,995 | 655,709 → 71,920 + 83 | 27,595 → 6,272 | 692,115 → 211,808 + 149 | 25,912 → 13,864 |
| events, FULL, record at the end | 3,491 → 1,281 + 11 | 4,364 → 2,970 | 8,835 → 3,221 + 83 | 5,133 → 3,093 | 125,304 → 45,403 + 43 | 24,992 → 7,387 |
| events, FULL, record in the middle | 5,525 → 2,141 + 11 | 4,364 → 2,972 | 166,331 → 69,997 + 85 | 5,133 → 3,144 | 445,848 → 272,853 + 85 | 24,992 → 7,389 |
| events, FULL, record deleted | 17,557 → 1,600 + 13 | 4,369 → 2,951 | 610,576 → 63,277 + 109 | 28,379 → 6,256 | 152,512 → 31,600 + 288 | 27,256 → 7,616 |
| events, FULL, field renamed | 2,071 → 819 + 3 | 4,424 → 3,013 | 151,469 → 63,123 + 72 | 27,539 → 6,320 | 149,400 → 111,472 + 64 | 46,923 → 17,981 |
| events, FULL, field added | 5,057 → 2,077 + 75 | 4,602 → 3,249 | 158,133 → 73,608 + 171 | 4,435 → 3,075 | 235,491 → 228,877 + 147 | 6,061 → 3,437 |
| events, INCREMENTAL, number | 303 → 57 + 3 | 3,365 → 1,888 | 64,216 → 25,693 + 75 | 24,981 → 6,824 | 70,587 → 45,875 + 75 | 35,517 → 17,824 |
| events, INCREMENTAL, text | 330 → 73 + 3 | 3,365 → 1,888 | 65,760 → 26,115 + 88 | 24,968 → 6,824 | 73,216 → 46,496 + 88 | 32,552 → 17,821 |
| events, INCREMENTAL, other size | 312 → 65 + 3 | 3,365 → 1,888 | 66,499 → 25,952 + 75 | 24,981 → 6,824 | 76,000 → 65,195 + 75 | 35,517 → 17,845 |
| events, INCREMENTAL, other type | 1,278 → 475 + 4 | 4,781 → 3,090 | 242,493 → 33,616 + 99 | 26,056 → 7,840 | 333,328 → 155,811 + 181 | 21,501 → 11,765 |
| events, INCREMENTAL, record at the end | 2,513 → 911 + 13 | 4,468 → 3,037 | 6,421 → 2,152 + 11 | 5,176 → 3,104 | 123,099 → 44,405 + 11 | 25,021 → 7,395 |
| events, INCREMENTAL, record in the middle | 2,851 → 1,032 + 13 | 4,532 → 3,059 | 76,368 → 31,072 + 139 | 6,557 → 3,512 | 246,635 → 128,851 + 141 | 27,328 → 8,240 |
| events, INCREMENTAL, record deleted | 5,005 → 538 + 17 | 4,510 → 3,046 | 211,536 → 26,696 + 163 | 26,715 → 7,901 | 25,496 → 11,376 + 104 | 26,040 → 8,328 |
| events, INCREMENTAL, field renamed | 303 → 57 + 3 | 4,537 → 3,083 | 66,368 → 25,480 + 77 | 25,997 → 7,888 | 76,168 → 46,253 + 80 | 36,541 → 18,893 |
| events, INCREMENTAL, field added | 2,447 → 987 + 74 | 4,746 → 3,313 | 73,749 → 35,061 + 200 | 5,749 → 3,349 | 145,480 → 143,904 + 29 | 7,469 → 3,915 |
| events, DIFFERENTIAL, number | 879 → 313 + 7 | 3,317 → 1,865 | 64,432 → 24,517 + 59 | 23,008 → 5,485 | 70,640 → 45,197 + 59 | 33,397 → 16,589 |
| events, DIFFERENTIAL, text | 897 → 322 + 12 | 3,318 → 1,865 | 65,853 → 24,989 + 75 | 23,008 → 5,485 | 73,243 → 45,803 + 75 | 32,011 → 16,592 |
| events, DIFFERENTIAL, other size | 889 → 318 + 7 | 3,317 → 1,865 | 66,133 → 24,808 + 59 | 23,008 → 5,485 | 76,840 → 64,552 + 59 | 33,397 → 16,611 |
| events, DIFFERENTIAL, other type | 3,859 → 531 + 15 | 4,386 → 2,741 | 240,645 → 31,211 + 85 | 24,013 → 6,453 | 328,693 → 154,845 + 91 | 21,355 → 13,747 |
| events, DIFFERENTIAL, record at the end | 1,775 → 573 + 13 | 4,254 → 2,869 | 6,760 → 2,347 + 53 | 5,125 → 3,061 | 123,629 → 44,651 + 53 | 24,973 → 7,352 |
| events, DIFFERENTIAL, record in the middle | 2,667 → 915 + 13 | 4,293 → 2,884 | 75,045 → 29,448 + 96 | 5,672 → 3,235 | 282,384 → 154,288 + 96 | 25,987 → 7,752 |
| events, DIFFERENTIAL, record deleted | 6,445 → 658 + 17 | 4,325 → 2,885 | 217,776 → 25,704 + 112 | 24,509 → 6,539 | 25,496 → 11,368 + 104 | 26,216 → 8,480 |
| events, DIFFERENTIAL, field renamed | 890 → 310 + 7 | 4,178 → 2,751 | 65,979 → 24,331 + 61 | 23,963 → 6,488 | 76,072 → 45,608 + 64 | 34,360 → 17,597 |
| events, DIFFERENTIAL, field added | 2,331 → 875 + 74 | 4,256 → 2,865 | 71,995 → 32,016 + 165 | 4,821 → 3,040 | 139,744 → 136,237 + 29 | 6,515 → 3,520 |
| events, SLIDING, number | 303 → 57 + 3 | 3,365 → 1,888 | 68,877 → 25,192 + 59 | 23,971 → 6,731 | 73,501 → 45,032 + 59 | 30,160 → 17,640 |
| events, SLIDING, text | 330 → 73 + 3 | 3,365 → 1,888 | 69,005 → 25,627 + 75 | 23,976 → 6,731 | 74,901 → 45,629 + 75 | 27,712 → 17,637 |
| events, SLIDING, other size | 312 → 65 + 3 | 3,365 → 1,888 | 69,957 → 25,509 + 59 | 23,971 → 6,731 | 79,739 → 62,629 + 59 | 30,160 → 17,661 |
| events, SLIDING, other type | 921 → 280 + 4 | 4,447 → 2,773 | 237,507 → 30,528 + 85 | 24,853 → 7,571 | 183,011 → 147,173 + 109 | 21,264 → 11,528 |
| events, SLIDING, record at the end | 1,793 → 597 + 13 | 4,303 → 2,909 | 6,421 → 2,152 + 11 | 5,107 → 3,035 | 123,099 → 44,405 + 11 | 24,952 → 7,331 |
| events, SLIDING, record in the middle | 2,065 → 664 + 13 | 4,367 → 2,931 | 74,827 → 29,443 + 96 | 6,488 → 3,445 | 245,579 → 126,965 + 96 | 27,259 → 8,176 |
| events, SLIDING, record deleted | 1,106 → 415 + 17 | 4,389 → 2,927 | 210,984 → 25,808 + 112 | 25,256 → 7,749 | 25,496 → 11,376 + 104 | 26,040 → 8,328 |
| events, SLIDING, field renamed | 303 → 57 + 3 | 4,211 → 2,756 | 69,109 → 25,005 + 61 | 24,781 → 7,587 | 78,621 → 45,429 + 80 | 30,989 → 18,515 |
| events, SLIDING, field added | 1,758 → 621 + 73 | 4,303 → 2,874 | 73,739 → 31,008 + 168 | 5,541 → 3,144 | 135,245 → 132,123 + 160 | 7,272 → 3,715 |
| orders, FULL, number | 6,987 → 3,320 + 17 | 4,078 → 2,361 | 662,688 → 323,517 + 21 | 35,869 → 6,435 | 671,571 → 355,053 + 27 | 94,797 → 20,531 |
| orders, FULL, text | 6,987 → 3,321 + 29 | 4,079 → 2,361 | 662,675 → 323,589 + 56 | 35,853 → 6,435 | 667,589 → 353,435 + 59 | 94,779 → 20,531 |
| orders, FULL, other size | 7,202 → 3,330 + 17 | 4,078 → 2,361 | 683,667 → 324,091 + 21 | 35,869 → 6,435 | 681,072 → 372,019 + 27 | 94,797 → 20,531 |
| orders, FULL, other type | 19,616 → 6,725 + 34 | 5,419 → 3,438 | 1,274,157 → 331,752 + 67 | 37,171 → 7,515 | 1,295,485 → 454,251 + 141 | 59,400 → 16,261 |
| orders, FULL, record at the end | 10,105 → 4,511 + 50 | 5,143 → 3,434 | 33,173 → 15,520 + 112 | 6,251 → 3,672 | 560,755 → 268,099 + 77 | 32,701 → 9,347 |
| orders, FULL, record in the middle | 16,005 → 7,365 + 42 | 5,143 → 3,434 | 693,616 → 341,725 + 115 | 6,251 → 3,672 | 1,789,531 → 1,036,144 + 101 | 32,701 → 9,408 |
| orders, FULL, record deleted | 25,301 → 6,287 + 47 | 5,121 → 3,401 | 1,195,016 → 310,677 + 128 | 39,955 → 7,504 | 295,328 → 77,136 + 432 | 51,744 → 8,560 |
| orders, FULL, field renamed | 7,008 → 3,326 + 17 | 5,179 → 3,460 | 666,640 → 324,056 + 21 | 36,936 → 7,531 | 677,445 → 355,531 + 43 | 95,875 → 21,632 |
| orders, FULL, field added | 19,746 → 9,840 + 85 | 5,395 → 3,699 | 675,099 → 334,003 + 93 | 5,293 → 3,549 | 763,547 → 510,608 + 83 | 6,941 → 3,891 |
| orders, INCREMENTAL, number | 309 → 65 + 3 | 4,197 → 2,415 | 242,515 → 113,552 + 48 | 33,800 → 8,795 | 263,221 → 131,339 + 56 | 57,853 → 21,275 |
| orders, INCREMENTAL, text | 329 → 65 + 3 | 4,197 → 2,415 | 244,363 → 114,144 + 83 | 33,784 → 8,795 | 278,144 → 151,080 + 85 | 57,784 → 21,443 |
| orders, INCREMENTAL, other size | 312 → 65 + 3 | 4,197 → 2,415 | 249,784 → 113,739 + 48 | 33,800 → 8,795 | 267,224 → 146,720 + 56 | 57,853 → 21,291 |
| orders, INCREMENTAL, other type | 5,581 → 2,949 + 18 | 5,565 → 3,536 | 453,416 → 121,808 + 104 | 34,981 → 9,792 | 584,805 → 268,293 + 125 | 27,200 → 13,613 |
| orders, INCREMENTAL, record at the end | 5,658 → 2,383 + 53 | 5,281 → 3,502 | 25,717 → 11,821 + 40 | 6,291 → 3,680 | 552,547 → 264,067 + 24 | 32,741 → 9,379 |
| orders, INCREMENTAL, record in the middle | 5,349 → 2,204 + 20 | 5,345 → 3,523 | 267,029 → 129,779 + 133 | 8,136 → 4,299 | 861,043 → 482,589 + 133 | 35,837 → 10,571 |
| orders, INCREMENTAL, record deleted | 6,973 → 1,760 + 25 | 5,263 → 3,484 | 406,144 → 109,040 + 160 | 36,723 → 9,835 | 42,984 → 19,792 + 192 | 34,016 → 9,968 |
| orders, INCREMENTAL, field renamed | 307 → 65 + 3 | 5,297 → 3,525 | 244,059 → 113,725 + 48 | 34,771 → 9,808 | 272,437 → 131,997 + 59 | 58,832 → 22,301 |
| orders, INCREMENTAL, field added | 9,225 → 4,718 + 79 | 5,541 → 3,765 | 250,701 → 122,475 + 93 | 7,099 → 4,069 | 347,995 → 265,923 + 131 | 8,808 → 4,573 |
| orders, DIFFERENTIAL, number | 2,531 → 1,145 + 15 | 4,150 → 2,398 | 241,683 → 112,176 + 35 | 30,581 → 7,083 | 263,288 → 130,509 + 40 | 55,864 → 19,672 |
| orders, DIFFERENTIAL, text | 2,546 → 1,145 + 27 | 4,151 → 2,398 | 243,608 → 112,771 + 69 | 30,589 → 7,083 | 278,469 → 150,339 + 72 | 56,563 → 19,765 |
| orders, DIFFERENTIAL, other size | 2,607 → 1,149 + 15 | 4,150 → 2,398 | 249,029 → 112,437 + 35 | 30,581 → 7,083 | 268,512 → 145,835 + 40 | 55,864 → 19,691 |
| orders, DIFFERENTIAL, other type | 7,004 → 2,349 + 31 | 5,192 → 3,241 | 452,773 → 119,731 + 91 | 31,717 → 8,032 | 577,093 → 267,120 + 99 | 43,603 → 16,245 |
| orders, DIFFERENTIAL, record at the end | 4,147 → 1,687 + 49 | 5,075 → 3,359 | 25,989 → 11,947 + 59 | 6,235 → 3,635 | 552,960 → 264,251 + 43 | 32,685 → 9,323 |
| orders, DIFFERENTIAL, record in the middle | 6,644 → 2,863 + 29 | 5,107 → 3,376 | 266,261 → 127,869 + 109 | 6,968 → 3,907 | 1,033,061 → 585,016 + 120 | 34,040 → 9,891 |
| orders, DIFFERENTIAL, record deleted | 9,145 → 2,291 + 39 | 5,095 → 3,355 | 417,248 → 110,232 + 147 | 32,856 → 8,083 | 42,984 → 19,784 + 192 | 34,360 → 10,088 |
| orders, DIFFERENTIAL, field renamed | 2,539 → 1,147 + 15 | 4,973 → 3,241 | 243,040 → 112,352 + 35 | 31,480 → 8,032 | 272,651 → 131,128 + 43 | 56,771 → 20,627 |
| orders, DIFFERENTIAL, field added | 7,356 → 3,525 + 78 | 5,065 → 3,365 | 249,704 → 120,024 + 104 | 5,899 → 3,651 | 341,965 → 256,611 + 101 | 7,581 → 4,077 |
| orders, SLIDING, number | 309 → 65 + 3 | 4,197 → 2,415 | 245,277 → 112,520 + 35 | 31,776 → 8,701 | 268,288 → 129,792 + 40 | 52,776 → 21,141 |
| orders, SLIDING, text | 329 → 65 + 3 | 4,197 → 2,415 | 246,853 → 112,216 + 69 | 31,771 → 8,701 | 282,477 → 147,280 + 72 | 52,736 → 21,269 |
| orders, SLIDING, other size | 312 → 65 + 3 | 4,197 → 2,415 | 252,120 → 112,835 + 35 | 31,776 → 8,701 | 273,349 → 143,669 + 40 | 52,776 → 21,157 |
| orders, SLIDING, other type | 2,639 → 1,264 + 18 | 5,257 → 3,269 | 447,837 → 116,827 + 91 | 32,800 → 9,555 | 406,160 → 256,624 + 117 | 26,675 → 13,416 |
| orders, SLIDING, record at the end | 4,123 → 1,671 + 52 | 5,151 → 3,399 | 25,717 → 11,821 + 40 | 6,229 → 3,624 | 552,547 → 264,067 + 24 | 32,680 → 9,317 |
| orders, SLIDING, record in the middle | 3,831 → 1,487 + 24 | 5,215 → 3,421 | 265,277 → 126,291 + 120 | 8,075 → 4,243 | 860,784 → 475,931 + 120 | 35,776 → 10,509 |
| orders, SLIDING, record deleted | 2,733 → 1,218 + 25 | 5,158 → 3,388 | 402,115 → 105,011 + 147 | 33,499 → 9,661 | 42,984 → 19,792 + 192 | 34,016 → 9,968 |
| orders, SLIDING, field renamed | 307 → 65 + 3 | 5,024 → 3,253 | 246,000 → 112,723 + 35 | 32,568 → 9,539 | 276,731 → 130,464 + 59 | 53,589 → 22,003 |
| orders, SLIDING, field added | 5,121 → 2,413 + 75 | 5,118 → 3,374 | 250,720 → 117,981 + 107 | 6,925 → 3,893 | 331,800 → 244,493 + 117 | 8,635 → 4,397 |
| ClickBench, FULL, number | 3,992 → 2,519 + 199 | 19,453 → 11,817 | 823,813 → 563,771 + 8,451 | 79,869 → 18,936 | 2,119,477 → 1,533,893 + 13,939 | 181,093 → 40,504 |
| ClickBench, FULL, text | 4,001 → 2,667 + 233 | 19,453 → 11,817 | 828,021 → 612,053 + 8,304 | 79,877 → 18,947 | 2,119,120 → 1,531,544 + 13,501 | 181,093 → 40,504 |
| ClickBench, FULL, other size | 3,990 → 2,519 + 199 | 19,453 → 11,817 | 823,013 → 563,768 + 8,451 | 79,869 → 18,936 | 2,075,016 → 1,492,616 + 13,939 | 181,093 → 40,504 |
| ClickBench, FULL, other type | 17,373 → 5,199 + 335 | 25,589 → 17,726 | 2,788,304 → 575,325 + 10,091 | 86,027 → 24,856 | 7,060,981 → 1,628,581 + 14,525 | 81,517 → 27,907 |
| ClickBench, FULL, record at the end | 9,004 → 4,571 + 275 | 25,352 → 17,708 | 135,931 → 109,253 + 1,283 | 32,571 → 19,240 | 2,122,141 → 1,416,216 + 7,984 | 195,531 → 49,875 |
| ClickBench, FULL, record in the middle | 12,635 → 6,885 + 431 | 25,352 → 17,704 | 1,057,224 → 734,152 + 12,024 | 32,571 → 19,493 | 5,646,485 → 3,947,635 + 24,488 | 195,531 → 50,099 |
| ClickBench, FULL, record deleted | 24,408 → 5,023 + 426 | 25,337 → 17,684 | 3,040,285 → 665,165 + 19,864 | 93,123 → 25,461 | 120,216 → 23,896 + 176 | 173,304 → 28,072 |
| ClickBench, FULL, field renamed | 4,019 → 2,520 + 199 | 25,353 → 17,729 | 830,829 → 564,597 + 8,453 | 85,685 → 24,848 | 2,119,936 → 1,533,891 + 13,968 | 186,875 → 46,387 |
| ClickBench, FULL, field added | 11,527 → 6,738 + 687 | 25,556 → 17,963 | 928,995 → 630,571 + 18,328 | 25,477 → 17,843 | 2,187,952 → 1,630,280 + 29,203 | 27,104 → 18,485 |
| ClickBench, INCREMENTAL, number | 313 → 65 + 3 | 19,581 → 11,901 | 64,051 → 13,672 + 277 | 73,704 → 24,301 | 877,512 → 570,968 + 12,891 | 176,005 → 55,341 |
| ClickBench, INCREMENTAL, text | 462 → 207 + 3 | 19,581 → 11,901 | 106,405 → 55,445 + 667 | 73,704 → 24,592 | 1,091,187 → 850,965 + 13,869 | 176,005 → 55,403 |
| ClickBench, INCREMENTAL, other size | 313 → 65 + 3 | 19,581 → 11,901 | 63,573 → 13,672 + 277 | 73,704 → 24,301 | 827,933 → 529,563 + 12,891 | 176,005 → 55,272 |
| ClickBench, INCREMENTAL, other type | 3,556 → 2,349 + 5 | 25,364 → 17,450 | 75,883 → 25,613 + 672 | 78,213 → 28,661 | 2,565,075 → 718,531 + 15,605 | 83,072 → 34,139 |
| ClickBench, INCREMENTAL, record at the end | 6,327 → 3,267 + 331 | 25,333 → 17,627 | 130,477 → 105,453 + 1,165 | 32,008 → 18,672 | 2,117,891 → 1,413,331 + 7,592 | 194,960 → 49,301 |
| ClickBench, INCREMENTAL, record in the middle | 6,616 → 3,206 + 167 | 25,405 → 17,657 | 191,976 → 125,547 + 1,560 | 37,285 → 20,773 | 3,012,352 → 2,044,099 + 28,248 | 211,493 → 55,584 |
| ClickBench, INCREMENTAL, record deleted | 6,008 → 869 + 191 | 25,349 → 17,644 | 67,715 → 25,485 + 1,152 | 88,272 → 30,960 | 120,216 → 29,064 + 176 | 185,760 → 37,584 |
| ClickBench, INCREMENTAL, field renamed | 316 → 65 + 3 | 25,095 → 17,439 | 64,795 → 13,675 + 277 | 77,880 → 28,589 | 878,336 → 570,968 + 12,901 | 180,165 → 59,619 |
| ClickBench, INCREMENTAL, field added | 5,555 → 3,136 + 235 | 25,335 → 17,661 | 77,491 → 23,733 + 704 | 29,160 → 18,045 | 891,139 → 672,640 + 26,675 | 35,904 → 20,696 |
| ClickBench, DIFFERENTIAL, number | 1,415 → 777 + 79 | 19,535 → 11,869 | 317,232 → 197,395 + 4,043 | 74,760 → 21,923 | 877,509 → 566,688 + 12,635 | 162,861 → 46,672 |
| ClickBench, DIFFERENTIAL, text | 1,520 → 921 + 80 | 19,535 → 11,869 | 346,816 → 243,523 + 3,781 | 74,749 → 22,043 | 1,091,195 → 846,651 + 13,229 | 162,867 → 46,733 |
| ClickBench, DIFFERENTIAL, other size | 1,413 → 777 + 79 | 19,535 → 11,869 | 316,621 → 197,395 + 4,043 | 74,760 → 21,923 | 833,219 → 525,448 + 12,635 | 162,861 → 46,603 |
| ClickBench, DIFFERENTIAL, other type | 6,046 → 1,747 + 176 | 22,680 → 14,823 | 976,912 → 207,896 + 5,115 | 79,195 → 26,224 | 2,565,067 → 714,224 + 14,531 | 76,760 → 31,787 |
| ClickBench, DIFFERENTIAL, record at the end | 4,892 → 2,353 + 335 | 24,228 → 16,584 | 130,885 → 105,811 + 1,560 | 31,947 → 18,616 | 2,118,211 → 1,413,608 + 7,984 | 194,893 → 49,248 |
| ClickBench, DIFFERENTIAL, record in the middle | 6,588 → 3,217 + 338 | 24,263 → 16,598 | 478,755 → 327,437 + 6,643 | 34,701 → 19,787 | 3,668,101 → 2,514,555 + 27,357 | 201,088 → 51,445 |
| ClickBench, DIFFERENTIAL, record deleted | 9,245 → 1,536 + 290 | 24,272 → 16,597 | 1,069,800 → 237,429 + 8,536 | 88,192 → 28,128 | 120,216 → 29,056 + 176 | 185,728 → 37,560 |
| ClickBench, DIFFERENTIAL, field renamed | 1,426 → 778 + 79 | 22,461 → 14,824 | 320,288 → 197,715 + 4,043 | 78,869 → 26,144 | 878,336 → 566,688 + 12,656 | 166,965 → 50,888 |
| ClickBench, DIFFERENTIAL, field added | 4,623 → 2,481 + 430 | 22,545 → 14,929 | 358,467 → 224,555 + 12,637 | 26,541 → 17,144 | 890,349 → 667,019 + 26,675 | 29,592 → 18,352 |
| ClickBench, SLIDING, number | 313 → 65 + 3 | 19,581 → 11,901 | 62,933 → 13,203 + 13 | 73,672 → 24,301 | 877,512 → 570,968 + 12,635 | 176,005 → 55,341 |
| ClickBench, SLIDING, text | 462 → 207 + 3 | 19,581 → 11,901 | 105,299 → 54,973 + 13 | 73,672 → 24,592 | 1,091,187 → 850,965 + 13,229 | 176,005 → 55,403 |
| ClickBench, SLIDING, other size | 313 → 65 + 3 | 19,581 → 11,901 | 62,461 → 13,203 + 13 | 73,672 → 24,301 | 827,923 → 529,563 + 12,635 | 176,005 → 55,272 |
| ClickBench, SLIDING, other type | 1,819 → 1,049 + 5 | 22,365 → 14,479 | 71,171 → 24,392 + 19 | 76,477 → 26,957 | 939,549 → 717,485 + 13,067 | 81,376 → 32,445 |
| ClickBench, SLIDING, record at the end | 4,751 → 2,069 + 269 | 24,150 → 16,477 | 130,477 → 105,456 + 1,181 | 31,349 → 18,016 | 2,117,893 → 1,413,333 + 7,592 | 194,301 → 48,648 |
| ClickBench, SLIDING, record in the middle | 4,666 → 1,907 + 167 | 24,221 → 16,507 | 191,952 → 125,533 + 2,192 | 36,627 → 20,117 | 3,012,080 → 2,043,901 + 28,248 | 210,835 → 54,931 |
| ClickBench, SLIDING, record deleted | 1,555 → 805 + 191 | 24,198 → 16,495 | 65,371 → 26,099 + 61 | 87,587 → 30,304 | 120,216 → 29,064 + 176 | 185,760 → 37,584 |
| ClickBench, SLIDING, field renamed | 316 → 65 + 3 | 22,120 → 14,467 | 63,669 → 13,203 + 13 | 76,131 → 26,872 | 878,336 → 570,968 + 12,656 | 178,483 → 57,939 |
| ClickBench, SLIDING, field added | 3,242 → 1,583 + 234 | 22,221 → 14,567 | 76,787 → 22,947 + 707 | 27,432 → 16,315 | 888,941 → 657,037 + 27,331 | 34,192 → 18,981 |
| JSONBench, FULL, number | 15,210 → 8,286 + 22 | 4,090 → 2,392 | 1,446,307 → 809,416 + 1,688 | 35,829 → 6,464 | 1,451,947 → 862,360 + 5,699 | 84,277 → 20,456 |
| JSONBench, FULL, text | 15,209 → 8,289 + 22 | 4,089 → 2,392 | 1,446,440 → 809,877 + 1,763 | 35,837 → 6,464 | 1,449,512 → 863,120 + 6,005 | 84,221 → 20,453 |
| JSONBench, FULL, other size | 15,459 → 8,572 + 22 | 4,090 → 2,392 | 1,468,664 → 835,912 + 1,688 | 35,829 → 6,464 | 1,452,165 → 884,477 + 5,699 | 84,277 → 20,456 |
| JSONBench, FULL, other type | 45,707 → 14,887 + 42 | 10,341 → 8,285 | 3,192,552 → 818,976 + 1,603 | 42,019 → 12,371 | 3,197,392 → 971,155 + 5,419 | 55,829 → 21,037 |
| JSONBench, FULL, record at the end | 30,768 → 15,919 + 31 | 10,073 → 8,263 | 82,008 → 44,709 + 112 | 11,125 → 8,493 | 1,231,725 → 682,461 + 3,027 | 37,616 → 14,291 |
| JSONBench, FULL, record in the middle | 43,353 → 22,855 + 39 | 10,073 → 8,262 | 1,521,651 → 849,984 + 2,437 | 11,125 → 8,523 | 3,911,488 → 2,283,043 + 9,248 | 37,616 → 14,405 |
| JSONBench, FULL, record deleted | 65,585 → 16,120 + 71 | 10,049 → 8,248 | 2,993,640 → 762,093 + 2,779 | 44,427 → 12,355 | 629,752 → 176,400 + 6,528 | 53,888 → 12,328 |
| JSONBench, FULL, field renamed | 15,250 → 8,294 + 22 | 10,093 → 8,296 | 1,452,643 → 810,376 + 1,691 | 41,771 → 12,365 | 1,464,037 → 863,536 + 5,704 | 90,216 → 26,352 |
| JSONBench, FULL, field added | 42,863 → 23,055 + 103 | 10,299 → 8,523 | 1,460,744 → 823,701 + 1,373 | 10,195 → 8,387 | 1,551,589 → 1,041,099 + 4,733 | 11,848 → 8,757 |
| JSONBench, INCREMENTAL, number | 312 → 65 + 3 | 4,206 → 2,453 | 504,136 → 276,051 + 1,501 | 33,765 → 8,808 | 527,917 → 304,549 + 5,859 | 53,835 → 21,291 |
| JSONBench, INCREMENTAL, text | 358 → 89 + 3 | 4,206 → 2,453 | 508,752 → 278,339 + 1,557 | 33,771 → 8,808 | 603,440 → 343,291 + 6,171 | 53,853 → 21,475 |
| JSONBench, INCREMENTAL, other size | 311 → 65 + 3 | 4,206 → 2,453 | 511,059 → 284,867 + 1,501 | 33,765 → 8,808 | 524,595 → 313,437 + 5,859 | 53,835 → 21,328 |
| JSONBench, INCREMENTAL, other type | 10,717 → 5,645 + 16 | 10,086 → 8,000 | 1,103,893 → 287,323 + 1,576 | 38,232 → 13,064 | 1,378,053 → 467,936 + 5,773 | 30,405 → 16,904 |
| JSONBench, INCREMENTAL, record at the end | 19,063 → 9,785 + 25 | 9,815 → 7,965 | 56,475 → 30,891 + 112 | 10,296 → 7,667 | 1,212,816 → 672,432 + 3,027 | 37,267 → 13,907 |
| JSONBench, INCREMENTAL, record in the middle | 19,341 → 9,862 + 29 | 9,879 → 7,991 | 559,227 → 308,157 + 2,608 | 12,144 → 8,317 | 1,783,944 → 1,014,080 + 9,579 | 40,363 → 15,139 |
| JSONBench, INCREMENTAL, record deleted | 18,197 → 4,460 + 26 | 9,827 → 7,985 | 985,925 → 253,589 + 2,835 | 40,536 → 13,829 | 41,888 → 19,264 + 288 | 36,888 → 12,728 |
| JSONBench, INCREMENTAL, field renamed | 312 → 65 + 3 | 9,808 → 7,983 | 506,880 → 276,365 + 1,501 | 38,005 → 13,064 | 539,608 → 305,619 + 5,867 | 58,072 → 25,544 |
| JSONBench, INCREMENTAL, field added | 19,095 → 10,104 + 95 | 10,046 → 8,197 | 513,320 → 286,501 + 1,357 | 10,405 → 7,317 | 607,413 → 440,312 + 5,059 | 12,117 → 7,813 |
| JSONBench, DIFFERENTIAL, number | 5,595 → 2,965 + 25 | 4,161 → 2,429 | 503,563 → 274,456 + 1,125 | 30,613 → 7,096 | 527,960 → 303,685 + 5,696 | 53,037 → 19,720 |
| JSONBench, DIFFERENTIAL, text | 5,625 → 2,981 + 25 | 4,160 → 2,429 | 508,115 → 276,728 + 1,168 | 30,608 → 7,096 | 603,597 → 342,440 + 6,003 | 52,976 → 19,795 |
| JSONBench, DIFFERENTIAL, other size | 5,678 → 3,059 + 25 | 4,161 → 2,429 | 510,763 → 283,277 + 1,125 | 30,613 → 7,096 | 526,003 → 312,565 + 5,696 | 53,037 → 19,739 |
| JSONBench, DIFFERENTIAL, other type | 16,295 → 5,254 + 41 | 7,314 → 5,339 | 1,102,907 → 285,011 + 1,176 | 35,035 → 11,309 | 1,330,979 → 468,147 + 5,552 | 41,445 → 19,485 |
| JSONBench, DIFFERENTIAL, record at the end | 11,707 → 5,947 + 31 | 7,325 → 5,584 | 61,491 → 33,880 + 112 | 10,168 → 7,536 | 1,214,635 → 673,339 + 3,027 | 37,299 → 13,923 |
| JSONBench, DIFFERENTIAL, record in the middle | 15,948 → 8,252 + 29 | 7,365 → 5,601 | 562,523 → 308,936 + 2,029 | 10,899 → 7,845 | 2,178,213 → 1,249,467 + 9,213 | 38,653 → 14,576 |
| JSONBench, DIFFERENTIAL, record deleted | 23,705 → 5,876 + 33 | 7,369 → 5,601 | 1,017,317 → 260,251 + 2,496 | 36,688 → 11,989 | 41,888 → 19,256 + 288 | 38,208 → 13,808 |
| JSONBench, DIFFERENTIAL, field renamed | 5,611 → 2,967 + 25 | 7,091 → 5,335 | 505,859 → 274,787 + 1,128 | 34,792 → 11,288 | 539,365 → 304,747 + 5,701 | 57,219 → 23,941 |
| JSONBench, DIFFERENTIAL, field added | 15,661 → 8,247 + 95 | 7,173 → 5,447 | 511,733 → 282,896 + 989 | 9,208 → 6,909 | 600,896 → 430,944 + 4,824 | 10,891 → 7,328 |
| JSONBench, SLIDING, number | 312 → 65 + 3 | 4,206 → 2,453 | 508,072 → 275,165 + 1,413 | 31,792 → 8,701 | 536,309 → 302,813 + 5,696 | 50,016 → 21,189 |
| JSONBench, SLIDING, text | 358 → 89 + 3 | 4,206 → 2,453 | 509,003 → 275,925 + 1,469 | 31,795 → 8,701 | 603,293 → 337,819 + 6,003 | 50,051 → 21,376 |
| JSONBench, SLIDING, other size | 311 → 65 + 3 | 4,206 → 2,453 | 514,933 → 283,411 + 1,413 | 31,792 → 8,701 | 534,504 → 310,565 + 5,696 | 50,016 → 21,165 |
| JSONBench, SLIDING, other type | 4,752 → 2,357 + 16 | 6,977 → 4,981 | 1,092,013 → 282,125 + 1,440 | 34,499 → 11,237 | 831,667 → 452,941 + 5,573 | 28,408 → 15,128 |
| JSONBench, SLIDING, record at the end | 10,505 → 5,385 + 25 | 6,996 → 5,230 | 56,475 → 30,891 + 112 | 9,053 → 6,435 | 1,212,816 → 672,432 + 3,027 | 36,899 → 13,523 |
| JSONBench, SLIDING, record in the middle | 10,591 → 5,373 + 29 | 7,060 → 5,257 | 557,853 → 305,984 + 2,533 | 10,901 → 7,085 | 1,784,365 → 1,011,720 + 9,419 | 39,995 → 14,755 |
| JSONBench, SLIDING, record deleted | 5,863 → 3,025 + 26 | 7,048 → 5,253 | 982,869 → 252,259 + 2,835 | 36,227 → 12,472 | 41,888 → 19,264 + 288 | 36,888 → 12,728 |
| JSONBench, SLIDING, field renamed | 312 → 65 + 3 | 6,731 → 4,963 | 509,717 → 275,499 + 1,413 | 34,256 → 11,213 | 545,941 → 303,896 + 5,717 | 52,499 → 23,728 |
| JSONBench, SLIDING, field added | 10,365 → 5,339 + 94 | 6,828 → 5,068 | 514,720 → 282,456 + 1,229 | 8,632 → 5,573 | 593,131 → 417,603 + 4,779 | 10,341 → 6,072 |
