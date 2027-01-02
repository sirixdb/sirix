# The row form: every read, axis, commit and load against main

This is the table for the timing on a quiet machine ([Timing it](ROW_FORM_BUILD.md#timing-it)): what each operation costs in counts, so that a time which
disagrees with its count can be looked at first. Counted on 1 January for the joined state: page kinds 22 and 23 on top of the joined format, the storage base and the joined repairs.

- **Main** is `aa29328a9`. This branch was counted at `085304aa6`; the merges behind it changed caches after a truncation, the flush of a writer, XML, the check of a commit that is tried again and the refusal of updates that came too late, and none of the code that is counted here. The cold reads of all 60 queries were counted again at `f71ee4032`, and those of Supply History 1 once more at `465ed3888`, with the leaf limit of pull request 1740, five chunks; there each query ran in a process of its own too, with the same pages. At `d3988b29e`, the last state of everything that is joined, all 60 were read once more: the same pages in every query.
- **Rows** is this branch with row pages, **slotted** this branch with pages that keep their slots.
- A cell is instructions / L1 data misses for one operation, in compiled code (callgrind; the first cache for data has 48 KB in 12 ways). Below 1.00 is cheaper than main.
- 441 of the 442 ratios of reads and axes are below 1.00. The one above is `time` on the page that the cursor holds.
- Each operation ran 600 times 2,048 reads before its count, an axis 12 times over a store or 300 times over a page (1,200 in a write transaction on ClickBench), and the opening of a page 300 times. With too few rounds a part still runs in code of the first compiler: `links` on a slotted page had 1.63 of main after 60 rounds and has 0.91 after 600.
  Axes of a whole store change by 2 to 3 % with five times as many rounds.
- The queries of ClickBench, JSONBench and Supply History 1 stand in [Scans](ROW_FORM_BUILD.md#scans), their cold page reads [below](#cold-reads).

## What is dearer than on main

| Operation | Main | This branch | |
|---|---:|---:|---|
| Load of records that share no shape, a page, top compiler | 15.94 M | 16.22 M | +1.8 %. Whether a record shares its shape can only be known from its fields; the writer looks at the first 64 of a page (it was 256, and +4.4 % counted the same way) |
| Load of GitHub events, a page, top compiler | 18.69 M | 18.91 M | +1.2 %, counted on 31 December with the look at 256 |
| ClickBench Q36 warm, 300 runs before | 4.01, 4.14 and 4.19 M | 4.14 to 4.35 M | 0 to +4 %, four processes of this branch and three of main. 59,000 instructions ask the path summary whether a field lies below an array (QRY-208, rule 10), which main does not ask; 30,000 read the records of rows that no lane decides |
| `time` of the record that the cursor holds | 719 | 789 | +70 instructions: a time is stored as a number, and its 20 characters are made when it is read; main copies them. In the order of the keys it is at 0.94, at a random key at 0.6 |
| Bytes of a cold query, ClickBench and JSONBench | | | +70 to 100 kB for each query, for the newest page of the shape table |
| L1 data misses of a load, one count | 115 to 167 k | 141 to 174 k | 1 to 22 % more. Single counts do not repeat; see [What a commit costs](ROW_FORM_BUILD.md#what-a-commit-costs) |

Not dearer any more:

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

### Reads on the page that the cursor holds

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| `move` | 337 / 0.00 | 173 / 0.00 | 246 / 0.00 | 0.51 | 0.73 |
| `move:OBJECT` | 240 / 0.00 | 158 / 0.00 | 177 / 0.00 | 0.66 | 0.74 |
| `move:OBJECT_NAMED_BOOLEAN` | 239 / 0.00 | 158 / 0.00 | 177 / 0.00 | 0.66 | 0.74 |
| `move:OBJECT_NAMED_NUMBER` | 375 / 0.00 | 165 / 0.00 | 254 / 0.00 | 0.44 | 0.68 |
| `move:OBJECT_NAMED_STRING` | 406 / 0.00 | 166 / 0.00 | 288 / 0.00 | 0.41 | 0.71 |
| `move:OBJECT_NAMED_NULL` | 231 / 0.00 | 149 / 0.00 | 188 / 0.00 | 0.65 | 0.81 |
| `move:OBJECT_NAMED_OBJECT` | 241 / 0.00 | 158 / 0.00 | 178 / 0.00 | 0.66 | 0.74 |
| `move:OBJECT_NAMED_ARRAY` | 240 / 0.00 | 158 / 0.00 | 179 / 0.00 | 0.66 | 0.74 |
| `move:STRING_VALUE` | 265 / 0.00 | 158 / 0.00 | 211 / 0.00 | 0.60 | 0.80 |
| `move:BOOLEAN_VALUE` | 239 / 0.00 | 158 / 0.00 | 177 / 0.00 | 0.66 | 0.74 |
| `move:NUMBER_VALUE` | 240 / 0.00 | 158 / 0.00 | 178 / 0.00 | 0.66 | 0.74 |
| `move:NULL_VALUE` | 240 / 0.00 | 158 / 0.00 | 197 / 0.00 | 0.66 | 0.82 |
| `links` | 1,212 / 0.00 | 559 / 0.00 | 1,092 / 0.00 | 0.46 | 0.90 |
| `name` | 600 / 0.00 | 222 / 0.00 | 492 / 0.00 | 0.37 | 0.82 |
| `text` | 715 / 1.36 | 573 / 0.95 | 604 / 1.38 | 0.80 | 0.85 |
| `time` | 715 / 1.60 | 785 / 1.09 | 605 / 1.61 | 1.10 | 0.85 |
| `number` | 501 / 0.08 | 299 / 0.00 | 360 / 0.10 | 0.60 | 0.72 |
| `fields` | 3,993 / 0.00 | 1,492 / 0.00 | 3,448 / 0.00 | 0.37 | 0.86 |
| `record` | 654 / 2.72 | 490 / 2.35 | 525 / 2.35 | 0.75 | 0.80 |
| `record-kept` | 1,158 / 2.87 | 911 / 2.52 | 1,035 / 2.52 | 0.79 | 0.89 |
| `record-previous` | 694 / 2.76 | 525 / 2.35 | 567 / 2.34 | 0.76 | 0.82 |
| `record-changed` | 695 / 2.75 | 524 / 2.36 | 566 / 2.34 | 0.75 | 0.81 |
| `record-name` | 747 / 2.82 | 466 / 2.46 | 619 / 2.46 | 0.62 | 0.83 |
| `record-text` | 864 / 3.34 | 745 / 2.98 | 738 / 2.97 | 0.86 | 0.85 |
| `record-time` | 868 / 3.46 | 795 / 3.09 | 741 / 3.09 | 0.92 | 0.85 |
| `record-number` | 785 / 2.84 | 600 / 2.46 | 657 / 2.47 | 0.76 | 0.84 |
| `record-boolean` | 598 / 2.46 | 563 / 2.08 | 471 / 2.10 | 0.94 | 0.79 |
| `record-children` | 642 / 3.25 | 498 / 2.84 | 513 / 2.84 | 0.78 | 0.80 |

### Reads of a whole page in the order of its keys

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| `move` | 341 / 0.10 | 123 / 0.00 | 250 / 0.03 | 0.36 | 0.73 |
| `move:OBJECT` | 296 / 0.00 | 151 / 0.00 | 217 / 0.00 | 0.51 | 0.73 |
| `move:OBJECT_NAMED_BOOLEAN` | 295 / 0.00 | 152 / 0.00 | 216 / 0.00 | 0.51 | 0.73 |
| `move:OBJECT_NAMED_NUMBER` | 418 / 0.00 | 137 / 0.00 | 283 / 0.00 | 0.33 | 0.68 |
| `move:OBJECT_NAMED_STRING` | 453 / 0.00 | 136 / 0.00 | 320 / 0.00 | 0.30 | 0.70 |
| `move:OBJECT_NAMED_NULL` | 295 / 0.00 | 151 / 0.00 | 239 / 0.00 | 0.51 | 0.81 |
| `move:OBJECT_NAMED_OBJECT` | 297 / 0.00 | 152 / 0.00 | 218 / 0.00 | 0.51 | 0.73 |
| `move:OBJECT_NAMED_ARRAY` | 296 / 0.00 | 151 / 0.00 | 217 / 0.00 | 0.51 | 0.73 |
| `move:STRING_VALUE` | 328 / 0.00 | 151 / 0.00 | 260 / 0.00 | 0.46 | 0.79 |
| `move:BOOLEAN_VALUE` | 295 / 0.00 | 149 / 0.00 | 216 / 0.00 | 0.51 | 0.73 |
| `move:NUMBER_VALUE` | 296 / 0.00 | 151 / 0.00 | 218 / 0.00 | 0.51 | 0.74 |
| `move:NULL_VALUE` | 295 / 0.00 | 150 / 0.00 | 241 / 0.00 | 0.51 | 0.82 |
| `links` | 1,220 / 0.55 | 497 / 0.00 | 1,125 / 0.53 | 0.41 | 0.92 |
| `name` | 690 / 0.01 | 212 / 0.00 | 554 / 0.00 | 0.31 | 0.80 |
| `text` | 835 / 1.50 | 566 / 0.95 | 700 / 1.48 | 0.68 | 0.84 |
| `time` | 836 / 1.74 | 782 / 1.07 | 700 / 1.72 | 0.94 | 0.84 |
| `number` | 552 / 0.25 | 267 / 0.00 | 398 / 0.23 | 0.48 | 0.72 |
| `fields` | 3,989 / 0.33 | 1,663 / 0.00 | 3,240 / 0.38 | 0.42 | 0.81 |
| `record` | 652 / 3.22 | 431 / 2.34 | 522 / 2.82 | 0.66 | 0.80 |
| `record-kept` | 1,156 / 3.40 | 847 / 2.51 | 1,032 / 2.99 | 0.73 | 0.89 |
| `record-previous` | 694 / 3.25 | 467 / 2.33 | 564 / 2.82 | 0.67 | 0.81 |
| `record-changed` | 693 / 3.22 | 466 / 2.32 | 565 / 2.85 | 0.67 | 0.81 |
| `record-name` | 748 / 2.87 | 441 / 2.45 | 620 / 2.48 | 0.59 | 0.83 |
| `record-text` | 862 / 3.40 | 720 / 2.94 | 733 / 2.97 | 0.83 | 0.85 |
| `record-time` | 866 / 3.51 | 767 / 3.07 | 737 / 3.12 | 0.89 | 0.85 |
| `record-number` | 777 / 3.85 | 558 / 2.44 | 649 / 2.96 | 0.72 | 0.83 |
| `record-boolean` | 599 / 2.51 | 537 / 2.06 | 469 / 2.09 | 0.90 | 0.78 |
| `record-children` | 642 / 3.26 | 473 / 2.83 | 513 / 2.86 | 0.74 | 0.80 |

### Reads at a random key

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| `move` | 1,393 / 8.95 | 697 / 1.69 | 602 / 2.69 | 0.50 | 0.43 |
| `move:OBJECT` | 1,299 / 7.78 | 692 / 1.67 | 565 / 2.25 | 0.53 | 0.43 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,298 / 7.78 | 693 / 1.70 | 564 / 2.25 | 0.53 | 0.43 |
| `move:OBJECT_NAMED_NUMBER` | 1,535 / 8.23 | 691 / 1.67 | 630 / 3.81 | 0.45 | 0.41 |
| `move:OBJECT_NAMED_STRING` | 1,567 / 8.31 | 691 / 1.65 | 668 / 3.79 | 0.44 | 0.43 |
| `move:OBJECT_NAMED_NULL` | 1,298 / 7.76 | 692 / 1.67 | 585 / 2.28 | 0.53 | 0.45 |
| `move:OBJECT_NAMED_OBJECT` | 1,300 / 7.76 | 692 / 1.66 | 564 / 2.30 | 0.53 | 0.43 |
| `move:OBJECT_NAMED_ARRAY` | 1,300 / 7.78 | 692 / 1.66 | 566 / 2.29 | 0.53 | 0.44 |
| `move:STRING_VALUE` | 1,333 / 7.81 | 694 / 1.73 | 606 / 2.30 | 0.52 | 0.45 |
| `move:BOOLEAN_VALUE` | 1,299 / 7.76 | 692 / 1.67 | 564 / 2.28 | 0.53 | 0.43 |
| `move:NUMBER_VALUE` | 1,300 / 7.75 | 692 / 1.70 | 565 / 2.28 | 0.53 | 0.43 |
| `move:NULL_VALUE` | 1,299 / 7.74 | 692 / 1.68 | 588 / 2.26 | 0.53 | 0.45 |
| `links` | 2,249 / 11.66 | 1,174 / 2.88 | 1,470 / 5.72 | 0.52 | 0.65 |
| `name` | 1,808 / 8.31 | 756 / 1.69 | 899 / 3.86 | 0.42 | 0.50 |
| `text` | 1,958 / 10.49 | 1,166 / 5.06 | 1,047 / 5.87 | 0.60 | 0.53 |
| `time` | 1,960 / 10.88 | 1,369 / 5.20 | 1,048 / 6.30 | 0.70 | 0.53 |
| `number` | 1,665 / 8.47 | 859 / 3.93 | 736 / 3.99 | 0.52 | 0.44 |
| `fields` | 5,205 / 14.60 | 2,195 / 2.20 | 3,781 / 10.04 | 0.42 | 0.73 |
| `record` | 1,082 / 9.24 | 882 / 5.90 | 838 / 7.35 | 0.82 | 0.77 |
| `record-kept` | 1,581 / 10.38 | 1,332 / 9.73 | 1,344 / 8.55 | 0.84 | 0.85 |
| `record-previous` | 1,123 / 9.35 | 920 / 6.52 | 880 / 7.46 | 0.82 | 0.78 |
| `record-changed` | 1,122 / 9.36 | 921 / 6.54 | 880 / 7.53 | 0.82 | 0.78 |
| `record-name` | 1,172 / 8.78 | 860 / 5.05 | 943 / 6.92 | 0.73 | 0.80 |
| `record-text` | 1,291 / 9.65 | 1,146 / 8.03 | 1,062 / 7.79 | 0.89 | 0.82 |
| `record-time` | 1,296 / 9.88 | 1,186 / 8.02 | 1,067 / 8.06 | 0.92 | 0.82 |
| `record-number` | 1,200 / 8.73 | 991 / 7.26 | 972 / 6.95 | 0.83 | 0.81 |
| `record-boolean` | 1,023 / 8.19 | 955 / 6.57 | 776 / 6.35 | 0.93 | 0.76 |
| `record-children` | 1,067 / 9.29 | 891 / 5.56 | 819 / 7.50 | 0.84 | 0.77 |

### Reads at a random key, FULL versioning

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| `move` | 1,394 / 8.65 | 684 / 1.85 | 600 / 2.62 | 0.49 | 0.43 |
| `move:OBJECT` | 1,303 / 7.43 | 681 / 1.74 | 562 / 2.03 | 0.52 | 0.43 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,302 / 7.41 | 681 / 1.75 | 562 / 2.03 | 0.52 | 0.43 |
| `move:OBJECT_NAMED_NUMBER` | 1,538 / 7.86 | 681 / 1.83 | 627 / 3.43 | 0.44 | 0.41 |
| `move:OBJECT_NAMED_STRING` | 1,570 / 7.87 | 681 / 1.77 | 666 / 3.45 | 0.43 | 0.42 |
| `move:OBJECT_NAMED_NULL` | 1,303 / 7.44 | 681 / 1.76 | 584 / 2.04 | 0.52 | 0.45 |
| `move:OBJECT_NAMED_OBJECT` | 1,303 / 7.41 | 681 / 1.74 | 563 / 2.03 | 0.52 | 0.43 |
| `move:OBJECT_NAMED_ARRAY` | 1,304 / 7.42 | 682 / 1.78 | 563 / 2.03 | 0.52 | 0.43 |
| `move:STRING_VALUE` | 1,335 / 7.39 | 681 / 1.76 | 605 / 2.04 | 0.51 | 0.45 |
| `move:BOOLEAN_VALUE` | 1,303 / 7.40 | 681 / 1.74 | 563 / 2.04 | 0.52 | 0.43 |
| `move:NUMBER_VALUE` | 1,304 / 7.41 | 681 / 1.78 | 563 / 2.02 | 0.52 | 0.43 |
| `move:NULL_VALUE` | 1,303 / 7.41 | 681 / 1.75 | 586 / 2.01 | 0.52 | 0.45 |
| `links` | 2,238 / 10.57 | 1,267 / 4.45 | 1,457 / 5.46 | 0.57 | 0.65 |
| `name` | 1,811 / 7.89 | 745 / 1.78 | 897 / 3.58 | 0.41 | 0.50 |
| `text` | 1,961 / 9.95 | 1,203 / 6.18 | 1,048 / 5.50 | 0.61 | 0.53 |
| `time` | 1,963 / 10.38 | 1,314 / 4.92 | 1,049 / 5.91 | 0.67 | 0.53 |
| `number` | 1,667 / 8.05 | 848 / 3.74 | 739 / 3.64 | 0.51 | 0.44 |
| `fields` | 5,201 / 14.02 | 1,852 / 1.99 | 3,799 / 9.60 | 0.36 | 0.73 |
| `record` | 1,084 / 8.60 | 882 / 5.95 | 838 / 6.90 | 0.81 | 0.77 |
| `record-kept` | 1,585 / 9.69 | 1,453 / 11.69 | 1,344 / 7.95 | 0.92 | 0.85 |
| `record-previous` | 1,126 / 8.73 | 965 / 8.50 | 880 / 6.94 | 0.86 | 0.78 |
| `record-changed` | 1,126 / 8.71 | 962 / 8.45 | 880 / 6.91 | 0.86 | 0.78 |
| `record-name` | 1,176 / 8.29 | 861 / 4.91 | 942 / 6.55 | 0.73 | 0.80 |
| `record-text` | 1,294 / 9.11 | 1,193 / 8.97 | 1,061 / 7.41 | 0.92 | 0.82 |
| `record-time` | 1,298 / 9.42 | 1,192 / 7.76 | 1,066 / 7.66 | 0.92 | 0.82 |
| `record-number` | 1,203 / 8.20 | 992 / 7.09 | 972 / 6.51 | 0.82 | 0.81 |
| `record-boolean` | 1,026 / 7.71 | 956 / 6.32 | 776 / 6.05 | 0.93 | 0.76 |
| `record-children` | 1,070 / 8.84 | 891 / 5.43 | 819 / 7.13 | 0.83 | 0.77 |

### Opening a page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| open a page | 4,253,222 / 9,373.52 | 211,868 / 1,212.43 | 4,045,717 / 9,344.01 | 0.05 | 0.95 |

### Axes, Supply History 1, read transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 806 / 1.08 | 419 / 0.40 | 622 / 1.07 | 0.52 | 0.77 |
| descendant | 816 / 0.56 | 434 / 0.05 | 649 / 0.56 | 0.53 | 0.80 |
| following | 1,608 / 0.57 | 650 / 0.08 | 1,163 / 0.57 | 0.40 | 0.72 |
| preceding | 1,290 / 0.59 | 617 / 0.08 | 998 / 0.56 | 0.48 | 0.77 |
| following-sibling | 807 / 0.91 | 405 / 0.16 | 608 / 0.89 | 0.50 | 0.75 |
| preceding-sibling | 928 / 0.93 | 443 / 0.16 | 693 / 0.89 | 0.48 | 0.75 |
| ancestor | 1,686 / 2.42 | 1,001 / 0.33 | 986 / 0.49 | 0.59 | 0.59 |
| post-order | 1,712 / 0.58 | 739 / 0.07 | 1,312 / 0.55 | 0.43 | 0.77 |
| level-order | 819 / 0.84 | 427 / 0.15 | 652 / 0.83 | 0.52 | 0.80 |

### Axes, Supply History 1, read transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 824 / 1.13 | 370 / 0.92 | 721 / 1.09 | 0.45 | 0.87 |
| descendant | 902 / 0.51 | 429 / 0.21 | 804 / 0.51 | 0.47 | 0.89 |
| following | 1,590 / 1.21 | 573 / 0.14 | 1,213 / 0.76 | 0.36 | 0.76 |
| preceding | 1,276 / 1.19 | 580 / 0.14 | 1,039 / 0.92 | 0.45 | 0.81 |
| following-sibling | 779 / 0.32 | 303 / 0.16 | 672 / 0.39 | 0.39 | 0.86 |
| preceding-sibling | 904 / 0.40 | 346 / 0.17 | 758 / 0.36 | 0.38 | 0.84 |
| ancestor | 1,355 / 1.68 | 734 / 1.16 | 1,243 / 1.65 | 0.54 | 0.92 |
| post-order | 1,883 / 0.51 | 766 / 0.17 | 1,517 / 0.52 | 0.41 | 0.81 |
| level-order | 725 / 0.54 | 529 / 0.51 | 686 / 0.54 | 0.73 | 0.95 |

### Axes, Supply History 1, write transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 2,974 / 4.50 | 2,366 / 3.42 | 2,747 / 4.07 | 0.80 | 0.92 |
| descendant | 2,573 / 3.46 | 2,012 / 2.64 | 2,379 / 3.09 | 0.78 | 0.92 |
| following | 7,076 / 9.44 | 5,500 / 7.70 | 6,474 / 8.11 | 0.78 | 0.91 |
| preceding | 5,273 / 6.67 | 4,199 / 5.41 | 4,861 / 5.84 | 0.80 | 0.92 |
| following-sibling | 3,002 / 4.34 | 2,341 / 3.18 | 2,760 / 3.89 | 0.78 | 0.92 |
| preceding-sibling | 3,701 / 5.18 | 2,933 / 3.85 | 3,419 / 4.54 | 0.79 | 0.92 |
| ancestor | 4,442 / 6.00 | 4,170 / 4.69 | 4,236 / 4.84 | 0.94 | 0.95 |
| post-order | 7,274 / 9.30 | 5,719 / 7.69 | 6,672 / 8.12 | 0.79 | 0.92 |
| level-order | 2,667 / 3.78 | 2,116 / 2.74 | 2,474 / 3.39 | 0.79 | 0.93 |

### Axes, Supply History 1, write transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 3,010 / 4.98 | 2,460 / 4.06 | 2,831 / 4.49 | 0.82 | 0.94 |
| descendant | 3,347 / 4.87 | 2,763 / 3.87 | 3,155 / 4.35 | 0.83 | 0.94 |
| following | 6,946 / 9.51 | 5,599 / 8.20 | 6,490 / 8.40 | 0.81 | 0.93 |
| preceding | 5,211 / 6.95 | 4,300 / 6.00 | 4,897 / 6.24 | 0.83 | 0.94 |
| following-sibling | 2,990 / 4.30 | 2,388 / 3.33 | 2,816 / 3.82 | 0.80 | 0.94 |
| preceding-sibling | 3,715 / 5.11 | 3,012 / 4.15 | 3,506 / 4.54 | 0.81 | 0.94 |
| ancestor | 5,369 / 8.02 | 4,556 / 6.69 | 5,071 / 7.21 | 0.85 | 0.94 |
| post-order | 7,748 / 10.00 | 6,227 / 8.30 | 7,287 / 8.81 | 0.80 | 0.94 |
| level-order | 2,660 / 4.01 | 2,453 / 3.38 | 2,535 / 3.55 | 0.92 | 0.95 |

### Axes, ClickBench, read transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 703 / 0.92 | 321 / 0.36 | 550 / 0.88 | 0.46 | 0.78 |
| descendant | 760 / 0.63 | 363 / 0.12 | 627 / 0.60 | 0.48 | 0.82 |
| following | 1,574 / 0.62 | 582 / 0.11 | 1,122 / 0.60 | 0.37 | 0.71 |
| preceding | 1,219 / 0.62 | 536 / 0.12 | 948 / 0.62 | 0.44 | 0.78 |
| following-sibling | 683 / 0.66 | 302 / 0.13 | 526 / 0.65 | 0.44 | 0.77 |
| preceding-sibling | 711 / 0.67 | 316 / 0.13 | 547 / 0.65 | 0.44 | 0.77 |
| ancestor | 1,646 / 2.43 | 1,043 / 0.33 | 997 / 0.49 | 0.63 | 0.61 |
| post-order | 1,691 / 0.63 | 720 / 0.11 | 1,247 / 0.60 | 0.43 | 0.74 |
| level-order | 776 / 0.65 | 361 / 0.13 | 629 / 0.64 | 0.47 | 0.81 |

### Axes, ClickBench, read transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 744 / 1.12 | 342 / 1.02 | 652 / 1.10 | 0.46 | 0.88 |
| descendant | 778 / 0.34 | 334 / 0.10 | 687 / 0.21 | 0.43 | 0.88 |
| following | 1,580 / 1.39 | 563 / 0.16 | 1,183 / 0.85 | 0.36 | 0.75 |
| preceding | 1,302 / 1.47 | 519 / 0.31 | 1,030 / 1.00 | 0.40 | 0.79 |
| following-sibling | 673 / 0.33 | 267 / 0.11 | 579 / 0.18 | 0.40 | 0.86 |
| preceding-sibling | 691 / 0.20 | 278 / 0.10 | 597 / 0.21 | 0.40 | 0.86 |
| ancestor | 1,319 / 1.71 | 806 / 1.20 | 1,207 / 1.70 | 0.61 | 0.92 |
| post-order | 1,740 / 0.23 | 638 / 0.11 | 1,349 / 0.21 | 0.37 | 0.77 |
| level-order | 1,507 / 2.95 | 1,272 / 1.90 | 1,179 / 3.30 | 0.84 | 0.78 |

### Axes, ClickBench, write transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 2,696 / 4.20 | 2,184 / 3.17 | 2,535 / 3.74 | 0.81 | 0.94 |
| descendant | 2,641 / 3.83 | 2,132 / 2.84 | 2,480 / 3.43 | 0.81 | 0.94 |
| following | 7,308 / 10.42 | 5,757 / 8.88 | 6,918 / 9.26 | 0.79 | 0.95 |
| preceding | 5,267 / 7.50 | 4,240 / 5.96 | 4,994 / 6.62 | 0.80 | 0.95 |
| following-sibling | 2,682 / 3.92 | 2,164 / 2.91 | 2,519 / 3.53 | 0.81 | 0.94 |
| preceding-sibling | 2,849 / 4.03 | 2,326 / 3.09 | 2,689 / 3.62 | 0.82 | 0.94 |
| ancestor | 4,484 / 6.05 | 4,351 / 4.99 | 4,353 / 5.00 | 0.97 | 0.97 |
| post-order | 7,495 / 10.49 | 5,946 / 8.91 | 7,124 / 9.33 | 0.79 | 0.95 |
| level-order | 2,727 / 3.85 | 2,219 / 2.85 | 2,563 / 3.47 | 0.81 | 0.94 |

### Axes, ClickBench, write transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 2,762 / 4.86 | 2,044 / 3.64 | 2,521 / 4.10 | 0.74 | 0.91 |
| descendant | 2,745 / 4.07 | 2,025 / 2.87 | 2,506 / 3.35 | 0.74 | 0.91 |
| following | 7,317 / 10.55 | 5,285 / 8.93 | 6,578 / 8.60 | 0.72 | 0.90 |
| preceding | 5,580 / 8.12 | 4,148 / 6.45 | 5,066 / 6.51 | 0.74 | 0.91 |
| following-sibling | 2,697 / 3.96 | 1,975 / 2.76 | 2,458 / 3.30 | 0.73 | 0.91 |
| preceding-sibling | 2,859 / 4.08 | 2,130 / 2.90 | 2,621 / 3.38 | 0.75 | 0.92 |
| ancestor | 5,609 / 8.35 | 4,518 / 7.43 | 5,151 / 7.26 | 0.81 | 0.92 |
| post-order | 7,780 / 10.69 | 5,618 / 9.01 | 7,061 / 8.74 | 0.72 | 0.91 |
| level-order | 3,501 / 6.20 | 3,319 / 5.81 | 3,310 / 5.92 | 0.95 | 0.95 |

### Axes, JSONBench, read transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 989 / 1.78 | 515 / 0.87 | 795 / 1.72 | 0.52 | 0.80 |
| descendant | 840 / 0.94 | 435 / 0.15 | 682 / 0.93 | 0.52 | 0.81 |
| following | 1,549 / 0.94 | 746 / 0.22 | 1,187 / 0.90 | 0.48 | 0.77 |
| preceding | 1,483 / 0.97 | 844 / 0.21 | 1,152 / 0.91 | 0.57 | 0.78 |
| following-sibling | 1,063 / 1.69 | 501 / 0.58 | 834 / 1.64 | 0.47 | 0.78 |
| preceding-sibling | 1,434 / 1.73 | 643 / 0.55 | 1,106 / 1.68 | 0.45 | 0.77 |
| ancestor | 1,358 / 1.80 | 800 / 0.25 | 864 / 0.43 | 0.59 | 0.64 |
| post-order | 1,672 / 0.96 | 770 / 0.14 | 1,295 / 0.93 | 0.46 | 0.77 |
| level-order | 861 / 1.67 | 464 / 0.48 | 697 / 1.63 | 0.54 | 0.81 |

### Axes, JSONBench, read transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 1,053 / 2.03 | 523 / 1.15 | 891 / 2.12 | 0.50 | 0.85 |
| descendant | 940 / 0.92 | 472 / 0.33 | 784 / 1.05 | 0.50 | 0.83 |
| following | 1,573 / 1.65 | 739 / 0.26 | 1,165 / 1.34 | 0.47 | 0.74 |
| preceding | 1,546 / 1.77 | 784 / 0.33 | 1,200 / 1.39 | 0.51 | 0.78 |
| following-sibling | 1,117 / 1.72 | 466 / 0.42 | 854 / 1.77 | 0.42 | 0.76 |
| preceding-sibling | 1,550 / 1.81 | 632 / 0.41 | 1,131 / 1.78 | 0.41 | 0.73 |
| ancestor | 965 / 0.82 | 554 / 0.49 | 706 / 0.81 | 0.57 | 0.73 |
| post-order | 1,782 / 1.02 | 829 / 0.21 | 1,399 / 1.01 | 0.47 | 0.79 |
| level-order | 916 / 0.71 | 712 / 0.59 | 742 / 0.73 | 0.78 | 0.81 |

### Axes, JSONBench, write transaction, the whole store

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 3,913 / 6.68 | 3,127 / 5.63 | 3,703 / 6.09 | 0.80 | 0.95 |
| descendant | 2,660 / 4.36 | 2,183 / 3.57 | 2,514 / 4.01 | 0.82 | 0.94 |
| following | 7,358 / 11.19 | 5,901 / 9.78 | 6,950 / 10.03 | 0.80 | 0.94 |
| preceding | 6,475 / 9.47 | 5,282 / 8.21 | 6,155 / 8.50 | 0.82 | 0.95 |
| following-sibling | 4,246 / 7.45 | 3,506 / 6.13 | 4,016 / 6.80 | 0.83 | 0.95 |
| preceding-sibling | 6,617 / 10.78 | 5,292 / 9.21 | 6,277 / 9.77 | 0.80 | 0.95 |
| ancestor | 4,014 / 5.48 | 3,682 / 4.58 | 3,781 / 4.59 | 0.92 | 0.94 |
| post-order | 7,545 / 11.21 | 6,097 / 9.78 | 7,140 / 10.06 | 0.81 | 0.95 |
| level-order | 2,781 / 5.32 | 2,326 / 4.00 | 2,621 / 4.93 | 0.84 | 0.94 |

### Axes, JSONBench, write transaction, one page

| Operation | Main | Rows | Slotted | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|
| child | 4,124 / 7.30 | 3,213 / 6.32 | 3,783 / 6.61 | 0.78 | 0.92 |
| descendant | 3,528 / 5.58 | 2,808 / 4.85 | 3,235 / 5.02 | 0.80 | 0.92 |
| following | 7,409 / 11.61 | 5,881 / 10.39 | 6,706 / 10.46 | 0.79 | 0.91 |
| preceding | 6,635 / 10.05 | 5,315 / 9.01 | 6,067 / 9.07 | 0.80 | 0.91 |
| following-sibling | 4,570 / 8.04 | 3,684 / 6.88 | 4,188 / 7.29 | 0.81 | 0.92 |
| preceding-sibling | 7,365 / 11.99 | 5,769 / 10.67 | 6,710 / 10.86 | 0.78 | 0.91 |
| ancestor | 3,857 / 5.52 | 3,010 / 4.93 | 3,544 / 4.95 | 0.78 | 0.92 |
| post-order | 8,130 / 12.04 | 6,473 / 10.74 | 7,445 / 10.69 | 0.80 | 0.92 |
| level-order | 3,051 / 4.32 | 2,799 / 3.71 | 2,822 / 3.92 | 0.92 | 0.92 |

## Commits and loads

Millions of instructions and thousands of L1 data misses of the thread that writes, for a small change by commit, for the others by page of 1,024 nodes that the commit or the load writes. The changes are in the
count. Code of the first compiler tier, so that it does not depend on when the second one is ready. The programs ran 30 rounds before the count; the table of 31 December had other rounds, so only the two columns of one row compare.

| Data | Work | Main | This branch | Instructions |
|---|---|---:|---:|---:|
| Supply History 1 | commit of a small change | 80.57 / 178.1 | 20.42 / 161.8 | -74.7 % |
| Supply History 1 | commit of a change on every page | 47.57 / 31.2 | 13.01 / 20.6 | -72.7 % |
| Supply History 1 | commit of a change of every tenth record | 49.12 / 36.4 | 14.76 / 24.4 | -69.9 % |
| Supply History 1 | load | 60.28 / 115.1 | 52.32 / 140.5 | -13.2 % |
| JSONBench | commit of a small change | 50.05 / 167.9 | 22.19 / 163.8 | -55.7 % |
| JSONBench | commit of a change on every page | 44.19 / 40.1 | 18.62 / 32.9 | -57.9 % |
| JSONBench | commit of a change of every tenth record | 45.21 / 43.7 | 19.78 / 35.7 | -56.3 % |
| JSONBench | load | 65.00 / 156.7 | 61.62 / 157.9 | -5.2 % |
| generated contracts | commit of a small change | 42.21 / 165.5 | 17.12 / 163.7 | -59.4 % |
| generated contracts | commit of a change on every page | 44.13 / 33.0 | 15.05 / 24.6 | -65.9 % |
| generated contracts | commit of a change of every tenth record | 46.56 / 40.9 | 20.36 / 32.1 | -56.3 % |
| generated contracts | load | 60.62 / 136.0 | 54.96 / 147.8 | -9.3 % |
| fields of their own | load | 62.51 / 167.0 | 59.99 / 173.9 | -4.0 % |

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
