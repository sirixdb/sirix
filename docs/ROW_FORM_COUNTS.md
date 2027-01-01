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
