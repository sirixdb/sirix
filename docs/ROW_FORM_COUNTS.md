# The row form: every read, axis, commit and load against main

This is the table for the timing on a quiet machine ([Timing it](ROW_FORM_BUILD.md#timing-it)): what each operation costs in counts, so that a time which
disagrees with its count can be looked at first. Counted with callgrind, with the final storage base: reads and axes at `3e9c632fb`, commits, loads and sizes at `c978608d0`. In between only the choice of the form, the checksum loop and
the roots of two indexes changed.

- **Main** is `6257a6bfa6`, the **joined format** `71826f2d8`. **Rows** is this branch with row pages, **slotted now** this branch with pages that keep their slots.
- A cell is instructions / L1 data misses for one operation, in compiled code. The simulated cache has 32 KB. Below 1.00 is cheaper than main.
- No operation costs more instructions than on main: 238 rows of the tables of reads and axes, with row pages and with slotted ones. The dearest are 0.95 of main.
- The tables for one page ran ten times as often as those for a whole store. With as few rounds, `child` on a slotted page of JSONBench had 1.01 of main, for a part of it still ran in the interpreter.
- The queries of ClickBench, JSONBench and Supply History 1 stand in [Scans](ROW_FORM_BUILD.md#scans).

## What is dearer than on main

- **Loads:** no load of real data is above main by more than 1.2 % (GitHub events). Records that share no shape take 1.1 to 2.0 % more, for the look at the first 256 records of a page. The generated contracts, 6.6 % above before, are 3 to 9 % below: the choice
  of the form was the cost, not shapes and columns as this document said ([why](ROW_FORM_BUILD.md#why-no-tenth-has-to-be-saved)). The first page of a load is made in both forms, which a load of seven pages shows as 5 %.
- **First queries of a process:** the first one 1 % below main, those after 12 runs 6 to 12 % below; they were 9 to 12 % above until the checksum of a page was cut in two ([table](ROW_FORM_BUILD.md#the-first-query-of-a-process)).
- **Warm queries:** Supply History 1 is at 0.97 in sum, and only Q4 is above, by 0.5 %. Q6 was at 1.10 and is at 0.99. Of ClickBench Q36 takes 1 to 2 % more; the sum is at 1.00. Of the 60 cold queries none is above main in instructions. See [Scans](ROW_FORM_BUILD.md#scans).
- **Page reads:** Supply History 1 Q8 reads 262 pages cold, main 47, for the small leaves of the aggregates in the joined format; it takes 0.75 of the instructions, 1.06 of the first-level misses and 1.13 of the allocation.

## Sizes of whole stores

| Store | Main | Joined format | This branch |
|---|---:|---:|---:|
| ClickBench, 20,000 rows | 10,922,896 | 10,922,896 | **8,306,052** |
| JSONBench, 60,000 events | 20,486,116 | 20,486,116 | **14,124,335** |
| Supply History 1, all resources | 6,696,703 | 6,696,727 | **3,904,181** |

Bytes of the data files, without the room that a file has in reserve. The writer chooses the form.

## Cold reads

What a query reads from the files with every cache empty. A cell is page reads / read calls / thousands of bytes. A page read is one request of the engine for a page or for several that lie together, as
`EngineWorkCounters` counts it; a read call is one that the process makes, with its opening of the resource; the bytes are those of the calls (`/proc/self/io`). Three runs of a query give the same numbers, and both arms the same answer.

- **Main** is `aa29328a9`, **before** the row form on the joined format of 31 December (`518fe3314` and `dfeadfd5b`, aggregate leaves of two chunks), **now** this branch.
- **No query reads as many pages as on main.** ClickBench and JSONBench are two below main each, Supply History 1 Q8 is at a quarter.
- **Bytes are above main in ClickBench and JSONBench**, by 70 to 100 kB for each query: the newest page of the shape table, 108 kB for ClickBench, is read with the first row page (FMT-268). The large store of Supply History 1 reads
  fewer bytes in every query, the small one in all but Q8 (+19 %).
- Read calls are above main in ClickBench Q0 (32, 30), and in four queries of the small Supply History 1 and three of the large one, by 1 to 7.
- The document had 262 page reads for Q8 and 47 for main before. That count could not be repeated here: the same commits give 327 on the small store of this table, and 155 for main.

### Supply History 1, 100,000 contracts

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q1 | 108 / 269 / 346 | 106 / 271 / 213 | **102** / 271 / 207 | 0.94 |
| Q2 | 97 / 240 / 297 | 95 / 243 / 189 | **87** / 243 / 179 | 0.90 |
| Q3 | 108 / 269 / 346 | 106 / 271 / 213 | **102** / 270 / 207 | 0.94 |
| Q4 | 1,220 / 2,257 / 32,784 | 1,208 / 2,134 / 26,734 | **1,192** / 2,118 / 26,718 | 0.98 |
| Q5 | 1,147 / 2,015 / 3,737 | 1,149 / 1,967 / 2,304 | **1,095** / 1,967 / 2,228 | 0.95 |
| Q6 | 633 / 941 / 4,074 | 567 / 893 / 1,705 | **533** / 835 / 1,742 | 0.84 |
| Q7 | 47 / 156 / 263 | 38 / 156 / 117 | **37** / 154 / 124 | 0.79 |
| Q8 | 1,733 / 3,351 / 43,499 | 4,183 / 7,593 / 9,240 | **433** / 850 / 10,523 | 0.25 |
| Q9 | 894 / 1,695 / 20,795 | 879 / 1,576 / 16,984 | **865** / 1,560 / 16,899 | 0.97 |
| Q10 | 1,376 / 2,285 / 28,271 | 1,348 / 2,192 / 22,241 | **1,340** / 2,192 / 22,231 | 0.97 |
| Q11 | 61 / 183 / 282 | 53 / 185 / 134 | **48** / 181 / 135 | 0.79 |
| Q12 | 942 / 1,760 / 22,302 | 952 / 1,743 / 17,945 | **940** / 1,735 / 17,932 | 1.00 |
| all | 8,366 / 15,421 / 156,996 | 10,684 / 19,224 / 98,019 | **6,774** / 12,376 / 99,124 | 0.81 |

### Supply History 1, the small store

| Query | Main | Before | Now | Page reads / main |
|---|---:|---:|---:|---:|
| Q1 | 59 / 175 / 151 | 54 / 177 / 97 | **50** / 177 / 91 | 0.85 |
| Q2 | 65 / 181 / 142 | 61 / 182 / 110 | **53** / 182 / 98 | 0.82 |
| Q3 | 59 / 175 / 151 | 54 / 177 / 97 | **50** / 176 / 90 | 0.85 |
| Q4 | 141 / 315 / 610 | 151 / 328 / 429 | **135** / 312 / 411 | 0.96 |
| Q5 | 435 / 693 / 913 | 440 / 653 / 548 | **386** / 653 / 471 | 0.89 |
| Q6 | 540 / 829 / 1,871 | 473 / 761 / 964 | **433** / 730 / 956 | 0.80 |
| Q7 | 48 / 159 / 241 | 41 / 162 / 104 | **33** / 153 / 155 | 0.69 |
| Q8 | 155 / 326 / 1,333 | 327 / 561 / 1,287 | **67** / 215 / 1,590 | 0.43 |
| Q9 | 112 / 308 / 431 | 121 / 319 / 314 | **107** / 302 / 286 | 0.96 |
| Q10 | 137 / 341 / 605 | 134 / 337 / 404 | **126** / 335 / 388 | 0.92 |
| Q11 | 62 / 187 / 260 | 56 / 190 / 120 | **44** / 181 / 166 | 0.71 |
| Q12 | 123 / 284 / 498 | 133 / 299 / 343 | **121** / 291 / 328 | 0.98 |
| all | 1,936 / 3,973 / 7,206 | 2,045 / 4,146 / 4,819 | **1,605** / 3,707 / 5,029 | 0.83 |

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

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| `move` | 327 / 0.00 | 331 / 0.00 | 165 / 0.00 | 229 / 0.00 | 0.50 | 0.70 |
| `move:OBJECT` | 186 / 0.00 | 189 / 0.00 | 153 / 0.00 | 170 / 0.00 | 0.82 | 0.91 |
| `move:OBJECT_NAMED_BOOLEAN` | 242 / 0.00 | 243 / 0.00 | 153 / 0.00 | 169 / 0.00 | 0.63 | 0.70 |
| `move:OBJECT_NAMED_NUMBER` | 366 / 0.00 | 366 / 0.00 | 158 / 0.00 | 237 / 0.00 | 0.43 | 0.65 |
| `move:OBJECT_NAMED_STRING` | 407 / 0.00 | 406 / 0.00 | 159 / 0.00 | 267 / 0.00 | 0.39 | 0.66 |
| `move:OBJECT_NAMED_NULL` | 241 / 0.00 | 245 / 0.00 | 153 / 0.00 | 187 / 0.00 | 0.63 | 0.78 |
| `move:OBJECT_NAMED_OBJECT` | 242 / 0.00 | 245 / 0.00 | 155 / 0.00 | 170 / 0.00 | 0.64 | 0.70 |
| `move:OBJECT_NAMED_ARRAY` | 243 / 0.00 | 246 / 0.00 | 153 / 0.00 | 172 / 0.00 | 0.63 | 0.71 |
| `move:STRING_VALUE` | 264 / 0.00 | 266 / 0.00 | 144 / 0.00 | 193 / 0.00 | 0.55 | 0.73 |
| `move:BOOLEAN_VALUE` | 241 / 0.00 | 243 / 0.00 | 153 / 0.00 | 169 / 0.00 | 0.64 | 0.70 |
| `move:NUMBER_VALUE` | 241 / 0.00 | 245 / 0.00 | 153 / 0.00 | 170 / 0.00 | 0.63 | 0.70 |
| `move:NULL_VALUE` | 241 / 0.00 | 243 / 0.00 | 153 / 0.00 | 189 / 0.00 | 0.63 | 0.78 |
| `links` | 1,161 / 0.04 | 1,163 / 0.04 | 533 / 0.00 | 1,070 / 0.09 | 0.46 | 0.92 |
| `name` | 600 / 0.00 | 599 / 0.00 | 215 / 0.00 | 460 / 0.00 | 0.36 | 0.77 |
| `text` | 743 / 1.61 | 741 / 1.60 | 544 / 0.92 | 602 / 1.64 | 0.73 | 0.81 |
| `time` | 758 / 1.83 | 757 / 1.85 | 720 / 1.05 | 617 / 1.87 | 0.95 | 0.81 |
| `number` | 535 / 0.48 | 535 / 0.46 | 291 / 0.00 | 390 / 0.51 | 0.54 | 0.73 |
| `fields` | 4,038 / 0.00 | 4,053 / 0.04 | 1,529 / 0.00 | 3,240 / 0.00 | 0.38 | 0.80 |
| `record` | 584 / 2.69 | 612 / 2.65 | 408 / 2.31 | 458 / 2.34 | 0.70 | 0.78 |
| `record-kept` | 1,077 / 2.99 | 1,107 / 2.94 | 820 / 2.48 | 954 / 2.63 | 0.76 | 0.89 |
| `record-previous` | 622 / 2.69 | 652 / 2.71 | 438 / 2.37 | 495 / 2.34 | 0.70 | 0.80 |
| `record-changed` | 621 / 2.65 | 650 / 2.65 | 438 / 2.31 | 495 / 2.34 | 0.71 | 0.80 |
| `record-name` | 668 / 2.75 | 697 / 2.75 | 433 / 2.42 | 558 / 2.44 | 0.65 | 0.83 |
| `record-text` | 811 / 3.65 | 840 / 3.68 | 652 / 2.92 | 700 / 3.31 | 0.80 | 0.86 |
| `record-time` | 815 / 3.76 | 843 / 3.79 | 708 / 3.04 | 704 / 3.44 | 0.87 | 0.86 |
| `record-number` | 745 / 3.12 | 775 / 3.17 | 514 / 2.42 | 631 / 2.81 | 0.69 | 0.85 |
| `record-boolean` | 532 / 2.41 | 562 / 2.37 | 483 / 2.04 | 400 / 2.06 | 0.91 | 0.75 |
| `record-children` | 544 / 3.15 | 574 / 3.14 | 387 / 2.85 | 413 / 2.84 | 0.71 | 0.76 |

### Reads of a whole page in the order of its keys

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| `move` | 330 / 0.42 | 333 / 0.42 | 92 / 0.00 | 240 / 0.43 | 0.28 | 0.73 |
| `move:OBJECT` | 224 / 0.00 | 228 / 0.00 | 132 / 0.00 | 210 / 0.00 | 0.59 | 0.94 |
| `move:OBJECT_NAMED_BOOLEAN` | 291 / 0.00 | 295 / 0.00 | 132 / 0.00 | 209 / 0.00 | 0.45 | 0.72 |
| `move:OBJECT_NAMED_NUMBER` | 402 / 0.07 | 404 / 0.11 | 111 / 0.00 | 267 / 0.06 | 0.28 | 0.66 |
| `move:OBJECT_NAMED_STRING` | 447 / 0.03 | 447 / 0.07 | 111 / 0.00 | 300 / 0.05 | 0.25 | 0.67 |
| `move:OBJECT_NAMED_NULL` | 291 / 0.00 | 297 / 0.01 | 134 / 0.00 | 232 / 0.00 | 0.46 | 0.80 |
| `move:OBJECT_NAMED_OBJECT` | 293 / 0.00 | 297 / 0.00 | 135 / 0.00 | 209 / 0.00 | 0.46 | 0.71 |
| `move:OBJECT_NAMED_ARRAY` | 292 / 0.00 | 296 / 0.00 | 133 / 0.00 | 211 / 0.00 | 0.46 | 0.72 |
| `move:STRING_VALUE` | 333 / 0.00 | 335 / 0.00 | 133 / 0.00 | 249 / 0.00 | 0.40 | 0.75 |
| `move:BOOLEAN_VALUE` | 292 / 0.00 | 295 / 0.00 | 134 / 0.00 | 210 / 0.00 | 0.46 | 0.72 |
| `move:NUMBER_VALUE` | 292 / 0.00 | 297 / 0.00 | 134 / 0.00 | 211 / 0.00 | 0.46 | 0.72 |
| `move:NULL_VALUE` | 292 / 0.00 | 295 / 0.00 | 133 / 0.00 | 234 / 0.00 | 0.46 | 0.80 |
| `links` | 1,166 / 0.58 | 1,169 / 0.58 | 476 / 0.00 | 1,074 / 0.58 | 0.41 | 0.92 |
| `name` | 683 / 0.00 | 683 / 0.00 | 192 / 0.00 | 518 / 0.00 | 0.28 | 0.76 |
| `text` | 866 / 1.81 | 865 / 1.84 | 531 / 0.93 | 703 / 1.83 | 0.61 | 0.81 |
| `time` | 882 / 2.09 | 881 / 2.13 | 704 / 1.05 | 719 / 2.10 | 0.80 | 0.82 |
| `number` | 582 / 0.60 | 583 / 0.62 | 245 / 0.00 | 429 / 0.58 | 0.42 | 0.74 |
| `fields` | 4,021 / 6.33 | 4,037 / 6.36 | 1,508 / 0.00 | 3,258 / 6.33 | 0.38 | 0.81 |
| `record` | 583 / 3.22 | 614 / 3.22 | 342 / 2.53 | 458 / 2.81 | 0.59 | 0.78 |
| `record-kept` | 1,066 / 3.47 | 1,098 / 3.51 | 771 / 2.78 | 945 / 3.12 | 0.72 | 0.89 |
| `record-previous` | 621 / 3.20 | 652 / 3.23 | 368 / 2.32 | 495 / 2.81 | 0.59 | 0.80 |
| `record-changed` | 621 / 3.17 | 651 / 3.20 | 369 / 2.31 | 495 / 2.81 | 0.60 | 0.80 |
| `record-name` | 669 / 2.82 | 698 / 2.90 | 424 / 2.46 | 558 / 2.47 | 0.63 | 0.83 |
| `record-text` | 809 / 4.85 | 837 / 5.10 | 644 / 2.93 | 697 / 3.38 | 0.80 | 0.86 |
| `record-time` | 812 / 5.62 | 840 / 5.30 | 698 / 3.06 | 701 / 3.63 | 0.86 | 0.86 |
| `record-number` | 742 / 5.19 | 771 / 5.22 | 474 / 2.43 | 627 / 4.84 | 0.64 | 0.85 |
| `record-boolean` | 532 / 2.44 | 563 / 2.44 | 474 / 2.07 | 400 / 2.07 | 0.89 | 0.75 |
| `record-children` | 544 / 3.23 | 576 / 3.23 | 377 / 2.83 | 412 / 2.84 | 0.69 | 0.76 |

### Reads at a random key

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| `move` | 1,361 / 9.29 | 1,359 / 9.61 | 636 / 1.26 | 564 / 2.41 | 0.47 | 0.41 |
| `move:OBJECT` | 1,284 / 7.19 | 1,285 / 7.55 | 635 / 1.14 | 537 / 1.62 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,285 / 7.30 | 1,285 / 7.57 | 635 / 1.12 | 535 / 1.59 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_NUMBER` | 1,501 / 7.79 | 1,497 / 8.09 | 634 / 1.16 | 592 / 3.26 | 0.42 | 0.39 |
| `move:OBJECT_NAMED_STRING` | 1,531 / 7.87 | 1,528 / 8.08 | 633 / 1.11 | 625 / 3.24 | 0.41 | 0.41 |
| `move:OBJECT_NAMED_NULL` | 1,285 / 7.29 | 1,285 / 7.55 | 635 / 1.12 | 558 / 1.63 | 0.49 | 0.43 |
| `move:OBJECT_NAMED_OBJECT` | 1,285 / 7.27 | 1,288 / 7.60 | 635 / 1.11 | 535 / 1.60 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_ARRAY` | 1,285 / 7.25 | 1,286 / 7.54 | 636 / 1.18 | 536 / 1.57 | 0.49 | 0.42 |
| `move:STRING_VALUE` | 1,314 / 7.37 | 1,314 / 7.61 | 636 / 1.14 | 575 / 1.66 | 0.48 | 0.44 |
| `move:BOOLEAN_VALUE` | 1,285 / 7.29 | 1,285 / 7.61 | 634 / 1.03 | 536 / 1.62 | 0.49 | 0.42 |
| `move:NUMBER_VALUE` | 1,286 / 7.33 | 1,286 / 7.57 | 634 / 1.07 | 537 / 1.63 | 0.49 | 0.42 |
| `move:NULL_VALUE` | 1,285 / 7.29 | 1,285 / 7.63 | 635 / 1.10 | 561 / 1.65 | 0.49 | 0.44 |
| `links` | 2,193 / 13.79 | 2,191 / 14.65 | 1,112 / 1.98 | 1,401 / 8.22 | 0.51 | 0.64 |
| `name` | 1,762 / 8.25 | 1,759 / 8.21 | 698 / 1.11 | 843 / 3.49 | 0.40 | 0.48 |
| `text` | 1,933 / 10.89 | 1,930 / 10.92 | 1,086 / 4.48 | 1,010 / 6.29 | 0.56 | 0.52 |
| `time` | 1,951 / 11.23 | 1,948 / 11.28 | 1,256 / 4.41 | 1,027 / 6.71 | 0.64 | 0.53 |
| `number` | 1,682 / 8.95 | 1,678 / 9.04 | 808 / 2.88 | 760 / 4.24 | 0.48 | 0.45 |
| `fields` | 5,077 / 14.85 | 5,087 / 15.16 | 2,029 / 1.99 | 3,568 / 10.54 | 0.40 | 0.70 |
| `record` | 1,023 / 9.58 | 1,053 / 9.89 | 783 / 6.52 | 740 / 7.85 | 0.77 | 0.72 |
| `record-kept` | 1,505 / 11.50 | 1,536 / 11.85 | 1,230 / 11.02 | 1,225 / 9.52 | 0.82 | 0.81 |
| `record-previous` | 1,060 / 9.72 | 1,093 / 10.17 | 817 / 6.68 | 777 / 8.04 | 0.77 | 0.73 |
| `record-changed` | 1,061 / 9.76 | 1,091 / 10.09 | 819 / 7.09 | 777 / 8.21 | 0.77 | 0.73 |
| `record-name` | 1,104 / 8.61 | 1,133 / 8.83 | 807 / 4.99 | 833 / 7.12 | 0.73 | 0.75 |
| `record-text` | 1,247 / 10.00 | 1,277 / 10.22 | 1,041 / 7.91 | 977 / 8.63 | 0.83 | 0.78 |
| `record-time` | 1,253 / 10.24 | 1,283 / 10.55 | 1,083 / 7.83 | 982 / 8.82 | 0.86 | 0.78 |
| `record-number` | 1,183 / 9.22 | 1,213 / 9.49 | 887 / 7.24 | 913 / 7.78 | 0.75 | 0.77 |
| `record-boolean` | 970 / 7.98 | 1,002 / 8.23 | 859 / 6.11 | 683 / 6.47 | 0.88 | 0.70 |
| `record-children` | 983 / 9.13 | 1,014 / 9.38 | 761 / 5.42 | 695 / 7.65 | 0.77 | 0.71 |

### Reads at a random key, FULL versioning

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| `move` | 1,360 / 9.29 | 1,359 / 9.25 | 635 / 1.20 | 563 / 2.24 | 0.47 | 0.41 |
| `move:OBJECT` | 1,284 / 7.16 | 1,283 / 7.12 | 634 / 1.12 | 535 / 1.44 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_BOOLEAN` | 1,286 / 7.30 | 1,283 / 7.16 | 633 / 1.09 | 535 / 1.50 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_NUMBER` | 1,501 / 7.72 | 1,496 / 7.60 | 631 / 1.11 | 591 / 3.06 | 0.42 | 0.39 |
| `move:OBJECT_NAMED_STRING` | 1,530 / 7.66 | 1,527 / 7.72 | 631 / 1.10 | 624 / 3.07 | 0.41 | 0.41 |
| `move:OBJECT_NAMED_NULL` | 1,285 / 7.26 | 1,284 / 7.12 | 633 / 1.05 | 557 / 1.51 | 0.49 | 0.43 |
| `move:OBJECT_NAMED_OBJECT` | 1,286 / 7.22 | 1,285 / 7.17 | 633 / 1.06 | 536 / 1.51 | 0.49 | 0.42 |
| `move:OBJECT_NAMED_ARRAY` | 1,286 / 7.27 | 1,286 / 7.24 | 633 / 1.04 | 535 / 1.48 | 0.49 | 0.42 |
| `move:STRING_VALUE` | 1,314 / 7.22 | 1,314 / 7.29 | 636 / 1.12 | 574 / 1.49 | 0.48 | 0.44 |
| `move:BOOLEAN_VALUE` | 1,285 / 7.20 | 1,283 / 7.14 | 633 / 1.04 | 535 / 1.49 | 0.49 | 0.42 |
| `move:NUMBER_VALUE` | 1,285 / 7.16 | 1,285 / 7.10 | 633 / 1.06 | 536 / 1.45 | 0.49 | 0.42 |
| `move:NULL_VALUE` | 1,284 / 7.17 | 1,284 / 7.22 | 633 / 1.06 | 559 / 1.49 | 0.49 | 0.44 |
| `links` | 2,193 / 13.87 | 2,191 / 13.84 | 1,257 / 2.81 | 1,401 / 7.25 | 0.57 | 0.64 |
| `name` | 1,761 / 7.82 | 1,759 / 7.93 | 694 / 1.10 | 842 / 3.25 | 0.39 | 0.48 |
| `text` | 1,932 / 10.50 | 1,929 / 10.57 | 1,114 / 5.76 | 1,008 / 5.98 | 0.58 | 0.52 |
| `time` | 1,951 / 10.92 | 1,948 / 10.95 | 1,248 / 4.44 | 1,027 / 6.43 | 0.64 | 0.53 |
| `number` | 1,682 / 8.61 | 1,677 / 8.59 | 806 / 2.90 | 760 / 3.98 | 0.48 | 0.45 |
| `fields` | 5,077 / 14.50 | 5,088 / 14.74 | 2,027 / 1.39 | 3,565 / 10.04 | 0.40 | 0.70 |
| `record` | 1,020 / 9.30 | 1,053 / 9.50 | 780 / 6.43 | 737 / 7.53 | 0.76 | 0.72 |
| `record-kept` | 1,503 / 11.27 | 1,535 / 11.37 | 1,341 / 12.77 | 1,223 / 9.18 | 0.89 | 0.81 |
| `record-previous` | 1,059 / 9.42 | 1,091 / 9.69 | 858 / 8.59 | 775 / 7.72 | 0.81 | 0.73 |
| `record-changed` | 1,059 / 9.47 | 1,090 / 9.64 | 857 / 8.57 | 775 / 7.71 | 0.81 | 0.73 |
| `record-name` | 1,102 / 8.39 | 1,133 / 8.45 | 805 / 4.85 | 830 / 6.76 | 0.73 | 0.75 |
| `record-text` | 1,247 / 9.78 | 1,276 / 9.82 | 1,080 / 9.00 | 974 / 8.16 | 0.87 | 0.78 |
| `record-time` | 1,251 / 9.98 | 1,281 / 10.02 | 1,082 / 7.64 | 979 / 8.43 | 0.86 | 0.78 |
| `record-number` | 1,182 / 9.06 | 1,212 / 9.03 | 883 / 7.14 | 910 / 7.34 | 0.75 | 0.77 |
| `record-boolean` | 970 / 7.78 | 1,001 / 7.83 | 857 / 6.05 | 680 / 6.09 | 0.88 | 0.70 |
| `record-children` | 981 / 8.90 | 1,014 / 8.97 | 760 / 5.34 | 694 / 7.31 | 0.77 | 0.71 |

### Opening a page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| open a page | 4,189,640 / 13787.54 | 4,202,521 / 13635.61 | 243,142 / 3693.14 | 3,943,306 / 13474.19 | 0.06 | 0.94 |

### Axes, Supply History 1, read transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 808 / 2.07 | 825 / 2.17 | 422 / 1.42 | 654 / 2.06 | 0.52 | 0.81 |
| descendant | 741 / 0.74 | 755 / 0.73 | 379 / 0.20 | 604 / 0.72 | 0.51 | 0.82 |
| following | 1,519 / 0.71 | 1,559 / 0.71 | 611 / 0.16 | 1,102 / 0.64 | 0.40 | 0.73 |
| preceding | 1,229 / 0.68 | 1,256 / 0.70 | 601 / 0.19 | 949 / 0.68 | 0.49 | 0.77 |
| following-sibling | 748 / 1.04 | 764 / 1.05 | 342 / 0.24 | 581 / 1.01 | 0.46 | 0.78 |
| preceding-sibling | 872 / 1.06 | 890 / 1.02 | 386 / 0.23 | 666 / 0.98 | 0.44 | 0.76 |
| ancestor | 1,522 / 2.21 | 1,529 / 2.21 | 927 / 0.36 | 924 / 0.51 | 0.61 | 0.61 |
| post-order | 1,642 / 0.71 | 1,681 / 0.72 | 742 / 0.16 | 1,234 / 0.65 | 0.45 | 0.75 |
| level-order | 758 / 0.95 | 772 / 0.98 | 409 / 0.20 | 620 / 0.94 | 0.54 | 0.82 |

### Axes, Supply History 1, read transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 797 / 1.60 | 815 / 1.68 | 382 / 1.03 | 642 / 1.62 | 0.48 | 0.81 |
| descendant | 853 / 0.80 | 867 / 0.81 | 450 / 0.24 | 694 / 0.76 | 0.53 | 0.81 |
| following | 1,539 / 1.66 | 1,579 / 1.58 | 631 / 0.49 | 1,122 / 0.94 | 0.41 | 0.73 |
| preceding | 1,267 / 1.79 | 1,295 / 1.81 | 622 / 0.63 | 972 / 0.99 | 0.49 | 0.77 |
| following-sibling | 757 / 0.84 | 775 / 0.81 | 323 / 0.16 | 591 / 0.81 | 0.43 | 0.78 |
| preceding-sibling | 888 / 0.85 | 909 / 0.83 | 368 / 0.15 | 679 / 0.81 | 0.41 | 0.76 |
| ancestor | 1,308 / 1.62 | 1,325 / 1.62 | 783 / 1.24 | 1,050 / 1.65 | 0.60 | 0.80 |
| post-order | 1,770 / 0.76 | 1,812 / 0.74 | 778 / 0.15 | 1,331 / 0.74 | 0.44 | 0.75 |
| level-order | 713 / 0.54 | 715 / 0.53 | 609 / 0.50 | 612 / 0.53 | 0.85 | 0.86 |

### Axes, Supply History 1, write transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 2,868 / 5.43 | 2,856 / 5.48 | 2,261 / 4.36 | 2,656 / 5.02 | 0.79 | 0.93 |
| descendant | 2,420 / 3.50 | 2,412 / 3.50 | 1,867 / 2.72 | 2,236 / 3.09 | 0.77 | 0.92 |
| following | 6,755 / 9.28 | 6,729 / 9.28 | 5,073 / 7.73 | 6,181 / 8.14 | 0.75 | 0.92 |
| preceding | 5,073 / 6.69 | 5,055 / 6.69 | 3,942 / 5.48 | 4,679 / 5.90 | 0.78 | 0.92 |
| following-sibling | 2,825 / 4.38 | 2,815 / 4.41 | 2,174 / 3.24 | 2,605 / 3.93 | 0.77 | 0.92 |
| preceding-sibling | 3,512 / 5.17 | 3,499 / 5.15 | 2,728 / 3.91 | 3,246 / 4.60 | 0.78 | 0.92 |
| ancestor | 4,239 / 5.87 | 4,217 / 5.84 | 3,911 / 4.70 | 4,010 / 4.83 | 0.92 | 0.95 |
| post-order | 6,970 / 9.28 | 6,944 / 9.28 | 5,292 / 7.72 | 6,398 / 8.13 | 0.76 | 0.92 |
| level-order | 2,516 / 3.86 | 2,506 / 3.85 | 1,972 / 2.83 | 2,333 / 3.47 | 0.78 | 0.93 |

### Axes, Supply History 1, write transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 2,867 / 5.04 | 2,854 / 5.11 | 2,239 / 4.19 | 2,658 / 4.59 | 0.78 | 0.93 |
| descendant | 3,197 / 4.78 | 3,178 / 4.80 | 2,499 / 3.91 | 2,953 / 4.22 | 0.78 | 0.92 |
| following | 6,751 / 9.54 | 6,712 / 9.50 | 5,112 / 8.43 | 6,197 / 8.48 | 0.76 | 0.92 |
| preceding | 5,109 / 7.00 | 5,081 / 6.99 | 3,994 / 6.26 | 4,723 / 6.29 | 0.78 | 0.92 |
| following-sibling | 2,850 / 4.23 | 2,834 / 4.21 | 2,161 / 3.28 | 2,631 / 3.74 | 0.76 | 0.92 |
| preceding-sibling | 3,564 / 5.02 | 3,546 / 5.04 | 2,727 / 4.02 | 3,298 / 4.51 | 0.76 | 0.93 |
| ancestor | 5,135 / 7.95 | 5,103 / 7.98 | 4,163 / 6.90 | 4,761 / 7.19 | 0.81 | 0.93 |
| post-order | 7,463 / 9.94 | 7,423 / 9.94 | 5,665 / 8.31 | 6,869 / 8.75 | 0.76 | 0.92 |
| level-order | 2,619 / 4.93 | 2,600 / 4.89 | 2,327 / 3.36 | 2,446 / 4.28 | 0.89 | 0.93 |

### Axes, ClickBench, read transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 689 / 0.95 | 696 / 0.95 | 297 / 0.39 | 528 / 0.93 | 0.43 | 0.77 |
| descendant | 745 / 0.65 | 752 / 0.66 | 354 / 0.12 | 586 / 0.64 | 0.48 | 0.79 |
| following | 1,560 / 0.66 | 1,579 / 0.66 | 573 / 0.11 | 1,083 / 0.63 | 0.37 | 0.69 |
| preceding | 1,227 / 0.66 | 1,240 / 0.67 | 545 / 0.11 | 904 / 0.63 | 0.44 | 0.74 |
| following-sibling | 673 / 0.70 | 680 / 0.71 | 278 / 0.14 | 508 / 0.67 | 0.41 | 0.76 |
| preceding-sibling | 698 / 0.72 | 704 / 0.71 | 295 / 0.13 | 528 / 0.68 | 0.42 | 0.76 |
| ancestor | 1,611 / 2.41 | 1,617 / 2.41 | 958 / 0.33 | 937 / 0.50 | 0.59 | 0.58 |
| post-order | 1,696 / 0.67 | 1,716 / 0.68 | 708 / 0.11 | 1,216 / 0.64 | 0.42 | 0.72 |
| level-order | 758 / 0.69 | 765 / 0.70 | 375 / 0.14 | 599 / 0.67 | 0.50 | 0.79 |

### Axes, ClickBench, read transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 732 / 1.59 | 738 / 1.59 | 340 / 0.96 | 576 / 1.62 | 0.46 | 0.79 |
| descendant | 758 / 0.73 | 765 / 0.72 | 365 / 0.12 | 599 / 0.72 | 0.48 | 0.79 |
| following | 1,580 / 1.58 | 1,600 / 1.57 | 588 / 0.60 | 1,089 / 1.03 | 0.37 | 0.69 |
| preceding | 1,362 / 2.02 | 1,377 / 2.01 | 600 / 0.82 | 1,010 / 1.23 | 0.44 | 0.74 |
| following-sibling | 672 / 0.76 | 679 / 0.76 | 278 / 0.10 | 512 / 0.74 | 0.41 | 0.76 |
| preceding-sibling | 693 / 0.72 | 701 / 0.76 | 292 / 0.09 | 529 / 0.75 | 0.42 | 0.76 |
| ancestor | 1,275 / 1.61 | 1,286 / 1.62 | 732 / 1.18 | 1,025 / 1.62 | 0.57 | 0.80 |
| post-order | 1,724 / 0.73 | 1,744 / 0.73 | 731 / 0.08 | 1,249 / 0.70 | 0.42 | 0.72 |
| level-order | 1,066 / 2.59 | 1,073 / 2.37 | 952 / 2.39 | 969 / 2.53 | 0.89 | 0.91 |

### Axes, ClickBench, write transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 2,859 / 4.21 | 2,848 / 4.20 | 2,142 / 3.99 | 2,587 / 3.73 | 0.75 | 0.90 |
| descendant | 2,796 / 3.75 | 2,786 / 3.71 | 2,086 / 3.47 | 2,527 / 3.26 | 0.75 | 0.90 |
| following | 7,899 / 9.72 | 7,861 / 9.72 | 5,740 / 9.08 | 7,062 / 8.58 | 0.73 | 0.89 |
| preceding | 5,672 / 7.87 | 5,648 / 7.82 | 4,236 / 7.42 | 5,120 / 6.89 | 0.75 | 0.90 |
| following-sibling | 2,843 / 3.79 | 2,832 / 3.80 | 2,121 / 3.44 | 2,570 / 3.34 | 0.75 | 0.90 |
| preceding-sibling | 3,012 / 4.18 | 3,002 / 4.14 | 2,280 / 4.15 | 2,739 / 3.65 | 0.76 | 0.91 |
| ancestor | 4,784 / 5.91 | 4,765 / 5.90 | 4,254 / 5.04 | 4,349 / 4.85 | 0.89 | 0.91 |
| post-order | 8,106 / 9.79 | 8,068 / 9.77 | 5,952 / 9.13 | 7,273 / 8.63 | 0.73 | 0.90 |
| level-order | 2,885 / 3.65 | 2,875 / 3.64 | 2,175 / 3.20 | 2,616 / 3.26 | 0.75 | 0.91 |

### Axes, ClickBench, write transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 2,907 / 5.18 | 2,890 / 5.12 | 2,174 / 5.06 | 2,632 / 4.66 | 0.75 | 0.91 |
| descendant | 2,903 / 4.59 | 2,886 / 4.57 | 2,162 / 4.70 | 2,619 / 4.14 | 0.74 | 0.90 |
| following | 7,934 / 10.50 | 7,885 / 10.47 | 5,761 / 10.14 | 7,087 / 9.40 | 0.73 | 0.89 |
| preceding | 6,246 / 9.29 | 6,211 / 9.28 | 4,668 / 9.24 | 5,631 / 8.41 | 0.75 | 0.90 |
| following-sibling | 2,848 / 4.12 | 2,832 / 4.14 | 2,106 / 4.01 | 2,570 / 3.63 | 0.74 | 0.90 |
| preceding-sibling | 3,016 / 4.64 | 2,999 / 4.63 | 2,259 / 4.65 | 2,735 / 4.10 | 0.75 | 0.91 |
| ancestor | 5,712 / 7.91 | 5,679 / 7.89 | 4,483 / 7.59 | 5,175 / 7.15 | 0.78 | 0.91 |
| post-order | 8,266 / 10.32 | 8,218 / 10.33 | 6,051 / 9.57 | 7,419 / 9.18 | 0.73 | 0.90 |
| level-order | 3,728 / 6.16 | 3,705 / 6.14 | 3,306 / 5.55 | 3,446 / 6.64 | 0.89 | 0.92 |

### Axes, JSONBench, read transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 863 / 1.64 | 870 / 1.64 | 452 / 0.76 | 716 / 1.62 | 0.52 | 0.83 |
| descendant | 718 / 0.95 | 721 / 0.94 | 396 / 0.14 | 608 / 0.91 | 0.55 | 0.85 |
| following | 1,439 / 0.93 | 1,450 / 0.92 | 633 / 0.13 | 1,107 / 0.90 | 0.44 | 0.77 |
| preceding | 1,362 / 0.97 | 1,371 / 0.96 | 702 / 0.15 | 1,111 / 0.92 | 0.52 | 0.82 |
| following-sibling | 952 / 1.71 | 958 / 1.71 | 476 / 0.52 | 766 / 1.65 | 0.50 | 0.80 |
| preceding-sibling | 1,315 / 1.74 | 1,325 / 1.75 | 599 / 0.53 | 1,031 / 1.68 | 0.46 | 0.78 |
| ancestor | 1,246 / 1.79 | 1,250 / 1.79 | 741 / 0.25 | 795 / 0.43 | 0.59 | 0.64 |
| post-order | 1,558 / 0.96 | 1,568 / 0.95 | 752 / 0.15 | 1,238 / 0.91 | 0.48 | 0.79 |
| level-order | 761 / 1.74 | 765 / 1.75 | 456 / 0.55 | 648 / 1.69 | 0.60 | 0.85 |

### Axes, JSONBench, read transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 921 / 2.20 | 928 / 2.24 | 471 / 1.18 | 779 / 2.25 | 0.51 | 0.85 |
| descendant | 833 / 1.07 | 838 / 1.11 | 442 / 0.29 | 706 / 1.10 | 0.53 | 0.85 |
| following | 1,451 / 1.94 | 1,461 / 1.83 | 622 / 0.41 | 1,117 / 1.37 | 0.43 | 0.77 |
| preceding | 1,425 / 3.39 | 1,434 / 3.14 | 727 / 0.58 | 1,133 / 1.54 | 0.51 | 0.80 |
| following-sibling | 980 / 1.74 | 988 / 1.78 | 440 / 0.44 | 785 / 1.71 | 0.45 | 0.80 |
| preceding-sibling | 1,372 / 1.76 | 1,382 / 1.76 | 601 / 0.39 | 1,064 / 1.74 | 0.44 | 0.78 |
| ancestor | 854 / 0.90 | 861 / 0.90 | 493 / 0.51 | 717 / 0.90 | 0.58 | 0.84 |
| post-order | 1,691 / 1.49 | 1,702 / 1.43 | 825 / 0.43 | 1,350 / 1.09 | 0.49 | 0.80 |
| level-order | 783 / 0.69 | 788 / 0.70 | 668 / 0.57 | 708 / 0.69 | 0.85 | 0.90 |

### Axes, JSONBench, write transaction, the whole store

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 3,888 / 6.67 | 3,873 / 6.67 | 2,941 / 5.76 | 3,597 / 6.11 | 0.76 | 0.93 |
| descendant | 2,646 / 4.37 | 2,636 / 4.38 | 2,044 / 3.72 | 2,443 / 4.00 | 0.77 | 0.92 |
| following | 7,413 / 11.18 | 7,383 / 11.19 | 5,622 / 10.03 | 6,817 / 10.02 | 0.76 | 0.92 |
| preceding | 6,548 / 9.61 | 6,523 / 9.61 | 5,058 / 8.51 | 6,054 / 8.58 | 0.77 | 0.92 |
| following-sibling | 4,246 / 7.47 | 4,229 / 7.49 | 3,286 / 6.34 | 3,913 / 6.84 | 0.77 | 0.92 |
| preceding-sibling | 6,654 / 10.81 | 6,628 / 10.84 | 5,037 / 9.48 | 6,137 / 9.81 | 0.76 | 0.92 |
| ancestor | 3,977 / 5.59 | 3,962 / 5.59 | 3,440 / 4.78 | 3,715 / 4.64 | 0.87 | 0.93 |
| post-order | 7,645 / 11.19 | 7,615 / 11.22 | 5,843 / 10.02 | 7,031 / 10.05 | 0.76 | 0.92 |
| level-order | 2,772 / 5.34 | 2,762 / 5.36 | 2,202 / 4.12 | 2,568 / 4.99 | 0.79 | 0.93 |

### Axes, JSONBench, write transaction, one page

| Operation | Main | Joined format | Rows | Slotted now | Rows / main | Slotted / main |
|---|---:|---:|---:|---:|---:|---:|
| child | 4,069 / 8.15 | 4,056 / 8.17 | 3,039 / 6.75 | 3,774 / 7.62 | 0.75 | 0.93 |
| descendant | 3,597 / 5.76 | 3,585 / 5.79 | 2,746 / 5.15 | 3,342 / 5.27 | 0.76 | 0.93 |
| following | 7,484 / 11.59 | 7,457 / 11.63 | 5,669 / 10.66 | 6,888 / 10.56 | 0.76 | 0.92 |
| preceding | 6,730 / 10.38 | 6,708 / 10.41 | 5,198 / 9.58 | 6,250 / 9.68 | 0.77 | 0.93 |
| following-sibling | 4,484 / 7.84 | 4,469 / 7.86 | 3,416 / 6.72 | 4,131 / 7.17 | 0.76 | 0.92 |
| preceding-sibling | 7,156 / 11.53 | 7,131 / 11.59 | 5,322 / 10.17 | 6,601 / 10.50 | 0.74 | 0.92 |
| ancestor | 3,900 / 5.68 | 3,886 / 5.67 | 2,959 / 5.07 | 3,627 / 5.12 | 0.76 | 0.93 |
| post-order | 8,301 / 12.14 | 8,272 / 12.17 | 6,304 / 11.02 | 7,653 / 10.98 | 0.76 | 0.92 |
| level-order | 2,976 / 5.16 | 2,967 / 5.03 | 2,567 / 3.70 | 2,710 / 4.43 | 0.86 | 0.91 |

## Commits and loads

Millions of instructions and thousands of L1 data misses, for a small change by commit, for the others by page of 1,024 nodes that the commit or the load writes. The changes are in the
count. Code of the first compiler tier, so that it does not depend on when the second one is ready.

| Data | Work | Main | Joined format | This branch | Instructions |
|---|---|---:|---:|---:|---:|
| Supply History 1 | commit of a small change | 53.74 / 65.6 | 53.57 / 65.5 | 22.76 / 46.9 | -57.6 % |
| Supply History 1 | commit of a change on every page | 68.79 / 49.4 | 68.66 / 49.7 | 16.25 / 24.2 | -76.4 % |
| Supply History 1 | commit of a change of every tenth record | 69.66 / 57.5 | 69.51 / 57.9 | 18.72 / 28.0 | -73.1 % |
| Supply History 1 | load | 58.54 / 139.8 | 58.42 / 122.0 | 51.03 / 112.2 | -12.8 % |
| JSONBench | commit of a small change | 42.81 / 66.1 | 42.69 / 66.9 | 25.16 / 55.1 | -41.2 % |
| JSONBench | commit of a change on every page | 69.37 / 67.3 | 69.04 / 67.4 | 23.67 / 44.1 | -65.9 % |
| JSONBench | commit of a change of every tenth record | 65.34 / 68.0 | 65.01 / 68.3 | 23.79 / 44.7 | -63.6 % |
| JSONBench | load | 65.26 / 159.9 | 65.23 / 159.0 | 61.45 / 150.9 | -5.8 % |
| generated contracts | commit of a small change | 44.08 / 61.1 | 43.98 / 61.4 | 25.57 / 50.3 | -42.0 % |
| generated contracts | commit of a change on every page | 69.03 / 54.0 | 68.86 / 53.7 | 18.94 / 30.0 | -72.6 % |
| generated contracts | commit of a change of every tenth record | 68.49 / 63.0 | 68.30 / 63.2 | 49.95 / 43.6 | -27.1 % |
| generated contracts | load | 60.63 / 153.7 | 60.56 / 154.9 | 55.33 / 146.6 | -8.7 % |
