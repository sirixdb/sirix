# Packed gaps: the form of long posting lists

The form of the 1.0 format. The project owner decided for it on 2 January 2027 under two conditions: no read and no commit is more than 4 % slower on the laptop, with no more allocations
or page reads, and the proof that nothing is lost holds. It is the only form: nothing reads or writes the one before. What is stored is
specified in [FMT-290](../spec/FMT-disk-format.md#fmt-290--long-posting-lists) and [FMT-291](../spec/FMT-disk-format.md#fmt-291--keys-of-the-live-names);
this document says what was compared, what was measured and what was rejected.

- [What changes](#what-changes)
- [The four forms](#the-four-forms)
- [Bytes](#bytes)
- [Reads](#reads)
- [The writer](#the-writer)
- [The whole engine](#the-whole-engine)
- [Time](#time)
- [The measurement that decides](#the-measurement-that-decides)
- [Proof that nothing is lost](#proof-that-nothing-is-lost)
- [How it is checked](#how-it-is-checked)
- [Choices and their price](#choices-and-their-price)

## What changes

An index keeps for each key the list of its node keys, cut into chunks of 65,536. A chunk of up to 64 node keys is stored as it was. A longer
one was the serialized form of the Java class `Roaring64Bitmap`; now it is *packed gaps* (blocks of 128 distances, each in as few bits as the largest of the block
needs, behind a directory with the first key and the place of each block), or a bitmap up to the last key where that is shorter. A name page keeps the
keys of its live names in the same kind of blocks.

What does not change: the keys of an index, the deltas that a writer appends to a long list and folds at the sixteenth, the side pages, the
chunks, every other page.

## The four forms

| | Form | Who owns it | Documented |
|---|---|---|---|
| (a) | today: `ff` and `Roaring64Bitmap#serialize` of RoaringBitmap 1.6.14 | the library, internal | no |
| (b1) | the portable 64-bit form | the library's authors | [RoaringFormatSpec](https://github.com/RoaringBitmap/RoaringFormatSpec) |
| (b2) | the portable 32-bit form for each chunk, with runs | the same | the same |
| (c) | packed gaps, chosen | this project | FMT-290, FMT-291 |

(a) cannot be frozen in good faith: no text describes it and a later version of the library may write other bytes. (b1) spends twelve bytes of each list on
high bits that are always 0 in a chunk; it is (b2) with more bytes, so only (b2) was measured further.

## Bytes

Bytes of one list as it is stored, all chunks together. "Random" are keys drawn from 2^40: no chunk has more than 64 of them, so no long list exists and
all forms are equal.

| Keys | Gaps | Today | Portable 32 bit | Packed gaps |
|---:|---|---:|---:|---:|
| 65 | 1 | 189 | 15 | 12 |
| 65 | 1 to 15 | 189 | 146 | 44 |
| 65 | 1 to 1,000 | 189 | 146 | 92 |
| 65 | random | 650 | 650 | 650 |
| 100 | 1 | 259 | 15 | 12 |
| 100 | 1 to 15 | 259 | 216 | 62 |
| 100 | 1 to 1,000 | 259 | 216 | 136 |
| 100 | random | 1,000 | 1,000 | 1,000 |
| 1,000 | 1 | 2,059 | 15 | 61 |
| 1,000 | 1 to 15 | 2,059 | 2,016 | 561 |
| 1,000 | 1 to 1,000 | 2,472 | 2,128 | 1,363 |
| 1,000 | random | 10,000 | 10,000 | 10,000 |
| 10,000 | 1 | 8,251 | 15 | 558 |
| 10,000 | 1 to 15 | 11,986 | 11,900 | 5,563 |
| 10,000 | 1 to 1,000 | 24,762 | 21,494 | 13,944 |
| 10,000 | random | 99,998 | 99,998 | 99,998 |
| 100,000 | 1 | 16,502 | 30 | 5,484 |
| 100,000 | 1 to 15 | 102,311 | 101,752 | 55,564 |
| 100,000 | 1 to 1,000 | 245,318 | 212,466 | 136,701 |
| 100,000 | random | 999,372 | 999,372 | 999,372 |

Only for keys without any gap is the portable form shorter, because it stores a run as its two ends.

**Whole stores.** The 71 databases of the format corpus take 10,275,228 bytes instead of 10,389,640 (−1.1 %); 69 are smaller, none is larger. Counted are the data files up to their last byte that is not zero, both sides written by the generator of this branch. Few lists there are long: 153 of 7,270.
As they are stored, after their changes, these take 30,409 bytes instead of 119,975. For the other forms the lists of 70 databases were written anew:

| Corpus | Today | Portable 64 bit | Portable 32 bit | Packed gaps |
|---|---:|---:|---:|---:|
| 151 long lists, written anew | 103,473 | 98,792 | 96,980 | 16,630 |
| the keys of live names | 29,012 | 16,410 | 11,394 | 2,744 |

**Revisions.** Bytes that one commit writes which adds one key to one list, the mean of 48 commits after 60 others:

| Keys, gaps | Sliding snapshot | Full | Incremental | Differential |
|---|---:|---:|---:|---:|
| 1,000, 1 to 15 | 575 → 437 | 592 → 454 | 567 → 429 | 568 → 430 |
| 1,000, 1 to 1,000 | 688 → 674 | 1,116 → 1,102 | 717 → 703 | 719 → 705 |
| 10,000, 1 to 15 | 821 → 645 | 897 → 720 | 819 → 643 | 820 → 644 |
| 100,000, 1 to 15 | 844 → 645 | 1,574 → 976 | 852 → 653 | 1,022 → 723 |

Most of such a commit is the pages above the list, which do not change. A list itself is written again only at every sixteenth change of a chunk.

## Reads

Counted with cachegrind in a compiled steady state: instructions, bytes allocated, misses of a first-level cache of 32 KiB. "Today → packed gaps"; the portable 32-bit form was
measured where the library reads it as it is stored, without the engine around it.

**One key** (packed gaps allocate nothing):

| Keys, gaps | Instructions | Allocated today | Cache misses | Portable 32 bit, instructions |
|---|---:|---:|---:|---:|
| 65, 1 to 15 | 1,298 → 415 | 688 | 12 → 1.2 | 356 |
| 65, 1 to 1,000 | 1,299 → 570 | 688 | 12 → 1.3 | 359 |
| 1,000, 1 to 15 | 1,692 → 598 | 2,552 | 41 → 1.3 | 433 |
| 1,000, 1 to 1,000 | 1,311 → 826 | 805 | 14 → 1.3 | 376 |
| 10,000, 1 to 15 | 2,361 → 641 | 6,512 | 120 → 1.3 | 356 |
| 10,000, 1 to 1,000 | 1,633 → 1,062 | 870 | 27 → 3.5 | 377 |
| 100,000, 1 to 15 | 3,304 → 676 | 8,447 | 274 → 2.7 | 375 |
| 100,000, 1 to 1,000 | 1,363 → 1,072 | 844 | 24 → 6.6 | |

The test reads the directory and one block.

**All keys, intersection and union** of two lists, as the indexes read them into one set:

| Gaps 1 to 15 | Instructions | Allocated | Cache misses |
|---|---:|---:|---:|
| all of 65 | 7,938 → 2,453 | 1,672 → 552 | 27 → 11 |
| all of 1,000 | 487,851 → 357,353 | 84,096 → 79,008 | 2,679 → 1,300 |
| all of 10,000 | 5,740,071 → 4,604,091 | 809,288 → 783,392 | 17,703 → 14,203 |
| all of 100,000 | 78.4 M → 68.07 M | 10.42 M → 10.20 M | 221,765 → 211,615 |
| intersection, 65 | 55,731 → 44,538 | 14,288 → 12,048 | 225 → 192 |
| intersection, 1,000 | 775,741 → 623,222 | 167,720 → 157,776 | 3,132 → 2,644 |
| intersection, 10,000 | 10.26 M → 7.73 M | 1.62 M → 1.57 M | 40,092 → 28,452 |
| union, 65 | 57,053 → 45,858 | 14,616 → 12,376 | 230 → 197 |
| union, 1,000 | 806,839 → 642,441 | 171,576 → 161,816 | 3,281 → 2,692 |
| union, 10,000 | 9.61 M → 7.74 M | 1.63 M → 1.57 M | 31,688 → 28,551 |

This table is the work of the whole read, which spends most of it in building a set of 64-bit keys from either form. The portable form can be combined as it is stored, container by container, without that set. Measured so,
chunk by chunk and without the engine, both forms are far below the table, and the portable one is ahead:

| Two lists, gaps 1 to 15, chunk by chunk | Portable 32 bit: instructions, allocated | Packed gaps |
|---|---:|---:|
| intersection, 65 | 3,375, 896 | 5,768, 0 |
| intersection, 1,000 | 32,589, 4,624 | 90,661, 0 |
| union, 65 | 4,618, 1,176 | 6,131, 0 |
| union, 1,000 | 57,114, 8,640 | 95,181, 0 |

No index reads that way today, and none does with packed gaps.

**The valid-time index**, which reads chunk by chunk:

| | Instructions | Allocated | Cache misses |
|---|---:|---:|---:|
| walk over 65 keys | 10,035 → 5,057 | 1,632 → 376 | 31.6 → 11.8 |
| walk over 1,000 | 83,459 → 32,060 | 5,384 → 376 | 132 → 12.5 |
| walk over 1,000, gaps to 1,000 | 113,555 → 54,731 | 11,464 → 376 | 192 → 12.6 |
| walk over 100,000 | 10.61 M → 2,986,006 | 217,720 → 376 | 16,985 → 12,874 |
| count of 65 | 3,896 → 2,518 | 1,320 → 248 | 26.7 → 9.7 |
| count of 1,000 | 4,551 → 2,670 | 5,056 → 248 | 85 → 9.8 |
| count of 100,000 | 85,506 → 45,958 | 213,184 → 248 | 5,331 → 1,111 |
| a common key of two lists of 65 | 9,336 → 7,211 | 2,872 → 456 | 45.4 → 7.6 |
| of two of 1,000 | 11,057 → 8,861 | 10,344 → 456 | 168 → 7.5 |
| of two of 1,000, gaps to 1,000 | 10,603 → 10,090 | 3,392 → 456 | 53.6 → 7.6 |
| of two of 100,000 | 21,400 → 14,303 | 35,304 → 520 | 1,068 → 315 |

None of these reads takes more instructions than today. For a common key one of the lists is compared as its keys come out of the packed bits; when both
were written out first, two lists of 1,000 with gaps to 1,000 took 12,177.

**Keys of the live names**, the list of one dictionary, read when it is opened:

| Names | Instructions | Allocated |
|---|---:|---:|
| 20, every second number | 2,631 → 1,331 | 816 → 192 |
| 200 | 12,761 → 7,492 | 1,176 → 192 |
| 2,000 | 112,370 → 69,258 | 4,776 → 192 |
| 200, gaps to 30 | 12,760 → 11,466 | 1,176 → 192 |

## The writer

A writer appends each change of a long list as a delta, as before, and packs the list again at the sixteenth.
It then decodes only the block that a change falls into; the bytes of the others are copied. Where the new gap fits into the width of the block, the block is not decoded either: the numbers behind the change are shifted.
It is packed again when its least gap is gone or its width is more than one bit too many. This is done for up to 64 changed keys at once; to unite two long lists, both are read and written anew.

| One key, mean over whole cycles of 16 | Instructions | Allocated | Cache misses |
|---|---:|---:|---:|
| add to 1,000, gaps 1 to 15 | 12,227 → 11,282 | 1,397 → 489 | 79.9 → 22.0 |
| add to 1,000, gaps to 1,000 | 32,647 → 27,912 | 2,462 → 781 | 118 → 83.8 |
| add to 100,000, gaps 1 to 15 | 34,809 → 30,343 | 5,203 → 812 | 383 → 246 |
| remove from 1,000, gaps 1 to 15 | 11,577 → 10,992 | 1,048 → 488 | 72.1 → 21.7 |
| remove from 1,000, gaps to 1,000 | 33,542 → 28,866 | 2,435 → 768 | 131 → 102 |
| remove from 100,000, gaps 1 to 15 | 40,707 → 35,999 | 5,524 → 881 | 446 → 303 |

What is allocated belongs to the pages that the writer changes; the change of the list itself allocates nothing. The rows for 100,000 are counted after 430,000 changes.

**The first commits.** A new process opens a store with two lists of 100,000 keys, gaps 1 to 15, and changes keys of one of them. The counts are instructions for one commit, the mean of the first one, ten or
hundred, with everything that the process loads on the way. "First level" is the code of the first compiler, which a process runs with counters until the second compiler has done its work:

| Code | Change | Keys a commit | First commit | First 10 | First 100 |
|---|---|---:|---:|---:|---:|
| interpreter | add | 1 | 386.0 → 367.3 M | 71.3 → 64.0 M | 41.5 → 33.0 M |
| interpreter | add | 100 | 467.9 → 442.8 M | 809.4 → 532.0 M | 826.3 → 547.2 M |
| interpreter | remove | 1 | 367.4 → 354.1 M | 68.9 → 60.8 M | 41.9 → 33.3 M |
| interpreter | remove | 100 | 468.5 → 442.9 M | 825.1 → 556.8 M | 859.0 → 579.5 M |
| first level, with counters | add | 100 | 392.4 → 373.6 M | 254.4 → 225.7 M | 100.5 → 80.0 M |
| first level, with counters | add | 1,000 | 1,432.2 → 1,275.4 M | 547.2 → 458.4 M | 216.7 → 190.2 M |
| first level, with counters | remove | 100 | 384.5 → 373.3 M | 255.4 → 228.8 M | 102.2 → 82.4 M |
| first level, with counters | remove | 1,000 | 1,439.9 → 1,309.9 M | 553.0 → 474.7 M | 357.6 → 288.1 M |
| first level | add | 1 | 241.1 → 237.7 M | 52.1 → 51.2 M | 19.5 → 18.5 M |
| first level | add | 100 | 331.3 → 323.1 M | 161.4 → 144.8 M | 48.0 → 39.6 M |
| first level | add | 1,000 | 972.4 → 867.2 M | 260.4 → 220.8 M | 83.6 → 71.5 M |
| first level | remove | 1 | 235.9 → 232.8 M | 50.3 → 48.7 M | 19.5 → 18.4 M |
| first level | remove | 100 | 331.1 → 322.7 M | 162.1 → 146.9 M | 48.8 → 40.5 M |

Every pair also allocates less, writes fewer bytes or as many, and has fewer cache misses: 100 commits of 100 added keys in the interpreter allocate 1,220,310 → 579,528 bytes each, write 47,989 → 30,537 and miss 5.78 M → 5.06 M times.
**While the compiler works.** With the default settings of the JVM, 1,000 keys a commit, the mean of 50 commits, split into the code of the program and the rest, which is nearly all work of the compiler:

| Change | All instructions | Java code | Compiler and JVM |
|---|---:|---:|---:|
| add, the first 50 commits | 324.3 → 287.0 M | 51.0 → 42.7 M | 273.3 → 244.3 M |
| remove, the first 50 | 289.6 → 299.9 M | 55.4 → 41.8 M | 234.2 → 258.1 M |
| remove, the 50 after them | 96.3 → 101.2 M | 37.4 → 26.6 M | 58.9 → 74.6 M |
| remove, after 400 commits that took keys out and in | 80.5 → 69.9 M | 34.2 → 23.2 M | 46.3 → 46.7 M |

The Java code is cheaper from the first commit on. Only where a list does nothing but shrink do all threads together have more to do than today, 3.6 % in the first 50 commits and 5 % in the next, in which the list runs empty. That is the compiler: the largest method of the writer, `PackedGaps#changeGaps`, is code of our own that has to be compiled, where
RoaringBitmap has several small methods. It was compiled three times over, because the first block that became too small, and the first one no longer tight, were branches that the compiler had left out. Both are written without that branch now, which took 4 % off adding,
1 % off removing from the start and 20 % after 400 commits. What is left are cases that the writer had not met before, such as gaps that need a second byte or a chunk that becomes a small list. Each is compiled once in the life of a process, on the threads of the compiler.

Changes one after another in one transaction, without a commit in between, had been reported as dearer until the writer is compiled: 31,498 instructions today and 40,971 with packed gaps after 115,000 of them. That was one window of 300 changes in
which the compiler was at work on one side only. Counted at five points of the way, and in the code of the first compiler, no window is dearer:

| One key added to 100,000, in one transaction | Instructions | Allocated | Cache misses |
|---|---:|---:|---:|
| first level, with counters | 342,016 → 286,992 | 5,609 → 1,048 | 2,873 → 2,336 |
| first level | 116,642 → 85,798 | 5,609 → 1,048 | 551 → 201 |
| default, after 200 rounds | 38,932 → 34,220 | 5,153 → 886 | 482 → 320 |
| default, after 600 | 93,154 → 62,234 | 5,261 → 889 | 1,201 → 684 |
| default, after 1,200 | 50,153 → 45,388 | 5,235 → 882 | 600 → 451 |
| default, after 2,400 | 45,860 → 41,655 | 5,202 → 836 | 551 → 409 |
| default, after 4,500 | 45,698 → 41,409 | 5,147 → 802 | 544 → 409 |
| default, after 4,500, one key removed | 57,702 → 52,231 | 5,594 → 897 | 680 → 517 |

The two rows at the end are counted with the writer as it is now, the others just before its last change, which put one comparison in the place of two.

A first commit can also look dearer than it is where the same process has built the lists before: building them today loads the classes of RoaringBitmap, which packed gaps load with the first change (22 to 29 ms and 35 to 41 ms in the interpreter). In a process that only opens the store both load them then.

| A commit that changes 100 lists | Instructions | Allocated | Bytes written | Cache misses |
|---|---:|---:|---:|---:|
| add to 1,000, gaps 1 to 15 | 14.71 M → 12.89 M | 1,224,522 → 449,996 | 17,823 → 8,246 | 171,816 → 128,446 |
| add to 1,000, gaps to 1,000 | 39.37 M → 37.81 M | 1,211,398 → 1,019,114 | 37,150 → 34,413 | 253,867 → 232,160 |
| add to 650, gaps to 1,000 | 25.77 M → 24.51 M | 914,287 → 721,769 | 23,051 → 22,279 | 147,119 → 132,865 |
| remove from 1,000, gaps 1 to 15 | 22.06 M → 18.91 M | 941,175 → 449,800 | 17,649 → 8,227 | 256,756 → 207,772 |
| remove from 1,000, gaps to 1,000 | 29.33 M → 28.83 M | 1,205,028 → 1,016,843 | 37,226 → 34,496 | 104,596 → 100,563 |
| remove from 650, gaps to 1,000 | 28.45 M → 26.98 M | 910,247 → 720,849 | 23,102 → 22,302 | 190,439 → 173,247 |

The mean of 288 commits after 240 others, each with one key for every list; the keys come back in turn, so that the lists keep their length. Two runs of the same case differ by up to
6 %, because the compiler does not inline the same calls each time. Removing from 1,000 with gaps to 1,000 had been reported with 0.3 % more instructions and 2.7 % more cache misses for that reason; counted again it has 4 % and 9 % fewer. Its row is counted after 960 commits, where both sides have settled.

Writing the keys of 20, 200 and 2,000 live names takes 2,638, 36,568 and 603,890 instructions instead of 8,733, 103,463 and 1,338,385, and 200, 1,640 and 16,072
bytes instead of 1,976, 16,400 and 165,416.

## The whole engine

The cases of the [harness](#the-measurement-that-decides) on a store of 200,000 records with four indexes, "before → after", each for one operation:

| Case | Instructions | Change | Cache misses | Allocated, bytes | Page reads | Bytes written |
|---|---:|---:|---:|---:|---:|---:|
| point lookup, list of 100 | 100,111 → 97,681 | −2.4 % | 400 → 392 | 18,720 → 18,720 | 0 | 0 |
| point lookup, list of 1,000 | 1,100,650 → 965,306 | −12.3 % | 3,005 → 2,653 | 140,491 → 120,379 | 4.78 → 4.78 | 0 |
| point lookup, a fifth of all | 29.32 M → 27.54 M | −6.0 % | 79,320 → 77,152 | 4.38 M → 4.25 M | 13 → 13 | 0 |
| range, three tenths of all | 72.21 M → 63.48 M | −12.1 % | 166,659 → 140,066 | 7.85 M → 6.56 M | 287 → 287 | 0 |
| whole CAS index | 196.81 M → 185.88 M | −5.5 % | 466,846 → 454,820 | 25.94 M → 25.24 M | 300 → 300 | 0 |
| whole PATH index | 146.94 M → 131.43 M | −10.6 % | 330,540 → 324,087 | 20.10 M → 19.87 M | 0 | 0 |
| one name of the NAME index | 147.37 M → 130.43 M | −11.5 % | 331,507 → 323,355 | 20.10 M → 19.87 M | 0 | 0 |
| valid at an instant | 16.35 M → 12.93 M | −20.9 % | 16,343 → 5,549 | 695,355 → 146,562 | 274.09 → 274.09 | 0 |
| open, then a list of 1,000 | 7.74 M → 7.58 M | −2.2 % | 55,200 → 56,618 | 429,969 → 407,592 | 22.75 → 22.75 | 0 |
| open, then a range | 79.98 M → 72.89 M | −8.9 % | 245,595 → 228,672 | 8.28 M → 6.94 M | 339 → 339 | 0 |
| commit that changes one key | 12.60 M → 12.56 M | −0.4 % | 87,174 → 78,383 | 944,245 → 848,433 | 31.44 → 29.44 | 75,871 → 60,875 |
| commit that changes 100 keys | 640.56 M → 635.00 M | −0.9 % | 2.50 M → 2.10 M | 16.84 M → 8.19 M | 458.85 → 442.67 | 625,928 → 419,637 |
| load with four indexes | 5,016 M → 4,045 M | −19.4 % | 99.12 M → 38.99 M | 2,094 M → 203.06 M | 31 → 31 | 582,400 → 484,240 |
| indexes built afterwards | 2,873 M → 2,610 M | −9.2 % | 19.14 M → 15.42 M | 202.61 M → 103.17 M | 107 → 107 | 254,117 → 152,149 |

Instructions and misses are those of Valgrind's cachegrind, which counts like callgrind: one process for each case and side, after it was compiled. The allocated bytes are those of the same processes, so what the compiler could keep off the heap is not in them.
The two cases at the end load 5,000 records, elsewhere 20,000.

No case takes more instructions, allocates more, reads more pages or writes more bytes. Three had been reported with more cache misses. What they come from, found with a log of every miss:

- **The whole CAS index, 11 %.** 41,963 of the 50,623 added misses were first writes to new objects, and nearly all of them missed the last level too. The reader made an array of one `long` for each key that it put
  into a bitmap ([write-up](postmortems/an-array-for-each-key-of-a-scan.md)). Neither the stored list nor the decode buffer nor the page header had a part in it. Without these arrays the case has 2.6 % fewer misses than before packed gaps.
  About three quarters of the added misses were in `NodeReferences#getNodeKeys`, which the harness calls; the streams of JSON and XML items read the keys without it.
- **A list of a fifth of all keys, 6 %.** This does not come back: eight processes a side gave 79,274 to 79,453 misses before and 77,020 to 77,127 after, 3 % fewer. The 83,896 reported first was a mean of two runs that were not kept, so what it came from is not known.
- **A list behind an open, 3 %.** Not packed gaps but the comparison of record lengths of FMT-246 (`StoredRecordLengths#requireInDecoded`), which this branch brought at the same time. It reads the start of each record once more after a page is unpacked: 536 lines
  of page bytes and 87 of its arrays for each open. They come from the second level; no more misses reach the last one. Without the comparison the case has 55,482 misses, with it 56,404, before both 55,919. With the caches of the laptop (48 KiB, 1.25 MiB) it is
  1.3 % more misses of the first level and 0.1 % more of the second. Values that live in the columns of a page are put into their records after it is unpacked, so the comparison cannot run earlier without letting damaged lengths
  pass; checking those records a second time costs more instructions than the misses. So it stays.

The commit that changes one key has to be counted long after its start: while the compiler still works on a few methods, windows of 100 commits swing by more than 10 % on both sides. It is counted over 400 commits after 3,000 others. Twelve processes in turn, six a side, gave 2.81 ms before and 2.67 ms after for it.

| Bytes of the lists of one value in this store | Keys | Chunks | Before → after |
|---|---:|---:|---:|
| of about 100 | 95 | 13 | 786 → 786 |
| of about 1,000 | 1,025 | 13 | 2,904 → 1,852 |
| a fifth of all | 39,914 | 13 | 80,595 → 37,341 |
| all lists of the CAS index | 200,000 | 13,632 | 1,082,719 → 979,351 |
| the one list of the path index | 200,000 | 13 | 105,855 → 11,006 |

A list of 95 keys over 13 chunks has no chunk with more than 64 keys, so it keeps its form. All pages of the store together have 5,725,438 bytes before and 5,037,736 after.

## Time

Nanoseconds, the middle one of three runs, on a shared virtual machine with four cores on which nothing else of this work ran. They show that no count misleads; the time that decides is
to be measured on a quiet machine of one's own.

| | Today | Packed gaps | Portable 32 bit, without the engine |
|---|---:|---:|---:|
| one key of 65, gaps 1 to 15 | 131 | 39 | 31 |
| of 1,000 | 446 | 75 | 78 |
| of 1,000, gaps to 1,000 | 174 | 74 | 41 |
| of 10,000 | 991 | 99 | 52 |
| of 100,000 | 1,322 | 114 | 33 |
| all of 65 | 644 | 294 | |
| all of 1,000 | 33,742 | 28,951 | |
| all of 100,000 | 6.74 ms | 5.82 ms | |
| intersection of two of 1,000 | 61,408 | 49,395 | |
| union of two of 1,000 | 61,424 | 50,557 | |
| walk over 1,000, valid time | 5,118 | 2,338 | |
| walk over 100,000 | 741,677 | 214,407 | |
| count of 1,000 | 828 | 197 | |
| a common key of two lists of 65 | 890 | 631 | |
| of two of 1,000 | 2,021 | 783 | |
| of two of 1,000, gaps to 1,000 | 1,041 | 767 | |
| add to 1,000, gaps 1 to 15 | 1,496 | 1,270 | |
| add to 1,000, gaps to 1,000 | 3,396 | 2,518 | |
| add to 100,000, gaps 1 to 15 | 2,997 | 2,092 | |
| remove from 1,000, gaps 1 to 15 | 1,450 | 1,219 | |
| remove from 1,000, gaps to 1,000 | 3,623 | 2,608 | |
| remove from 100,000, gaps 1 to 15 | 3,388 | 2,458 | |
| a commit that adds to 100 lists of 1,000, gaps to 1,000, middle of seven runs of 960 commits | 5.68 ms | 5.07 ms | |
| the same, removing | 6.10 ms | 5.62 ms | |

Single runs of the commits scatter by a fifth and more, because each one writes to the disk. Over only 288 commits after 240 others the middle of three runs was 7.06 ms today and 7.61 ms with
packed gaps for adding, and 7.06 and 8.19 ms for removing.

## The measurement that decides

One command, on the quiet laptop:

```
bundles/sirix-benchmarks/scripts/packed-gaps-timing.sh <directory outside the checkout, on the disk of interest>
```

[The script](../bundles/sirix-benchmarks/scripts/packed-gaps-timing.sh) builds both sides, runs the same cases on both, compares their answers and ends with one table. "Before" is the last state
of the joined branch, without packed gaps; "after" is the same state with them. Both take the cases
([PackedGapsKitMain](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/PackedGapsKitMain.java)) from the checkout.

| Side | Commit |
|---|---|
| base, `BASELINE` | `4e8aabf6d71306007fc7a69b9ca868364247ef44`, `claude/sirixdb-joined-repairs-2-clnva8` |
| candidate, `CANDIDATE` | `62063b076ce1d90ac537a5b7b576385db67500c9`, the merge of that commit into this branch |

The base is the default of the script; without `CANDIDATE` the other side is the checked-out commit. Name both, so that a later commit of this branch does not become the candidate:

```
CPUS=0-11 BASELINE=4e8aabf6d7 CANDIDATE=62063b076c bundles/sirix-benchmarks/scripts/packed-gaps-timing.sh <directory>
```

The difference of the two also holds what this branch brought beside packed gaps, above all the comparison of record lengths of FMT-246.

It goes through three stages; each can be named to run it alone, and what is
there is kept:

| Stage | What it does |
|---|---|
| `build` | a benchmark jar of each side |
| `count` | two processes a side. One has fixed work and never collects garbage, for the allocated bytes as the code writes them (without escape analysis). The other one is for page reads, bytes written and the answers, which have to be the same. The machine need not be quiet |
| `time` | needs an entry for the machine in [the record of conditions](bench/CONDITIONS.md) (CONV-303); a new kernel or firmware needs a new one. The script says so before it builds. Pairs of fresh processes, before and after in turn. A pair that finds more than 5 % of the processors busy is replaced. It ends after 10 to 20 pairs, when CONV-302 allows a verdict |

The store has 200,000 records, each with one value and a period of validity, and four indexes: path, CAS, name and valid time. Half of the values have a list of about 100 node keys, three tenths one of about
1,000, and one value a fifth of all. The cases: a lookup of each of the three kinds, a range, the whole CAS and path index, one name, the records valid at an instant, a lookup and a range behind an open with
empty caches, a commit that changes one value and one that changes 100, a load with the four indexes and the four indexes built afterwards.

The table names for each case the time before and after, the mean change, the noise, the verdict, and the three counts. The conditions hold when

- no verdict is `regression`: more than 4 % slower, and more than the noise;
- no case allocates more or reads more pages;
- no case is `unstable`: its times scattered too much to see 4 %, so it was not judged. The table says so, and that is no pass.

Then it ends with "Every condition holds." and with status 0. On a virtual machine with four cores the
build took 3 minutes, the counts 2 and a pair 3.4, so that 10 to 20 pairs take 35 to 70 minutes. The laptop of the record measures on its performance cores: `CPUS=0-11` in front of the
command. `SMALL=1` tries all of it in a few minutes, without verdicts. The other settings are in the head of the script.

Three pairs on that virtual machine were a trial of the script, not a measurement: reads scattered by up to 64 %. What stood out of the noise was faster: a commit of 100 keys by 8 %, a load by 56 % and indexes
built afterwards by 15 %. The commit of one key changed by −2.2 %, with a noise of 6.1 %.

## Proof that nothing is lost

The long runs of this table were made again with other seeds on the joined branch at `4e8aabf6d7`, and nothing differed:

| Run again | Seed | Result |
|---|---:|---|
| `LongListStoreTest`, 192 histories with 14 steps each | 12000 | 3,099 revisions, 583 million keys compared. 6,287 lists grew to more than 64 keys and 4,670 fell back, 432,515 keys were inserted again, 582 reverts, 282 truncations, 296 rollbacks, 611 pairs of commits running into each other |
| the same, 3,000 changed bits a type | | 2,317 to 2,326 refused, never other keys |
| `LongListPagesTest` | | 16 pass |
| `StoredHistoryPowerLossTest.longPostingListsAreWholeAfterACrashAtAnyWrite`, 48 histories | 900 | 8,639 stores after a crash, all whole |

| What could lose a key | What was run | Result |
|---|---|---|
| changes of a list: node keys inserted, removed and inserted again; growing from a few to more than 64 and over a second chunk, and back | `LongListStoreTest`: random histories for the four versioning types with 1, 2, 3 and 8 revisions to restore. A model outside the store knows the keys. After *every* commit the store is opened with empty caches, and *every* revision is read through the path, CAS (equal, range, whole), name and valid-time index | 16 histories in the default suite, one for each type and window; 192 of them with 14 steps each (`-Dsirix.lists.histories=12 -Dsirix.lists.steps=14 -Dsirix.lists.seed=9000`): 3,141 revisions, 561 million keys compared, 330,345 keys inserted again, 5,958 lists grown long and 4,585 short again, 445 splits. All equal, as were 192 others from seed 5000 |
| revert, truncation, rollback | steps of the same histories | 606 reverts, 272 truncations, 298 rollbacks: all equal |
| two commits running into each other | the same: the second one is begun and filled while the first one waits in front of its last write | 629 pairs: all equal |
| lists that split pages and join them again | `LongListPagesTest`: 40 lists an index that grow, shrink and grow again, for 16 combinations of index, versioning and window. The leaves of the path and name index are counted: fewer than half are left after the joins. Leaves of the CAS and valid-time index refer to side pages and are never joined, before this form and with it | 16 pass |
| a power loss at every write and every sync | `StoredHistoryPowerLossTest.longPostingListsAreWholeAfterACrashAtAnyWrite`: the write in flight lost, applied and torn; after recovery every revision through every index, one more step, and all of it again | 4 histories in the default suite; 48, three for each type and window (`-Dsirix.history.crashes=3 -Dsirix.history.seed=700`), with 8,626 stores after a crash: all whole |
| a changed bit in the file | `LongListStoreTest.aChangedBitInTheFileNeverGivesOtherKeys`: one bit at a random place, then every revision through every index | 120 bits a type in the default suite, 3,000 a type on demand (`-Dsirix.lists.damages=3000`): 2,314 to 2,328 refused, the others in bytes that no read uses. Never other keys |
| damaged bytes of a list whose checksum is right | `PackedGapsConformanceTest`, `LiveNameKeysConformanceTest`: see [below](#how-it-is-checked) | refused by name, or another well-formed list |

**Planted faults.** 60 faults were built into the code one at a time. Each one was run against the tests of the form (`PackedGapsConformanceTest`, `PackedGapsPropertyTest`, `ChunkLookupPropertyTest`,
`LiveNameKeysConformanceTest`, `GoldenFormatTest`) and against the stores (`LongListStoreTest`, `LongListPagesTest`, `LongPostingListHistoryTest`):

| Faults in | Planted | Found by the tests of the form | Found by the stores as well |
|---|---:|---:|---:|
| the encoder: widths, carried bits, the least gap, the directory, the bitmap | 14 | 14 | 12 |
| the decoder: blocks, bounds, search for one key | 14 | 14 | 13 |
| the checks for damaged bytes | 10 | 10 | 0 |
| a change in place | 16 | 16 | 9 |
| the keys of live names | 6 | 6 | 1 |

None was missed. Why the stores do not see 25 of them:

- The ten checks refuse bytes that no writer of this project stores. The checksum of the page refuses a damaged file before them, so only a test that hands over the bytes reaches them.
- Two in the encoder and seven in the changes give other bytes for the same keys: packed gaps where a bitmap is shorter or the other way round, a block that is not joined or stays too wide, a key put
  into the block before, a bitmap with empty bytes at its end. No key is lost by them. The comparison byte for byte finds them.
- One in the decoder needs a list of equal gaps and the test of one key, and five in the live names need keys far apart, a union of two lists or damaged bytes. No random store comes there.

## How it is checked

- **Against a model.** Random chunks of every kind, whole, key by key, in runs, counted and intersected; random histories of additions, removals and returns to an
  earlier state, compared with a set that knows nothing of the form, for the list alone and through the engine with reverts, for each versioning type and after the store
  was opened again. After each change all blocks but the changed ones have the bytes they had.
- **By a second reader.** [tools/format-reader](../tools/format-reader/README.md) has a decoder written from the text of FMT-290 and FMT-291 alone. It reads every long list and every list of live names of the
  corpus, and gave the same keys as the engine for 1,000 random lists.
- **Damaged bytes.** Every field of both forms is changed to values outside its limits, each length is cut, and random bytes are changed: the list is refused with the name of what
  is wrong, or it is another list that is well formed. Such a list can only come from a writer, because the checksum of the page is compared before.
- **Byte for byte.** A model made from the rules of FMT-290 (which block is kept, packed again, joined with its neighbour or cut, and when the list is a bitmap) gives
  the bytes that the writer has to write, for random blocks of every size, also such as only another writer would store.
- **Found on the way.** Uniting two long lists with thousands of new keys could write behind the end of the buffer and fail with an exception; nothing wrong was stored. The
  cause was the room kept for the directory, which grew with the number of changes while the buffer did not. The test that unites two random chunks of any length failed before.
- **Also found.** A bulk load took its buffer from its longest chunk. Packed gaps of 65 to about 150 node keys are shorter than the plain posting of 64, so a load with both
  failed with an exception; nothing was stored. The buffer now has room for the larger of the two, and a test loads lists of 63, 64, 65 and more keys together.
- **Limits.**

| Case | What is stored |
|---|---|
| gaps above 2^32 | cannot be in one list: the keys lie in different chunks. In the keys of live names the width goes up to 63 bits |
| the greatest node key | the chunk is in the key of the slot; the list has its low 16 bits, 65,535 |
| an empty list | no list: the slot gets the mark of a removal, as before |
| 65 keys | the shortest long list: 12 to 92 bytes instead of 189. With 64 it becomes a plain posting again |
| a full chunk | all gaps are 1: packed gaps with the width 0, 3,589 bytes |
| half a chunk, at random | the bitmap, 8,195 bytes, the greatest length there is |
| live names | no key: one byte; one key: two to ten; keys 0 and 2^63 − 1 together are tested |

## Choices and their price

| Choice taken | Other choice | Its price |
|---|---|---|
| A form of our own | portable 32 bit (b2) | about 80,000 bytes more for the long lists of the corpus: 54 to 59 % more than packed gaps for gaps up to 1,000, and 1.8 to 3.6 times as many for gaps up to 15. The test of one key would take 35 to 86 % of the instructions, and other tools could read a list once they know the page around it. Each change would rewrite the chunk, as today |
| Blocks of 128, and a directory | blocks of 64 | 4 bytes of directory for 64 keys instead of 128, for half the work in the last step of a test. Readers take any size up to 256, so it can be changed later without a new format |
| Where bytes decide, on a side page, in which leaf, or whether changes are deltas, a long list counts two for each key and 59 more: as many as today | its own length, or twice that | the trees would have more lists in a page or more deltas than today. Measured with twice the length: up to four times the entries after many removals and a fifth more instructions per commit. Now the trees are those of today, entry for entry. It can be changed later; readers do not depend on it |
| A changed block keeps its least gap and its width where its gaps fit, and is packed again when the width is more than one bit too many | keep it in any case | that was the rule until 2 January 2027. The lists of a field that every record has grew up to eight times as long by updates that do not change them, because a key that goes and comes back left a wide block ([write-up](postmortems/packed-gaps-wider-for-good.md)) |
| One bit to spare | none | a list of 1,000 keys with gaps of 1 to 15 whose keys go and come back has 559 bytes instead of 682, and a change of it takes up to twice the instructions, because nearly each one packs a block again |
| A bitmap where packed gaps are longer | packed gaps only | half of the keys of a chunk at random would take about 10,000 bytes instead of 8,195 |
| A bitmap ends with its last key | always 8,192 bytes, as today | in the last chunk of a store, a dense list of 10,000 keys at random among 20,000 would take 8,195 bytes instead of 2,503. In return the end has to be looked at |
| No form for runs | a third form with the two ends of each run | 15 bytes instead of 558 for 10,000 keys without any gap, as an array of equal values gives them; one more form to specify, to change in place and to test |
| The same blocks for live names | the list of names left out, and found by trying each number | 2,744 bytes less in the corpus, and a walk over all numbers ever given to open a dictionary |
| The comparison of record lengths stays as a pass of its own after a page is unpacked | compare while the records are written | 1.3 to 2.6 % fewer misses of the first level for a list read right after opening, none of the last level. Values from the columns of a page go in later, so damaged lengths of these records would pass, or they would be read a second time for up to 245 instructions each |
| The writer's largest method stays one method | its copying and packing parts in methods of their own | 3 % fewer instructions in the first 50 commits that add 1,000 keys, 0.3 % for removing, both once in a process; two more methods, one of which repeats how many blocks the other one makes |
