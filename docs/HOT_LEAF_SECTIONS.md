# HOT leaf sections

The layout of a HOT leaf (page kind 12) is owned by
[FMT-210, FMT-211](../spec/FMT-disk-format.md#fmt-210--hot-leaf-envelope) and
[FMT-233 to FMT-236](../spec/FMT-disk-format.md#fmt-233--hot-leaf-sections). This page explains the
layout with one example and lists the choices behind it.

## One leaf

The leaf of a value index holds the keys of one path in key order. All start with the same bytes,
which the page stores once. What is left of each key differs in few bits: for an integer index the
low bits of the value and, rarely, the chunk number. The key section stores two bit masks, which
bits are kept and what the others are, and then only the kept bits of each key, side by side in one
packed column. In every eight bytes of a key the kept bits are at most two runs that cover all
differing bits, so that two shifts and two masks take a key apart or put it together. Because the
kept bits stay in their order, comparing two such codes as numbers gives the order of the keys. A
lookup reduces the probe to its code once and searches the column.

The value section stores how many node keys each entry has and then all node keys of the leaf in one
packed column. Bitmaps and side-page markers stay byte for byte as they were.

## Limits

| Quantity | Limit | At the limit |
|---|---|---|
| entries per leaf | 512 | the writer splits; a reader refuses more |
| ordinary size of a leaf | 65,536 bytes | the writer splits; a reader refuses to copy a larger one |
| suffix in bit columns | 64 bytes | a longer suffix in the leaf selects suffix bytes for that leaf |
| bits of one code group | 64 | the next word starts another column |
| node keys of one plain posting | 64 | the index code writes a bitmap, which is carried as bytes |
| ordinal | 65,535 | the chunk number in the key counts on |
| suffix bytes, value bytes, ordinals of one leaf | 65,535 | follows from the ordinary size |

## Change-log leaves

Index type 13 already uses this layout, with opaque values and no code of its own. A change log that
packs its slabs and flags inside its slot values needs nothing more from the leaf:

| Need | Met | By |
|---|---|---|
| directory, lengths and keys are packed columns | yes | There is no slot directory. A span column gives the place and the length of a value, a length column and code columns give the key (FMT-233, FMT-234) |
| a column of equal values takes nothing per slot | yes | Its width is 0; equal key bits are stored once per leaf |
| a lookup searches the stored keys | yes | It compares codes. A leaf that is smaller with suffix bytes, or has a suffix above 64 bytes, is searched in those bytes; nothing is decoded first in either form |
| slot values are contiguous and unencoded | yes | Opaque values lie in entry order without gaps (FMT-235) and are read in place |
| a cached leaf keeps its stored size | for a leaf that one stored image describes | A leaf merged from several fragments, or changed by a transaction, is in ordinary slots (FMT-236, choice 8 below) |
| the census counts index type 13 | yes | [Leaf census](../bundles/sirix-query/bench/hot-leaf-bytes/README.md), column CHANGE_LOG |

A bound on the key column in the width of the largest *difference* to the smallest key does not hold.
The columns keep bit positions, not differences: the suffixes 255 and 256 differ by one but in nine
bits, so each takes nine bits. Differences would need an addition for each key that is read and would
not let a probe be compared word by word. A bound for this layout is the number of stored bits of
FMT-234 per slot.

Value form 2 stays set aside and refused. If the change log keeps its columns inside its slot values,
the form is not needed and can be struck before the freeze.

## What costs more than on main

A smaller leaf is no reason for a slower read or commit. This section lists every operation that does
more work than on main `e3fb06d6`, as far as counting shows it. Nothing here is a time: the counts
come from a virtual machine without processor counters (instructions and simulated caches of
callgrind, the JIT compiler's own threads left out, allocated bytes of the calling thread). The paired
timing is prepared in [hot-leaf-timing.sh](../bundles/sirix-benchmarks/scripts/hot-leaf-timing.sh),
which also repeats these counts with the counters of a real processor.

### Whole operations

The order log with 100,000 records, main → branch per call. Both arms ran the same benchmark code. In
the first revision the leaves are read as they are stored. Those of the last one are merged from
fragments when they are loaded, and are ordinary slots in both arms.

| Read | Instructions, first revision | Instructions, last revision |
|---|---:|---:|
| **Point read of a text** | **25,117 → 26,254 (+4.5 %)** | 25,723 → 26,106 (+1.5 %) |
| Point read of a number | 22,801 → 22,809 (0.0 %) | 22,922 → 23,101 (+0.8 %) |
| Point read of an absent number | 22,531 → 22,479 (−0.2 %) | 21,616 → 21,667 (+0.2 %) |
| Range of 1,000 records | 3.610 → 3.546 million (−1.8 %) | 3.586 → 3.655 million (+1.9 %) |
| Range over valid times | 74.07 → 49.64 million (−33 %) | 74.06 → 51.72 million (−30 %) |
| Scan of a value index | 277.5 → 265.4 million (−4.4 %) | 298.4 → 259.8 million (−13 %) |
| Path index, name index | 62.2 → 60.0 million each (−3.5 %) | 69.9 → 69.9 million each (0.0 %) |
| Aggregate over a projection | 14.79 → 14.78 million (−0.1 %) | 16.22 → 16.16 million (−0.4 %) |
| Range sum over a projection | 2.027 → 2.030 million (+0.1 %) | 2.035 → 2.037 million (+0.1 %) |

No read misses the last-level cache more often than on main by more than 1 %, and the allocated bytes
differ by less than 1 %. No page is read that main does not read (FMT-236).

| Write | Instructions | Misses, first level | Misses, last level | Allocated bytes |
|---|---:|---:|---:|---:|
| Commit of 1 record | 34.66 → 35.09 million (+1.3 %) | 360,113 → 375,070 (+4.2 %) | 75,934 → 74,438 | 3.91 → 3.84 million |
| Commit of 200 records | 851.2 → 865.0 million (+1.6 %) | 4.58 → 4.66 million (+1.9 %) | 675,272 → 662,423 | 78.6 → 76.2 million |
| Bulk load of 20,000 records | 47.71 → 44.39 billion (−7.0 %) | not counted | not counted | not counted |

A commit writes the same leaves as on main. Point reads are medians of five processes, the others one
process each. The JIT compiler translates a point read in one of two ways, a tenth apart, in both arms:
it sometimes drops a path string that is built for the query's filter. That is not index code, and the
median leaves it out. Scans, valid times, projections, path and name index, the commit of 200 records
and the load were counted before the last change, which made the comparison of a key with a prefix
cheaper. A paired timing resolves about 4 %, so the text lookup is the one read that it
may show.

### Counted again with the counters of a processor

The same order log on a machine with counters, on 2026-12-30: main `d2b4de4c8` → branch, instructions in
user mode of the thread that calls, between two marks of the benchmark, after 400,000 point reads, 20,000
ranges or 600 scans in the same process. Each figure is the median of three processes, which differ by
at most 0.7 %. The kit's own count takes the whole process; under the Graal compiler that holds the
compiler's threads, so `PERF` was a stand-in that attaches the counter to one thread.

| Read | Instructions, first revision | Instructions, last revision |
|---|---:|---:|
| **Point read of a text** | **13,768 → 14,640 (+6.3 %)** | 14,228 → 14,503 (+1.9 %) |
| Point read of a number | 12,839 → 12,942 (+0.8 %) | 12,714 → 12,991 (+2.2 %) |
| Point read of an absent number | 8,937 → 8,936 (0.0 %) | 9,074 → 9,115 (+0.4 %) |
| Range of 1,000 records | 2,591,075 → 2,514,015 (−3.0 %) | 2,598,347 → 2,586,130 (−0.5 %) |
| Scan of a value index | 211.2 → 214.8 million (+1.7 %) | 229.7 → 222.2 million (−3.3 %) |

| Write | Instructions, calling thread | Instructions, all threads of the program | Allocated bytes |
|---|---:|---:|---:|
| Commit of 1 record | 67.05 → 58.19 million (−13.2 %) | 75.01 → 59.51 million (−20.7 %) | 4.39 → 3.98 million |
| Commit of 200 records | 1,158.7 → 1,123.9 million (−3.0 %) | 1,162.4 → 1,128.8 million (−2.9 %) | 105.1 → 89.4 million |

Reads allocate the same within 0.4 %. "All threads of the program" leaves out the threads of the
compiler, the collector and the VM. The first count on this machine showed more: a point read of a text
+9.7 %, of a number up to +5.7 %, a scan at the first revision +8.3 %, a range at the last one +10.3 %.
Part of that was a warm-up too short for this compiler, and three things were
[removed](#what-was-removed).

### Single operations on one leaf

Instructions per call, main → branch, for the twelve kinds of leaves in
[HotLeafWork](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/HotLeafWork.java). "Usual"
is a value index of numbers, "worst" the kind with the largest factor.

| Operation | Usual | Worst | Why it costs more | How often it happens |
|---|---:|---|---|---|
| Find a key | 880 → 922 | texts of 40 random bytes: 935 → 2,098 | codes are shifted out of columns, and a long key has several | once per leaf of a point read, twice per range |
| Find an absent key | 816 → 864 | texts of 1 to 48 bytes: 807 → 1,688 | these leaves hold suffix bytes: each step reads the place of a key from a packed column | as above |
| Load a leaf and read one key | 6,569 → 5,172 | random texts: 6,548 → 8,222 | a header for each word of the keys, and the dearer lookup | cold reads |
| Read all entries | 304,164 → 326,614 | change-log entries: 60,359 → 129,081; projection rows: 73,965 → 142,012 | a span from a packed column instead of an offset and a length beside the bytes | scans; projection and change-log leaves are read entry by entry |
| Read a leaf from three fragments (counted on 2026-12-29 against main after #1692) | 500,227 → 514,683 | 64 references per key: 178,078 → 380,064 | each posting of the older fragment is decoded from the column | cold reads of a leaf that changed since its last full image |
| First change of a stored leaf | 4,292 → 66,187 | random texts: 4,549 → 98,676; 64 references per key: 8,375 → 146,533 | the whole leaf is decoded to ordinary slots; main copied its bytes | once per leaf that a transaction changes and finds stored in the cache |
| Encode one changed entry | 1,806 → 3,224 | random texts: 1,831 → 4,669 | columns are planned even for one entry | once per leaf of a commit that writes a fragment |
| Encode a whole leaf | 12,671 → 102,388 | 64 references per key: 10,183 → 203,048 | main wrote the slots as they were | full images, splits, bulk load |

A further change of a leaf in the same transaction costs the same as on main. No operation on a leaf
allocates more than on main, and loading one allocates about 900 bytes less.

### More bytes

| What | More | Why |
|---|---:|---|
| leaf of a path or name index | 14 to 19 bytes in 40 to 165 KB | three keys: the headers of the two sections take more than their columns save |
| memory of each thread that writes or first changes leaves | about 310 KB, once | the scratch arrays of the writer; nothing is allocated per leaf |

### What was removed

- **Range over a value index**: +8.7 % at first. The iterator read the length and the chunk number of
  each key from packed columns. It now compares first, takes the length only where a group needs it, and
  reads bits that are equal in the whole leaf from the header.
- **Range over valid times**: +17 % at first, now 30 % below main. The key of a posting chunk was
  built for each slot; it is copied once per chunk.
- **First change of a stored leaf**: 216,000 instructions at first for a usual leaf, now 66,200. The
  sections are decoded column by column on heap arrays.
- **Encoding a sparse leaf**: 9,300 at first, now about 3,200. Only the changed slots are read.
- **Merging fragments**: each entry of an older fragment was searched. It is now compared with its two
  neighbours behind the entry before it, and its key goes through one array for the whole merge: 21,648 bytes
  allocated on main, 6,624 now. Its references are copied several per load, which took 805,000 instructions for
  leaves of many references before.
- **Lookup of a text**: +5.5 % at first in the first revision. A key is compared with a prefix without
  reading its length where the shortest key of the leaf is long enough, and the probe is masked once.
- **Lookup among long keys**: 2,515 instructions at first for random texts, now 2,098. The probe was
  read twice, and a code wider than 57 bits took two loads per step.
- **Leaves of many references**: 183,000 instructions for the first change and 236,000 for encoding,
  now 147,000 and 203,000. All node keys of a leaf are decoded, and packed, in one loop each.
- **Words of a leaf that is read where it was decompressed**: every word of its sections went through a
  load that checks the place of each byte, 13 to 16 of them in a point lookup, because the leaf knew the
  end of its memory only after it was copied into the cache. It knows it from the read on
  ([postmortem](postmortems/stored-leaf-word-loads.md)). A range took 4.7 % fewer instructions with that
  alone, a scan 4.9 %, a point read of a text 2.5 %.
- **The first key of a group in a scan**: its chunk number and its delta mark were taken out of the
  packed leaf again, though the scan holds that key as bytes.
- **The entry that a lookup's seek ends on**: where the seek finds the first chunk of the sought key
  itself, the search has compared the whole key. The walk compared it again and read its length and
  its chunk number. It takes the entry as it is now: 1.5 % of a point read of a number, 1.1 % of a text
  in the first revision. It applies wherever a value has a reference among the first 65,536 nodes of
  the resource.

### What remains, and why

- **First change and encoding.** One stored form that is read as it is means that a writer unpacks a
  leaf before it changes it and packs it when the page is written. A second form for leaves that change
  often would avoid that, and the format rules it out. The worst kind is a leaf whose keys have 64
  references each, the most that a plain posting holds: 138,000 instructions more to unpack it and
  193,000 to pack it. **A commit of one record that changes, and writes in full, such a leaf in each of
  eight indexes would take about 8 % more instructions.** That is a sum of single counts, not a count
  of its own. How often real data has such leaves is not known; the order log does not. Keys with more
  references are bitmaps, which are carried as bytes. The kit counts and times this kind of leaf on its
  own (`MANY_REFERENCES`).
- **Lookup of a text in a stored leaf.** The order log's texts are URLs with a number in the middle.
  Their keys take two codes of about 60 bits each. The search needs 1,342 instructions instead of 985:
  a step on an equal first code has to join the probe's second code. The walk over the entries of the
  key takes the rest, because it puts each word together from its two runs of bits instead of loading
  it. Narrower codes would need a third run for each word, and more shifts for each key.
- **Lookup among keys without order.** A key of 40 random bytes has five codes, and a leaf with suffix
  bytes finds the end of a key in a packed column. The search alone takes up to 1,200 instructions more,
  about 5 % of a point read, and the walk behind it more again: **a point read of a hash or a UUID can
  cost more than the table of whole operations shows.** No whole read of such an index was counted. The
  kit has the leaf (`RANDOM_TEXTS`, `UNEVEN_TEXTS`), but not a store of them.
- **Sequential reads of projection rows and change-log entries.** Main had the offset, the length and
  the bytes side by side; now a span comes from a packed column, about 230 instructions more per entry.
  A projection entry holds a column segment, so an aggregate over 100,000 records changes by 0.1 %.
- **Merging leaves of many references.** 2.1 times main's, because the postings of the older fragments
  are decoded one by one. It is a cold read of a leaf in several fragments, about 200,000 instructions
  more for a leaf of 100 keys with 64 references each.

## Choices

All nine choices are accepted as built; the decisions and their condition are below the table. The sizes are counted on the stores of the
[leaf census](../bundles/sirix-query/bench/hot-leaf-bytes/README.md): "SH1" is the contracts
resource of tier t100k, "JSON" the order log with times of day. They hold for these data only.

| # | Choice taken | Alternative | What the alternative costs or brings |
|---|---|---|---|
| 1 | At most two runs of kept bits per eight key bytes | Exactly the differing bits, or whole bytes | Exactly the differing bits take 5.0 instead of 5.6 MB of value-index keys (SH1) and 19.0 instead of 23.6 MB (JSON), but every key needs a bit scatter and every probe a bit gather. OpenJDK 21 and 25 ran `Long.expand` and `Long.compress` as loops on a machine with BMI2, and lookups and scans were up to several times slower than with ordinary slots. Whole bytes take 7.0 and 26.1 MB; they were not timed |
| 2 | Bit widths | Whole-byte widths for ordinals | Plain loads instead of shift and mask. Value-index postings grow from 8.34 to 8.43 MB (SH1) and from 7.55 to 7.70 MB (JSON) |
| 3 | Ends, so that any entry is found in constant time | Lengths only | Saves 1.1 MB of posting ends in the value index (SH1) and 0.6 MB (JSON), and at most 0.2 and 1.3 MB of key ends in leaves with suffix bytes, but an entry needs the sum of all lengths before it |
| 4 | Spans and ordinals are checked when they are read | Check the whole leaf on load | Refuses a damaged leaf at once instead of at the damaged entry, but costs work per entry on every cold leaf. That work was the largest part of the cold-read loss in November |
| 5 | Values carried as bytes are listed by entry number | A span column over all entries | Finds a bitmap without a binary search in the list. The directory grows from 23 to 132 kB (SH1) |
| 6 | The width of a column follows from its header fields | A width byte per column | One byte per column, and a reader could take wider columns than needed. It would allow a writer to switch to byte widths later without a format change |
| 7 | No common step of the values is taken out | Store a step and divide | SH1 has valid times at midnight only: valid-time keys, counted as differences to the least one, would shrink from 1.33 to about 0.69 MB. With times of day nothing is saved (1.27 MB either way), and every lookup would divide |
| 8 | A leaf merged from several fragments stays in ordinary slots in the cache | Encode it after merging | Less memory per cached leaf, but encoding work on a cold read |
| 9 | Bit columns end at 64 suffix bytes | A higher limit | More words per probe; the suffixes in the three stores are shorter |

**Decision.** The maintainer accepted the choices as they are built: 2 to 9 on 2026-12-26, and choice 1, the form with
at most two runs of kept bits, on 2026-12-27. They can be changed until the format is frozen, and they carry the
condition of the whole 1.0 format: no measurable slowdown, for reads and for commits. If the paired timing shows that byte widths read faster, choices 2 and 6 go back to the maintainer.
