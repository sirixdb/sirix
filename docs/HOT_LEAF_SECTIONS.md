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

## Open choices

Each row can be decided differently before the freeze. The sizes are counted on the stores of the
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

Recommendation: take all nine as they are. Number 1 is the one to reconsider first if the JDK
compiles both methods to one instruction everywhere, number 6 if a paired timing shows that byte
widths scan faster.
