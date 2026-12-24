# Bytes of the stored temporal aggregates

What the stored aggregate structure ([TEMPORAL_AGGREGATE_INDEX.md](TEMPORAL_AGGREGATE_INDEX.md))
costs, lane by lane. Every number is a count of stored bytes, chunks or allocations. Nothing here is
a timing.

## How to repeat the counts

Two programs in the core test sources do the counting:

- `io.sirix.index.aggregate.TemporalAggregateCensusMain <derived resource directory> <tree=lanes>...`
  walks every revision of a `$derived` resource and counts each stored HOT leaf image once, however
  many revisions reach it.
- `io.sirix.index.aggregate.TemporalAggregateProbeMain build|probe` builds the JSON store below and
  counts the chunks read and bytes allocated by aggregate point reads. It prints a hash of all
  answers, so two versions of the code can be compared over the same content.

The stores:

- **SH1 t100k**: `BitemporalGenerateMain t100k`, loaded by `BitemporalSirixLoadMain`. Its valid times
  are whole days. Tree 0 groups by `grade` with two sums, tree 1 by `(sid, grade)` with the minimum
  and maximum of `cost`. The maintainer runs in the background during the load, so the number of
  parts and derived revisions varies a little from load to load.
- **Time of day**: 20,000 JSON records with valid times to the second over eight years, then 24
  commits of 200 changed records each (one record each in the small-change row). Tree 0 groups by a
  string with one sum, tree 1 by an integer with sum, minimum and maximum. Maintenance runs after
  every commit, so two loads store the same content.

There is no XML store in this list: temporal aggregates are declared over a JSON projection and
`TemporalAggregateIndexes` accepts only a JSON resource, so no XML resource holds this structure.

## Format 5: eight bytes per number

Counted at `e3fb06d`.

| Lane | SH1 t100k | Time of day |
|---|---:|---:|
| Leaf framing and common prefixes | 144,455 | 192,530 |
| Key suffixes: group heads | 1,771,090 | 3,883 |
| Key suffixes: parts | 729,939 | 58,845 |
| Key suffixes: headers and mappings | 92 | 0 |
| Slot directory, 2 bytes per slot | 648,462 | 97,450 |
| Slot length fields, 4 bytes per slot | 1,296,924 | 194,900 |
| Group-head values | 11,284,334 | 482,551 |
| Part values | 95,768,480 | 80,835,888 |
| Header and mapping values | 5,316 | 3,656 |
| **Total** | **111,649,092** | **81,869,703** |

Inside the part values:

| Lane | SH1 t100k | Time of day |
|---|---:|---:|
| Part headers | 3,882,752 | 171,616 |
| Endpoints | 1,582,936 | 2,024,400 |
| Counts and presence | 3,631,480 | 4,048,800 |
| Sums, 16 bytes each | 1,862,432 | 4,048,800 |
| Tree node identities | 11,669,456 | 18,272,464 |
| Tree node links | 11,669,456 | 18,272,464 |
| Tree node vector positions | 23,338,912 | 36,544,928 |
| Frequency vectors | 20,926,848 | 1,944,400 |
| Delta candidates and their directory | 17,204,208 | 409,808 |

SH1 holds 99,033 small deltas and 22,303 trees; the other store holds 4,733 and 630. 71,763 of the
SH1 deltas change only extrema and store no endpoint at all.

Leaf bytes added by the median publication after the build: 3,052 for one changed record and 168,185 for 200, both in the
time-of-day store.

Point reads, at random valid times over every group of the newest revision:

| Store and tree | Parts | Reads | Chunks per part | Bytes allocated per read |
|---|---:|---:|---:|---:|
| SH1 tree 0 | 4 | 20 | 2.500 | 13,425 |
| SH1 tree 1 | 36,898 | 40,000 | 1.334 | 11,492 |
| Time of day tree 0 | 54 | 300 | 2.240 | 80,990 |
| Time of day tree 1 | 1,091 | 10,000 | 2.392 | 27,602 |
