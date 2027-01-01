# Repeated member names: one flag in the path summary

JSON permits an object with a name twice, and the store keeps both members. A query sees the first one
([QRY-940](../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)). This document says which routes do
that, what the repair costs, and why it is a flag in the path summary.

## Who answers how

`D` is the document. "Right" is the answer of the scan.

| Route | Repeated last name (`D[].a`) | Repeated name before it (`D.d[].a`) |
|---|---|---|
| Scan (interpreter) | right | right |
| CAS index | right: finds it and leaves the query to the scan | right |
| PATH and NAME index | right since this change, also `count`, `sum`, `exists` | **wrong**: results below the hidden member are there |
| PATH and NAME, elements of an array (`D[].a[]`) | right, unless the first member is no array | **wrong** |
| Vectorized executor: sum, avg, min, max, filter, group | **wrong** | **wrong** |
| Projection index | **wrong** | **wrong** |

Examples of the open part, over `[{"a":1,"b":3,"a":2},{"a":4,"b":5},{"b":6}]`:

| Query | Right | Executor and projection index |
|---|---:|---:|
| `sum(for $r in D[] return $r.a)` | 5 | 7 |
| `avg(for $r in D[] return $r.a)` | 2.5 | 2.33 |
| `count(for $r in D[] where $r.a eq 2 return $r)` | 0 | 1 |
| `sum(for $r in D[] where $r.a gt 0 return $r.b)` | 8 | 11 |

`RepeatedNamesTest.noRouteSeesAHiddenMember` holds these and the other cases. It is enabled with the routes that read the
flag.

## What the repair costs

A lookup of a path whose last name is the result has all members of that name and path. Two of them in one object
have one parent, so the lookup reads the parent of each result and looks whether the parents ascend.

Instructions of one lookup, counted with Valgrind and the first compiler of the JVM. Repeated runs differ by about
1 %.

| `count` of | Results | PATH, before to after | NAME, before to after |
|---|---:|---:|---:|
| numbers below each record, `D[].a` | 2,000 | 16.47 to 15.49 M (−6.0 %) | 23.20 to 19.75 M (−14.9 %) |
| one name in front, `D[].b.a` | 2,000 | 16.27 to 14.89 M (−8.5 %) | 20.85 to 17.91 M (−14.1 %) |
| three names in front, `D[].b.c.e.a` | 2,000 | 13.92 to 12.58 M (−9.6 %) | 21.53 to 17.29 M (−19.7 %) |
| objects, `D[].b.a` | 2,000 | 13.15 to 13.19 M (+0.3 %) | 15.70 to 14.88 M (−5.2 %) |
| arrays, `D[].b` | 2,000 | 13.84 to 13.63 M (−1.5 %) | 17.73 to 16.84 M (−5.0 %) |
| 200 members in front, `D[].a` | 200 | 2.48 to 2.47 M (−0.4 %) | 3.51 to 3.32 M (−5.6 %) |
| 200 members in front of a name in front, `D[].b.a` | 200 | 2.27 to 2.18 M (−4.2 %) | 3.28 to 3.01 M (−8.0 %) |
| 50 results for each record, `D[].b[].a` | 2,000 | 16.15 to 15.09 M (−6.6 %) | 22.69 to 19.22 M (−15.3 %) |
| members inserted later, in random order, `D[].a` | 2,000 | 14.62 to 14.67 M (+0.4 %) | 23.51 to 21.11 M (−10.2 %) |

Moves of the cursor and page reads are the same (`IndexRouteWorkBudgetTest`, no bound changed), and allocation is
lower in each row by 4 bytes a result: 442,594 to 434,578 bytes for 2,000 results.

In time, with both compilers of the JVM, in microseconds: the mean over pairs of processes that ran in turn on a quiet
machine with 4 cores, with its standard error. No row is slower beyond the error; the last one cannot be told from no
change.

| `count` of | Pairs | PATH, before to after | NAME, before to after |
|---|---:|---:|---:|
| `D[].a` | 8 | 198 to 184 (−7 ± 3 %) | 242 to 216 (−11 ± 6 %) |
| `D[].b.a` | 8 | 200 to 190 (−5 ± 4 %) | not measured |
| objects, `D[].b.a` | 8 | 197 to 184 (−7 ± 5 %) | not measured |
| `D[].b[].a` | 8 | 184 to 174 (−6 ± 4 %) | 220 to 190 (−13 ± 5 %) |
| 200 members in front, `D[].a` | 12 | 42 to 39 (−7 ± 4 %) | 48 to 46 (−5 ± 3 %) |
| 200 members in front of a name in front, `D[].b.a` | 57 | 37 to 36 (−4 ± 3 %) | 45 to 45 (+1.6 ± 2.5 %) |

The check alone costs 5 % to 7 %. It is paid for by work that was done twice. The cursor looked up the slot and its kind
a second time to recognize an overflow record, in every move of every read, and an item read its kind and its value or first
member through the proxy that other threads may use.

The parents are sorted only if they do not ascend: sorting them always cost about 140 instructions a result, 2.4 % more
than before for objects, and was taken back.

If the parents do not ascend, as after a late insert into an older object, they are sorted in place. Only if two of them are
equal the lookup runs again and walks the members in front of its results.

## Why the walk is not the answer for names in front

To see that `d` in `D.d[].a` is repeated, each lookup has to climb from its results to the `d` above them and walk the
members in front of it.

| PATH lookup | Before | With the walk |
|---|---:|---:|
| one name in front, 2,000 results | 16.27 M | 34.72 M (+113 %) |
| three names in front, 2,000 results | 13.92 M | 65.62 M (+371 %) |
| 50 results for each record, 2,000 results | 16.15 M | 37.92 M (+135 %) |
| objects, 2,000 results | 13.15 M | 29.32 M (+123 %) |
| 200 members in front of a name in front, 200 results | 2.27 M | 157.58 M (+6,827 %) |

One single move to the parent for each result already costs 54 % and breaks the budget of
`IndexRouteWorkBudgetTest`, without a walk.

## Is the answer already stored?

No. What the store has for a path class is the number of its nodes, statistics of its values and its place in the path
summary. `[{"a":1,"a":2},{}]` and `[{"a":1},{"a":2}]` have the same numbers for `a` in all of them, but one has a repeated
name and the other has not. The same holds for child counts of an object (they count members, not names) and for hashes.

Two cases can be excluded for free: a path class with one node has no repetition, and one with more nodes than its parents
has one. Neither says anything about the usual class in between.

## The flag in the path summary

Proposal B below, decided and built on 2027-01-01. A path class has a fact: *an object has, or had, two members of this
path class.* It is the high bit of the byte that holds the kind of the path node
([FMT-504](../spec/FMT-disk-format.md#fmt-504--the-flag-of-a-repeated-member-name)). Kinds use 7 bits, so the byte of every
path class without a repetition stays as it is.

* **Who sets it.** Every write that brings a member into an object
  ([TXN-914](../spec/TXN-transactions-durability.md#txn-914--who-sets-the-flag-of-a-repeated-name)): insert, import, copy,
  rename, move.
* **Who clears it.** Nobody. After a removal the class is handled with care although it need not be. A revert brings back the
  flags of the older revision with its path summary.
* **Who reads it.** Each route, once for a query, for the classes along its path. If no flag is set, which is every document
  that JSONiq can describe, the query runs as before. If one is set, the query is left to the scan.

## What an insert costs

An import has one number for each path class, the last object with a member of it. Two members of one class in one object
follow each other among the members of the class, so this is enough, and no member is read.

An insert into an object that exists needs to know whether the name is there. Most inserts know it without a look at the other
members ([TXN-914](../spec/TXN-transactions-durability.md#txn-914--who-sets-the-flag-of-a-repeated-name), clause 4). What is
left is the first insert of a transaction into an object that was stored before, in a path class that other objects have.
It reads the names of the members once, straight from the page that the insert has changed, without a cursor and without an
object for each. A second insert into the same object reads them once more and keeps the classes; after that none is read.

## Alternatives that were compared

| | For | Against |
|---|---|---|
| A. A path class of its own for later members | no new field; the executor already declines a path with two classes | more path classes; every reader that resolves a path has to know it; a removed first member would have to move the second one to the other class |
| B. The bit (built) | 0 bytes, no cost for a result | changes the format by a flag |
| C. Find out on the first query of a revision and keep it in memory | no stored byte | the first query of each revision and path pays the walk: +110 % and more, for every reader process |
| D. Refuse repeated names on import | every route is right without work | refuses valid JSON that the store accepts today |
| E. Leave it | nothing to do | wrong sums and filters for such documents, without an error |
