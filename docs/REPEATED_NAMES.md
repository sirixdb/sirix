# Repeated member names: what is right, what is open, and a proposal

JSON permits an object with a name twice, and the store keeps both members. A query sees the first one
([QRY-940](../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)). This document says which routes do
that, what it costs, and what the others would need. **The proposal is not decided and not built.**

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

`RepeatedNamesTest.noRouteSeesAHiddenMember` holds these and the other open cases. It is disabled until the
proposal is decided.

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

## Proposal: one bit in the path summary

A path node gets a fact: *an object has, or had, two members of this path class.* Its place is the high bit of the byte
that holds the kind of the path node. Kinds use 7 bits, so the byte of every path class without a repetition stays as
it is.

* **Who sets it.** The import, when a member has the same parent as the last member of its path class. Between two
  members of one class in one object comes no member of that class from another object, so one remembered key for each class is enough. An
  insert into an object that exists looks at the names of its members, and so do a rename and a move.
* **Who clears it.** Nobody. After a removal the class is handled with care although it need not be. A revert
  brings the bit of the older revision back with the path summary.
* **Who reads it.** The planner of each route, once for a query, for the classes along its path. It has those
  path nodes in its hands already. If no bit is set, which is every document that JSONiq can describe, the query runs as
  today. If one is set, the query is left to the scan.
* **What it replaces.** The check of the parents in PATH and NAME lookups (5 % to 7 %), and the walk over the members in
  front of each step of a CAS lookup.

Numbers, from a prototype that is not in the repository:

| | Cost |
|---|---|
| Bytes, documents without repeated names | 0; the files are the same |
| Bytes, documents with them | 0; a bit in a byte that exists |
| Import of 5,000 records, 30,000 nodes | 1.7800 G to 1.7812 G instructions, +0.07 %, with a map of its own for the remembered keys; less if they share the map that counts references today |
| Memory of an import | 16 bytes for each path class |
| Lookup or scan of any kind | one test of a bit for each step of the path and query, nothing for each result |
| Insert of a member into an existing object | a walk over its members; 200 members are about as many moves. Not measured |

What it changes in the format: the kind byte of a path node has a flag, so the format chapter, the frozen corpus and the
inventory of the codecs need an entry, and a store written before has no flag. That is why it has to come with the
1.0 format or not at all.

## Alternatives

| | For | Against |
|---|---|---|
| A. A path class of its own for later members | no new field; the executor already declines a path with two classes | more path classes; every reader that resolves a path has to know it; a removed first member would have to move the second one to the other class |
| B. The bit (recommended) | 0 bytes, no cost for a result | changes the format by a flag |
| C. Find out on the first query of a revision and keep it in memory | no stored byte | the first query of each revision and path pays the walk: +110 % and more, for every reader process |
| D. Refuse repeated names on import | every route is right without work | refuses valid JSON that the store accepts today |
| E. Leave it | nothing to do | wrong sums and filters for such documents, without an error |
