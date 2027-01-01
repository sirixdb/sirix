# Repeated member names: one flag in the path summary

JSON permits an object with a name twice, and the store keeps both members. A query sees the first one
([QRY-940](../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)). This document says which routes do
that, what the repair costs, and why it is a flag in the path summary.

## Who answers how

`D` is the document. "Right" is the answer of the scan.

| Route | Before | Now |
|---|---|---|
| Scan (interpreter) | right | right, unchanged |
| CAS index | right, by a check for each result | right; leaves a repeated name to the scan before it reads the index. A lookup that only chooses elements for a loop needs no flag, because the loop still tests its condition |
| PATH and NAME index | wrong below a repeated name | the same |
| Vectorized executor: sum, avg, min, max, filter, group, sort | wrong | leaves the query to the scan if one of its names is repeated anywhere in the document |
| Projection index | wrong | the same |
| Stored temporal aggregates | wrong | leaves the query to the scan if a projected field is repeated |

Examples, over `[{"a":1,"b":3,"a":2},{"a":4,"b":5},{"b":6}]`:

| Query | Right | Executor and projection index before |
|---|---:|---:|
| `sum(for $r in D[] return $r.a)` | 5 | 7 |
| `avg(for $r in D[] return $r.a)` | 2.5 | 2.33 |
| `count(for $r in D[] where $r.a eq 2 return $r)` | 0 | 1 |
| `sum(for $r in D[] where $r.a gt 0 return $r.b)` | 8 | 11 |

An index asks for the path classes of its path. The executor knows its members by their names, so it asks whether a name is
repeated on any path; a document that repeats `a` in one place has every scan of an `a` done by the interpreter.

### A resource without a path summary

It has no place for the flag, and its queries by the vectorized executor still see the later member. The other answer is to
leave all of them to the scan, which costs every document without a path summary its fast path, whether a name is repeated
or not. The path summary is on by default. This is a choice that a maintainer can take differently.

## Why each lookup must not find out by itself

To see that `d` in `D.d[].a` is repeated, a lookup without the flag has to climb from its results to the `d` above them and
walk the members in front of it.

| PATH lookup | Without | With the walk |
|---|---:|---:|
| one name in front, 2,000 results | 16.27 M | 34.72 M (+113 %) |
| three names in front, 2,000 results | 13.92 M | 65.62 M (+371 %) |
| 50 results for each record, 2,000 results | 16.15 M | 37.92 M (+135 %) |
| objects, 2,000 results | 13.15 M | 29.32 M (+123 %) |
| 200 members in front of a name in front, 200 results | 2.27 M | 157.58 M (+6,827 %) |

One single move to the parent for each result already costs 54 % and breaks the budget of `IndexRouteWorkBudgetTest`. For a
short time a lookup compared the parents of its results instead, which is right only if the last name is the repeated one.
That check is gone. Instructions of a whole query, `count` of a path with 2,000 results, with the check and without it:

| Path | PATH index | NAME index |
|---|---:|---:|
| `D[].a` | 31.82 to 30.47 M (−4.2 %) | 42.08 to 40.81 M (−3.0 %) |
| `D[].b.a` | 37.94 to 36.46 M (−3.9 %) | 46.96 to 45.53 M (−3.0 %) |
| `D[].b.c.e.a` | 42.50 to 41.38 M (−2.6 %) | 49.90 to 48.29 M (−3.2 %) |
| objects, `D[].b.a` | 36.00 to 34.21 M (−5.0 %) | 44.45 to 43.14 M (−2.9 %) |
| 50 results for each record, `D[].b[].a` | 37.95 to 36.44 M (−4.0 %) | 47.99 to 46.44 M (−3.2 %) |

## Is the answer already stored?

No. What the store has for a path class is the number of its nodes, statistics of its values and its place in the path
summary. `[{"a":1,"a":2},{}]` and `[{"a":1},{"a":2}]` have the same numbers for `a` in all of them, but one has a repeated
name and the other has not. The same holds for child counts of an object (they count members, not names) and for hashes.

Two cases can be excluded for free: a path class with one node has no repetition, and one with more nodes than its parents
has one. Neither says anything about the usual class in between.

## The flag in the path summary

Proposal B below, decided and built on 2027-01-01. A path class has a fact: *an object has, or had, two members of this
path class.* It is the high bit of the byte that holds the kind of the path node
([FMT-506](../spec/FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name)). Kinds use 7 bits, so the byte of every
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

Instructions of one insert, before the flag and with it. The first table is the work of the inserting thread alone, compiled
by the optimising compiler (C2) and counted with callgrind after a warm-up, because the compiler's own work in the same
window is more than the difference. Each insert goes into an object that was stored before and adds a name that other objects
have.

| Insert by cursor, as last child | Before | Flag, without the look | With the look | |
|---|---:|---:|---:|---:|
| object of 10 members | 118,683 | 118,739 (+0.05 %) | 120,883 | **+1.85 %** |
| object of 200 members | 2,082,172 | 2,082,380 (+0.01 %) | 2,101,572 | +0.93 % |
| object of 10,000 members | 26,722,291 | | 26,971,091 | +0.93 % |

In the last line the first insert of a transaction reads the 787 members in reach and sets the flag, and the other eleven read
none (see [below](#an-object-that-spreads-over-more-pages-than-the-insert-changes)).

The second table is the work of the whole process with the first compiler of the JVM (C1), which gives the same count in each
run. Only the parallel import varies, by about 1 %, with the order in which its threads run.

| Write | Members of the object | Before | With the flag | |
|---|---:|---:|---:|---:|
| `insert json` by a query, for each object | 10 | 1,952,663 | 1,955,260 | +0.13 % |
| | 200 | 38,744,807 | 36,849,685 | −4.9 %, whole run +0.16 % |
| | 10,000 | 4,139,708,678 | 4,035,573,187 | −2.5 % |
| a new object filled member by member, for each member | 30,000 | 100,926 | 101,870 | +0.9 % |
| import, for each record | 10 | 747,427 | 752,318 | +0.65 % |
| parallel import, for each record | 10 | 361,189 | 357,847 | −0.9 % |

An insert by a query has looked the name up already, so it reads no member.

Allocation: 66 bytes for each new path class of a transaction. An insert, an import and a commit allocate as much as before.

### The price of the look

The look costs about 90 instructions for each member, and about 1,250 for finding the pages and reading the new member. It
reads no page. For each member it needs four reads: where the record starts, its kind with the places of its fields, its name
key, and the key of the next member. The name key is compared as it is stored, without decoding it.

The insert itself costs 10,300 for each member of an object of this size, because it copies the page, so the look of a larger
object stays below 1 % of it. In a small object the fixed part counts. The limit of +1 % holds from about 100 members on. With
10 members it leaves 1,187 instructions, and ten names alone take 900. A cheaper sound answer does not exist, because nothing
that is stored says which names an object has.

In time the same insert got faster, because another fault on its way is gone: each slot that was copied into a page wrote two
empty volatile fields. That was 6.5 % of the time of this insert, and the look is 1.2 % (samples of a profiler, not a
benchmark).

### An object that spreads over more pages than the insert changes

An insert changes the page of its object and the pages of its neighbours. If other members of the object lie on a third page,
the names on it are out of reach. No page is read for them: the flag is set, although the name may be there only once. The
answers stay right. The price is paid by the queries: from then on those that use the name are left to the scan, for good,
because nobody clears a flag. It takes an object of more than about 1,000 nodes, or one that was filled in many revisions. An
insert by a query is not affected, because the query has looked the name up before.

The other answer is to read those pages, once or twice for each object and transaction. A prototype of it takes 45,211,640
instructions instead of 26,971,091 for such an insert into an object of 10,000 members, +69 % of what the insert cost before
the flag, and up to one page read for each thousand nodes of the object. This is a choice that a maintainer can take
differently. Again nothing that is stored gives a cheaper sound answer.

## Alternatives that were compared

| | For | Against |
|---|---|---|
| A. A path class of its own for later members | no new field; the executor already declines a path with two classes | more path classes; every reader that resolves a path has to know it; a removed first member would have to move the second one to the other class |
| B. The bit (built) | 0 bytes, no cost for a result | changes the format by a flag |
| C. Find out on the first query of a revision and keep it in memory | no stored byte | the first query of each revision and path pays the walk: +110 % and more, for every reader process |
| D. Refuse repeated names on import | every route is right without work | refuses valid JSON that the store accepts today |
| E. Leave it | nothing to do | wrong sums and filters for such documents, without an error |
