# Temporal navigation functions: specification

Status: normative for `jn:first`, `jn:last`, `jn:previous`, `jn:next`, `jn:past`,
`jn:future` and `jn:all-times` (issue [#1429](https://github.com/sirixdb/sirix/issues/1429)).
Tests: `TemporalNavigationTest` (`bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/`).

## Domain

Every value in a Sirix JSON resource is a node with a node key that is stable across revisions.
The temporal functions therefore accept any **stored item**: an item read from a Sirix
resource that carries a node key. Stored items are

| Kind | Example source |
| --- | --- |
| object, array | `jn:doc('db','res')[0]`, `jn:doc('db','res').tags` |
| number (integer, decimal, double, float) | `jn:doc('db','res')[0].price`, `jn:doc('db','res')[2]` |
| string | `jn:doc('db','res')[0].name` |
| boolean | `jn:doc('db','res')[0].inStock` |
| `null` | `jn:doc('db','res')[0].discount` |
| object field name | an item of `bit:fields($object)` |

Values at array positions and values of object fields are both covered; under record fusion an
object field and its primitive value share one node.

Node identity follows the update operation, not the path. In-place value updates through the
node API keep the node and its history. `replace json value` of an object field keeps the node
only for a same-kind primitive replacement (number to number, string to string, boolean to
boolean; null to null is a no-op). A type-changing replacement (for example null to `7` or
string to object) removes the old node and inserts a new one; so does `replace json value`
of an array member.

The new value's node exists only from the replacing revision onward. `jn:previous` from that
revision and `jn:first` return the empty sequence, because the node did not exist in the
preceding revision or in revision 1. `jn:all-times` and `jn:past` yield only revisions in
which that new node exists, starting no earlier than the replacing revision (`jn:past`
returns them newest first and excludes the source revision unless requested). `jn:first`
always reads revision 1; `jn:first-existing` instead returns the first revision in which
the node exists.

## Behaviour

Let `$i` be a stored item read in revision `r` of a resource whose most recent revision is `m`,
and let `k` be its node key. "The node in revision `s`" means the node with key `k` as read in
revision `s`. When the query's store carries an implicit-revision resolver, which a REST snapshot
installs to page one result sequence at fixed revisions, `m` is the revision that resolver answers
for the resource instead: the functions below that reach forward end there, open no later revision
and answer nothing for an item already at or beyond it.
[QRY-801](../spec/QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision)
owns that rule; without such a resolver `m` is the most recent revision, as above.

| Function | Result |
| --- | --- |
| `jn:first($i)` | the node in revision 1 |
| `jn:last($i)` | the node in revision `m` |
| `jn:previous($i)` | the node in revision `r - 1`; empty when `r = 1` |
| `jn:next($i)` | the node in revision `r + 1`; empty when `r = m` |
| `jn:past($i, $includeSelf := false())` | the nodes in the revisions from `r - 1` (or `r`) down to 1 that hold the node, newest first |
| `jn:future($i, $includeSelf := false())` | the nodes in the revisions from `r + 1` (or `r`) up to `m` that hold the node, oldest first |
| `jn:all-times($i)` | the nodes in the revisions from 1 to `m` that hold the node, oldest first |

A revision without the node does not end `jn:past`, `jn:future` or `jn:all-times`. A node key is
allocated once, so a node that was removed comes back only when a revert republishes an older
revision; the functions then yield the revisions before the removal and the revisions from the
revert on, and skip the revisions between.
[VER-208](../spec/VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts) owns the
rule and its cost. The maintainer decided it on 2026-12-24. It replaces the rule of 2026-11-16,
under which the three functions stopped at the first revision without the node; `jn:all-times` of
an item read after a revert then left out the item's own revision.

Invariants:

1. **Same node, value as of that revision.** Each result has node key `k` and the revision the
   function names (`sdb:revision` reports it). Its value and type are those the node holds in that
   revision: a number updated from `999` to `899` yields `999` from `jn:first` and `899` from
   `jn:last`. A result is the same kind of item a read of that revision would produce
   (`sdb:select-item(jn:doc('db','res', s), k)`); a field name stays a field name.
2. **Absence is empty.** When the node does not exist in a named revision the single-revision
   functions return the empty sequence, exactly as they do for objects.
3. **Uniform across kinds.** When a field resolves to the same node in every revision and its
   enclosing object exists throughout those revisions, navigating the field value directly
   yields the same values as selecting that field from the object's temporal results. This
   equivalence does not extend to paths that resolve to replacement nodes. Objects and arrays
   keep their existing result views (object, array, array slice, key array).

## Errors

| Condition | Error |
| --- | --- |
| The argument is not read from a Sirix store: a constructed object or array, a member of one, a computed value (`upper-case(...)`, `$v + 1`) or a literal | `jn:SIRIXDBF0005`; the message names the function and the item type |
| The argument is the empty sequence or more than one item | the signature's cardinality error, `err:XPTY0004` |

No `ClassCastException` (or other Java exception) reaches the caller for any argument.

## Performance

The functions open one read-only transaction per revision they visit; that cost dominates and is
unchanged. Dispatch is a type test on the argument; value items, scans and arithmetic are not
touched.
