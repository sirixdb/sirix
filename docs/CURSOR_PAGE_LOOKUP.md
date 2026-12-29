# The page lookup of a node cursor

How a cursor gets from a node key to the record, what that step used to do that a move does not need,
and what it must keep. The requirement is
[JAPI-114](../spec/JAPI-java-api.md#japi-114--a-cursor-holds-the-page-of-its-record). No stored byte
is involved.

## The way of a move

A read-only cursor that stands on a page of the key binds its reusable record to the slot and is done.
For a key of another page it asks the storage engine reader. That question changed:

| | before | now |
| --- | --- | --- |
| the question | `lookupSlotWithGuard`: page, offset, view of the bytes, guard | `acquireDocumentPage`: the page, guarded once for the caller |
| guards per move | two taken, two released: the reader's own and one for the caller | one taken, one released |
| slot | found by the lookup, then again by the cursor from its offset | found once, by the cursor |
| objects | two guards, a slot location, a view of the bytes, a page location, the entry of the page found last | none |
| record of the page found last | a new object for every page | one object per index, filled in place |

Not needed by a move, and gone: the second guard, the view and offset of the slot, the wrappers around
them, and the version number a guard remembered. A page's version only advances when the page is
closed, and a held page is not closed.

Duties that stay, each for a reason:

- **The guard is taken atomically and can be refused.** A page that a reference still points to may be
  closed, orphaned or without its memory. The refusal and the taking are one step, so nothing fits
  between a check and the use.
- **A refused page is looked up again**, after it was unhooked from the reference, and only if the
  reference still names that very page.
- **Symbol tables are loaded before a page load**, because combining fragments may decode strings
  under the load lock.
- **Strings that point into the global dictionary are resolved while the page is held.** The walk uses
  the reader and moves the reader's own guard.
- **Records on overflow pages take the way through objects.**
- **The new page is held before the old one is given up**, and the old one is given up last. Whatever
  fails before leaves the cursor as it was.
- **The reader remembers the page found last.** A cursor often comes back to it.

A write cursor resolves pages through the transaction's own log and takes no guard. Finding the slot
and binding the record is the same code for both cursors (`bindRecord`).

## Choices

Where a maintainer could decide differently:

1. **The guard has no object.** The cursor keeps the page in a field and gives the guard back through
   `PageGuard.release`, which refuses and reports a page nobody holds. Price of the other way, one
   reusable guard object per cursor: a second place that says which page is held, and a pointer more to
   follow on each release.
2. **Failure safety by order, and by restoring in one case.** Everything that can fail runs before the
   record changes, except the parser of the generic form, which writes as it reads. After a failure
   there the cursor binds its old record again. The other way, a second record object per kind, costs
   an object per kind and cursor and a switch between two receivers on every move.
3. **A write cursor keeps its way through unchanged pages**, a detached copy of the record. It could
   hold the page like a read cursor. That would save the copy, but a page the transaction later changes
   would have to be given up at every place that changes a page, and a mistake there reads old data.
4. **Records that are copied on a move stay copies**: a record in its generic form, a record with its
   value on overflow pages, and a stored DeweyID. A lazy DeweyID would need a pointer to the page in
   every node kind.
5. **The guard counter stays under its lock.** Folding it into the state word, as
   [RECORD_PATH_DEPINNING.md](RECORD_PATH_DEPINNING.md) proposes, would make the remaining pair
   cheaper for every reader and is a change of its own.
6. **A record is bound by a switch over its kind, with a call of its own for the common kinds.** One
   call through `FlyweightNode` is shorter, but every cursor of a process shares it, so it sees all
   kinds and is not inlined; the moves within a page of an XML document became dearer than before. The
   price is that a new common kind has to be added to the switch, or it takes the slower default.

## Measurements

The kit is [`cursor-move-gate.sh`](../bundles/sirix-benchmarks/scripts/CURSOR_MOVE_GATE.md).

The counts are not taken yet.
