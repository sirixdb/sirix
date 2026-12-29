# The page lookup of a node cursor

How a cursor gets from a node key to the record, what that step used to do that a move does not need,
and what it must keep. The requirement is
[JAPI-119](../spec/JAPI-java-api.md#japi-119--a-cursor-holds-the-page-of-its-record). No stored byte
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
- **A new cursor takes over the page of the document root.** The reader has read that record and holds
  its page, but only until its next read. The cursor takes the reader's guard, so nothing is counted
  up or down ([write-up](postmortems/2026-12-29-new-cursor-on-a-borrowed-page.md)).

A write cursor resolves pages through the transaction's own log on every move. It takes no guard and
does not remember the key of its page, only the page, to which it is bound again when a move fails
half way. Finding the slot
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
7. **A new cursor takes the reader's guard over instead of copying the document root.** The copy would
   need no guard at all until the first move. Its price is an object per opened cursor, and a cursor
   that sits on a copy while its page is in memory. The price of taking over is one more method on the
   reader that gives a guard away, which only the constructor of a cursor calls.
8. **A record of a kind no document has makes the move throw.** It used to read as an absent node.
   Going on with `false` would keep a cursor usable on a damaged store, at the price that damage looks
   like missing data. A kind that does not exist already threw.
9. **`KeyValueLeafPage.copySlotFromPage` uses the overflow check of the cursor.** The counts of a
   commit asked for it: INCREMENTAL took 7.5 % more instructions than before this change, in three runs
   of three. The check that copy called had been called by every move as well, which kept its larger
   half out of line. Called by copies only, it was inlined, used up the inlining budget of the method,
   and four small calls behind it were made for every record. The copy has read the kind and the place
   of the record already, asks only for a named string or number, and hands both to the check. The
   price is one more caller that has to name the two kinds itself.
10. **A move does not ask whether the page it holds is closed.** It asked on every move within a page
   and on every move to the node it stands on. A held page refuses to be closed, and only closing frees
   it, so the answer is always no; an assertion still asks in every test. Keeping the question would
   protect against a guard that somebody else gives back once too often. Its price is a volatile read
   per move, and room in every compiled caller: the name of an XML element read by a writer took 1.7 %
   more instructions than before this change, because the call behind the move was not inlined any more.

## Where this meets neighbouring work

Two branches change the same places. Neither is part of this change. What a merge has to do:

`claude/sirixdb-format-main-integration-eze5x5` (joined format):

- `NodeStorageEngineReader.getFromBufferManager`: that branch checks after a load that the page is the
  requested one (`requireRequestedPage`). The check belongs into `loadAndGuardRecordPage`, so that
  `acquireDocumentPage` has it too, and the guard has to be given back when it throws.
- `NodeStorageEngineReader.lookupSlotOrCached`, `lookupSlotWithGuard`: edited there, removed here.
  `getMostRecentPage`, `setMostRecentPage`: edited on both sides.
- `AbstractNodeReadOnlyTrx.moveToLegacy`, `moveToLegacyWrite`: there an unreadable page fails the move
  instead of making the node absent. That is what JAPI-119 asks for as well, and it merges by itself.
- `.github/mutation-test-associations.toml`: entries of both sides stay.

`claude/row-form-building-blocks-y9qcw2` (reader of a new page form):

- `AbstractNodeReadOnlyTrx.moveToSingleton` and `moveToSingletonFromPage`, which is gone here: that
  branch calls `bindRow` there. The slot is now found in `bindRecord`, which has to ask for the page form first and map the
  outcomes of a row to `RECORD_BOUND`, `RECORD_ABSENT` and `RECORD_NOT_INLINE`. Guards stay with
  `moveToOtherPage`.
- `NodeStorageEngineReader.acquireDocumentPage`, `acquireOrLoadDocumentPage`: they take a guard and ask
  nothing else, because a page that lets itself be guarded has its memory until it is closed. A page of
  the new form has to keep that promise for its own memory; then its `isReadable` is not needed here.
- `NodeStorageEngineReader.loadAndGuardRecordPage`: the loaders need that branch's `opened` step and its
  `requireRequestedPage`, with the guard given back on failure as above.

## Measurements

The kit is [`cursor-move-gate.sh`](../bundles/sirix-benchmarks/scripts/CURSOR_MOVE_GATE.md).

Main (31d7b0d9) against this change; both arms run the same workload over their own store of the same
records.

### Allocation

Bytes per operation, main → this change, 20,000 records (`cursor-move-gate.sh allocation`; no second
compiler, so nothing is optimised away). A range spans the four versioning types; one number means all
four agree. RANDOM starts at a random record, ONE_PAGE stays on one page. WRITE is the cursor of a
transaction without changes, WC that of one with a change on every page. `open` opens a cursor, makes
one move and closes it; `commit` changes 64 texts and commits. No single shape allocates more.

**JSON**

| operation | READ RANDOM | READ ONE_PAGE | WRITE RANDOM | WRITE ONE_PAGE | WC RANDOM | WC ONE_PAGE | LIFECYCLE RANDOM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| move | 183 → 0 | 0 → 0 | 263 → 199 | 198 → 198 | 28–181 → 28–181 | 0–153 → 0–153 |  |
| firstChild | 183 → 0 | 0 → 0 | 472 → 408 | 408 → 408 | 27–347 → 27–347 | 0–320 → 0–320 |  |
| rightSibling | 183 → 0 | 0 → 0 | 428 → 364 | 360 → 360 | 28–311 → 28–311 | 0–282 → 0–282 |  |
| leftSibling | 183 → 0 | 0 → 0 | 429 → 365 | 362 → 362 | 28–305 → 28–305 | 0–277 → 0–277 |  |
| parent | 215 → 0 | 61 → 0 | 473 → 398 | 418 → 396 | 28–356 → 28–356 | 0–328 → 0–328 |  |
| absent | 24 → 0 | 24 → 0 | 24 → 24 | 24 → 24 | 0 → 0 | 0 → 0 |  |
| links | 183 → 0 | 0 → 0 | 263 → 199 | 198 → 198 | 28–181 → 28–181 | 0–153 → 0–153 |  |
| number | 223 → 40 | 40 → 40 | 272 → 208 | 208 → 208 | 69–213 → 69–213 | 40–184 → 40–184 |  |
| text | 295 → 112 | 112 → 112 | 352 → 288 | 288 → 288 | 140–291 → 140–291 | 112–263 → 112–263 |  |
| name | 207 → 24 | 24 → 24 | 320 → 256 | 256 → 256 | 52–203 → 52–203 | 24–175 → 24–175 |  |
| children | 183 → 0 | 0 → 0 | 1,261 → 1,198 | 1,185 → 1,185 | 27–946 → 27–946 | 0–919 → 0–919 |  |
| open |  |  |  |  |  |  | 3,318 → 3,114 |
| commit |  |  |  |  |  |  | 3,629,335–9,779,042 → 3,495,556–9,652,166 |

**XML**

| operation | READ RANDOM | READ ONE_PAGE | WRITE RANDOM | WRITE ONE_PAGE | WC RANDOM | WC ONE_PAGE | LIFECYCLE RANDOM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| move | 183 → 0 | 0 → 0 | 328 → 264 | 264 → 264 | 45–237 → 45–237 | 0–192 → 0–192 |  |
| firstChild | 183 → 0 | 0 → 0 | 592 → 528 | 528 → 528 | 45–429 → 45–429 | 0–384 → 0–384 |  |
| rightSibling | 184 → 0 | 0 → 0 | 540 → 476 | 476 → 476 | 45–391 → 45–391 | 0–346 → 0–346 |  |
| leftSibling | 184 → 0 | 1 → 0 | 539 → 475 | 475 → 475 | 45–391 → 45–391 | 0–346 → 0–346 |  |
| parent | 220 → 0 | 74 → 0 | 605 → 528 | 554 → 528 | 45–429 → 45–429 | 0–384 → 0–384 |  |
| absent | 24 → 0 | 24 → 0 | 24 → 24 | 24 → 24 | 0 → 0 | 0 → 0 |  |
| links | 183 → 0 | 0 → 0 | 328 → 264 | 264 → 264 | 45–237 → 45–237 | 0–192 → 0–192 |  |
| number | 255 → 72 | 72 → 72 | 296 → 232 | 232 → 232 | 118–254 → 118–254 | 72–208 → 72–208 |  |
| text | 271 → 88 | 88 → 88 | 312 → 248 | 248 → 248 | 133–268 → 133–268 | 88–222 → 88–222 |  |
| name | 207 → 24 | 24 → 24 | 544 → 480 | 480 → 480 | 69–396 → 69–396 | 24–350 → 24–350 |  |
| children | 184 → 0 | 0 → 0 | 1,384 → 1,320 | 1,320 → 1,320 | 46–1,006 → 46–1,006 | 0–960 → 0–960 |  |
| open |  |  |  |  |  |  | 3,366 → 3,158 |
| commit |  |  |  |  |  |  | 968,689–1,528,208 → 963,764–1,523,478 |

- A read cursor allocates nothing for a move, wherever it goes. What is left under `number`, `text`
  and `name` is the value handed to the caller. The budget test is `CursorMoveAllocationBudgetTest`.
- A write cursor keeps its copy of the record on an unchanged page (choice 3); it saves the wrappers
  of the lookup when the page changes. On changed pages nothing differs.

### Stored bytes

The pages and diffs of the two stores have the same size in all 56 shapes, after 27 further commits in
the shapes that commit. Example: JSON, FULL, 9,034,062 bytes in both.
