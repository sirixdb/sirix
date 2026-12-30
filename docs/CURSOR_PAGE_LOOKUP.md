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
  branch calls `bindRow` there. The slot is now found in `bindRecord`, which has to ask for the page
  form first and map the outcomes of a row to `RECORD_BOUND`, `RECORD_ABSENT` and
  `RECORD_NOT_INLINE`. Guards stay with `moveToOtherPage`.
- `NodeStorageEngineReader.acquireDocumentPage`, `acquireOrLoadDocumentPage`: they take a guard and ask
  nothing else, because a page that lets itself be guarded has its memory until it is closed. A page of
  the new form has to keep that promise for its own memory; then its `isReadable` is not needed here.
- `NodeStorageEngineReader.loadAndGuardRecordPage`: the loaders need that branch's `opened` step and its
  `requireRequestedPage`, with the guard given back on failure as above.

## Measurements

The kit is [`cursor-move-gate.sh`](../bundles/sirix-benchmarks/scripts/CURSOR_MOVE_GATE.md).

Main (31d7b0d9) against this change; both arms run the same workload over their own store of the same
records.

### Instructions

Instructions per operation on compiled code, main → this change, 4,000 records
(`cursor-move-gate.sh counts`: callgrind, every thread but the compilers, the empty loop taken off both
arms). Shapes and columns as under *Allocation* below. A range spans the four versioning types. None of
the 544 rows, one per operation and shape, is above main.

**JSON**

| operation | READ RANDOM | READ ONE_PAGE | WRITE RANDOM | WRITE ONE_PAGE | WC RANDOM | WC ONE_PAGE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| move | 1,321–1,331 → 658–659 (-50 %) | 340–359 → 239–241 (-33–-29 %) | 2,624–2,638 → 2,298–2,316 (-13–-12 %) | 2,183–2,201 → 1,987–2,009 (-10–-9 %) | 717–1,436 → 596–1,347 (-17–-4 %) | 610–1,344 → 494–1,264 (-19–-5 %) |
| firstChild | 1,678–1,695 → 946–957 (-44 %) | 731–762 → 526–535 (-30–-28 %) | 4,657–4,676 → 4,134–4,162 (-11 %) | 4,161–4,186 → 3,765–3,806 (-10–-9 %) | 1,504–2,822 → 1,245–2,629 (-17–-4 %) | 1,343–2,778 → 1,081–2,599 (-20–-5 %) |
| rightSibling | 1,739–1,766 → 993–996 (-44–-43 %) | 544–568 → 429–435 (-24–-21 %) | 4,607–4,637 → 4,123–4,157 (-11–-10 %) | 4,136–4,173 → 3,789–3,830 (-9–-8 %) | 1,480–2,798 → 1,275–2,637 (-14–-3 %) | 1,347–2,658 → 1,134–2,515 (-16–-4 %) |
| leftSibling | 1,753–1,774 → 1,001–1,004 (-43 %) | 773–802 → 586–589 (-27–-24 %) | 4,567–4,593 → 4,072–4,108 (-11–-10 %) | 4,093–4,123 → 3,732–3,775 (-9–-8 %) | 1,505–2,803 → 1,286–2,631 (-15–-4 %) | 1,367–2,663 → 1,151–2,518 (-16–-4 %) |
| parent | 1,866–1,910 → 1,024–1,031 (-46–-45 %) | 1,080–1,131 → 674–681 (-40–-38 %) | 4,890–4,933 → 4,368–4,392 (-11 %) | 4,522–4,570 → 4,111–4,146 (-10–-9 %) | 1,414–2,850 → 1,188–2,679 (-16–-4 %) | 1,299–2,723 → 1,057–2,561 (-19–-5 %) |
| absent | 458–462 → 302–307 (-34–-33 %) | 450–454 → 282–288 (-37 %) | 1,201–1,215 → 1,030–1,032 (-15–-14 %) | 1,173–1,191 → 996–1,004 (-16–-15 %) | 585–693 → 522–627 (-11–-9 %) | 544–651 → 495–592 (-10–-8 %) |
| links | 1,855–1,867 → 1,189–1,192 (-36 %) | 869–890 → 769–775 (-13–-12 %) | 3,043–3,059 → 2,720–2,735 (-11–-10 %) | 2,603–2,623 → 2,412–2,436 (-8–-7 %) | 1,257–2,004 → 1,137–1,906 (-10–-3 %) | 1,161–1,891 → 1,034–1,810 (-11–-3 %) |
| number | 1,519–1,540 → 791–794 (-49–-48 %) | 473–485 → 365–368 (-25–-22 %) | 2,559–2,572 → 2,219–2,235 (-14–-13 %) | 2,101–2,111 → 1,890–1,914 (-10–-9 %) | 896–1,518 → 754–1,424 (-16–-4 %) | 773–1,449 → 642–1,366 (-17–-5 %) |
| text | 1,818–1,843 → 1,086–1,103 (-40 %) | 798–827 → 669–687 (-17–-16 %) | 2,839–2,873 → 2,472–2,543 (-14–-11 %) | 2,401–2,433 → 2,172–2,244 (-11–-7 %) | 1,187–1,810 → 1,058–1,717 (-11–-3 %) | 1,079–1,783 → 957–1,701 (-11–-4 %) |
| name | 1,625–1,631 → 890–892 (-45 %) | 603–612 → 472–476 (-23–-21 %) | 2,765–2,794 → 2,397–2,476 (-14–-11 %) | 2,327–2,359 → 2,096–2,169 (-11–-8 %) | 984–1,608 → 852–1,518 (-13–-4 %) | 873–1,582 → 750–1,500 (-14–-4 %) |
| children | 3,803–3,889 → 2,662–2,679 (-31–-30 %) | 2,833–2,940 → 2,256–2,271 (-23–-20 %) | 14,618–14,706 → 13,326–13,439 (-9 %) | 13,982–14,096 → 12,840–12,964 (-9–-8 %) | 5,296–9,818 → 4,636–9,246 (-12–-4 %) | 4,984–9,412 → 4,284–8,904 (-14–-4 %) |

**XML**

| operation | READ RANDOM | READ ONE_PAGE | WRITE RANDOM | WRITE ONE_PAGE | WC RANDOM | WC ONE_PAGE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| move | 1,179–1,186 → 605–607 (-49 %) | 222–223 → 178–180 (-20–-19 %) | 2,741–2,750 → 2,654–2,663 (-3 %) | 2,309 → 2,278–2,281 (-1 %) | 584–1,161 → 531–1,102 (-9–-5 %) | 505–1,131 → 437–1,067 (-13–-6 %) |
| firstChild | 1,491–1,499 → 870–874 (-42 %) | 522–525 → 444–446 (-15 %) | 5,127–5,139 → 5,013–5,024 (-2 %) | 4,679–4,683 → 4,624–4,625 (-1 %) | 1,282–2,441 → 1,184–2,327 (-8–-5 %) | 1,149–2,414 → 1,014–2,281 (-12–-5 %) |
| rightSibling | 1,439–1,444 → 822–826 (-43 %) | 359–361 → 303–305 (-16–-15 %) | 4,674–4,684 → 4,567–4,577 (-2 %) | 4,211–4,215 → 4,166–4,167 (-1 %) | 1,148–2,197 → 1,061–2,093 (-8–-5 %) | 1,038–2,166 → 915–2,073 (-12–-4 %) |
| leftSibling | 1,436–1,441 → 823–826 (-43–-42 %) | 480–483 → 396–399 (-18–-17 %) | 4,623–4,630 → 4,514–4,524 (-2 %) | 4,176–4,179 → 4,125–4,128 (-1 %) | 1,131–2,159 → 1,038–2,056 (-8–-5 %) | 1,015–2,138 → 894–2,017 (-12–-6 %) |
| parent | 1,668–1,675 → 938–940 (-44 %) | 939–952 → 601–603 (-37–-36 %) | 5,178–5,188 → 5,055–5,067 (-2 %) | 4,850–4,854 → 4,775–4,777 (-2 %) | 1,214–2,347 → 1,114–2,235 (-8–-5 %) | 1,111–2,351 → 975–2,215 (-12–-6 %) |
| absent | 459–462 → 305–309 (-34–-33 %) | 439–452 → 287–288 (-37–-34 %) | 1,234–1,239 → 1,202–1,206 (-3–-2 %) | 1,210–1,212 → 1,178–1,182 (-3–-2 %) | 551–576 → 519–538 (-7–-6 %) | 545–595 → 510–555 (-7–-6 %) |
| links | 1,495–1,500 → 920–922 (-39–-38 %) | 533–535 → 491–493 (-8 %) | 2,892–2,898 → 2,807–2,816 (-3 %) | 2,460–2,461 → 2,431–2,433 (-1 %) | 900–1,487 → 848–1,475 (-6–-1 %) | 823–1,483 → 752–1,417 (-9–-4 %) |
| number | 1,539–1,545 → 964–966 (-37 %) | 584–586 → 540–541 (-8 %) | 2,502–2,509 → 2,404–2,413 (-4 %) | 2,066–2,067 → 2,025–2,026 (-2 %) | 926–1,501 → 870–1,441 (-6–-4 %) | 847–1,472 → 776–1,407 (-8–-4 %) |
| text | 1,554–1,559 → 982–983 (-37 %) | 605–608 → 561–563 (-8–-7 %) | 2,506–2,513 → 2,423–2,431 (-3 %) | 2,071–2,077 → 2,045–2,047 (-2–-1 %) | 948–1,517 → 890–1,456 (-6–-4 %) | 869–1,489 → 798–1,431 (-8–-4 %) |
| name | 1,795–1,801 → 1,175–1,176 (-35 %) | 836–839 → 751–754 (-10 %) | 4,928–4,936 → 4,818–4,825 (-2 %) | 4,472–4,475 → 4,419–4,422 (-1 %) | 1,633–2,816 → 1,526–2,816 (-7–0 %) | 1,551–2,738 → 1,409–2,660 (-9–-3 %) |
| children | 2,540–2,545 → 1,792–1,797 (-29 %) | 1,549–1,552 → 1,357–1,361 (-12 %) | 12,468–12,481 → 12,241–12,264 (-2 %) | 11,948–11,966 → 11,786–11,798 (-2–-1 %) | 3,488–6,440 → 3,259–6,156 (-7–-4 %) | 3,253–6,436 → 2,911–6,185 (-11–-4 %) |

- A read cursor saves most when the page changes: the lookup is asked once and makes no objects.
- A write cursor asks its transaction for the page on every move, before and after. It saves what the
  move did around that question, which weighs less where the record is copied (WRITE) or put together
  from many changes (WC under DIFFERENTIAL).

Opening a cursor, one move and closing it; one commit of 64 changed texts:

| store | open | commit, millions |
| --- | ---: | ---: |
| JSON DIFFERENTIAL | 9,263 → 8,437 (-8.9 %) | 306.5 → 299.3 (-2.4 %) |
| JSON FULL | 9,227 → 8,386 (-9.1 %) | 376.7 → 372.6 (-1.1 %) |
| JSON INCREMENTAL | 9,292 → 8,517 (-8.3 %) | 291.4 → 277.7 (-4.7 %) |
| JSON SLIDING_SNAPSHOT | 9,315 → 8,470 (-9.1 %) | 299.6 → 269.1 (-10.2 %) |
| XML DIFFERENTIAL | 9,303 → 8,450 (-9.2 %) | 154.4 → 141.8 (-8.2 %) |
| XML FULL | 9,138 → 8,390 (-8.2 %) | 155.4 → 152.0 (-2.2 %) |
| XML INCREMENTAL | 9,978 → 8,553 (-14.3 %) | 161.3 → 148.2 (-8.1 %) |
| XML SLIDING_SNAPSHOT | 9,430 → 8,471 (-10.2 %) | 138.4 → 126.6 (-8.5 %) |

The closest row is `name` in XML, WC RANDOM, DIFFERENTIAL: 2,816 on both sides, and +0.1 %, −0.1 %
and −0.3 % in three repeats. It is level, not better. The move itself costs 5 % less there; what the
row gives back is spent in the JDK's memory-segment accessors, which are compiled differently
depending on what became hot first.

### Cache lines

Simulated misses per operation, main → this change, averaged over the four versioning types and, for
moves, over the eleven operations above. The caches are callgrind's: 32 KiB for instructions, 48 KiB for
data, no prefetching.

| shape | data, JSON | instructions, JSON | data, XML | instructions, XML |
| --- | ---: | ---: | ---: | ---: |
| READ RANDOM | 7.7 → 3.7 | 0 → 0 | 8.9 → 4.4 | 0 → 0 |
| READ ONE_PAGE | 0.4 → 0.3 | 0 → 0 | 0.5 → 0.3 | 0 → 0 |
| WRITE RANDOM | 12.2 → 11.0 | 16.3 → 14.1 | 15.3 → 14.1 | 0.3 → 0.5 |
| WRITE ONE_PAGE | 6.7 → 6.6 | 13.3 → 14.0 | 8.8 → 8.8 | 0 → 0 |
| WC RANDOM | 11.3 → 10.0 | 0.3 → 0.2 | 13.3 → 12.3 | 0 → 0 |
| WC ONE_PAGE | 4.8 → 4.2 | 0.1 → 0.1 | 5.4 → 5.0 | 0 → 0 |
| open | 66 → 61 | 436 → 311 | 66 → 63 | 405 → 354 |
| commit, thousands | 1,277 → 1,269 | 1,369 → 1,351 | 869 → 868 | 931 → 937 |

- **Data:** no average is above main, and no single row of a move by more than 0.4 lines.
- **Instructions, open item:** some rows of write cursors miss the instruction cache more often than
  main, and do so again in three repeats. The largest are `children` in JSON, WRITE ONE_PAGE,
  SLIDING_SNAPSHOT (90 → 124) and in XML, WRITE RANDOM, DIFFERENTIAL (5 → 23). On unchanged pages the
  four versioning types run the same code, and the others do not agree with these two: XML falls from
  5 to 0 under INCREMENTAL and SLIDING_SNAPSHOT, and `children` of JSON WRITE falls from 115 to 105 over
  all eight shapes. So it is how the compiled methods share the sets of the cache, not work that the
  change adds. Another alignment of compiled code (`-XX:CodeEntryAlignment=64`) removes the smaller
  rises of the XML shape, such as `name` 0 → 13, but not those two. No source change follows from this;
  whether it costs time has to be measured.
- **XML commits, open item:** 0.7 to 0.8 % more instruction-cache misses under DIFFERENTIAL and FULL in
  every repeat (about 7,000 per commit), with 8 % and 2 % fewer instructions. INCREMENTAL is level in the
  repeats. The cause is not proven.

Page reads are not part of this kit and were not counted. The work-budget tests of the read and load
paths pass unchanged.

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
| open |  |  |  |  |  |  | 3,240 → 3,041 |
| commit |  |  |  |  |  |  | 3,630,475–9,780,583 → 3,502,808–9,653,290 |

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
| open |  |  |  |  |  |  | 3,280 → 3,080 |
| commit |  |  |  |  |  |  | 969,068–1,528,352 → 964,125–1,523,391 |

- A read cursor allocates nothing for a move, wherever it goes. What is left under `number`, `text`
  and `name` is the value handed to the caller. The budget test is `CursorMoveAllocationBudgetTest`.
- A write cursor keeps its copy of the record on an unchanged page (choice 3); it saves the wrappers
  of the lookup when the page changes. On changed pages nothing differs.

### Stored bytes

The pages and diffs of the two stores have the same size in all 56 shapes, after 27 further commits in
the shapes that commit. Example: JSON, FULL, 9,034,062 bytes in both.
