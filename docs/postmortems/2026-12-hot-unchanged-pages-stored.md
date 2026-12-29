# Bug: a commit stored HOT index pages that did not change

- Fix / issue: fixed by the commit that adds this file; no issue. Requirement:
  [TXN-313](../../spec/TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change).
- Symptom: a commit wrote leaf pages and indirect pages of a HOT index whose content was the one
  already stored. Such a leaf was written as a full image under every versioning type, also under
  INCREMENTAL, DIFFERENTIAL and SLIDING_SNAPSHOT, and its fragment chain got one entry longer. In 40
  commits of 4 inserts each, 15 to 32 of 174 to 231 stored leaves had not changed, which was 7 to 44
  percent of the bytes stored for the index. Every read was right; the store grew for nothing, and a
  chain that moves without a change loses its older fragments sooner. Expected: the new revision
  names the stored page.
- Trigger: open a store whose HOT index has more than one leaf, insert a key that differs from the
  keys of the leaf its search ends at in a bit above that leaf's own, and commit.
- Root cause: `AbstractHOTIndexWriter.prepareLeafOfTree` copied the index page, every indirect page
  on the route and the leaf into the transaction log, and only then did `dispatchInsert` find out
  whether the key belongs into that leaf. In the branch case it gets a leaf beside it or a branch
  higher up, but whatever is in the log is stored at the commit. `PageKind.serializeHOTLeaf` could
  not notice: "no changed entry" is also what a new leaf looks like, and it answered with a full
  image. The same order, copy first and decide later, was in more places:
  - an equal value put again, and a posting the index already holds;
  - a segment page put for an owner slot that does not exist, which copied the route and then failed;
  - the second descent before a consolidation that then merges nothing;
  - `subInsertAt`, which copied the route inside its subtree before it dispatched the insert;
  - a node wrapped whole under a new parent, and the leaf that a new pair kept, which were stored
    again under the same or a new page key;
  - a full leaf split so that the new key alone parts from it, as an ascending append does: the other
    half was an equal copy under a new page key;
  - a canonical frontier rebuild, which rebuilt every leaf of the frontier, also those it reproduced
    entry for entry.
- Found with it: a frontier split cut a node off the key's route into halves that shared the stored
  node's child references. Putting a page into the log changes its reference, and a reader of the
  older revision could hold the same node. The halves are now built from a private copy, and
  `HOTStoredNodeSpliceTest` watches the stored nodes on tries built for this. Also, a slot that got
  another page kept the fragment chain of the leaf it had held.
- Found in the review of the fix: when a leaf is merged away and the page that absorbed it has gone
  to the file within the same transaction, a later descent logs a copy of that page under the slot of
  the merged-away leaf. That slot has no older fragments of the page. A changed posting therefore
  stored only its own entry, and the other entries of the leaf were gone from the new revision; the
  code before the fix had this defect too. An equal posting then stopped the new check. The
  copy now stores all its entries (`AbstractHOTIndexWriter.takeLeafIntoSlot`). The random
  histories of the property test and of the review never reached this state; the test builds it by hand.
- Found in the review of the fix: a canonical frontier rebuild puts the stored leaves it reproduces
  back into the structure before it publishes it. A failure in between retired that structure, and
  the retirement closed every leaf it reached, among them those stored leaves, whose frames the
  committed revision and the page cache still name; a later reader of that revision would have read
  a released frame. The walk now stops at a child reference that carries a disk key or a log key,
  the boundary the retirement after a failed registration already had
  (`AbstractHOTIndexWriter.closeFreshHOTSubtree`). `HOTStoredLeafReuseTest` retires such a structure
  and requires every stored leaf to be open and to read back, and the rebuilt leaf to be closed.
- Found in the paired timing of the fix: the first put of a transaction into a path index took 7
  percent longer (18.7 to 20.0 microseconds), although it read the same pages. Two pieces of work
  were done twice. The copy of a node was followed by a second walk over its child references, which
  hands on the pages of inner nodes, also where all children are leaves; and the merged posting list
  was written on the stored leaf, only to learn whether the posting is new, and again on the copy.
  The CAS index did the same work, but the fix saves it one page read, which hid the cost. The walk
  then started above the lowest level of nodes, and the question no longer wrote anything. That was
  not enough: the same row was still 5 percent slower in the next timing. Counts at the same step
  boundaries in both versions named the rest. The walk still asked all 32 children of the root for
  their page, and in 888 first puts found no resolved node but the one on the route; and the leaf was
  searched twice, on the stored page to decide and on the copy to change it. The walk now runs only
  if the writer has loaded a page off the route, and the change takes the place the decision found.
  Reading the stored leaf before it is copied stays: about 1,000 cycles, which the saved search pays
  for. `HOTStoredRouteWorkTest` counts all three. The first form of that repair made the first delete
  of a transaction 5 percent slower although its code had not changed: inserts no longer called the
  shared search, and the compiler built it worse for the rebuild of a leaf from its fragments. That
  rebuild searched twice for every entry of a path or name index too, before this change as well as
  after it. It now keeps the place it found (`HOTFragmentMergeWorkTest`), and an insert uses the shared
  search again as its only one.
- Why tests missed it: the tests compared what a reader gets, and that was right. No requirement said
  which pages a commit may store, so nothing counted them.
- Regression test: `HOTUnchangedPageCommitTest` walks the committed trie before and after each
  commit, takes a digest of each page's content without asking the writer, and requires that no page
  stored by the commit equals one it replaced. `HOTUnchangedPageEdgeCaseTest` covers the restore
  windows, automatic commits, rollback, revert, truncation, a crash and eviction;
  `HOTUnchangedPagePropertyTest` runs random operations against a model; `HOTStoredNodeSpliceTest`
  puts keys between stored nodes. Before the fix 28 of 28, 234 of 327, 1 of 1 and 47 of 113 cases
  fail; with it all pass. `HOTTraversalResolutionTest`
  (`aLeafThatTookTheSlotOfAMergedAwayOneIsStoredWhole`) pins the slot of a merged-away leaf: three of
  its eight cases lose an entry before the fix.

  ```sh
  ./gradlew :sirix-core:test --tests 'io.sirix.index.hot.HOTUnchangedPage*Test' \
    --tests 'io.sirix.index.hot.HOTStoredNodeSpliceTest'
  ```

- Prevention: the serializer asserts that a copied leaf has a changed entry, unless the versioning
  type asked for a full image or a segment reference changed, so a caller that copies too early stops
  the first test run that stores such a leaf. It is a Java assertion: in a user's JVM, which runs with
  assertions off, the leaf is stored as an image of all its entries, as before the fix, and no commit
  fails because a page is written for nothing. `HOTLeafUnchangedImageTest` covers the check with
  assertions on, `HOTLeafUnchangedImageWithoutAssertionsTest` what a chain of such a stored image
  reads back with it off.
- Not fixed here: a projection value that lives on a segment page and is put again with equal bytes
  is stored again, since comparing it would cost a page read. A leaf that is changed and changed back
  within one transaction is stored.
- Lesson: decide first, then copy; see [Lessons](../LESSONS.md).
