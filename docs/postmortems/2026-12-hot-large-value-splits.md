# Bug: HOT inserts of large values failed or stored wrong heights

- Fix / issue: fixed by the commits that add this file; no issue. Requirement:
  [FMT-309](../../spec/FMT-disk-format.md#fmt-309--a-hot-index-takes-every-value-a-leaf-page-can-hold).
- Symptom: six faults, all of them older than the change that found the first two, and a seventh which the
  repair of the sixth brought and which shows as the fifth. A put failed and made
  the transaction rollback-only, or it succeeded and left a trie which breaks an invariant.
  1. `HOT published structural path is malformed at page N`, or `trie condition violated at depth 1`.
  2. `HOT could not construct an invariant-clean incremental frontier for an otherwise valid branch insert`.
  3. No error, but a node which stores a smaller height than its subtree has (I13, FMT-306).
  4. `HOT leaf page cannot store the entry and cannot split — a single value exceeds page capacity`,
     for a value which does fit a page.
  5. No error, but a lookup misses a key which is in the index (I6).
  6. `cannot complete mandatory bounded mutation traversal 'existing-key routing-to-new-slot'`, for a key
     which has nothing to do with the values stored before.
- Trigger: values of 8 to 64 KB, so that a leaf overflows with one to eight keys. Shrunk with a delta
  debugger to sequences from which no put can be left out: 12 to 19 puts for fault 1, 15 and 12 for
  fault 2, 5 for fault 3, 2 for fault 4. Fault 5 needs two large values and 37 of one byte, fault 6 needs
  48 operations. `HOTLargeValueInsertTest` contains them.
- Fault 2 does not need large values. On 27 December the scheduled run of main failed with it in
  `HOTVersionedBoundPropertyTest` (seed -1997636), for path keys with one posting each. Each repair was
  switched off alone: only without `dropCutAwayBranches` does the sequence fail. It shrinks to 519 puts,
  513 keys near each other and six far from them (`HOTSmallValueInsertTest`). Of 100,000 sequences of
  that shape, about 700 puts and deletes each, 69 failed before the change with path keys and none with
  name, CAS or valid-time keys. With it none of the 400,000 failed, and each trie was valid and complete.
- Root cause: the published algorithm keeps one key in a leaf, and Sirix a page of up to 512. Six places
  relied on something that holds for one key only.
  1. *The split bit of a leaf is less significant than the bit of its parent.* For one key it is, since
     the insert depth is chosen by it; Binna's `integrateBiNodeIntoTree` asserts it. A leaf page splits
     at the most significant bit in which any two of its keys differ. A sub-insert may put a key into a
     leaf whose parent has a zero column at a more significant bit, or none; the leaf then has keys on
     both sides of that bit. When it overflowed, its halves got a node below a parent whose bit comes
     later, or the parent took the bit in and passed the node above it. Now the writer asks first
     (`leafSplitKeepsTrieCondition`), and a split the parent does not admit goes the specified way for
     refused splits, the complete-frontier splice. A sub-insert starts below a node and does not see
     it, so it asks about that node before it starts (`subInsertKeepsTrieCondition`). Of the two
     places which need the question, the one for a split half had it.
  2. *A node is cut at its most significant bit only.* The complete-frontier splice cuts at any child.
     A branch whose zero-side lies in front of the cut is gone, but the children behind the cut kept its
     one-bit. The rear node had no child with partial key zero (I4), every candidate at every level was
     refused, and the splice gave up. `dropCutAwayBranches` clears those bits.
  3. *Both halves of a leaf are leaves.* A half that does not fit one page is a subtree, and the node
     which takes it in grows by a level. The nodes above kept their heights.
  4. *A leaf with one entry cannot split.* It can when the new key is a second one. And a value was
     replaced only if the page had room for the old and the new one together.
  5. *A child on the other side of a new bit has no key on this side.* The new key gets a leaf of its own
     there, and a lookup of such a key goes to that leaf. The writer asked about it in every branch
     except the one which splits a full node (`branchSplitFullNode`). It asks there now
     (`affectedKeysPartFromKeyAt`), and a branch with such a key goes through the complete-frontier splice.
  6. *A split leaf has no branch below the split bit.* The upper half was stored with all one-bits of the
     slot. If the leaf spans a bit above the branch which parts it from its neighbour, that branch stays
     with the lower half, but the upper one kept its bit. No stored key is misrouted by it. A later key
     which parts from the upper half matches the half too and not only its own new leaf; the check before
     publication saw that and refused the insert. `upperHalfPartial` clears the bits below the split bit.
     It is the same rule as in 2: a one-bit names a branch.
  7. *All keys in front of a split leaf are on the zero-side of the split bit.* This one came with the
     repair of 6. The bits it clears also kept the upper half apart from the leaves in front. If one of
     them has keys on both sides of a bit above the split bit, it can hold a key with a one at the split
     bit, and that key was then looked up in the upper half and not found. `keysInFrontHaveZeroAt` asks
     before the fold, and such a split goes through the complete-frontier splice. No test of this change
     had it. A random mix of puts, deletes and commits met it once in about 90,000 tries.
- The leaf as last child (`trie condition violated at depth 1`, reported with a trie assembled by hand): it
  is fault 1 in a full parent, and ordinary operations do build it. The complete-frontier splice cuts a
  node at any child, and a cut right behind the straddling leaf makes it the last one. 72 puts,
  deletes and commits end with a full node of 32 children below the root; the last put, with an empty
  value, then failed (`HOTStraddlingLastChildTest`, checked with the question about a leaf split switched
  off). The sequence starts with values of 65,532 bytes, which fault 4 refused. With smaller values
  1,905 changed copies of the sequence did not reach the shape on the old writer. For every child but the
  last the writer declined the fold into a full parent before.
- Why tests missed it: tests with many keys had small values, so a leaf held hundreds of keys and its
  split bit was almost never above its parent's. Tests with large values had few keys. The height check
  existed, but no test put a leaf half of two pages below two levels of nodes. Fault 5 needs a full node of
  32 children beside leaves with keys on both sides of a bit, which neither kind of test had.
- Regression test: `HOTLargeValueInsertTest`, `HOTStraddlingLastChildTest`, `HOTUpperHalfTest`,
  `HOTNodeCutPropertyTest`, `HOTLargeValuePropertyTest` and `HOTSmallValueInsertTest`; for fault 7
  `HOTKeyInFrontOfUpperHalfTest`. Before the fix 68
  of the 82 cases of the first six fail, both properties among them; with it all pass
  (`.github/evidence/hot-large-value-splits.json`). The 21 cases for fault 7 fail there too, by fault 6,
  which hid it:

  ```sh
  ./gradlew :sirix-core:test --tests 'io.sirix.index.hot.HOTLargeValue*Test' \
    --tests 'io.sirix.index.hot.HOTStraddlingLastChildTest' \
    --tests 'io.sirix.index.hot.HOTUpperHalfTest' --tests 'io.sirix.index.hot.HOTNodeCutPropertyTest' \
    --tests 'io.sirix.index.hot.HOTSmallValueInsertTest'
  ```

- The first repair was not complete, four times. It passed 3.7 million puts of a search with long tries and
  keys from 1 to 64 bytes, and failed 3 times in 1.5 million puts of a search with short tries, two-byte
  keys and one size of large value. The second one passed 23.4 million puts of both, and fault 5 was
  still there: it turned up when a sequence with a rare shape was changed at random instead of making
  new ones. Of 1,558 such copies 62 failed on the old writer, and none of 3,162 on the new one. The third
  one passed 14.5 million puts, then one put was refused by fault 6. It needs a stray one-bit and a later
  key which meets it, and random keys rarely do both. The search now checks after every operation that each one-bit names a branch, which finds
  the cause without the second key; so do the tests. The fourth one passed all of that and 74,679 tries of
  another search, and lost a key by fault 7 in the next 14,655.
- The repair had a cost which the search could not see. The question before a sub-insert asks whether the
  leaf has room for the key, and counted the room of the leaf's memory. A leaf read from storage is in
  memory of its exact size, so the answer was no, and the key got a leaf of its own where the old writer
  had put it into the leaf. The trie was valid, but two leaves larger. A test of the specified behaviour,
  the number of leaves, showed it; it was written because a mutant of that line survived.
- A look at what the changed paths allocate found more than the change had added. For a key whose place
  in a node was taken, the writer made a leaf page and learned from an exception that it had no use for
  it; every sub-insert made a new route of three arrays; and the check of a node before and after
  publication copied two keys of each child. Such a put took 8,015 bytes and takes 760
  (`HOTSubInsertAllocationTest`).
- Search after the fix, against a sorted map, with every invariant checked after each operation: 24,016,770
  puts, 964,290 deletes and 37,387 commits in 348,758 tries, no failure (seeds from 51,000,000,000 and
  52,000,000,000). It covers all seven index kinds, all versioning types, values of 0 to 65,532 bytes and
  keys of 1 to 64 bytes. Further 129,035 tries with 4,844,614 operations change known sequences at random, no
  failure either.
- Also learned: a search is judged by the shapes it reaches, not by the number of its operations. Changing
  sequences which have reached a rare shape finds more than new random ones.
- Lesson: when a published algorithm is used with another unit, write down which of its assertions the
  unit was a premise of; see [Lessons](../LESSONS.md).
