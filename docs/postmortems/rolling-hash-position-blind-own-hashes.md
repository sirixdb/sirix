# Bug: rolling node hashes blind to some reorders, and XML moves dropping the children's part

- Fix / issue: this change; requirements
  [TXN-909](../../spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers) and
  [TXN-910](../../spec/TXN-transactions-durability.md#txn-910--hash-maintenance-of-moves-and-renames).
- Symptom: on a resource created with `HashType.ROLLING` (hashing is off by default), the hashed
  diff reported no difference between two revisions that differ.
  1. A JSON string, number, boolean or null moved inside its array, away from both ends, and an XML
     text, comment or processing instruction moved among its siblings, changed no node hash.
     `DiffOptimized.HASHED` reported `SAMEHASH` for the document root; the full comparison reported
     `DELETED` + `INSERTED`. The public JSON diff returned `"diffs":[]`.
  2. After an XML element had been moved or renamed once, "change the text below it, move it away,
     move it back" (or rename and rename back) left every ancestor hash as it was. The full
     comparison reported `UPDATED` for the text; the hashed diff reported nothing.
  Every reader that takes equal hashes as equal content was affected: the hashed tree diff,
  `BasicJsonDiff.generateDiff`, `jn:diff`, the XML diff function, the MCP diff tool, the REST `ETag`
  and `If-Match` on hashed resources, `sdb:hash`.
- Trigger: `moveSubtreeToRightSibling`, `moveSubtreeToLeftSibling` or `moveSubtreeToFirstChild` of
  such a record (1), or of an element with children, or `setName` on one (2). `FMSE` calls these
  move methods itself, so an XML import moves text nodes without anyone calling the move API by
  hand.
- Root cause: a node's hash is its own hash plus 77081 times the sum of its children's hashes. The
  sum is commutative, so an order shows only through an own hash.
  1. The own hash of seven record kinds (`StringNode`, `NumberNode`, `BooleanNode`, `NullNode`,
     `TextNode`, `CommentNode`, `PINode`) covered key, parent key, kind and value, and no sibling
     key. Containers, object members and elements covered both sibling keys, which hid the gap for
     most reorders.
  2. The XML move went through `rollingRemove`, which set the moved node's stored hash to 0, and
     `rollingAdd`, which then stored a freshly computed own hash as the whole hash. `rollingUpdate`
     did the same for a renamed element. The children's part was gone from the element, while later
     changes below it were still added and then dropped again by the next move or rename. JSON
     went through `JsonHashingMutation`, which replaces own hashes and keeps the rest, and was not
     affected.
  Found while fixing: a leaf's hash (text, comment, processing instruction, attribute, JSON scalar)
  is never stored; `getHash()` computes it from the present fields. With the left sibling key in it,
  relinking a leaf changes its hash without any write, so the ancestors have to follow in the same
  operation. An XML move that merged two texts also set the merged value on the moved text while
  that text was detached, and the value update walked the former ancestors.
  Review also found that a reopened overflow namespace starts without a stored hash. Its lazy
  getter computes the renamed own hash, so adding the rename difference to that getter applied
  the change twice. The refresh now assigns the namespace's own hash directly while propagating
  only the difference to ancestors. Draining captured keys from the front also shifted the
  remaining array for every ancestor, making draining quadratic in depth; capture-order indexed
  iteration and one final clear preserve the walks with linear draining.
  The finish walk also read each ancestor through an allocating record shell before preparing
  that same record for its hash write. A carrying hop now reads through its single prepared
  record; walk starts keep their read so an unchanged or removed record needs no preparation.
  Value records had the opposite cache problem: an overflow attribute or processing instruction
  retained its pre-rename cached hash, and an overflow text, comment or processing instruction
  retained its pre-move cached hash when a sibling moved. A later removal or move-from trusted
  that stale value, leaving the ancestors with the wrong contribution. The eight XML and JSON
  leaf kinds now derive every hash read from their present fields and retain no hash cache;
  `setHash` is a no-op, as it already was for object-named JSON leaves. This makes the removal
  workaround redundant and also corrects public reads in the same write transaction. The refresh
  still retains the former contribution of a merged-away text. Updates already receive a
  computed old hash and compute the new one.
  Removing the leaf cache also left hash-maintenance callers preparing and persisting records
  whose hash setters do nothing, then recomputing the same contribution on the next read. JSON
  recomputation and refresh now skip those writes, and XML update/removal walks start at the
  parent after reading a value contribution. Comment hashing writes raw value bytes instead of
  allocating a String and re-encoding it with a length prefix.
  Replay corruption fixtures also retained a leaf's former hash after changing its links, so
  payload validation rejected them before reachability could be tested. The fixtures now derive
  the rewritten hash from a detached production record without depending on a kind classifier
  introduced by this change; replay keeps the uniform hash comparison, and the fixture can compile
  against the earlier main sources used by fail-before proofs. Value updates walk ancestors only:
  the updated record stores no hash, so a branch that writes its hash is unreachable.
  The edit-history generator stops when only the JSON root remains, and its shared XML picker
  refuses an empty candidate range before drawing a random index.
- Why tests missed it: the hash equivalence tests (`JsonDiffHashEquivalenceTest`,
  `XmlDiffHashEquivalenceTest`) generate inserts, updates and removals, never a move or a rename.
  `JsonStructuralHashInvariantTest` checks that stored hashes equal a recomputation from
  `computeHash`, which cannot notice a field that `computeHash` leaves out. No test compared the
  hashed diff with the full comparison after a move. The specification did not say which fields an
  own hash covers; its only statement on the subject, the rationale of TXN-311, described the hash
  as blind to every reorder, which made the real, narrower gap look like known behaviour.
  Rename tests covered elements, attributes and processing instructions but omitted namespaces,
  including their overflow representation after reopening; shallow edit histories also hid the
  depth-dependent cost of draining captured keys.
  Committed read-only checks also missed stale value caches within a write transaction: decoding
  a value record computes its hash again, concealing the incorrect cached contribution.
- Regression test: `JsonHashedDiffReorderTest`, `XmlHashedDiffReorderTest`,
  `XmlHashedDiffSubtreeAggregateTest` and `HashedDiffEditSequenceTest` in
  `bundles/sirix-core/src/test/java/io/sirix/diff/`
  (`./gradlew :sirix-core:test --tests 'io.sirix.diff.*HashedDiff*'`). The fail-before proofs record the
  failures for the subtree aggregate, both edit matrices and the sequence class. The sequence
  class comprises 80 random histories and 4 FMSE imports; after the fix all pass. They assert
  the invariant, not an output: the hashed diff reports exactly the differences of the full
  comparison, for every edit kind at the first, a middle and the last position; and every stored hash
  equals its recomputation after each edit.
  `namespaceRenameAndRemovalPreserveHashContributionsAfterReopen` additionally covers inline and
  overflow namespaces with stored Dewey IDs through a fresh database session. TXN-909 supplies
  the namespace own-hash oracle; TXN-910 supplies the exact ancestor differences for rename and
  subsequent removal in the same transaction. The old refresh instead stored
  `2 * newOwn - oldOwn` on the overflow path.
  `removingARenamedValueRestoresEveryAncestorHash` covers attribute and processing-instruction
  insert/rename/remove histories in one transaction. `removingARelinkedValueSubtractsItsPresentContribution`
  covers text, comment and processing-instruction boundary changes, followed by removal or a
  second move and removal, with short and overflow-sized values. The oracle checks restoration
  for rename histories and a full recomputation after moves and removals, including the changes
  to ancestor counts and surviving links.
  A fail-before proof for these 16 cases was recorded against the in-branch commit `a79c8879b`,
  before the target branch was merged: all pass with the fix, while the 8 overflow cases fail
  without it and the 8 short-value twins pass. It cannot be recorded again on the merged history,
  because the head's test sources no longer compile against that commit's main sources
  (`RecordRevisionsLookupTest` calls the `StorageEngineReader` overload of
  `RecordRevisionsLookup.revisionsFor`, which only `6ffd42068` added), and no manifest carries it
  any more. The `removing*` cases are part of `XmlHashedDiffSubtreeAggregateTest`
  and stay covered by that class's whole-class entry recorded above; what the in-branch base added
  was isolating the value-cache defect alone, which only ever existed inside this branch.
  `renamedValueHashIsCurrentBeforeCommit` and `relinkedValueHashIsCurrentBeforeCommit` compare the
  public write-transaction hash immediately after an edit with the same leaf's hash in a fresh
  committed reader, including a hash read before the edit that would prime a stale cache.
  `LeafHashTest` additionally checks all eight kinds through field changes, ignored hash writes,
  page binding, snapshots, wire decoding and ROLLING singleton reuse, including a missing hash function.
  Those 16 cases all pass at head and all fail at the merge base in the recorded fail-before proof;
  the 27 the class gained for the value a page stores compare a bound record's hash with the same
  record's in memory and pass on both sides, for 43 cases in all.
  Hash equality alone cannot detect redundant work: `JsonHashingWorkBudgetTest` also requires
  zero inserted-leaf writes and zero captured-leaf preparations, with canonical recomputation
  checking every root's contribution. `XmlHashRefreshWorkBudgetTest` covers short and overflow
  value updates and removals, requiring one contribution read and no leaf hash persist.
  Its move cases require that the hash maintenance of a move adds no document-record read to the
  move's own four (the entry's two reads of the moved record and one parent lookup per index
  notification of the value in the moved subtree), also with six containers above the common
  ancestor of the two parents. Every record the maintenance needs is rewritten by the move, so it
  reads them through the write path, which binds the engine's reusable record where a read creates
  a record view. Earlier versions of this change read them, 15 times per move (13 behind a last
  child), detached the moved subtree from every ancestor up to the document root, attached it
  again and then carried the own-hash replacements up a third time; against the code before the
  fix that cost a hashed XML move 1,405 to 2,248 bytes and 35 to 55 per cent of its time in the
  timed comparison, which is what the budget now forbids.
  Where the two parents lie at different depths below their common ancestor, that ancestor takes
  exactly two preparations (the capture's path walk and the finish) and each of the three records
  above it one carry walk, in both directions. The capture still visits the shorter path's
  overshoot (1 and 2 records here) for its parent key, because recognizing it before the walk ends
  would need a second visit of every path record below the ancestor. An own hash is computed only
  for a record whose hashed fields the move changes (14 here: before and after the move for the
  moved record, the two parents and the two records that get a new left sibling, and for each
  record between a parent and the ancestor, whose descendant count the finish changes itself); the
  ancestor, the overshoot and every record above keep their fields and receive none.
  `aParentThatIsTheCommonAncestorIsPreparedOnce` covers the move whose new or former parent is that
  ancestor, which leaves one path below it empty; the ancestor still waits for the other path's
  carry, so it takes the same two preparations instead of a third.
  `aRenameWritesEachAncestorOnce` holds the rename to one preparation per ancestor, no read of an
  ancestor and one own hash: the hashed rename had become slower in the timed comparison when the
  finish it shares with the moves gained a pending-change map, and no budget had counted its work.
  `OwnHashAllocationBudgetTest` requires that computing the own hash of a bound element, text,
  comment or processing instruction allocates nothing. The hash buffer asked its segment for the
  backing array, which allocated an `Optional` per hash, and a leaf copied its stored value to the
  heap before hashing it; with either back in place the budget fails for the kinds it concerns.
  `JsonReplayTransitionValidatorTest` preserves its sibling-cycle, parent-cycle and Dewey-boundary
  diagnostics while requiring failed imports to leave the destination able to accept a valid retry.
- Lesson: an order-insensitive aggregate is only as position-aware as the fields under it, and a
  shortcut that trusts it ("equal hash, skip the subtree") needs a differential test against the
  slow path for every operation kind the write API has, moves and renames included; see
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).

## String singleton metadata

This is the second occurrence of one wire-format hazard: [the singleton reader of a processing
instruction](pi-singleton-reader-read-a-hash-nobody-wrote.md) read a hash nobody wrote, and the
lesson for both is recorded on that write-up's row of [LESSONS.md](../LESSONS.md) rather than on
this change's.

The ROLLING string singleton reader skipped eight bytes after the two revision fields, although
the string wire image contains no hash there. The compression flag and value length were therefore
read from inside the payload, yielding corrupted values or an out-of-bounds read. History shows
the mismatch since `00b3cc621` (2026-02-27), when leaf hash fields were removed from the wire but
the singleton reader retained the old skip; it was already present at base `6ffd42068`, whose
`StringNode.parseMetadataFields` still reads the two revision varints and then skips a long
whenever the hash kind is not NONE.

The real ROLLING configuration in `LeafHashTest` exposed the defect: the 14-byte string record
tried to read another byte at offset 14. The temporary NONE configuration had hidden the mismatch.
The reader now consumes exactly the two revision varints before the compression flag, in agreement
with `NodeKind.STRING_VALUE` and `FsstAwareSlotCopier`; serializers and pinned bytes are unchanged.
`rollingArrayStringSurvivesInlineRawAndOverflowStorage` additionally exercises public insertion,
commit and cold reads at the inline/raw/overflow boundary, checking the raw-record sentinel for
the middle case. `XmlHashRefreshWorkBudgetTest` separately bounds the source parent's hash writes
for all three move positions after boundary captures were moved ahead of ancestor paths.

## Rename and the namespace key

Found by `RollingHashEditScriptPropertyTest`, the generated edit scripts added to this change: its
path property runs one script twice, the second time with moves, renames and value changes that are
undone right away, and requires the same stored hash for every record. It failed for the document
`<a><?p v?></a>`, one insert and one "rename and rename back" of the processing instruction.

- Symptom: on a ROLLING resource an attribute or a processing instruction that was renamed and
  renamed back had another hash than before, and so had every ancestor. Two revisions with the same
  content then differ in their hashes: the hashed diff descends where it could skip, and `sdb:hash`
  and the REST `ETag` change without a content change. No difference is missed.
- Root cause: the creation of an attribute, a namespace and a processing instruction stores the key
  of the empty URI for a name without a namespace; `setName` stored no key (-1) in that case, which
  is what only the creation of an element does. The own hash covers the namespace key, so the
  renamed record hashed other fields for the same name. The defect predates this change; before it,
  no test compared a renamed-back record with the untouched one.
- Fix: `setName` takes the namespace key by the rule of the creation of the record's kind
  ([TXN-910](../../spec/TXN-transactions-durability.md#txn-910--hash-maintenance-of-moves-and-renames)
  clause 8).
- Regression test: `XmlHashedDiffSubtreeAggregateTest.aRecordRenamedBackHasTheHashesItHadBefore`
  renames an element, an attribute and a processing instruction and renames them back; without the
  fix the attribute and the processing instruction cases fail, the element case is the control.
- Lesson: on the row of this change in [LESSONS.md](../LESSONS.md).

## XML structural edits and imports

The XML edit property failed on an import of `<a/>` before it applied any edits. The document
hash omitted the document's own contribution. An earlier test even expected that omission.
A move test seeded the tree with recomputed hashes, so it could only detect drift after seeding.

An insertion or removal added or subtracted the affected subtree while leaving the old contributions
of the parent, the right neighbour and each ancestor whose count changed. Import computed an
element's hash before its final descendant count was known. Above the insertion parent it propagated
the root's own hash with a single multiplier regardless of depth.

The writer now captures the parent's original contribution before changing its links, replaces the
right neighbour's contribution while the record is writable, and folds the subtree and neighbour
deltas into one walk to the document. Each level accounts for its own new count and multiplies
the incoming delta once. A text merge also removes the right text and corrects its successor.
During import each open element accumulates its children's hashes and sizes. The writer closes it
with its final count, includes attributes and namespaces in the hash alone, then carries the
imported roots together. Imports that can publish intermediate revisions maintain each insert.

`RollingHashOracle` now checks both models from the first import onward. The edit property and
the move, FMSE and text-merge regressions exercise the writer's actual state. The work budget
counts the carry at each existing ancestor, and the allocation test replays the fold and inverse
on writable records. An aggregate test must check the starting state too. A seeded or relative
comparison can preserve a wrong answer indefinitely.
