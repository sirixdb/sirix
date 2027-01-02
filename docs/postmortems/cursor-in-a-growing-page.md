# Bug: the cursor of a writer reads memory that its page has given back

- Fix / issue: case 23 of the [loss search](../../LOSS-SEARCH.md); TXN-924, clause 1, and TXN-911.
- Symptom: an XML element is moved or renamed. Its attributes keep the path class of the former place, which is then removed.
  Path and CAS indexes miss them, without an error.
- What is lost: no node and no value. The paths of the attributes, in the file, and with them the answers of the indexes.
- Trigger: the new number of the path class of the element is longer than the one before, and the page has no room for the
  longer record. The page moves to a block of twice the size and gives the former one back.
- Root cause: the cursor of the writer reads a record where it lies. `PathSummaryWriter.remapStructuralSubtree` stands on the
  element, writes its class and then reads from the cursor how many namespaces and attributes the element has. After a
  growth this was the free block: none, or whatever another thread had written there.
- The same in other places: the walk over the subtree goes on from the same cursor, so a growth could end it early, also in
  JSON. `XmlDeweyIDManager.renumberDescendants` and `JsonDeweyIDManager.computeNewDeweyIDs` walk in this way while they
  write DeweyIDs. A check of the binding at each read, over random histories, showed reads of a free block in
  `remapStructuralSubtree` and in `renumberDescendants`; wrong DeweyIDs were not seen.
- Repair: the page knows the cursor that stands in it. When the page grows, the cursor goes to the new block, in which
  every byte has the same offset.
- Not affected: the nodes through which the writer writes. In a build in which a growth makes every such node
  unusable, 50 random histories reported nothing.
- How it was found: a random history with many names (seed 91000030).
- Since when: main has the same code.
- Why tests missed it: of several thousand changes one or two meet the growth, and the freed block mostly still holds the
  former bytes.
- Stored bytes: unchanged.
- Regression test: `WriterCursorInAGrowingPageTest`, every kind of node; `MoveInAFullPageTest`, moves and renames. Five of
  these six tests fail without the repair.
- Lesson: whoever gives memory back tells those who still read from it ([lesson](../LESSONS.md), fragment
  `writer-cursor-memory`).

## Cost

Instructions of one thread for 500 renames in a document with a path summary and a CAS index, counted by callgrind with the first
compiler only, in millions. Each run is a process of its own; the second number is for the same work once more in the process.

| | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
| --- | --- | --- | --- | --- | --- |
| before | 158.4, 166.0 | 159.1, 167.2 | 156.9, 165.9 | 157.6, 166.8 | 156.9, 165.5 |
| after | 157.3, 164.8 | 157.3, 167.7 | 159.2, 174.8 | 156.9, 165.4 | |

Before and after do not differ. An earlier version of this table gave 157 to 167 million for the repair; that count was made with a
draft of it and not with the version that was committed. Per record the repair adds one store when the cursor changes
its page.
