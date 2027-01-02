# Bug: an insert into an index is refused when two full nodes are split at once

- Fix / issue: case 28 of the [loss search](../../LOSS-SEARCH.md); FMT-311, clause 3.
- Symptom: a valid insert ends with `HOT structural height requires a resolved child page`. The transaction has to be rolled
  back, and the same insert is refused every time.
- What is lost: nothing that was committed.
- Trigger: three things together. A full node of 32 leaves is split into 31 leaves and one, and that one was not read in this
  transaction. The node above is full as well. It already branches at the key bit at which the lower node is split.
- Root cause: children of a node of height 1 are leaves, so a split takes their height as zero and does not read them. The leaf
  left alone goes up as it is, without a page. The split above gets it as one of two new children and asked for its height by
  the height of the upper node, where a child without a page can be anything.
- Repair: the split above knows which two children come from the split below. Such a child without a page is a leaf: every other
  half of a split is a new page, or had to be in memory when that split was made. Every child that the upper node held itself is
  still refused without its page.
- How it was found: a random history with all index forms, at step 668, after 27 commits (seed 95000048).
- Since when: 1 January, when the checks of an insert stopped to read every leaf of the nodes on the route. Before that the leaf
  was in memory because everything was. Main has the same code since 2 January.
- Why tests missed it: the tests of that change split a full node below a node that had room, and a full node by itself. Both
  nodes full was not among them, and neither was a key bit that both nodes have.
- Stored bytes: unchanged. No page more is read.
- Regression test: `HOTInsertCheckBoundsTest.aLeafLeftAloneByTheSplitBelowIsKnownAsALeafInTheSplitAbove`, the leaf left alone in
  front and behind; `HOTIncrementalHeightResolutionTest`, which child may come without its page and which may not.
- Lesson: what one step knows without reading must go on to the next step ([lesson](../LESSONS.md), fragment
  `leaf-left-alone-in-a-double-split`).
