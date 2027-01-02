# Bug: an insert beside stored index nodes is refused

- Fix / issue: case 29 of the [loss search](../../LOSS-SEARCH.md); FMT-309, FMT-311, clause 1.1.
- Symptom: a valid insert ends with `HOT insert did not keep what it did not change: a child it did not change has a top bit above that
  of its new parent`. The transaction has to be rolled back, and the same insert is refused every time.
- What is lost: nothing that was committed.
- Trigger: a node of height 2 or more in a stored index. The insert takes some neighbouring children out of it, or splits it. One of
  these children is a stored node which branches at a more significant key bit than those that part it from its neighbours.
  Large values make it frequent: with one value in each leaf, seven keys, a commit and one more key are enough.
- Root cause: the part has fewer key bits than the whole node, and its top bit may be less significant. What was in order
  below the old top bit may contradict the new one. The writer knows this shape and has another way for it, but it learns of it
  from the check of the new node. That check had stopped to ask stored children on the grounds that an earlier insert had judged them.
  They had been judged below another node. The last check before the log asks the right question, when no other way is left.
- Repair: the check of a new node asks the top bit of a stored child as well, if that child is in memory. A part of a node is only made
  after all children of the node were loaded for their heights, so the answer is there and no page more is read. A
  single comparison for each child; nothing is allocated.
- How it was found: random histories of one index by itself (`HOTTrieSearch`), 4 of about 3,400.
- Since when: 1 January, when the checks of an insert stopped to read stored children. Main has the same code since 2 January.
- Why tests missed it: the tests of that change hold what the last check refuses. None asked whether the writer still takes the other way
  in time. The random tests of inserts commit at the end, and before a commit every child counts as changed.
- Stored bytes: the form is unchanged.
- Regression test: `HOTStoredChildTopBitTest`, a part taken out (every versioning type) and a full node split.
- Lesson: a fact about a child that depends on its parent ends with the parent ([lesson](../LESSONS.md), fragment
  `stored-child-above-its-new-node`).
