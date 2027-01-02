# Bug: a node out of the slots of a page of rows answered when the page was gone

- Fix / issue: FMT-272, rule 8; found by the loss search over XML in the row form, once it kept copies of nodes while a second thread gave pages
  back. Before any release. The reader is shared, so the branch of the row form for JSON has the same lines; `main` has no page of rows.
- Symptom: a node that a read transaction got from `getRecord` for a record of a page of rows could answer out of memory that belonged to another page by
  then: a parent -1 in place of 1023, a last change in revision 0, an empty text, or the error "Varint too long". The specification wants the refusal
  that the page was given back, or the right answer. **No committed value was lost or stored wrongly.** No code of the product keeps such a node: readers
  ask it while they hold the page, a write transaction makes it free of the page at once, and `getNode` of a cursor is a full copy.
- Trigger: the page of rows has the record in slots. Either somebody has asked the page for its slotted form (rule 11), or the page was merged and the
  record comes from a slotted fragment (rule 6). The reader goes to another page, the page is evicted, and then the node is asked.
- Root cause: a node that refers to a row asks its `RowPage` whether it is open. A node that refers to slots has only an address and can ask
  nobody. `getRecordFromSlottedPage` made such a node for every page with slots, also where the page is one of rows, whose records promise more.
- Why tests missed it: `XmlRowCopyConformanceTest` and `RowCopyConformanceTest` load each page from a store that has nothing but rows and never ask for
  slots, so they had only nodes that refer to rows. The loss search compared through the cursor, which holds the page it stands on.
- Regression test: `XmlRowCopyConformanceTest.aCopyGivesNoOtherAnswerWhenItsPageHadGotSlotsBefore` and
  `aCopyGivesNoOtherAnswerWhenItIsFromASlottedFragmentOfAPageOfRows`. Both failed with "Varint too long" before the change. In the search, `Copies` asks
  such nodes in every history.
- Repair: a node out of the slots of a page of rows gets all its fields while the page is held, as the nodes of a write transaction do. Pages without rows
  are read as before.
- Lesson: [a promise for a page holds for each way to its records](../lessons.d/row-page-copy-from-slots.md).
