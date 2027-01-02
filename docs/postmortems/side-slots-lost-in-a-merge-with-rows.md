# Bug: Side slots lost in a merge with rows

- Fix / issue: the commit that adds this file. The fault was in the merge of the row form only, which no release and no main branch has.
- Symptom: after a move, `XmlMovedSubtreeDeweyIDsTest` read no DeweyID for a text of 2 KB. For JSON the merged page had no copy of a field for scans
  when the heap of the slotted fragment was full; the field itself was right, for the overflow page has the whole record.
- Trigger: a page is read from at least one fragment of rows and one slotted fragment that has a record *beside* its heap (the overflow-slot sidecar of FMT-201). That is a record which found no
  room in the heap, and in a resource with DeweyIDs each record that is in an overflow page as a whole: its label stands there.
- Root cause: `VersioningType.copySlotsNotTaken` asked `hasSlot` for each slot. That method answers for the directory of the heap. The merge of slotted fragments had met the same question
  before and goes over both places.
- Why tests missed it: `RowFragmentMergePropertyTest` built its pages from records that all stand in the heap. A store with full pages hides the loss, as every answer comes from the overflow page.
- Regression test: `RowFragmentMergePropertyTest` gives its histories records beside the heap, with labels, and compares the label of every slot with the newest fragment that has it. It failed before the repair.
- The same look found a second gap, never pushed: a cursor on a record of such a slotted fragment showed the label of the record it stood on before (`AbstractNodeReadOnlyTrx.bindSlotBesideRows`).
- Lesson: [side-slots-lost-in-a-merge-with-rows](../LESSONS.md) (fragment `docs/lessons.d/side-slots-lost-in-a-merge-with-rows.md`).
