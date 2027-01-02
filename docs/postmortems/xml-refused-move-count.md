# Bug: a refused XML move or rename counted as a mutation

- Fix / issue: found by the mutation lane of the storage base. A mutant that removed the check in
  `ProjectionIndexChangeListener.beforeStructuralChange` survived.
- Symptom: `moveSubtreeToFirstChild`, `moveSubtreeToRightSibling`, `moveSubtreeToLeftSibling` and `setName` of an
  XML writer threw during an append-only projection load, as they must, but the mutation count had grown. With an
  automatic commit by count the refused call could commit the changes before it.
- Trigger: a projection index that is created at the start of a load, then a move or a rename of an element.
- Root cause: the XML writer called `accountMutation` first and asked its index listeners afterwards, in
  `notifyBeforeStructuralChange`. The JSON writer asks with `validateStructuralChange` before it counts.
- Why tests missed it: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
  clause 3 demands this of both, and `RefusedMutationTest` had the cases for JSON only.
- Fix: the XML writer asks at the same place as JSON. A call that moves nothing, and a rename of an attribute, is
  still accepted during such a load. The listener keeps its own check behind that.
- Cost: one pass over the index listeners for each move or rename of an element, as in JSON. No read or import
  comes there.
- Regression test: `RefusedMutationTest`, the three XML cases "during append-only projection load" (each failed with
  a count of 2 instead of 1) and `xmlCallsThatChangeNoStructureAreAcceptedDuringAnAppendOnlyLoad`.
- Lesson: see the fragment `xml-refused-move-count.md` in [lessons.d](../lessons.d/README.md).
- Later: an XML writer no longer refuses these calls. The load gives its index up and the edit stands
  ([TXN-916](../../spec/TXN-transactions-durability.md#txn-916--rows-and-cells-of-an-xml-projection), item 6). The three XML
  cases are now edits of `ProjectionIndexXmlLoadTest`; JSON refuses as before.
