# Bug: XML projections with wrong cells, and edits that an index made fail

- Fix / issue: the commit that adds this file; rule [TXN-916](../../spec/TXN-transactions-durability.md#txn-916--rows-and-cells-of-an-xml-projection).
- Symptom: on an XML resource with a projection index, renaming the only record or an element above the records,
  or a date in another form, made the edit fail. Renaming an attribute to a field name, inserting an element in a
  field, and putting a record inside another left wrong cells or missing rows. `1d` and `0x1p3` became numbers,
  and an index could not be created on a document without records.
- Trigger: the cases `RENAME_ATTRIBUTE`, `RENAME_ONLY_RECORD`, `RENAME_ANCESTOR`, `CHILD_IN_FIELD`,
  `NOT_A_NUMBER`, `NEGATIVE_ZERO`, `DATE_IN_ANOTHER_FORM`, `NESTED_RECORDS`, `NEST_A_RECORD` and
  `NO_RECORD_YET` of `ProjectionIndexXmlRowsTest`.
- Root cause: three assumptions of the JSON code were taken over for XML.
  1. The listener sorts path classes once into records, fields and others. An XML rename or move can keep the key
     of a path class and change its name or place, so the sorted sets no longer matched the document.
     The JSON writer announces this; the XML writer did not.
  2. Records do not lie inside records, and a field has no element children that matter to it. XML has both.
  3. Java's number parser decided what a number is. It accepts texts that are no `xs:double`.
- Why tests missed it: the XML tests of the index covered edits of values, inserts and removals, with one shape of
  document. No test compared the index with rows computed without the index's own code.
- Regression test: `ProjectionIndexXmlRowsTest` (fails for the cases above before the change, passes after) and the
  random histories of `XmlProjectionHistoryTest`.
- Lesson: see `docs/lessons.d/xml-projection-maintenance.md`.
