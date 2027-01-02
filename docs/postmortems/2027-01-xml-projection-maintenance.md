# Bugs: XML projections with wrong cells, and edits that an index made fail

The maintenance of a projection index on an XML resource rested on what JSON guarantees. Each section is one
bug with a repair of its own; the rule is
[TXN-916](../../spec/TXN-transactions-durability.md#txn-916--rows-and-cells-of-an-xml-projection). The cases are in
`ProjectionIndexXmlRowsTest` unless a class is named; each fails before its repair and passes after it.

- Why tests missed them: the XML tests of the index covered edits of values, inserts and removals, with one
  shape of document. No test compared the index with rows computed without the index's own code.
- Lesson: see `docs/lessons.d/xml-projection-maintenance.md`.

## A date in another form

- Symptom: writing `2 January` in a dateTime field made the edit fail.
- Root cause: the canonical codec throws, as JSON wants it; for an XML text every form is legal.
- Regression test: `DATE_IN_ANOTHER_FORM`.

## An element or a comment in a field

- Symptom: the old text stayed in the cell after an element was inserted in the field, and a comment took the value away.
- Root cause: a JSON field has no children that matter to it, so the class of an element below a field touched no column.
- Regression test: `CHILD_IN_FIELD`, `COMMENT_IN_FIELD`, `aCommentInAFieldLeavesItsValue`.

## A rename or move that keeps a path class

- Symptom: renaming an attribute to a field name left the cell absent; renaming the only record or an element above the records failed the edit.
- Root cause: the listener sorts path classes once into records, fields and others. An XML rename or move can keep the key of a class and change its name or place. The JSON writer announces this; the XML writer did not.
- Regression test: `RENAME_ATTRIBUTE`, `RENAME_ONLY_RECORD`, `RENAME_ANCESTOR`.

## No record yet

- Symptom: creating the index failed when the document had no record.
- Root cause: the builder took an unknown record path for a wrong declaration, as it is for JSON.
- Regression test: `NO_RECORD_YET`.

## Records inside records

- Symptom: the creation failed, or the inner row was missing after a move.
- Root cause: a JSON record set does not nest, so the listener stopped at the outermost record, and fields were found by their class alone.
- Regression test: `NESTED_RECORDS`, `NEST_A_RECORD`.

## An edit behind an armed load

- Symptom: an edit of an earlier record in the transaction of the load failed the commit, or the edit was missed.
- Root cause: the load builds each row once and refused what reached back. XML field changes that the class filter skips were not noticed.
- Regression test: `ProjectionIndexXmlLoadTest`.
