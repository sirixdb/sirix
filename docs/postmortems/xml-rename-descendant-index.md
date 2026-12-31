# Bug: XML rename leaves descendant index postings under old path classes

- Fix / issue: [TXN-911](../../spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write), clause 5.
- Symptom: An explicit PATH index scan for `/r/a/x` returns one element while a traversal and a freshly built index both return two. CAS scans can likewise miss a value or locate it under a former path.
- Trigger: `<r><a><x/></a><b><x/></b></r>` with an existing PATH index. Rename `b` to `a`. A rename of an exclusive class to a path that does not exist preserves class keys, masking the defect in unrestricted indexes.
- Root cause: `setName` deleted and inserted postings for the renamed record alone. The path summary reassigned descendant classes in its existing remap, but the indexes retained the former keys. XML text and comment take their parent's class, so their postings also need reassignment.
- Why tests missed it: Path-summary tests compared the summary and document assignments. A root-only index assertion could succeed even when every descendant posting was stale.
- Regression test: `XmlRenameIndexQueryTest.renamedDescendantsAreFoundAtTheirNewPath` fails on main (maintained count 1, fresh and traversal count 2). `XmlRenameIndexTest` compares all keyed PATH, CAS and NAME postings against fresh builds, including namespace, attribute, PI, text and comment records, generated edits and historical revisions.
- Lesson: Whenever a mutation reassigns path classes, compare the affected secondary indexes against a build from document records, including values that inherit a class. See [LESSONS.md](../LESSONS.md).
