# Bug: a grouping by compressed texts answered the stored bytes

- Fix / issue: the commit that adds this file; found while the limit of the grouping table was repaired.
- Symptom: in a resource with `StringCompressionType.FSST`, `group by` over a text field returned rows whose key was
  the compressed form of the text. By the code, and not observed, one text could also have several rows, and the
  count of distinct texts could be too high.
- Trigger: a resource that compresses its texts, enough texts on a page for the page dictionary to hold compressed
  entries, a grouping by one text field without a projection index.
- Root cause: a page's text dictionary marks a compressed entry with the sign of its length. The grouping copied the
  entry without a look at the sign. The distinct count did look, but decoded the entry together with the byte that
  names its encoding, so its result differed from the text that the record walk gives on other pages.
- Why tests missed it: the tests of the compressed dictionary stop at the page; none ran a query of this route over
  a compressed resource.
- Regression test: `GroupByManyValuesTest.countsByCompressedText`; before, all nine keys were unreadable.
- Follow-up: the grouping has a second way to a text, for pages where it cannot take the whole column: the name of
  the field also occurs deeper in the document, or the resource has no path summary.
  `KeyValueLeafPage.readFusedObjectNamedStringBytes` decoded the header byte of the stored form there as well, and
  the text got one symbol too many in front. The same read builds the text column and its sketch of a page in memory.
  `CompressedTextRoutesTest` (groupings, comparisons and distinct counts in three revisions, all versioning types)
  and `CompressedFieldTextReadTest` (the page read against the node) failed in 4 of 4 cases each before. It was found
  because a mutant of the path scope changed the answer of the first test instead of its speed.
- Lesson: a stored form is never a value ([lesson](../lessons.d/groupings-and-membership.md)).
