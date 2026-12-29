# Bug: a diff read visited the whole document when its page trie had grown

- Fix / issue: [#1554](https://github.com/sirixdb/sirix/issues/1554); requirement [REST-309](../../spec/REST-api.md)
- Symptom: a diff-annotated read of two revisions between which the document passed 1,024 or 1,048,576 records read every record that hashes could not prove equal. The answer was right, the work was proportional to the document. The same read also positioned on every record a commit had removed from a changed page, once per removed record and side.
- Trigger: a document of 1,000 records, one commit that appends 40, a read of that pair.
- Root cause: two shortcuts in `DiffReadPageCandidates`. It returned "no page evidence" when the two tries differ in height, although a trie grows by putting its former root below a new one as the first child, so that all old leaves are still comparable. And it recognized a removed record by the kind in the slot directory, which is zero for a removed record; the kind stands in the record's first byte.
- Why tests missed it: the page-evidence fixtures assert one trie height on purpose, and the work budgets have no removed records.
- Regression test: `DiffReadTrieHeightWorkBudgetTest`, which also holds a control without growth; `CoreDiffReadPageEvidenceTest` compares the answers with those of the full comparison.
- Lesson: [LESSONS.md](../LESSONS.md): a precondition a fixture asserts is a case nobody tests; give it a test of its own.
