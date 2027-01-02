# Bug: The list of stored forms read the columns of a labelled row page in the wrong place

- Fix / issue: the commit that adds this file. The fault was in test code only, `RowPageForms`, which lists the forms of a row page for the inventory of the frozen corpus (FMT-405). No stored
  byte and no answer of the engine was wrong.
- Symptom: `WholeFormatHistoryDifferentialTest` missed the form `row-text:decimals-in-dictionary` in two histories of a store with order labels. The same histories without labels had it.
- Trigger: a row page with the section *Labels* or *Hashes* (FMT-262), which stand in front of the columns.
- Root cause: the two sections were added to the writer, the reader and the checks, but not to this second reader of the descriptors, which is separate on purpose. It took bytes of a label or a hash for the
  descriptor of a column and named a form that was not there.
- Why tests missed it: a wrong place still gives some form. The tests of the corpus found no form that its inventory did not list for the member.
- Regression test: `FormsOfLabelledRowsConformanceTest` stores the same records with and without labels and hashes and compares the forms of their columns. It failed before the repair.
- The corpus and its inventory agree with the repaired reader. It names the labels of rows and those beside the rows as forms of their own now, and both are in `json-dewey-ids` and `xml-dewey-ids`.
- Lesson: [forms-read-behind-labels](../LESSONS.md) (fragment `docs/lessons.d/forms-read-behind-labels.md`).
