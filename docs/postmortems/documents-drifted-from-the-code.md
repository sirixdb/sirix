# Bug: design documents that no longer say what the code does

- Fix / issue: [#1418](https://github.com/sirixdb/sirix/issues/1418) (citations by line number),
  [#1419](https://github.com/sirixdb/sirix/issues/1419) (stages of the query optimizer).
- Symptom: the documents beside the HOT specification held about 800 citations by line number, most
  of which pointed at other code than they described. The optimizer document numbered 10 stages; the
  pipeline runs 30, and two of the ten were not installed. Its glossary described the limit of the
  join search as a timeout, and no part stated its value.
- Trigger: any edit above a cited line; any stage added to `SirixOptimizer`.
- Root cause: a line number and a hand-copied list are copies of a fact that the code owns, without
  anything that compares the two. The HOT specification itself had been moved to symbols, but its
  sibling documents had not, and nothing refused a new line number.
- Why tests missed it: the traceability tool resolves the links of `spec/` only, and reports without
  blocking. No check read the documents under `docs/` for what they cite, and no test read the
  optimizer document.
- Regression test: `python3 .github/scripts/doc_references.py check` reports 805 faults on
  `0f01d501` and none after the change. `OptimizerStageInventoryTest` fails on the document of
  `0f01d501`, which has no stage inventory, and passes after the change.
- Lesson: let a document state only what a check can compare with the code; see
  [LESSONS.md](../LESSONS.md).
