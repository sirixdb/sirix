# Bug: the change file of a bulk import says that nothing changed

- Fix / issue: [FMT-218](../../spec/FMT-disk-format.md#fmt-218--update-diff-sidecar-identity); case 10 of the [search for lost data](../../LOSS-SEARCH.md)
- Symptom: a bulk import into an empty document that already had a commit wrote a valid change file without an
  operation. `getUpdateOperations` and every diff that is served from the file answered "no change", although the
  whole document was new. The records were right.
- Trigger: a JSON resource with the default `storeDiffs`; `commit()`, `ParallelBulkJsonImporter.assemble(trx, "[1,2]")`,
  `commit()`.
- Root cause: the file is written from the list of operations that the insert methods of the transaction fill. The
  bulk loaders write their records past these methods, and nothing told the list. An empty list is also what a
  commit without a change has, so the file could not tell the two apart.
- Why tests missed it: the importers were tested on new resources, whose first revision gets no change file, and the
  change files on documents that the ordinary insert methods had built.
- Regression test: `JsonBulkLoadSidecarTest` (18 cases, 10 of them fail before): each kind of document, both
  loaders, with node history, after a removal, where the cursor stays, before a later change, without change files, and after a failed import.
- Cost: one entry in the list for each import; no work for a record. An import of 2,000 records takes 228.1 million
  instructions before and 227.2 after (callgrind, simple compiler, the smallest of six windows each).
- Mutation check: one mutant survives, the one that drops the question whether the resource stores change files at all.
  The entry it would then record is never read, because the commit asks the same question before it writes the file.
- Lesson: see [`lessons.d`](../lessons.d/bulk-import-change-file.md).
