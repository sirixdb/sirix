# Node history skipped structural changes and linked to itself

- Fix / issue tracked by [VER-206](../../spec/VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping) and [REST-222](../../spec/REST-api.md#rest-222--node-revision-metadata).
- A rename at revision 2 left a field at (1, 1). Inserting a child left the parent at its creation revision. Two writes to the same value at revision 5 produced (5, 5), so a history reader could loop indefinitely.
- To reproduce, commit a JSON object with a number and an array. Rename the number, append to the array and edit the number twice, committing between operations but only once for the two edits. Reopen the resource before inspecting the records.
- Value setters copied the current stamp on every call. Rename and structural writers followed separate paths, including page-bound updates that bypass ordinary persistence. The document root discarded the pair when materialized or encoded. Revision stamping now runs once per writing revision at semantic record updates and direct writes. Derived hash and count maintenance stays independent.
- Existing content checks could pass with broken revision links. Replay comparisons also skipped the document root.
- Both cases in `NodeRevisionTest` observed revision 1 where 2 was required before the fix. Run `./gradlew :sirix-core:test --tests '*NodeRevisionTest' --tests '*NodeRevisionPropertyTest'` to exercise cold reads, multiple edits, and history traversal.
- [Lesson](../LESSONS.md) — derive each key's change history from operations and check the stored predecessor at every snapshot.
