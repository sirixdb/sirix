# Node history skipped structural changes and linked to itself

- Fix / issue tracked by [VER-206](../../spec/VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping) and [REST-222](../../spec/REST-api.md#rest-222--node-revision-metadata).
- A rename at revision 2 left a field at (1, 1). Inserting a child left the parent at its creation revision. Two writes to the same value at revision 5 produced (5, 5), so a history reader could loop indefinitely.
- To reproduce, commit a JSON object with a number and an array. Rename the number, append to the array and edit the number twice, committing between operations but only once for the two edits. Reopen the resource before inspecting the records.
- Value setters copied the current stamp on every call. Rename and structural writers followed separate paths, including page-bound updates that bypass ordinary persistence. Synthetic document key 0 intentionally has no modification chain and retains its base zero getters and encoding. Revision stamping now runs once per writing revision at semantic record updates and direct writes. Derived hash and count maintenance stays independent.
- A latent second defect came from the stamp's placement. Stamping is the first write of the insert fixups and of the bulk fixups, and moving `previousRevision` off its -1 sentinel widens the varint. When a field resize cannot stay inline, `retainResizedRecordForOverflow` snapshots the record and unbinds the write singleton; every later write of the same fixup then lands only on the detached instance, so a sibling or child link would be dropped with no error raised. The fixups now install the completed record at the end of each phase, which is a no-op while the singleton is still page-bound.
- That conversion was not reachable from the public API here, so the defect stayed latent and has no regression test: a value large enough to approach the record ceiling is diverted to an overflow page at creation and is never a bound singleton, and a page filled to the 256 KiB ceiling still had room to append the one grown byte. Guard the ordering instead of the trigger — a future field layout or size class can make the same resize fall to retention.
- Existing content checks could pass with broken revision links. Replay validates structural document state while excluding synthetic document revision fields.
- Both cases in `NodeRevisionTest` observed revision 1 where 2 was required before the fix. Run `./gradlew :sirix-core:test --tests '*NodeRevisionTest' --tests '*NodeRevisionPropertyTest'` to exercise cold reads, multiple edits, and history traversal.
- [Lesson](../LESSONS.md) — derive each key's change history from operations and check the stored predecessor at every snapshot.

- Maintainer correction: key 0 is synthetic and its zero getters are not a stored modification chain. Its compact encodings and slotted placeholders are restored to the base; stamping excludes it and replay ignores its revision pair. Existing base golden vectors verify both encodings and count/hash settings, while cold reopen and replay tests retain coverage for ordinary root objects and elements. XML full metadata remains supported, with false explicitly matching omission.

- CI follow-up: class-name mutation selection ran leaf record tests without the existing
  VER-206 history scenarios, and the explicit JSON writer and bulk sink associations omitted
  revision and identity replay scenarios. Associate those existing behavior suites with each
  affected writer and leaf representation. `NodeRevisionTest` now also checks the public cursor
  getters against its operation-derived expected revisions, before materializing a node snapshot;
  this rejects a cursor that exposes a different pair from the stored record.
