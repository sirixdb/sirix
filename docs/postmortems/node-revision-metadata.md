# Node history skipped structural changes and linked to itself

- Fix / issue tracked by [VER-206](../../spec/VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping) and [REST-222](../../spec/REST-api.md#rest-222--node-revision-metadata).
- A rename at revision 2 left a field at (1, 1). Inserting a child left the parent at its creation revision. Two writes to the same value at revision 5 produced (5, 5), so a history reader could loop indefinitely.
- To reproduce, commit a JSON object with a number and an array. Rename the number, append to the array and edit the number twice, committing between operations but only once for the two edits. Reopen the resource before inspecting the records.
- Value setters copied the current stamp on every call. Rename and structural writers followed separate paths, including page-bound updates that bypass ordinary persistence. Synthetic document key 0 intentionally has no modification chain and retains its base zero getters and encoding. Revision stamping now runs once per writing revision at semantic record updates and direct writes. Derived hash and count maintenance stays independent.
- A latent second defect came from the stamp's placement. Stamping is the first write of the insert fixups, and moving `previousRevision` off its -1 sentinel widens the varint. When a field resize cannot stay inline, `retainResizedRecordForOverflow` snapshots the record and unbinds the write singleton; every later write of the same fixup then lands only on the detached instance, so a sibling or child link would be dropped with no error raised. The insert fixups now install the completed record at the end of each phase, which is a no-op while the singleton is still page-bound.
- Page-pressure regression coverage uses the executable page API to fill the heap before insert and bulk fixups. `RevisionFixupPagePressureTest` checks the resulting neighbour links, child counts and descendant counts through the cursor and committed reader; the ordinary document remains the oracle, while unreachable filler records create the storage-pressure precondition.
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

- Further CI follow-up: the completed changed-source report exposed decimal boundary and
  namespace-contract gaps. Decimal examples now include the first two-digit boundary on both
  sinks. `XmlRevisionMetadataNamespaceTest` checks addressed leaves, generated-binding reuse,
  inherited scope across revisions and zero attribute/namespace visits on namespace-free input.
  The existing general XML serializer suite is associated with PIT as well. Leaf representation
  tests check supplied revision pairs across field-width changes, snapshots and optional Dewey
  IDs; path-summary tests check the unsupported history interface without mocking its result.
- XML revision traversal already empties its undo stacks on exit; only inherited namespace
  bindings need clearing at revision boundaries. Insert and bulk-container persistence fixups
  remain necessary when a write singleton detaches, including the bulk document root. Page-pressure
  fixtures explicitly start each target inline so a pre-existing materialized record cannot hide
  a missing persistence call.

- A wrong field address can still produce correct revisions by taking the resize fallback.
  The VER-206 same-width page-heap budget rejects that extra work. Final local PIT evidence
  detects the field-address counterfactual and all five insert/bulk persistence removals;
  the four existing arithmetic/decimal equivalent dispositions remain unchanged.

- XML interior insert/removal relinks later bypassed the semantic persistence boundary after the rolling-hash refactor. Both surviving neighbors changed links while retaining their old revision pair; the rolling branch returned its hash delta before stamping or installing the updated record. Both helpers now finish through semantic persistence after all link/hash updates, preserving the original delta and a single preparation. `XmlSiblingRevisionTest` derives the expected (2,1) pairs and links from an interior insertion/removal under NONE and ROLLING, with counts enabled and disabled, then checks current and historical snapshots before and after a cold reopen. Prior history tests used moves and different structural positions, and hash tests did not assert revision pairs. The regression also checks every stored hash against the independent TXN-909 full-rehash oracle: a document-root fold alone can miss a wrong aggregate below that root. All eight counterfactual cases reproduced stale revision 1 instead of 2 before the helper fix.
