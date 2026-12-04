# Renaming a retained JSON member through a sparse page

A single JSON update renamed `tags` to `labels` on both records in
`[{"tags":["a"]},{"tags":["b"]}]`. The second rename threw in
`ObjectNamedArrayNode.setNameKey`. In the writer API, inserting an element in
a sibling array and then renaming a retained numeric member produced the same
failure with rolling hashes and stored child counts, and with neither enabled.

## Cause

The first edit opened a modified leaf page. Under incremental, differential and
sliding-snapshot versioning the target of the next edit could still live only
in the complete half of that page container. The write cursor missed the
modified slot, fell back through `moveToLegacyWrite`, and read the complete
slot through `NodeStorageEngineWriter.getRecord`. The reader bound a fresh
flyweight to those bytes. It correctly gave this read binding no writable owner.

`setObjectKeyName` treated the cursor record as writable before registering it
in the modified page. When the old and new dictionary keys had different
encoded widths, the name setter needed its owner to resize the slot and threw.
Equal-width keys bypass the resize and can write through the read binding.
The defect is shared by all six fused kinds.

With a single rename the target could be read as a detached record. With FULL,
the modified leaf already included the other target slot, so the cursor could
materialize a snapshot of its singleton. Both paths masked the ordering bug.
The engine represents every JSON object field with a fused kind. Ordinary object
and array elements do not have field names, and the former separate JSON
object-key kind has been retired.

## Repair and evidence

The rename now registers its stable cursor record with the modified page before
the first name setter. The existing `KeyValueLeafPage.setRecord` detaches the
read binding and retains that record across path-summary traversal. The final
publication still accounts for the resulting path key. The change reuses the
cursor record and adds no wrapper or snapshot to the per-member path.

Previous rename tests covered individual renames, including containers on
shared paths. Their successful first rename did not exercise a second target
missing from an already modified leaf of the same transaction.

- [FusedMemberRenameTest](../../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/FusedMemberRenameTest.java)
  checks all six kinds, four strategies and three edit sequences. It verifies
  node keys, names, complete values and both revisions after reopening. On the
  baseline, all 36 multi-record and sibling-edit cases under the three fragment
  strategies failed, as did the extra rolling-hash numeric case.
- [FusedArrayRenameQueryTest](../../bundles/sirix-query/src/test/java/io/sirix/query/scan/FusedArrayRenameQueryTest.java)
  exercises pending query updates through commit. The three fragment cases
  failed before the repair and the FULL control passed.
- The [versioning contract](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence)
  requires the same logical revisions across strategies. The [lesson](../LESSONS.md)
  is to exercise untouched records on an already modified page when testing a write.

Run `./gradlew :sirix-core:test --tests '*FusedMemberRenameTest' :sirix-query:test --tests '*FusedArrayRenameQueryTest'`.
