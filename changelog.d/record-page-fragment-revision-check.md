---
section: Fixed
---
- **A record-page fragment of another revision is refused instead of merged.** When a record page
  is reconstructed from the fragments its chain names, the reader compared the revision each older
  fragment holds with the revision of its chain entry only in a Java `assert`. A build without
  assertions therefore merged a fragment of any revision into the page and answered records from
  it without an error; a chain entry carries no checksum that would have caught it. The comparison
  is now a real check: such a fragment is refused with `SirixCorruptionException`, which names the
  fragment's key and both revisions, for a fragment read from the file and for one answered by the
  fragment cache. It costs one integer comparison per fragment and allocates only when it refuses
  ([FMT-227](spec/FMT-disk-format.md#fmt-227--a-record-page-fragment-is-the-page-of-the-revision-its-chain-entry-names),
  [write-up](docs/postmortems/record-page-fragment-revision-assert.md)).
