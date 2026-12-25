---
section: Fixed
---
- **A record-page fragment that is not the page its chain names is refused instead of merged.** When a record page
  is reconstructed from the fragments its chain names, the reader compared the revision each older
  fragment holds with the revision of its chain entry, and the record page key and index type with
  those of the newest fragment, only in Java `assert`s or not at all. A build without assertions
  therefore merged any record page into the reconstructed one and answered records from it without
  an error; a chain entry carries no checksum that would have caught it. The three comparisons are
  now real checks on every path that follows a chain: reads, the writer's own reads and the column
  reads of analytical queries, from the file and from the fragment cache. Such a fragment is
  refused with `SirixCorruptionException`, which names the fragment's key, what it holds and what
  the chain names. It costs three integer comparisons per fragment and allocates only when it refuses
  ([FMT-227](spec/FMT-disk-format.md#fmt-227--a-record-page-fragment-is-the-page-of-the-revision-its-chain-entry-names),
  [write-up](docs/postmortems/record-page-fragment-revision-assert.md)).
