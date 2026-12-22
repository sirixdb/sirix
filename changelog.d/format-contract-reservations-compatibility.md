---
section: Changed
---
- **The 1.0 format names every reservation and writes down its compatibility rules** — the retired
  page-kind and record-kind IDs, the values reserved for a later erasure, retention and ledger-hash
  feature (page kind 20, record kinds 46 and 47, index type 14, revision-root reference slot 13,
  hash form 2, seven store feature bits, the page-extension tags `0x84` and `0x04`) and the reserved
  header fields are named constants, pinned by `GoldenFormatTest` so that reusing one fails a test.
  1.0 writes none of them, and a refusal names what the value is reserved for. No stored byte
  changes. `docs/DISK_FORMAT.md` and `docs/API_COMPATIBILITY.md` state what a 1.0 reader accepts and
  refuses and which later change needs which feature-word class, a checked-in store makes each rule
  a test, and `docs/ERASURE_PREPARATION.md` says how to create a resource that a later erasure
  feature can work on
  ([FMT-224](spec/FMT-disk-format.md#fmt-224--retired-identifiers),
  [FMT-225](spec/FMT-disk-format.md#fmt-225--identifiers-feature-bits-and-extension-tags-reserved-for-erasure-retention-and-ledger-hashes),
  [FMT-226](spec/FMT-disk-format.md#fmt-226--reserved-header-fields),
  [FMT-403](spec/FMT-disk-format.md#fmt-403--compatibility-after-10)).
- **Three stored forms that no writer emits are no longer read** — a value-dictionary header whose
  trailer stops before the rank-table key, a path-statistics record that ends before the length of
  its page-key bitmap, and number-region encodings 0 and 1 are refused. 1.0 has one on-disk format
  and keeps no reader for an earlier one
  ([FMT-404](spec/FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure)).
