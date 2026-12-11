---
section: Changed
---
- **The 1.0 format reserves a codec ID for Zstandard and a flag on indirect pages** — codec ID 5 in
  every page-local codec field and flag `0x01` of an indirect page are reserved, so that a later
  1.x release can add Zstandard as an opt-in setting for cold data and a denser indirect-page
  reference form without a second format generation. 1.0 writes neither, and a 1.0 reader refuses
  each with an error that names the reservation instead of calling the value unknown. No stored
  byte changes and no setting is added
  ([FMT-220](spec/FMT-disk-format.md#fmt-220--reserved-zstandard-codec-id),
  [FMT-221](spec/FMT-disk-format.md#fmt-221--reserved-indirect-page-reference-form-flag)).
- **The 1.0 format reserves room for access-group encryption** — `incompat` store feature bit 0
  and the page-extension tags `0x81`, `0x82` and `0x83` are reserved, so that a later 1.x release
  can add access groups with keys for single subtrees and a key generation per revision without a
  second format generation. The bit marks a store that holds group-encrypted content; the tags are
  for a page's key generation, its access group and a marker that it carries key IDs per record.
  1.0 writes none of them, the extension-block writer refuses the tags, and a 1.0 reader refuses
  each with an error that names the reservation. No stored byte changes and no setting is added
  ([FMT-222](spec/FMT-disk-format.md#fmt-222--reserved-store-feature-bit-for-access-group-encryption),
  [FMT-223](spec/FMT-disk-format.md#fmt-223--reserved-page-extension-tags-for-key-generation-access-group-and-per-record-key-ids)).
