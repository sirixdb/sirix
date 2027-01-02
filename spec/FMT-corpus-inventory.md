# Inventory of the frozen corpus

This chapter belongs to [FMT-405](FMT-disk-format.md#fmt-405--inventory-of-the-frozen-corpus). It
lists every form a 1.0 store can hold and the member of the corpus that holds it. A *form* is
defined in [FMT-404](FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure). A *member* is
one store, written by the script of the same name in
[CorpusMembers.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusMembers.java).

[FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java)
reads the tables below. It fails when the code declares an identifier that has no row, and when a
store does not hold what its rows say or holds something no row names.

## How to read a row

A form named `Class.CONSTANT` is a constant of the code. A form with a colon is named by the scanner
of the stores
([StoredForms.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/StoredForms.java)) or
by the scripts, because the code gives it no constant.

| Status | Meaning |
|---|---|
| names of members | each of them holds the form, and the test found it there |
| part of another form | a detail of a form that a member holds; the test does not look for it separately |
| not stored | no 1.0 writer puts it into a store, with the reason |
| left out | a writer could store it, no member does, and the corpus is frozen without it |
| open | a member is missing; the freeze command of FMT-408 refuses to run |

A change that adds a form adds its row here, and a script that produces it when no member does yet.
The row names one JSON and one XML member where both kinds hold the form; others may hold it too.

## Scanner resource budget

A resource scan owns at most two 8 MiB native scratch buffers (plus 64 bytes of
encoded-input decoder slack), independent of page count. Both buffers are released
when that resource scan ends, including on failure. Decoded body views end at the
decoded length and are consumed before decoding another body; a shorter body must
never expose a preceding body's tail. This applies to every body codec and both
chunked and unchunked pages. Page images remain independently readable while nested
page reads occur.

## Forms that block the freeze

- `versioning:INCREMENTAL/1` and `versioning:SLIDING_SNAPSHOT/1`: the
  [restore-window fix](https://github.com/sirixdb/sirix/pull/1682) lets the writer commit a fourth
  time. The corpus still needs a history for each strategy with a restore window of one.
  Generate and verify both histories before naming them in the rows below.
- `combination:open-row-group/other-order-label-switch`: a row group that still takes appended rows
  is stored as a base and a tail. A reader merges the two, encodes the result again and refuses it
  unless the descriptor equals the one the writer published
  ([ProjectionOpenRowGroupTail.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionOpenRowGroupTail.java):`materialize`).
  The encoder of the order labels obeys the process property
  `sirix.projection.orderLabels.synthesized`, so a reader with the default refuses what a writer with
  `false` stored, and the reverse. The same comparison ties every later release to the encoder of
  1.0: a release that encodes a segment differently refuses the open row groups of older stores.

## Versioning and restore windows

| Form | Status |
|---|---|
| `VersioningType.DIFFERENTIAL` | `json-differential-3`, `xml-differential` |
| `VersioningType.FULL` | `json-full-8`, `xml-full` |
| `VersioningType.INCREMENTAL` | `json-incremental-8`, `xml-incremental` |
| `VersioningType.SLIDING_SNAPSHOT` | `json-temporal-aggregate`, `xml-sliding-snapshot` |
| `restore-window:1` | `json-full-1` |
| `restore-window:2` | `json-sliding-snapshot-2` |
| `restore-window:3` | `json-temporal-aggregate`, `xml-incremental` |
| `restore-window:8` | `json-sliding-snapshot-8` |
| `versioning:DIFFERENTIAL/1` | `json-differential-1` |
| `versioning:DIFFERENTIAL/2` | `json-differential-2` |
| `versioning:DIFFERENTIAL/3` | `json-differential-3`, `xml-differential` |
| `versioning:DIFFERENTIAL/8` | `json-differential-8` |
| `versioning:FULL/1` | `json-full-1` |
| `versioning:FULL/2` | `json-full-2` |
| `versioning:FULL/3` | `json-full-3`, `xml-full` |
| `versioning:FULL/8` | `json-full-8` |
| `versioning:INCREMENTAL/1` | open: the window-one history still needs to be generated and verified |
| `versioning:INCREMENTAL/2` | `json-incremental-2` |
| `versioning:INCREMENTAL/3` | `json-incremental-3`, `xml-incremental` |
| `versioning:INCREMENTAL/8` | `json-incremental-8` |
| `versioning:SLIDING_SNAPSHOT/1` | open: the window-one history still needs to be generated and verified |
| `versioning:SLIDING_SNAPSHOT/2` | `json-sliding-snapshot-2` |
| `versioning:SLIDING_SNAPSHOT/3` | `json-sliding-snapshot-3`, `xml-sliding-snapshot` |
| `versioning:SLIDING_SNAPSHOT/8` | `json-sliding-snapshot-8` |

## Extremes and operations

`outside-its-page` names the kind of a record that is too large for its record page and lies on a
page of its own. An `operation` is a call of the write interface that a script uses.

| Form | Status |
|---|---|
| `combination:open-row-group/other-order-label-switch` | open: a reader refuses an open row group whose writer ran with another `sirix.projection.orderLabels.synthesized`, see [above](#forms-that-block-the-freeze) |
| `extreme:emptied-document` | `json-emptied` |
| `extreme:empty-document` | `json-empty-array` |
| `extreme:full-record-page` | `json-temporal-aggregate`, `xml-incremental` |
| `extreme:full-row-page` | `json-rows` |
| `extreme:more-revisions-than-the-ring-of-a-beacon` | `json-many-revisions` |
| `extreme:no-commit` | `json-empty-resource`, `xml-empty-resource` |
| `operation:bulk-load` | `json-segment-dictionary` |
| `operation:declare-aggregate` | `json-temporal-aggregate` |
| `operation:delete-vector` | `json-vector-index` |
| `operation:insert` | `json-temporal-aggregate`, `xml-incremental` |
| `operation:insert-vector` | `json-vector-index` |
| `operation:load` | `json-temporal-aggregate`, `xml-incremental` |
| `operation:rank-pass` | `json-profile-ranked-dictionary` |
| `operation:remove` | `json-temporal-aggregate`, `xml-incremental` |
| `operation:revert` | `json-reverted`, `xml-reverted` |
| `operation:set-number` | `json-temporal-aggregate` |
| `operation:set-string` | `json-temporal-aggregate`, `xml-incremental` |
| `operation:truncate` | `json-truncated` |
| `outside-its-page:FSST_SYMBOL_TABLE` | `json-fsst` |
| `outside-its-page:HASH_ENTRY` | `json-overlong-names` |
| `outside-its-page:OBJECT_NAMED_NUMBER` | `json-huge-number` |
| `outside-its-page:OBJECT_NAMED_STRING` | `json-values` |
| `outside-its-page:PATH` | `json-with-extras` |
| `outside-its-page:STRING_VALUE` | `json-dewey-ids` |
| `outside-its-page:TEXT` | `xml-incremental` |
| `outside-its-page:VALUE_DICTIONARY_ENTRY` | `json-profile-ranked-dictionary` |
| `outside-its-page:VALUE_DICTIONARY_RADIX` | `json-profile-optional-lanes` |
| `outside-its-page:VALUE_DICTIONARY_RANK_TABLE` | `json-segment-dictionary` |
| `outside-its-page:VALUE_DICTIONARY_VALUE_BLOCK` | `json-profile-optional-lanes` |

## Resource settings

A `setting` is a member of `ressetting.obj` (CONF-102); a boolean has a row for each value.

| Form | Status |
|---|---|
| `ByteHandlerKind.DEFLATE` | `json-deflate` |
| `ByteHandlerKind.ENCRYPTOR` | `json-encrypted` |
| `ByteHandlerKind.LZ4` | `json-lz4` |
| `HashAlgorithm.XXH3` | `json-temporal-aggregate`, `xml-incremental` |
| `HashType.NONE` | `json-temporal-aggregate`, `xml-incremental` |
| `HashType.ROLLING` | `json-counts-with-hashes` |
| `RegionCompressionType.LZ77` | `json-temporal-aggregate`, `xml-incremental` |
| `RegionCompressionType.NONE` | `json-without-extras` |
| `StorageType.FILE_CHANNEL` | `json-temporal-aggregate`, `xml-incremental` |
| `StorageType.MEMORY_MAPPED` | `json-memory-mapped` |
| `StringCompressionType.FSST` | `json-fsst` |
| `StringCompressionType.NONE` | `json-temporal-aggregate`, `xml-incremental` |
| `descendant-counts:false/NONE` | `json-without-counts`, `xml-without-hashes` |
| `descendant-counts:true/NONE` | `json-counts-without-hashes` |
| `descendant-counts:true/ROLLING` | `json-counts-with-hashes` |
| `setting:aggregateKernel` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:aggregateKernel=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:aggregateKernel=true` | `json-temporal-aggregate` |
| `setting:binaryEncoding` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:byteHandlers` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:checksum` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:compression` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:compression=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:compression=true` | `json-with-extras`, `xml-without-hashes` |
| `setting:customCommitTimestamps` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:customCommitTimestamps=false` | `json-defaults` |
| `setting:customCommitTimestamps=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:descendantCounts` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:descendantCounts=false` | `json-without-counts`, `xml-without-hashes` |
| `setting:descendantCounts=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:deweyIDsStored` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:deweyIDsStored=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:deweyIDsStored=true` | `json-dewey-ids`, `xml-dewey-ids` |
| `setting:deweyIdSiblingDistance` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:hashAlgorithm` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:hashFunction` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:hashKind` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:incarnationId` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:numbersOfRevisiontoRestore` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:pathStatistics` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:pathStatistics=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:pathStatistics=true` | `json-with-extras` |
| `setting:pathSummary` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:pathSummary=false` | `json-temporal-aggregate` |
| `setting:pathSummary=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:persistenter` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:regionCompression` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:repairBulkInsertHashes` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:repairBulkInsertHashes=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:repairBulkInsertHashes=true` | `json-with-extras` |
| `setting:requirePreconditions` | `json-with-extras` |
| `setting:requirePreconditions=true` | `json-with-extras` |
| `setting:resourceID` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:resourceUuid` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:revisioning` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:revisioningClass` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:saltRecordPages` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:saltRecordPages=false` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:saltRecordPages=true` | `json-temporal-aggregate` |
| `setting:storageKind` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeChildCount` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeChildCount=false` | `json-without-extras` |
| `setting:storeChildCount=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeDiffs` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeDiffs=false` | `json-temporal-aggregate` |
| `setting:storeDiffs=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeNodeHistory` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:storeNodeHistory=false` | `json-temporal-aggregate` |
| `setting:storeNodeHistory=true` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:stringCompressionType` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:validFromPath` | `json-temporal-aggregate` |
| `setting:validTimeConfig` | `json-temporal-aggregate` |
| `setting:validToPath` | `json-temporal-aggregate` |
| `setting:verifyChecksumsOnRead` | `json-temporal-aggregate`, `xml-incremental` |
| `setting:verifyChecksumsOnRead=false` | `json-without-extras` |
| `setting:verifyChecksumsOnRead=true` | `json-temporal-aggregate`, `xml-incremental` |

## Page kinds, envelope and references

| Form | Status |
|---|---|
| `BinaryEncodingVersion.V0` | `json-temporal-aggregate`, `xml-incremental` |
| `OlderFragmentChecksums.FLAG` | `json-temporal-aggregate`, `xml-incremental` |
| `PageExtensions.FLAG_EXTENSION_BLOCK` | `json-reverted`, `xml-reverted` |
| `PageExtensions.REVISION_ROOT_LAST_REVERT` | `json-reverted`, `xml-reverted` |
| `PageKind.CASPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.CHANGE_LOGPAGE` | `json-temporal-aggregate` |
| `PageKind.DEWEYIDPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.FLAG_OVERFLOW_PAYLOAD_COMPRESSED` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.FLAG_OVERFLOW_PROJECTION_PAYLOAD` | `json-temporal-aggregate` |
| `PageKind.HOT_INDIRECT_PAGE` | `json-projection` |
| `PageKind.HOT_LEAF_PAGE` | `json-temporal-aggregate`, `xml-indexes` |
| `PageKind.INDIRECTPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.KEYVALUELEAFPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.NAMEPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.NODE_HISTORY_PAGE` | `json-node-histories`, `xml-incremental` |
| `PageKind.OVERFLOWPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.PATHPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.PATHSUMMARYPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.PROJECTIONPAGE` | `json-temporal-aggregate` |
| `PageKind.REVISIONROOTPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.ROW_PAGE` | `json-rows` |
| `PageKind.SHAPE_TABLE_PAGE` | `json-rows` |
| `PageKind.TEMPORAL_AGGREGATEPAGE` | `json-temporal-aggregate` |
| `PageKind.UBERPAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.VALIDTIMEPAGE` | `json-valid-time-index` |
| `PageKind.VALUE_PAGE` | `json-fsst`, `json-segment-dictionary` |
| `PageKind.VECTORPAGE` | `json-vector-index` |
| `ReferenceBlock.FLAG_FRAGMENTS` | part of `reference:fragments`: the bit of such a reference in its block |
| `ReferenceBlock.FLAG_HASH` | part of `SerializationType.HASH_FORM_XXH3_64_OF_HEAD`: the bit of a reference with a checksum in its block |
| `ReferenceBlock.FLAG_SPECIAL` | `json-temporal-aggregate`, `xml-incremental` |
| `SerializationType.HASH_FORM_CRC32C` | `json-values`, `xml-incremental` |
| `SerializationType.HASH_FORM_XXH3_64_OF_HEAD` | `json-temporal-aggregate`, `xml-incremental` |
| `StoreFeatures.CONDITIONAL_WRITE_METADATA` | `json-reverted`, `xml-reverted` |
| `Superblock.LAYOUT_VERSION` | part of `PageKind.UBERPAGE`: every file starts with it |
| `overflow-codec:0` | `json-temporal-aggregate` |
| `overflow-codec:2` | `json-temporal-aggregate`, `xml-sliding-snapshot` |
| `overflow-codec:3` | `json-temporal-aggregate` |
| `reference-delegate:0` | `json-wide`, `xml-incremental` |
| `reference-delegate:1` | `json-temporal-aggregate` |
| `reference-delegate:2` | `json-wide` |
| `reference:fragments` | `json-temporal-aggregate`, `xml-incremental` |
| `reference:side-page` | `json-valid-time-index` |
| `reference:whole-page` | `json-temporal-aggregate`, `xml-incremental` |

## Record pages

| Form | Status |
|---|---|
| `BooleanRegion.ENC_PACKED_BITS` | `json-temporal-aggregate` |
| `BooleanRegion.TAG_KIND_NAME` | `json-without-extras` |
| `BooleanRegion.TAG_KIND_PATH_NODE` | `json-temporal-aggregate` |
| `ByteRunCodec.FRAME_MARKER` | part of `body-codec:2`: the frame of the codec |
| `ChunkedBodyConfig.CODEC_STORED` | `json-profile-chunked` |
| `ChunkedBodyConfig.FLAG_CHUNKED_BODY` | `json-profile-chunked` |
| `DeltaVarIntCodec.NULL_MARKER` | part of `NodeKind.OBJECT`: a node without a left sibling |
| `DoubleRegion.ENC_ALP` | `json-node-histories` |
| `DoubleRegion.ENC_ALP_RD` | `json-real-numbers` |
| `DoubleRegion.ENC_DEC` | `json-temporal-aggregate` |
| `DoubleRegion.ENC_PLAIN` | `json-values` |
| `DoubleRegion.VERSION_V1` | `json-temporal-aggregate` |
| `ElisionDeriver.VE_FLAG_ALL_CANDIDATES` | `json-overlong-names` |
| `ElisionDeriver.VE_FLAG_INDEX_EXCEPTIONS` | `json-temporal-aggregate` |
| `ElisionDeriver.VE_FLAG_TYPE_EXCEPTIONS` | `json-fsst` |
| `NumberRegion.ENC_BIT_PACKED_ZM` | `json-profile-chunked` |
| `NumberRegion.ENC_COMPACT_ZM` | `json-profile-optional-lanes` |
| `NumberRegion.ENC_DELTA_ZM` | `json-with-extras` |
| `NumberRegion.ENC_PER_TAG_FOR` | `json-profile-plain-columns` |
| `NumberRegion.ENC_PER_TAG_FOR_EXTERNAL` | `json-temporal-aggregate` |
| `NumberRegion.ENC_PLAIN_LONG_ZM` | `json-profile-optional-lanes` |
| `NumberRegion.TAG_KIND_NAME` | `json-without-extras` |
| `NumberRegion.TAG_KIND_PATH_NODE` | `json-temporal-aggregate` |
| `NumberRegionCompact.VERSION_V1` | part of `NumberRegion.ENC_COMPACT_ZM`: its only version |
| `NumberRegionDelta.VERSION_V1` | part of `NumberRegion.ENC_DELTA_ZM`: its only version |
| `NumberZoneMapRegion.VERSION_V1` | `json-profile-optional-lanes` |
| `NumberZoneMapRegion.VERSION_V2` | `json-temporal-aggregate` |
| `PageKind.1.FLAG_OVERFLOW_SLOT_SIDECAR` | `json-dewey-ids`, `xml-dewey-ids` |
| `PageKind.EXT_FLAG_LEFT_SIB_COLUMN` | `json-profile-chunked` |
| `PageKind.EXT_FLAG_RIGHT_SIB_COLUMN` | `json-profile-chunked` |
| `PageKind.FSST_SYMBOL_TABLE_REFERENCE_MARKER` | `json-fsst` |
| `PageKind.STRUCT_FLAG_DERIVED_ELISION` | `json-temporal-aggregate` |
| `PageKind.STRUCT_FLAG_EXTENDED` | `json-profile-chunked` |
| `PageKind.STRUCT_FLAG_HASH_ELISION` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.STRUCT_FLAG_NAME_KEY_ELISION` | `json-temporal-aggregate` |
| `PageKind.STRUCT_FLAG_PARENT_KEY_COLUMN` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.STRUCT_FLAG_PATH_NODE_KEY_COLUMN` | `json-temporal-aggregate`, `xml-incremental` |
| `PageKind.STRUCT_FLAG_VALUE_ELISION` | `json-temporal-aggregate` |
| `PageLayout.FLAG_COMPLETE_COLUMN_COVERAGE` | `json-temporal-aggregate`, `xml-incremental` |
| `PageLayout.FLAG_DEWEY_IDS_STORED` | `json-dewey-ids`, `xml-dewey-ids` |
| `PathNodeKeyRegion.COMPACT_MARKER` | `json-temporal-aggregate`, `xml-incremental` |
| `PathNodeKeyRegion.FLAG_DICT_DELTA` | `xml-indexes` |
| `PathNodeKeyRegion.FLAG_LANE_DELTA_RLE` | `json-temporal-aggregate`, `xml-incremental` |
| `RecordOrdinalRegion.VERSION_V1` | `json-temporal-aggregate` |
| `RegionTable.KIND_BOOLEAN` | `json-temporal-aggregate` |
| `RegionTable.KIND_DOUBLE` | `json-temporal-aggregate` |
| `RegionTable.KIND_NUMBER` | `json-temporal-aggregate` |
| `RegionTable.KIND_NUMBER_ZONEMAP` | `json-temporal-aggregate` |
| `RegionTable.KIND_OBJECT_KEY_NAMEKEY` | `json-temporal-aggregate` |
| `RegionTable.KIND_RECORD_ORDINAL` | `json-temporal-aggregate` |
| `RegionTable.KIND_STRING` | `json-temporal-aggregate` |
| `RegionTable.KIND_STRING_DICT_SKETCH` | `json-temporal-aggregate` |
| `SirixLZ77Codec.FRAME_MARKER` | part of `body-codec:3`: the frame of the codec |
| `SlotKindsScratch.CODEC_LZ77` | part of `body-codec:3`: the reader of the front of such a body |
| `StringDictSketch.VERSION` | `json-temporal-aggregate` |
| `StringRegion.ENC_DICT_BITPACKED_ZM` | `json-profile-chunked` |
| `StringRegion.ENC_DICT_BITPACKED_ZM_ELEMENTS` | `json-profile-plain-columns` |
| `StringRegion.ENC_VARINT_FRAMED` | `json-temporal-aggregate` |
| `StringRegion.FLAG_ELEMENTS_STAGED` | `json-profile-optional-lanes` |
| `StringRegion.TAG_KIND_NAME` | `json-without-extras` |
| `StringRegion.TAG_KIND_PATH_NODE` | `json-temporal-aggregate` |
| `StringRegion.TAG_ORPHAN_ELEMENTS` | `json-profile-optional-lanes` |
| `StructuralKeyColumnCodec.FLAG_ALL_NULL` | `json-temporal-aggregate`, `xml-indexes` |
| `StructuralKeyColumnCodec.FLAG_CONSTANT` | `json-temporal-aggregate`, `xml-indexes` |
| `StructuralKeyColumnCodec.FLAG_HAS_BITMAP` | `json-temporal-aggregate`, `xml-sliding-snapshot` |
| `StructuralKeyColumnCodec.FLAG_LANE_RUN_LENGTH` | `json-temporal-aggregate`, `xml-indexes` |
| `StructuralKeyColumnCodec.FLAG_NODEKEY_PREDICTED` | `json-temporal-aggregate`, `xml-sliding-snapshot` |
| `StructuralKeyColumnCodec.FLAG_SEQUENTIAL_PLUS1` | `json-wide-index-keys`, `xml-without-hashes` |
| `TemporalTextCodec.FORM_DATE` | `json-profile-optional-lanes` |
| `TemporalTextCodec.FORM_DATETIME` | `json-profile-optional-lanes` |
| `ZeroRunByteCodec.FRAME_MARKER` | part of `body-codec:0`: the frame of the codec |
| `body-codec:0` | `json-temporal-aggregate`, `xml-incremental` |
| `body-codec:1` | `json-profile-native-codec` |
| `body-codec:2` | `json-projection`, `xml-incremental` |
| `body-codec:3` | `json-temporal-aggregate`, `xml-incremental` |
| `chunk-codec:0` | `json-profile-chunked` |
| `chunk-codec:2` | `json-profile-chunked` |
| `chunk-codec:3` | `json-profile-chunked` |
| `path-node-key-column:plain` | `json-wide-index-keys` |
| `path-node:repeated-name` | `json-values` |
| `record-body:inline` | `json-temporal-aggregate`, `xml-incremental` |
| `record-body:several-chunks` | `json-profile-chunked` |
| `record-body:templates` | `json-temporal-aggregate`, `xml-incremental` |
| `region-codec:0` | `json-temporal-aggregate` |
| `region-codec:3` | `json-temporal-aggregate` |
| `string-lane:dictionary-of-the-page` | `json-temporal-aggregate` |
| `string-lane:plain` | `json-temporal-aggregate` |
| `string-lane:temporal` | `json-profile-optional-lanes` |

## Row pages

The second form of a document page (FMT-260). The scanner reads the descriptors of FMT-262 from the bytes of a
page and the kinds and classes from the shapes it names. The members that hold the forms of
the section before have content that keeps its pages in the slotted form (FMT-265): a text that fits into a record only in the general form,
records that each have their fields in another order, or a record beside the heap. So both forms of the page stay in the corpus.

| Form | Status |
|---|---|
| `DecimalBytes.TAG` | part of `ValueClass.NUMBER_BYTES`: the first byte of a decimal number |
| `RowPageImage.FLAG_OVERFLOW` | `json-rows` |
| `RowPageImage.FLAG_SALT` | `json-defaults` |
| `RowPageLayout.FLAG_GAP_LANE` | `json-rows` |
| `RowPageLayout.FLAG_GAP_LIST` | `json-rows` |
| `RowPageLayout.FLAG_HASHES` | `json-counts-with-hashes` |
| `RowPageLayout.FLAG_LABELS` | `json-dewey-ids`, `xml-dewey-ids` |
| `RowPageLayout.FLAG_LISTED` | `json-rows` |
| `RowPageLayout.FLAG_OWN_TEXTS` | `json-rows` |
| `ValueClass.BOOLEAN` | `json-rows` |
| `ValueClass.DATE` | `json-rows` |
| `ValueClass.DOUBLE` | `json-rows` |
| `ValueClass.INTEGER` | `json-rows` |
| `ValueClass.LONG` | `json-rows` |
| `ValueClass.NUMBER_BYTES` | `json-rows` |
| `ValueClass.OVERFLOW_NUMBER` | `json-rows` |
| `ValueClass.OVERFLOW_TEXT` | `json-rows` |
| `ValueClass.TEXT` | `json-rows` |
| `ValueClass.TIME_MILLIS` | `json-rows` |
| `ValueClass.TIME_SPACE` | `json-rows` |
| `ValueClass.TIME_T` | `json-rows` |
| `ValueClass.TIME_Z` | `json-rows` |
| `row-labels:beside-rows` | `json-dewey-ids`, `xml-dewey-ids` |
| `row-labels:of-rows` | `json-dewey-ids`, `xml-dewey-ids` |
| `row-link:absolute` | `json-rows` |
| `row-link:none` | `json-rows` |
| `row-link:outliers` | `json-rows` |
| `row-link:relative` | `json-rows` |
| `row-number:base` | `json-rows` |
| `row-number:divisor` | `json-rows` |
| `row-record:ARRAY` | `json-rows` |
| `row-record:ATTRIBUTE` | `xml-full` |
| `row-record:BOOLEAN_VALUE` | `json-rows` |
| `row-record:COMMENT` | `xml-full` |
| `row-record:DELETE` | `json-rows` |
| `row-record:ELEMENT` | `xml-full` |
| `row-record:JSON_DOCUMENT` | `json-rows` |
| `row-record:NAMESPACE` | `xml-full` |
| `row-record:NULL_VALUE` | `json-rows` |
| `row-record:NUMBER_VALUE` | `json-rows` |
| `row-record:OBJECT_NAMED_ARRAY` | `json-rows` |
| `row-record:OBJECT_NAMED_BOOLEAN` | `json-rows` |
| `row-record:OBJECT_NAMED_NULL` | `json-rows` |
| `row-record:OBJECT_NAMED_NUMBER` | `json-rows` |
| `row-record:OBJECT_NAMED_OBJECT` | `json-rows` |
| `row-record:OBJECT_NAMED_STRING` | `json-rows` |
| `row-record:OBJECT` | `json-rows` |
| `row-record:PROCESSING_INSTRUCTION` | `xml-full` |
| `row-record:STRING_VALUE` | `json-rows` |
| `row-record:TEXT` | `xml-full` |
| `row-record:XML_DOCUMENT` | `xml-full` |
| `row-revision:base` | `json-rows` |
| `row-revision:dictionary` | `json-rows` |
| `row-text:decimals` | `json-packed-texts` |
| `row-text:decimals-in-dictionary` | `json-packed-texts` |
| `row-text:dictionary` | `json-rows` |
| `row-text:divisor` | `json-packed-texts` |
| `row-text:letters` | `json-packed-texts` |
| `row-text:letters-in-dictionary` | `json-packed-texts` |
| `row-text:numbers` | `json-packed-texts` |
| `row-text:numbers-in-dictionary` | `json-packed-texts` |
| `row-text:own` | `json-rows` |
| `shape-table:older-segments` | `json-rows` |

## Record kinds

| Form | Status |
|---|---|
| `NodeKind.46.CURRENT_VERSION` | part of `NodeKind.VECTOR_NODE`: its only version |
| `NodeKind.47.CURRENT_VERSION` | part of `NodeKind.VECTOR_INDEX_METADATA`: its only version |
| `NodeKind.ARRAY` | `json-temporal-aggregate` |
| `NodeKind.ATTRIBUTE` | `xml-dewey-ids` |
| `NodeKind.BOOLEAN_VALUE` | `json-values` |
| `NodeKind.COMMENT` | `xml-indexes` |
| `NodeKind.DELETE` | `json-emptied`, `xml-dewey-ids` |
| `NodeKind.ELEMENT` | `xml-dewey-ids` |
| `NodeKind.FSST_SYMBOL_TABLE` | `json-fsst` |
| `NodeKind.HASH_ENTRY` | `json-temporal-aggregate`, `xml-incremental` |
| `NodeKind.HASH_NAME_COUNT_TO_NAME_ENTRY` | `json-temporal-aggregate`, `xml-incremental` |
| `NodeKind.JSON_DOCUMENT` | `json-temporal-aggregate` |
| `NodeKind.NAMESPACE` | `xml-indexes` |
| `NodeKind.NULL_VALUE` | `json-values` |
| `NodeKind.NUMBER_VALUE` | `json-values` |
| `NodeKind.OBJECT` | `json-temporal-aggregate` |
| `NodeKind.OBJECT_NAMED_ARRAY` | `json-temporal-aggregate` |
| `NodeKind.OBJECT_NAMED_BOOLEAN` | `json-temporal-aggregate` |
| `NodeKind.OBJECT_NAMED_NULL` | `json-values` |
| `NodeKind.OBJECT_NAMED_NUMBER` | `json-temporal-aggregate` |
| `NodeKind.OBJECT_NAMED_OBJECT` | `json-values` |
| `NodeKind.OBJECT_NAMED_STRING` | `json-temporal-aggregate` |
| `NodeKind.PATH` | `json-temporal-aggregate`, `xml-incremental` |
| `NodeKind.PROCESSING_INSTRUCTION` | `xml-indexes` |
| `NodeKind.REPEATED_NAME_FLAG` | part of `NodeKind.PATH`: the highest bit of its kind byte (FMT-506); `path-node:repeated-name` holds it |
| `NodeKind.REVISION_REFERENCES_NODE` | left out: a history is such a record only on a page of its own, see `NodeHistoryFrame.FLAG_OVERFLOW` |
| `NodeKind.SEGMENT_DICTIONARY_DIRECTORY` | `json-segment-dictionary` |
| `NodeKind.STRING_VALUE` | `json-temporal-aggregate` |
| `NodeKind.TEXT` | `xml-dewey-ids` |
| `NodeKind.VALUE_DICTIONARY_BLOCK_INDEX` | `json-profile-ranked-dictionary` |
| `NodeKind.VALUE_DICTIONARY_COLLISION` | left out: needs two strings with the same 64-bit hash |
| `NodeKind.VALUE_DICTIONARY_ENTRY` | `json-profile-ranked-dictionary` |
| `NodeKind.VALUE_DICTIONARY_HASH_BUCKET` | `json-profile-optional-lanes` |
| `NodeKind.VALUE_DICTIONARY_HEADER` | `json-profile-optional-lanes` |
| `NodeKind.VALUE_DICTIONARY_RADIX` | `json-profile-optional-lanes` |
| `NodeKind.VALUE_DICTIONARY_RANK_TABLE` | `json-segment-dictionary` |
| `NodeKind.VALUE_DICTIONARY_VALUE_BLOCK` | `json-profile-optional-lanes` |
| `NodeKind.VALUE_DICTIONARY_VALUE_BUCKET` | `json-profile-optional-lanes` |
| `NodeKind.VECTOR_INDEX_METADATA` | `json-vector-index` |
| `NodeKind.VECTOR_NODE` | `json-vector-index` |
| `NodeKind.XML_DOCUMENT` | `xml-dewey-ids` |
| `ObjectNamedNumberNode.PAYLOAD_TYPE_OVERFLOW` | part of `NodeKind.OBJECT_NAMED_NUMBER`: the number on a page of its own, see `outside-its-page:OBJECT_NAMED_NUMBER` |
| `ObjectNamedStringNode.PAYLOAD_FLAG_FSST` | part of `NodeKind.OBJECT_NAMED_STRING`: the text compressed; `json-fsst` holds it |
| `ObjectNamedStringNode.PAYLOAD_FLAG_OVERFLOW` | part of `NodeKind.OBJECT_NAMED_STRING`: the text on a page of its own, see `outside-its-page:OBJECT_NAMED_STRING` |
| `ObjectNamedStringNode.PAYLOAD_FLAG_RAW` | part of `NodeKind.OBJECT_NAMED_STRING`: the text as it is |
| `ValueDictionaryHeaderNode.VERSION` | part of `NodeKind.VALUE_DICTIONARY_HEADER`: its only version |

## Node histories

The lists of a node-history page (FMT-241, FMT-244). A `packed-history` is a kind of block inside a
long list.

| Form | Status |
|---|---|
| `NodeHistoryFrame.FLAG_JOINED_LISTS` | `json-node-histories` |
| `NodeHistoryFrame.FLAG_LONG_LISTS` | `json-node-histories` |
| `NodeHistoryFrame.FLAG_OVERFLOW` | left out: needs a node that changed several thousand times at irregular intervals; the store would be larger than FMT-408 allows for the whole corpus |
| `NodeHistoryFrame.FLAG_REMOVED` | `json-node-histories`, `xml-incremental` |
| `node-history:list-of-starts` | `json-node-histories`, `xml-incremental` |
| `node-history:map-of-starts` | `json-node-histories` |
| `node-history:short-lists` | `json-node-histories` |
| `packed-history:one-width` | `json-node-histories` |
| `packed-history:outliers` | `json-node-histories` |
| `packed-history:repetition` | `json-node-histories` |
| `packed-history:repetition-behind-the-first-gap` | `json-node-histories` |

## Indexes

| Form | Status |
|---|---|
| `CASKeySerializer.TYPE_BOOLEAN` | `json-value-index` |
| `CASKeySerializer.TYPE_DATE` | `json-value-index` |
| `CASKeySerializer.TYPE_DATETIME` | `json-value-index` |
| `CASKeySerializer.TYPE_DECIMAL` | `json-value-index` |
| `CASKeySerializer.TYPE_DOUBLE` | `json-value-index` |
| `CASKeySerializer.TYPE_FLOAT` | `json-value-index` |
| `CASKeySerializer.TYPE_INTEGER` | `json-value-index` |
| `CASKeySerializer.TYPE_OTHER` | `json-value-index` |
| `CASKeySerializer.TYPE_STRING` | `json-value-index`, `xml-indexes` |
| `CASKeySerializer.TYPE_TIME` | `json-value-index` |
| `HOTIndirectPage.LayoutType.MULTI_MASK` | `json-wide-index-keys` |
| `HOTIndirectPage.LayoutType.SINGLE_MASK` | `json-projection` |
| `HOTIndirectPage.NodeType.MULTI_NODE` | `json-wide` |
| `HOTIndirectPage.NodeType.SPAN_NODE` | `json-projection` |
| `HOTLeafBody.KEY_BITS` | `json-path-and-name-index` |
| `HOTLeafBody.KEY_BYTES` | `json-path-and-name-index`, `xml-indexes` |
| `HOTLeafBody.VALUE_OPAQUE` | `json-temporal-aggregate` |
| `HOTLeafBody.VALUE_POSTINGS` | `json-path-and-name-index`, `xml-indexes` |
| `HOTLeafPage.FLAG_OVERFLOW_PAGE_REFS` | `json-temporal-aggregate` |
| `IndexDef.DbType.JSON` | part of `operation:load`: named in the index definitions |
| `IndexDef.DbType.XML` | part of `operation:load`: named in the index definitions |
| `IndexType.CAS` | `json-value-index`, `xml-indexes` |
| `IndexType.CHANGE_LOG` | `json-temporal-aggregate` |
| `IndexType.DEWEYID_TO_RECORDID` | `json-temporal-aggregate`, `xml-incremental` |
| `IndexType.DOCUMENT` | `json-temporal-aggregate`, `xml-incremental` |
| `IndexType.NAME` | `json-path-and-name-index`, `xml-indexes` |
| `IndexType.PATH` | `json-path-and-name-index`, `xml-indexes` |
| `IndexType.PATH_SUMMARY` | `json-temporal-aggregate`, `xml-incremental` |
| `IndexType.PROJECTION` | `json-temporal-aggregate` |
| `IndexType.RECORD_TO_REVISIONS` | `json-temporal-aggregate`, `xml-incremental` |
| `IndexType.TEMPORAL_AGGREGATE` | `json-temporal-aggregate` |
| `IndexType.VALIDTIME` | `json-valid-time-index` |
| `IndexType.VALUE` | `json-fsst`, `json-segment-dictionary` |
| `IndexType.VECTOR` | `json-vector-index` |
| `NameKeySerializer.TRUNCATION_MARKER` | `json-overlong-names` |
| `NodeReferencesSerializer.PACKED_FORMAT` | `json-valid-time-index`, `xml-indexes` |
| `NodeReferencesSerializer.REFERENCED_FORMAT` | `json-valid-time-index` |
| `NodeReferencesSerializer.ROARING_FORMAT` | `json-value-index`, `xml-indexes` |
| `NodeReferencesSerializer.TOMBSTONE_FORMAT` | `json-valid-time-index`, `xml-indexes` |
| `PostingDeltas.DELTA_FLAG` | `json-valid-time-index` |
| `VectorDistanceType.COSINE` | part of `IndexType.VECTOR`: named in the index definition; `json-vector-index` has an index for each |
| `VectorDistanceType.INNER_PRODUCT` | part of `IndexType.VECTOR`: named in the index definition; `json-vector-index` has an index for each |
| `VectorDistanceType.L2` | part of `IndexType.VECTOR`: named in the index definition; `json-vector-index` has an index for each |
| `hot-leaf:empty-value` | `json-temporal-aggregate` |
| `hot-leaf:no-entry` | `json-indexes-of-nothing` |

## Projections

| Form | Status |
|---|---|
| `ProjectionBloomChunks.MANIFEST_MAGIC` | `json-temporal-aggregate` |
| `ProjectionBloomChunks.MANIFEST_VERSION` | `json-temporal-aggregate` |
| `ProjectionFlagSummaryChunks.MAGIC` | `json-wide` |
| `ProjectionFlagSummaryChunks.VERSION` | `json-wide` |
| `ProjectionIndexColumnSegmentCodec.BLOOM_BLOCK_MAGIC` | `json-wide` |
| `ProjectionIndexColumnSegmentCodec.BLOOM_BLOCK_VERSION` | `json-wide` |
| `ProjectionIndexColumnSegmentCodec.DICT_MODE_FSST` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.DICT_MODE_FSST_ROW_COUNTS` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.DICT_MODE_RAW` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.DICT_MODE_RAW_ROW_COUNTS` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEGMENT_MAGIC` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEGMENT_VERSION` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT_HASHES` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_SET_COUNTS` | `json-temporal-aggregate` |
| `ProjectionIndexColumnSegmentCodec.SEG_KIND_STRING_BLOOM` | `json-temporal-aggregate` |
| `ProjectionIndexFences.ORDER_MAGIC` | `json-temporal-aggregate` |
| `ProjectionIndexFences.ORDER_VERSION` | `json-temporal-aggregate` |
| `ProjectionIndexHOTStorage.BLOB_INLINE_FLAG` | `json-temporal-aggregate` |
| `ProjectionIndexHOTStorage.BLOB_MAGIC` | `json-temporal-aggregate` |
| `ProjectionIndexHOTStorage.BLOB_VERSION` | `json-temporal-aggregate` |
| `ProjectionIndexHOTStorage.SEG_KIND_INLINE` | part of `ProjectionIndexHOTStorage.BLOB_INLINE_FLAG`: a segment inside its index entry |
| `ProjectionIndexHOTStorage.SEG_KIND_REF` | part of `projection-blob:referenced`: a segment on a page of its own |
| `ProjectionIndexMetadata.FLAG_STALE` | `json-stale-projection` |
| `ProjectionIndexMetadata.MAGIC` | `json-temporal-aggregate` |
| `ProjectionIndexMetadata.StaleReason.GLOBAL_DICTIONARY_BUDGET_EXCEEDED` | `json-stale-projection` |
| `ProjectionIndexMetadata.StaleReason.UNSPECIFIED` | left out: only a revision committed in the middle of a bulk load would hold it, and the loader commits none |
| `ProjectionIndexRowGroupCodec.ORDER_LABEL_MARKER_FRONT_CODED` | `json-projection-of-inserts` |
| `ProjectionIndexRowGroupCodec.ORDER_LABEL_MARKER_SYNTHESIZED` | `json-projection-of-inserts`, `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_FLAG_NON_INTEGRAL` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_FLAG_PURE_DOUBLE_SOURCE` | `json-real-numbers` |
| `ProjectionIndexRowGroupPage.COLUMN_FLAG_PURE_UTC_TIMESTAMP` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_FLAG_UNREPRESENTABLE` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_DATE` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL` | `json-profile-optional-lanes` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT` | `json-segment-dictionary` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET` | `json-temporal-aggregate` |
| `ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP` | `json-temporal-aggregate` |
| `ProjectionIntegerForms.SELECTOR_DICTIONARY` | `json-projection-of-few-numbers` |
| `ProjectionIntegerForms.SELECTOR_DIVISOR` | `json-temporal-aggregate` |
| `ProjectionNumericProofs.MAGIC` | `json-temporal-aggregate` |
| `ProjectionOpenRowGroupTail.FLAG_NON_DOUBLE_SOURCE` | part of `ProjectionOpenRowGroupTail.ROWS_MAGIC`: a bit of a row; `json-projection` appends rows with and without it |
| `ProjectionOpenRowGroupTail.FLAG_NON_INTEGRAL` | part of `ProjectionOpenRowGroupTail.ROWS_MAGIC`: a bit of a row; `json-projection` appends rows with and without it |
| `ProjectionOpenRowGroupTail.FLAG_ORDER_EXCEPTION` | part of `ProjectionOpenRowGroupTail.ROWS_MAGIC`: a bit of a row; `json-projection` appends rows with and without it |
| `ProjectionOpenRowGroupTail.FLAG_PRESENT` | part of `ProjectionOpenRowGroupTail.ROWS_MAGIC`: a bit of a row; `json-projection` appends rows with and without it |
| `ProjectionOpenRowGroupTail.FLAG_UNREPRESENTABLE` | part of `ProjectionOpenRowGroupTail.ROWS_MAGIC`: a bit of a row; `json-projection` appends rows with and without it |
| `ProjectionOpenRowGroupTail.HEADER_MAGIC` | `json-temporal-aggregate` |
| `ProjectionOpenRowGroupTail.ROWS_MAGIC` | `json-temporal-aggregate` |
| `ProjectionOpenRowGroupTail.VERSION` | `json-temporal-aggregate` |
| `ProjectionRecordLocator.FORMAT_VERSION` | part of `PageKind.PROJECTIONPAGE`: its only version |
| `ProjectionSetSummaryChunks.MAGIC` | `json-temporal-aggregate` |
| `ProjectionSetSummaryChunks.VERSION` | `json-projection` |
| `ProjectionSlotLayout.COLUMN_MAJOR` | part of `projection-slot-layout:1`: its name in the code |
| `ProjectionSlotLayout.ROW_GROUP_MAJOR` | part of `projection-slot-layout:0`: its name in the code |
| `ProjectionSortedDataBlock.SCHEME` | `json-sorted-projection` |
| `ProjectionSortedDirectory.MAGIC` | `json-sorted-projection` |
| `ProjectionSortedDirectory.VERSION` | `json-sorted-projection` |
| `ProjectionSortedGroupSma.MAGIC` | `json-sorted-projection` |
| `ProjectionSortedLeaf.MAGIC` | `json-sorted-projection` |
| `ProjectionSortedLeaf.PREFIX_SCHEME` | `json-sorted-projection` |
| `ProjectionSortedLeafBounds.MAGIC` | `json-sorted-projection` |
| `ProjectionStructuralOrderDirectory.FORMAT_VERSION` | part of `PageKind.PROJECTIONPAGE`: its only version |
| `RowGroupDescriptor.MAGIC` | `json-temporal-aggregate` |
| `RowGroupDescriptor.VERSION` | `json-temporal-aggregate` |
| `RowGroupDescriptor.VERSION_TAILED` | `json-temporal-aggregate` |
| `integer-lane:plain` | `json-temporal-aggregate` |
| `order-labels:plain` | `json-profile-plain-columns` |
| `projection-blob:referenced` | `json-temporal-aggregate` |
| `projection-slot-layout:0` | `json-temporal-aggregate` |
| `projection-slot-layout:1` | `json-profile-optional-lanes` |

## Change log and temporal aggregates

| Form | Status |
|---|---|
| `ChangeLogSlab.FORMAT` | `json-temporal-aggregate` |
| `ChangeLogSlab.MAGIC` | `json-temporal-aggregate` |
| `ChangeLogStorage.FLAG_BLOCKS` | `json-temporal-aggregate` |
| `JsonDiffIntegrity.FORMAT_VERSION` | part of `setting:storeDiffs=true`: the version of the change files beside the pages |
| `TemporalAggregateIndexes.FORMAT` | part of `PageKind.TEMPORAL_AGGREGATEPAGE`: its only version |
| `TemporalAggregateSummaryLog.MAGIC` | `json-temporal-aggregate` |
| `aggregate-part:1` | `json-temporal-aggregate` |
| `aggregate-part:2` | `json-temporal-aggregate` |
| `change-log-flags:rows-outside-the-directory` | `json-sparse-aggregate` |

## Identifiers that no store holds

The rule that collects identifiers from the code is wide on purpose (FMT-405); these name nothing a
1.0 writer stores.

| Form | Status |
|---|---|
| `AbstractHOTIndexWriter.*` | not stored: states of the index writer in memory |
| `CASKeySerializer.BURNED_TYPE_ID` | not stored: retired, no writer emits it |
| `ChangeLogFlagBlock.FLAG_BITS` | not stored: a size, an offset, a bound or a mask |
| `ChangeLogStorage.FLAG_BUFFER` | not stored: a size, an offset, a bound or a mask |
| `ChangeLogStorage.FLAG_BUFFER_BYTES` | not stored: a size, an offset, a bound or a mask |
| `ChangeLogStorage.FLAG_KEY_BYTES` | not stored: a size, an offset, a bound or a mask |
| `CharsForSerializing.*` | not stored: characters of the XML serializer |
| `DoubleRegion.BYTES_PER_TAG` | not stored: a size |
| `ElisionDeriver.NK_FLAG_WIDTH_EXCEPTIONS` | not stored: the engine writes every such field in its shortest form, so the list of exceptions stays empty |
| `ElisionDeriver.VE_FLAG_WIDTH_EXCEPTIONS` | not stored: the engine writes every such field in its shortest form, so the list of exceptions stays empty |
| `FFILz4Compressor.*` | not stored: a parameter of the compressor |
| `Fixed.*` | not stored: keys of well-known nodes, no identifier of a form |
| `FormatReservations.*` | not stored: identifiers set aside for later releases (FMT-224 to FMT-226) |
| `FsstAwareSlotCopier.*` | not stored: results of a copy in memory |
| `GlobalValueDictionaryWriter.*` | not stored: a policy of the writer |
| `GroupDebugRecords.*` | not stored: a diagnostic |
| `HOTLeafBody.BYTE_MASK` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.GROUP_FROM_SHIFT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.GROUP_WIDTH_SHIFT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.HIGH_SHIFT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.LOW_SHIFT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.MAX_BIT_KEY_LENGTH` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.MAX_ORDINAL` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.MAX_ORDINAL_WIDTH` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.MAX_POSTING_COUNT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.MAX_SIDE_REFERENCES` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.ONE_LOAD_BITS` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.POSTING_HEADER_BYTES` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.POSTING_REF` | not stored: a mark of a reference in memory |
| `HOTLeafBody.POSTING_SECTION_HEADER` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.POSTING_TAG` | not stored: the first byte of an ordinary posting, see `NodeReferencesSerializer.PACKED_FORMAT`; the section leaves it out (FMT-235) |
| `HOTLeafBody.REF_START_MASK` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.TOMBSTONE` | not stored: the ordinary tombstone, see `NodeReferencesSerializer.TOMBSTONE_FORMAT`; the section leaves it out (FMT-235) |
| `HOTLeafBody.VALUE_FORM_SHIFT` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.WIDTH_BITS` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.WIDTH_MASK` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.WORD_BITS` | not stored: a size, an offset, a bound or a mask |
| `HOTLeafBody.WORD_LONGS` | not stored: a size, an offset, a bound or a mask |
| `HOTReadIntent.*` | not stored: a hint to the reader of an index |
| `IOStorage.PRUNED_REVISION_TAG` | not stored: readers accept a pruned revision, no writer emits one |
| `IndexCatalogueForm.*` | not stored: how the reader of the index definitions checks a value |
| `IndexType.REVISIONS` | not stored: no tree of a revision has this type |
| `KeyValueLeafPage.*` | not stored: the page in memory |
| `MemberLookup.*` | not stored: what the caller of an insert knows |
| `NodeFieldLayout.KIND_TABLE_SIZE` | not stored: a size, an offset, a bound or a mask |
| `NodeKind.ATOMIC` | not stored: a value of the query engine |
| `NodeKind.DEWEYIDMAPPING` | not stored: no writer emits it |
| `NodeKind.DEWEY_ID_NODE` | not stored: only a decoder constructs it (FMT-404) |
| `NodeKind.DUMB` | not stored: a node for tests |
| `NodeKind.NULL` | not stored: the absence of a node |
| `NodeKind.PROJECTION_INDEX_LEAF` | not stored: no writer emits it |
| `NodeKind.UNKNOWN` | not stored: the absence of a kind |
| `NodeKind.VALUE_DICTIONARY_DIRECTORY` | not stored: only a decoder constructs it (FMT-404) |
| `NodeKind.VALUE_DICTIONARY_SEGMENT` | not stored: only a decoder constructs it (FMT-404) |
| `NodeKind.WHITESPACE` | not stored: no writer emits it |
| `NumberRegion.BYTES_PER_TAG` | not stored: a size |
| `NumberRegion.PER_TAG_NO_PAGE_WIDE_OFFSET` | not stored: a result of the decoder |
| `NumberZoneMapRegion.BYTES_PER_TAG` | not stored: a size |
| `NumericGroupAggTable.*` | not stored: a table in memory |
| `OffsetTableTemplatePool.MAGIC_V1` | not stored: reserved, no writer emits it |
| `PageExtensions.KIND_LOCAL` | not stored: a bit of every tag, not a tag |
| `PageExtensions.LAST_REVERT_PAYLOAD_BYTES` | not stored: a size, an offset, a bound or a mask |
| `PageExtensions.MAX_WRITTEN_LENGTH` | not stored: a size, an offset, a bound or a mask |
| `PageExtensions.REQUIRED` | not stored: a bit of every tag, not a tag |
| `PageKind.ARRAY_KIND_ID` | not stored: the number of a record kind; see `NodeKind` |
| `PageKind.BOOLEAN_ELIDE_MARKER` | not stored: a mark in the scratch memory of the serializer |
| `PageKind.OBJECT_KIND_ID` | not stored: the number of a record kind; see `NodeKind` |
| `PageKind.STRING_ELIDE_COMPRESSED_MARKER` | not stored: a mark in the scratch memory of the serializer |
| `PageKind.STRING_ELIDE_MARKER` | not stored: a mark in the scratch memory of the serializer |
| `PageLayout.COMPACT_DIR_KIND_BITS` | not stored: a size, an offset, a bound or a mask |
| `PageLayout.COMPACT_DIR_KIND_MASK` | not stored: a size, an offset, a bound or a mask |
| `PageLayout.DIRENTRY_OFF_LENGTH_AND_KIND` | not stored: a size, an offset, a bound or a mask |
| `PageLayout.FLAG_HAS_FSST_TABLE` | not stored: no writer sets it |
| `PageLayout.MAX_COMPACT_DIR_NODE_KIND_ID` | not stored: a size, an offset, a bound or a mask |
| `PageLayout.OFF_INDEX_TYPE` | not stored: a size, an offset, a bound or a mask |
| `PageSectionDiag.*` | not stored: a diagnostic |
| `PathSummaryWriter.*` | not stored: operations of the path summary in memory |
| `PooledBytesOut.*` | not stored: buffers in memory |
| `ProjectionBulkLoad.*` | not stored: a state of the loader |
| `ProjectionChunkRowBatch.*` | not stored: a batch in memory |
| `ProjectionIndexBuilder.*` | not stored: a policy of the builder |
| `ProjectionIndexColumnSegmentCodec.BODY_PRESENCE_MARKER_OFFSET` | not stored: a size, an offset, a bound or a mask |
| `ProjectionIndexHOTStorage.BLOB_MARKER_BYTES` | not stored: a size, an offset, a bound or a mask |
| `ProjectionIndexMetadata.StaleReason.GLOBAL_DICTIONARY_NOT_MAINTAINABLE` | not stored: no writer emits it |
| `ProjectionIndexMetadata.StaleReason.KIND_INCONSISTENT_STORE` | not stored: no writer emits it |
| `ProjectionIndexMetadata.StaleReason.MAINTENANCE_FAILED` | not stored: no writer emits it |
| `ProjectionIndexMetadata.StaleReason.REBUILD_PENDING` | not stored: no writer emits it |
| `ProjectionIndexRowGroupPage.MAX_COLUMN_KIND` | not stored: a size, an offset, a bound or a mask |
| `ProjectionIndexRowGroupPage.PRESENCE_TAIL_MAGIC` | not stored: the row group in memory; a store holds its segments |
| `ProjectionIndexRowGroupPage.PRESENCE_TAIL_VERSION` | not stored: the row group in memory; a store holds its segments |
| `ProjectionIndexScan.*` | not stored: the operators of a scan |
| `ProjectionIntegerForms.Bound.*` | not stored: how a literal of a query is rounded |
| `ProjectionSchemePool.*` | not stored: numbers of schemes no writer uses |
| `ProjectionSlotLayout.MAX_SLOT_KIND` | not stored: a size, an offset, a bound or a mask |
| `ProjectionSortedGroupScan.*` | not stored: an order of results |
| `ProjectionStructuralOrderDirectory.FORMAT_HEADER_BYTES` | not stored: a size, an offset, a bound or a mask |
| `ReferenceBlock.FLAG_MASK` | not stored: a size, an offset, a bound or a mask |
| `RegionTable.KIND_COUNT` | not stored: a size, an offset, a bound or a mask |
| `RegionTable.KIND_DEWEYID` | not stored: reserved, no writer emits the region |
| `RegionTable.KIND_HASH` | not stored: reserved, no writer emits the region |
| `RegionTable.KIND_STRUCT` | not stored: reserved, no writer emits the region |
| `RegionTable.KIND_STRUCT_POINTERS` | not stored: reserved, no writer emits the region |
| `ResourceConfiguration.ResourcePaths.*` | not stored: the files of a resource (FMT-101); the reader opens all of them |
| `RevisionReferencesNode.JOINED_FORM` | not stored: a joined list in a slot of a page under modification (FMT-244) |
| `SearchMode.*` | not stored: a parameter of an index lookup |
| `SegmentScopedDictionaries.*` | not stored: a view in memory |
| `SerializationType.DATA` | not stored: the only way pages are serialized, named nowhere in the store |
| `SerializationType.HASH_FORM_NONE` | not stored: readers accept a reference without a checksum, the 1.0 writer gives each one its checksum (FMT-249) |
| `SerializationType.HASH_FORM_XXH3_64` | not stored: retired, readers refuse form 1 (FMT-249) |
| `SharedArenas.*` | not stored: how memory is released |
| `StorageType.FILE` | not stored: removed; a store that names it is refused |
| `StorageType.IN_MEMORY` | not stored: writes no files |
| `StorageType.IO_URING` | not stored: a provider that is not part of this repository |
| `StorageType.S3` | not stored: a provider that is not part of this repository |
| `StoreFeatures.CORE_FEATURE_BITS` | not stored: a size, an offset, a bound or a mask |
| `StoreFeatures.EXTENSION_FEATURE_BITS` | not stored: a size, an offset, a bound or a mask |
| `StoreFeatures.KNOWN_READ_ONLY_COMPAT` | not stored: a size, an offset, a bound or a mask |
| `StructuralKeyColumnCodec.FORMAT_MASK` | not stored: a size, an offset, a bound or a mask |
| `TemporalTextCodec.FORM_REFUSED` | not stored: a result of the encoder |
| `ValueClass.LAST` | not stored: a size, an offset, a bound or a mask |
| `ValueClass.NONE` | not stored: a record without a value; the shape has no class for it |
| `ValueClass.OVERFLOWS` | not stored: a size, an offset, a bound or a mask |
| `ValueClass.TEXT_COLUMNS` | not stored: a size, an offset, a bound or a mask |
| `WindowsDirectoryBarriers.*` | not stored: a flag of the operating system |
| `reference:no-checksum` | not stored: as `SerializationType.HASH_FORM_NONE` |
| `setting:requirePreconditions=false` | not stored: the member is written only when it is true |
