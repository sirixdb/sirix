# FMT — Disk format and compatibility

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the
freeze of the 1.0 formats**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

Persistent file identity, geometry, page framing, strict readers, feature negotiation, salts, golden pins, the single-format baseline with its export/import path, the descendant-count field of container records (FMT-501), the reference counts of paths and names (FMT-502), the entries of removed names (FMT-503), the slots of temporal aggregates (FMT-601 to FMT-605), the exported form of a history with its export and import (FMT-701 to FMT-705), the identity of the update-diff sidecar cache (FMT-218), the one number type tag table of every number payload (FMT-219), the reservations made before the freeze, a codec ID for Zstandard (FMT-220), an indirect-page flag for a later reference form (FMT-221), and a store feature bit and three page-extension tags for access-group encryption (FMT-222, FMT-223), the retired identifiers (FMT-224), the identifiers, feature bits and extension tags reserved for erasure, retention and ledger hashes (FMT-225), the reserved header fields (FMT-226), the head of a record page (FMT-245), the check of stored lengths (FMT-246), the last revision number (FMT-247), the answer of a read that meets an unreadable page (FMT-248), the references that carry a checksum (FMT-249), the inside of a record page and the fields of every record kind (FMT-250 to FMT-259 and FMT-292 to FMT-297), the compatibility rules after 1.0 (FMT-403), the rule that every persisted structure has one form (FMT-404), and format-relevant HOT decisions, including the runtime safety of HOT writes against page-cache eviction (FMT-304), which persists no bytes of its own but protects the HOT format decisions kept here. Commit ordering belongs to TXN; persisted JSON settings belong to CONF. Full index algorithms remain P1.

## Requirements

### FMT-101 — Resource file set

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`ResourcePaths`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`DatabasePaths`; [Superblock.java](../bundles/sirix-core/src/main/java/io/sirix/io/Superblock.java):`validate`
- **Verified by:** [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) **Planned:** FormatFileSetConformance: inspect a JSON and XML resource after creation, commit, cold reopen and backup restore.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Mapped source/tests inspected; runtime conformance was not executed for this documentation change.

A built-in persistent FILE_CHANNEL or MEMORY_MAPPED resource MUST keep its page store in `data/sirix.data`, revision directory in `data/sirix.revisions`, resource settings in `ressetting.obj`, index catalogues in `indexes/`, encryption-key material when configured in `encryption/`, update-diff sidecars in `update-operations/`, and recovery marker at `log/.commit`. The database settings file is `dbsetting.obj`. While a call runs, or after a crash until the next open, `resources/` can also hold directories with the internal names `$create-…` ([TXN-407](TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all)), `$replace-…`, `$replaced-…` ([TXN-405](TXN-transactions-durability.md#txn-405--atomic-resource-replacement)) and `$retired-…` ([TXN-616](TXN-transactions-durability.md#txn-616--directory-entry-durability)); the first of several created resources holds the record `.sirix-create-publish`, which has no effect in a resource with a public name. Settings and page files MUST identify the same resource; a zero UUID or UUID mismatch MUST fail open. IN_MEMORY has no durability guarantee and follows TXN-607 and TXN-615.

### FMT-102 — Superblock bytes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Superblock.java](../bundles/sirix-core/src/main/java/io/sirix/io/Superblock.java):`build`; [Superblock.java](../bundles/sirix-core/src/main/java/io/sirix/io/Superblock.java):`validate`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`superblockBytesArePinned`; [SuperblockSpareBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockSpareBytesTest.java); [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [FormatVersionBaselineTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatVersionBaselineTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java); [SuperblockOffsetsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockOffsetsConformanceTest.java) **Planned:** SuperblockRejectionConformance: complete wrong-role corruption coverage.
- **Evidence class:** code+test (local verification recorded under FMT-401; CI verification pending)
- **Gap/note:** The zero-revision-stride and zero-UUID acceptances were removed. Ordinary-open and repair-boundary refusals are covered on both persistent backends, including foreign root envelopes combined with damaged settings and recovery triggers; see [FMT-401](#fmt-401--10-format-baseline). Exact frozen byte vectors still need implementation. The offsets at 24 and 32 are compared since 2026-12-25 (finding S11 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze)).

Both persistent files MUST begin with the 64-byte little-endian superblock in the table below. Writers MUST zero spare bytes. Readers MUST reject short/all-zero headers unless [FMT-401](#fmt-401--10-format-baseline) authorizes recovery, and MUST reject bad magic, unknown layout version, wrong role/endian marker, nonzero spare bytes, wrong slot size, offsets at 24 and 32 other than those of the file role in the table, and checksum mismatch before any mutation of the store. A resource UUID MUST be nonzero and MUST match the settings identity whenever that identity is supplied; the revisions record stride MUST be 32. A zero stored UUID and a zero stride MUST both be rejected rather than accepted as a development-era exception.

Channel opens MAY reuse immutable file paths and look up a validated path before normalization.
The validation cache MUST still canonicalize misses, leave empty files uncached and honor
resource invalidation for all spellings of a path.

- **Verified by:** [SuperblockValidatorTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockValidatorTest.java).

### FMT-103 — Beacon placement and selection

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`PRIMARY_BEACON_OFFSET`; [AbstractReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/AbstractReader.java):`readUberPageReference`; [FileChannelReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelReader.java):`readBeaconSlot`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeUberPageReference`
- **Verified by:** [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`uberPageBytesArePinned` **Planned:** BeaconSelectionConformance: valid older PRIMARY plus newer SECONDARY, torn each slot, both invalid, and first-commit cases on both persistent backends.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** The existing reader selects PRIMARY/fallback SECONDARY. Recovery of a newer committed record with stale beacons is not implemented by that selector and needs the decided commit-point protocol.

The data file MUST reserve independent 4096-byte beacon slots at offsets 4096 (PRIMARY) and 8192 (SECONDARY); page data starts at 12288. Between valid beacon candidates, PRIMARY MUST take precedence; SECONDARY is fallback when PRIMARY is invalid, not a highest-beacon-revision election. This beacon preference MUST NOT discard a newer revision proved committed by the durable-record protocol in TXN-302/604. Both invalid MUST fail unless committed-record recovery or proven-empty bootstrap recovery establishes the outcome. Unsupported required features MUST fail access, not be hidden by fallback to an older compatible image.

### FMT-104 — Revision directory geometry

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`revisionsFileOffset`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`revisionRecordChecksum`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`decodeRevisionRecord`
- **Verified by:** [RevisionRootPageHashValidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRootPageHashValidationTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java) **Planned:** RevisionRecordGoldenTest: independent exact byte vector including tombstone, one-microsecond distinctions, corruption of each identity word and recovery round trips.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** The timestamp word now holds the signed epoch microseconds of VER-201 on every write and read path, including the tail-log ring and the tombstone encoder. No new numeric layout version is needed, because the word width and slot geometry are unchanged and a 1.0 reader refuses unsupported format versions (FMT-401). The independent exact byte vector of `RevisionRecordGoldenTest` remains planned; no existing golden pin carries a commit timestamp, so none moved with the unit.

Revision r MUST occupy the 32-byte slot at `4096 + 32*r`, including bootstrap r=0. Each slot MUST encode four little-endian 64-bit words: root-page offset, timestamp, checksum, root-image hash or prune tag. The timestamp word MUST be the signed epoch-microsecond value of VER-201; the 1.0 format defines no other timestamp unit, so the word MUST NOT be read as milliseconds. The checksum MUST cover the 24 bytes formed by offset, timestamp and hash/tag in that order. The revision number is the slot position, not a field. Zero root-image hash MUST NOT disable validation.

Cold channel cache preload MUST limit outstanding revision metadata requests to 256 revisions
per batch, using contiguous reads from revision one through the committed head. Preserve timestamps,
offsets, hashes and tombstones. A failed read MUST leave no partial preload that suppresses a retry.
Other resources' entries MUST remain intact. Always close a borrowed reader, including at revision zero.

- **Verified by:** [RevisionFilePreloadTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionFilePreloadTest.java).

### FMT-105 — Pruned records are explicit

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`decodeRevisionRecord`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`writePrunedRevisionRecord`; [FileChannelReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelReader.java):`readRevisionRootPage`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The numeric prune-tag constant is pinned by the source-backed wire registry below. No new retention policy or physical erasure guarantee is introduced.

A pruned revision MUST retain its slot and timestamp with offset `Long.MIN_VALUE` and the exact `PRUNED_REVISION_TAG` (0x5052554E45440001) from IOStorage. Checksum verification MUST precede tombstone recognition. A checksum-valid record with any other invalid address/hash combination MUST be treated as corruption, not absence or pruning. Reads of a valid tombstone MUST raise `SirixRevisionPrunedException`.

### FMT-106 — Revision-record tail log

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`REVISION_RECORD_TAIL_LOG_ENTRY_BYTES`; [FileChannelReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelReader.java):`readRevisionRootPage`
- **Verified by:** [TwoCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/TwoCrashRecoveryTest.java); [LazyRevisionRecordRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/LazyRevisionRecordRecoveryTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Field-width table is below; this is recovery of directory records, not arbitrary page self-healing.

Each beacon slot MUST reserve a 16-entry ring of 48-byte revision-record recovery entries at its tail. An entry MUST contain revision, root offset, timestamp, record checksum, root hash and XXH3-64 checksum of its 40-byte prefix, using the field widths in IOStorage and the epoch-microsecond timestamp unit of FMT-104. Repair MUST stay at or below the selected durable frontier and MUST NOT resurrect a checksum-valid tombstone or replace a checksum-valid conflicting identity.

A staged record above the selected frontier has no authority. Before publishing a reused
revision number, the writer MUST ensure that a surviving record from an abandoned attempt
cannot shadow the new identity after power loss, even without a commit marker. This rule
also applies if a buffered truncate would otherwise be lost. Failure to establish this
ordering MUST prevent publication (TXN-604, TXN-705).

### FMT-107 — Beacon frame bytes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/AbstractReader.java):`readVerifiedBeacon`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writePageReference`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`REVISION_RECORD_TAIL_LOG_SLOT_OFFSET`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`uberPageBytesArePinned`; [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [LazyRevisionRecordRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/LazyRevisionRecordRecoveryTest.java) **Planned:** BeaconFrameConformance: independent length/payload/hash byte vectors and boundary lengths adjacent to the tail-log region.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The reader currently checks the whole slot bound rather than a dedicated ring-overlap bound; writers use a tiny uber image. A recomputed-checksum oversized image needs explicit rejection coverage.

Each beacon MUST contain a little-endian u32 payload length, the uber-page payload, then an eight-byte canonical big-endian XXH3-64 checksum of that payload. Nonpositive or oversized lengths, truncated payload/trailer and checksum mismatch MUST fail validation. The tail log occupies the separately reserved last 768 bytes, not the uber payload. Writers MUST keep the payload/trailer clear of that reserved ring.

### FMT-108 — Durability profiles preserve one contract

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeUberPageReference`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`lazyRevisionRecordsEnabled`
- **Verified by:** [PreallocatedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/PreallocatedCommitTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java)
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Current profiles use the beacon barrier as acknowledgement and may stage directory/tail-log records earlier. Exact record publication and durable evidence must be reconciled with the new point; preallocation/lazy profiles cannot weaken it. Existing opt-in crash evidence does not prove this revised protocol.

Growing-file commits MUST make page data and required file-size metadata durable before the revision-record commit point (TXN-302). Preallocated commits MAY use a data-only force when allocation metadata is already durable; new allocation MUST upgrade the barrier to include metadata. Buffered/write-through beacon and lazy revision-record profiles MUST preserve the same committed outcome and MUST NOT acknowledge before the new revision record is durably recoverable as a complete N. Tail-log records MUST become durable in the revision file before their only recovery copy is evicted. All profiles MUST honor the no-fsync-retry and resource write-stop rule on uncertain durability (TXN-705).

### FMT-201 — Page envelope and fixed IDs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`readVersionAndFlagsAllowing`; [PagePersister.java](../bundles/sirix-core/src/main/java/io/sirix/page/PagePersister.java):`deserializePage`; [BinaryEncodingVersion.java](../bundles/sirix-core/src/main/java/io/sirix/BinaryEncodingVersion.java):`fromByte`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`pageKindIdsArePinned`; [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`nodeKindIdsArePinned`; [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`indexTypeIdsArePinned`; [BinaryEncodingVersionStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/BinaryEncodingVersionStrictTest.java); [StrictReferenceFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StrictReferenceFormatTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The golden byte vectors are the numeric authority. The table of FMT-300 lists the same numbers for a reader, and a test compares it with the code.

Persisted page images MUST use the registered page-kind byte followed by binary version V0 and its flags byte, then any declared extension block and the kind-specific body. Readers MUST reject unknown page kinds, versions and unsupported flags before interpreting the body. Flag `0x40` of the page kinds that are stored as fragments (1, 12 and 21) states that the checksums of the older fragments stand between the envelope and the body (FMT-249). Node-kind, page-kind and index-type IDs MUST remain the values pinned by GoldenFormatTest; enum ordinal is not a wire ID.

### FMT-202 — Page framing and checksum scope

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FileChannelReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelReader.java):`readPageImage`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`write`; [PageHasher.java](../bundles/sirix-core/src/main/java/io/sirix/io/PageHasher.java):`computeLong`; [NativePageChecksum.java](../bundles/sirix-core/src/main/java/io/sirix/io/NativePageChecksum.java):`load`, `verified`, `ChecksumCall`; [HashAlgorithm.java](../bundles/sirix-core/src/main/java/io/sirix/io/HashAlgorithm.java); [SegmentXxh3.java](../bundles/sirix-core/src/main/java/io/sirix/io/SegmentXxh3.java):`hash`
- **Verified by:** [NativePageChecksumTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/NativePageChecksumTest.java); [NativePageChecksumCompatibilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/NativePageChecksumCompatibilityTest.java); [SegmentXxh3PropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SegmentXxh3PropertyTest.java); [RevisionRootPageHashValidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRootPageHashValidationTest.java); [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java) **Planned:** FrameCorruptionConformance: negative/oversized/truncated lengths, bit flips, compressed and uncompressed images; compare FILE_CHANNEL and MEMORY_MAPPED failures.
- **Evidence class:** code+test (focused execution of the mapped checksum suites; mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** The admission, selection, lifetime and corruption assertions run without a native library. The installed-library assertions, and with them the foreign call itself, are conditional: they are skipped unless a supported host provides libxxhash, so no default lane has executed them for this baseline. Frame-corruption conformance remains planned.

Each ordinary data-page frame MUST begin with a four-byte length prefix followed by the stored page image. Readers MUST reject invalid lengths, truncated frames and enabled checksum mismatches before exposing decoded content. Page checksums MUST protect the stored representation used by the writer (which references carry one: FMT-249), independently of optional node/Merkle hashing. XXH3 checksums and page salts MUST NOT be presented as cryptographic authentication.

Readers MAY verify nonempty, direct, non-mapped FileChannel buffers
with the system's unseeded XXH3_64bits function on 64-bit Linux. The
operator must supply a trusted absolute library path through the process
property `sirix.io.xxhashLibrary`. The library MUST NOT be chosen by
resource contents or searched for in the working directory. An absent,
invalid or relative path, unavailable symbol or linker, or failed
compatibility check MUST leave the Java checksum path usable. Before
use, verify nonzero inputs against Java in every XXH3 length
class, from a single byte through the multi-stripe range.

The result MUST match Java for every byte in position through limit
exclusive, including unaligned and read-only views. Preserve the mark,
position, limit, order and content. Pass the live segment to the
synchronous call without retaining an address. Closed and wrong-thread
access must still fail. Never retry a checksum mismatch to accept a page.
Heap, empty and mapped buffers, public segment hashing and writes keep
their existing behavior. No stored bytes, cache or preparation pass may
be added. An optimized native build may preinitialize the call signature
alone under the existing downcall opt-in. The library, symbol, setting
and data belong to the running process.

### FMT-203 — Optional page extensions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`readOrRefuse`; [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`Builder`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`writeVersionAndFlags`
- **Verified by:** [PageExtensionsWriterTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageExtensionsWriterTest.java); [PageKindTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageKindTest.java):`optionalExtensionsPreserveSaltAndRecordsWhileRequiredEntriesRefuse` **Planned:** ExtensionReadConformance: all truncation positions, repeated/decreasing tags, oversized/overflowing lengths, required versus optional tags and rewritten bytes.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Mapped source/tests inspected; runtime conformance was not executed for this documentation change.

Flag 0x80 MUST introduce a length-delimited extension block immediately after the page flags: the number of its bytes as an unsigned stop-bit integer (FMT-211) and then exactly that many bytes of entries. A reader MUST refuse a length above the bytes that remain. So a block with one entry of tag `0x05` and the payload `aa bb` is `04 05 02 aa bb`. Each entry MUST encode an unsigned one-byte tag, unsigned stop-bit payload length and payload. Tags MUST be strictly ascending and unique. Unknown optional entries MUST be skipped within their declared bounds and discarded on rewrite; unknown required entries (tag bit 0x80) MUST fail. Tag bit 0x40 denotes kind-local scope. A writer MUST reject blocks exceeding its 255-byte supported write limit before changing builder state. Shared required tags `0x81` to `0x83` are reserved and stay unsupported (FMT-223), as is shared required tag `0x84` (FMT-225); the shared optional tag `0x04` is reserved, skipped by a reader and never written (FMT-225).

### FMT-204 — Store feature access matrix

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireReadable`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireWritable`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireToolCompatible`; [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`backupDatabase`
- **Verified by:** [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java):`everyUnknownBitFollowsTheAccessMatrix`; [InterruptedFirstCommitRecoveryStoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryStoreFeaturesTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Mapped unit tests prove the matrix assertions; complete open/backup/restore entry-point conformance remains to be run.

The uber page MUST publish three unsigned u32 feature words atomically with the commit beacon: incompat, readOnlyCompat and compat. Unknown incompat bits MUST reject all access; unknown readOnlyCompat bits MUST reject writes while allowing reads; unknown compat bits MAY be ignored by ordinary reads/writes but MUST reject maintenance tools that cannot preserve their semantics. Reserving a bit MUST NOT imply support. At this baseline the only known bit is readOnlyCompat bit 0, the FMT-209 conditional-write metadata; every other nonzero bit is unknown. `incompat` bit 0 is reserved and stays unsupported (FMT-222), and so are the bits FMT-225 reserves in each word. Bits 24 to 31 of each word belong to extensions (FMT-226). What a later release may do with a bit is FMT-403.

### FMT-205 — Uber feature encoding

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [UberPageFormat.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPageFormat.java):`read`; [UberPageFormat.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPageFormat.java):`write`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`union`
- **Verified by:** [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The one implemented bit is the FMT-209 readOnlyCompat bit 0 in the wire table below, emitted by the commit that first writes a last-revert entry ([LastRevertRevisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/LastRevertRevisionConformanceTest.java)). An engine that does not know the bit refusing writes is covered by the unknown-bit matrix, not by a cross-version run.

An empty feature set MUST retain the original seven-byte uber image (kind, V0, zero flags, revision count). A nonempty set MUST use flag 0x80 and required kind-local tag 0xC1 with exactly 12 little-endian payload bytes in incompat/readOnlyCompat/compat order, preceding the revision count. Malformed lengths, unordered tags, unsupported required tags and trailing bytes MUST fail. Cloning and truncation MUST preserve feature requirements; staging MUST NOT mutate a committed uber page.

### FMT-206 — Record-page salt

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java):`saltForWrite`; [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java):`nonzeroSalt`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`serializeKeyValueLeafPage`; [RecordPageSaltSource.java](../bundles/sirix-core/src/main/java/io/sirix/page/RecordPageSaltSource.java):`nextSalt`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`deterministicRecordPageSaltIsPinned`; [RecordPageSaltSourceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageSaltSourceTest.java); [RecordPageSaltAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageSaltAllocationTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Salt reduces identical page images; no uniqueness proof or adversarial tamper-resistance claim is made. CONF owns the default.

A salted record page MUST persist a nonzero 64-bit salt at offset 24 of its 32-byte slotted header. A salted node-history page (FMT-241) MUST persist it in the salt field of its header; the rest of this requirement holds for it as well. Existing nonzero salt MUST survive copy, reload and rewrite. An unsalted write MUST emit zero. Salt initialization MUST occur on writing, not reading; a random zero is mapped to one. Disabling node hashing MUST NOT remove the page-integrity checksum or salt fields.

### FMT-207 — Strict reference decoding

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`deserializeSegmentRefs`; [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`deserializeBitSet`, `deserializeReferencesPage4`; [PagePersister.java](../bundles/sirix-core/src/main/java/io/sirix/page/PagePersister.java):`deserializePage`
- **Verified by:** [ParentPageSlotsStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ParentPageSlotsStrictTest.java) (slots of a parent page); [StrictReferenceFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StrictReferenceFormatTest.java); [CompactReferenceBlockStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockStrictTest.java) (the reference block, FMT-229) **Planned:** StrictReaderFuzzTest: fixed-seed byte mutations, all prefix truncations and differential heap/segment decoders; no unbounded allocation from counts.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Mapped source/tests inspected; runtime conformance was not executed for this documentation change.

Readers MUST reject malformed persisted references, unknown reference tags, impossible counts and truncated trailers before allocating from or traversing them. A corrupt pointer MUST NOT become an empty subtree. The strict behavior MUST apply to both heap and segment input representations.

*Slots of a parent page.* A bitmap body and a full body begin with a *presence bitmap*: a signed
16-bit little-endian length in bytes, then the bytes, bit `i mod 8` of byte `i / 8` for slot `i`. A
writer stores the bytes up to the one with the highest set bit and no byte for an empty bitmap. A
reader MUST refuse a negative length, a bitmap whose last byte is zero, and a slot that the page
kind does not have (FMT-225 names the reserved one; a full body has 1,024 slots). The same rule
holds for the slot bitmaps of record pages, which have the same form. A four-slot body begins with
its number of references as one unsigned byte. A reader MUST refuse a number above 4 before it reads
a reference. Each refusal names the length, slot or number it read. An accepted bitmap or number is
therefore the one its writer emits (FMT-404).

**Acceptance criteria.** For bitmaps of 0, 1, 2 and 128 bytes require that the image the writer
emits is accepted, and that the same image with one and with several zero bytes appended to the
bitmap, and with each negative length, is refused with a message that names the length. Set slot
1,024 in a full body and require a refusal that names it. For each number from 5 to 255 require that
a four-slot body is refused with that number in the message and that no byte behind the number has
been read; require 0 to 4 to read back. Repeat for heap and segment input.

### FMT-208 — Composite formats and codecs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java); [RegionCompressionType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/RegionCompressionType.java)
- **Verified by:** [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java) and [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java) (the bytes a writer emits); the corpus itself through [FMT-405](#fmt-405--inventory-of-the-frozen-corpus) to [FMT-408](#fmt-408--the-freeze-and-the-frozen-files) **Planned:** the 1.0 archives, produced once with the command of FMT-408 when the format is frozen.
- **Evidence class:** code+test (local execution)
- **Gap/note:** The 1.0 format is not frozen yet, so no archive is checked in. Until then the same tests run on stores the current code writes, which proves the inventory, the generator and the reader, and not yet that a later release reads 1.0. The corpus replaces [LegacyPageReadersFixtureTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/LegacyPageReadersFixtureTest.java) at the freeze: its store is a member written before the release, and the settings it lacks are patched into it. Of [FormatCompatibilityFixtureTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatCompatibilityFixtureTest.java) it replaces the rule for an unchanged older store; the rules for unknown optional entries and unknown feature bits stay and then start from a member. The two golden tests stay: they pin what a writer emits and which identifiers are taken, and a corpus only shows that old bytes still read.

The repository MUST keep an immutable frozen corpus of stores created by the 1.0 release, covering every supported feature, index and persisted configuration, including JSON/XML, storage backends, versioning strategies, compression, feature/extension handling and representative revision histories. Every later release MUST read this corpus correctly, enforced in default CI; unsupported-format refusal MUST NOT substitute for reading a supported 1.0 corpus member. Corpus bytes MUST NOT be regenerated to hide a regression. Composite-page and primitive encoding pins MUST cover record/HOT pages, index containers, revision references, delta varints, roaring64 values and supported codecs; new codecs require an explicit wire ID and unsupported-reader behavior before emission.

### FMT-209 — Conditional-write resource metadata

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`publishFreshIncarnationId`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`createResourceQuiescent`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`truncateStorageToUnderCommitLock`; [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`restoreDatabase`; [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`readRevisionRootLastRevert`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`markRevertPublished`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireWritable`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`
- **Verified by:** [IncarnationIdConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/IncarnationIdConformanceTest.java); [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java) (publication failures and settings rewrites); [IncarnationIdTruncateCrashOrderTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/IncarnationIdTruncateCrashOrderTest.java); [PutResourceIncarnationIdTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutResourceIncarnationIdTest.kt); [LastRevertRevisionEntryTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LastRevertRevisionEntryTest.java); [LastRevertRevisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/LastRevertRevisionConformanceTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java):`fmt209ConditionalWriteMetadataIsTheOnlyKnownBit` **Planned:** the remaining ConditionalWriteMetadataFormatConformance clauses: backup and restore retaining the last-revert entry, an engine that does not know the feature bit refusing writes while still reading, and tokens from a prior id failing (REST-204/205, TXN-311).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented: the `incarnationId` settings member (written, validated and refused when absent or malformed, never defaulted), the draws at creation and recreation, truncate (published by an atomic, forced settings replace before the beacons are downgraded), whole-resource replacement (removal plus creation) and restore (every restored resource, hidden `$derived` resources included, before the verification open), the revision-root last-revert entry with its carry-forward in the clone constructor, and readOnlyCompat bit 0, which a commit sets when its root carries the entry. Crash recovery of an unacknowledged commit truncates through the io layer and deliberately draws no id: it removes nothing a token could have named. The conditional-write token that consumes both fields (REST-204/205, TXN-311, JAPI-111, CONF-109) is implemented; what each of those requirements still records as planned stays with it. The split placement below is a development best-practice choice: the incarnation id changes only at resource creation, truncate, whole-resource replacement and backup restore, so paying revision-root bytes for it on every commit would be waste. The settings replace that publishes a new id is durable on return on every platform through TXN-616 (`DurableFiles`).

A resource MUST persist two pieces of conditional-write metadata (TXN-311): its incarnation id, identifying the resource incarnation and timeline the revision numbers belong to, and its last-revert revision, the revision number of the most recent commit that published a revert, 0 when none.

Publication failure before the settings rename MUST leave the persisted and live incarnation ids unchanged; after the rename, the live configuration MUST adopt the installed id even if the directory barrier or its channel close fails, and the failure MUST still propagate before destructive work proceeds. Ordinary settings rewrites MUST preserve that installed id and the configuration being serialized MUST adopt it, including when a separate configuration published it. A nonempty existing settings document MUST be validated before rewriting; missing or malformed incarnation ids MUST be refused without changing the document. Only initial serialization into an absent or empty settings file uses the creation draw.

The last-revert revision MUST be published atomically with the commit that changes it and MUST be carried forward unchanged by every later revision root, so reading it at the head costs no additional page read. It MUST be encoded as the optional kind-local revision-root page-extension entry defined in the wire table below, under FMT-203 framing, and MUST be omitted entirely by a resource that has never reverted, keeping its revision-root images unchanged; absence MUST read as 0. A store that carries the entry MUST set the named `readOnlyCompat` feature bit in the wire table, so an engine that does not know the field may still read the store but MUST NOT write it: FMT-203 requires unknown optional entries to be skipped and discarded on rewrite, which would silently drop the evidence TXN-311 depends on. A maintenance tool that rewrites revision roots MUST preserve the value or refuse (FMT-204).

The incarnation id MUST be an independent uniform unsigned 64-bit value drawn from a cryptographically secure RNG and persisted in the resource settings as `incarnationId` (CONF-102), rather than per revision. A fresh draw MUST occur at resource creation (including recreation after resource or database deletion), truncate (TXN-404), whole-resource replacement (TXN-405, through REST-210 or the query replace functions), and backup restore (TXN-613/614). Restore MUST regenerate the id for each restored resource before exposing it, while preserving copied history, last-revert metadata and derived state. Update-diff cache maintenance across these transitions is specified by [FMT-218](#fmt-218--update-diff-sidecar-identity); these rebuildable caches are not part of the copied history this clause preserves. Truncate MUST durably publish the new id before removing data (TXN-404). Ordinary commits, reopen and settings rewrites MUST preserve the id. No database-level counter or global allocator state is required. For any particular old token, a new draw reproduces its incarnation id with probability 2^-64; recreating or restoring a resource can therefore reproduce that old token only with this probability bound, rather than a guarantee of absolute uniqueness. Every 1.0 resource MUST contain the member; absence MUST NOT default to a reusable sentinel identity.

### FMT-210 — HOT leaf envelope

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`deserializeHOTLeaf`, `serializeHOTLeaf`
- **Verified by:** [HOTLeafLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafLayoutConformanceTest.java); [HOTLeafStoreLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLeafStoreLifecycleTest.java); [LegacyEnvelopeImagesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LegacyEnvelopeImagesTest.java) **Planned:** the store of mixed history over compressing pipelines and the other storage backends.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Replaces the page-local body modes of the first draft (superseded wording in [RETIRED.md](RETIRED.md#superseded-wording-ids-retained)). A leaf has one layout; the forms of its two sections are owned by FMT-233 to FMT-235.

A HOT leaf image MUST start with `[kind=0x0c][V0=0x00][flags:u8]`.
Only the following flag bits are assigned.

| Flag | Meaning |
|---|---|
| `0x01` | The complete side-reference map follows the sections (FMT-211). |
| `0x40` | The checksums of the older fragments follow the envelope (FMT-249). |
| `0x80` | Standard page extensions immediately follow the flags (FMT-203). |

Every other flag bit is unassigned and MUST fail at the FMT-201 envelope. That includes `0x04`
and `0x08`, which earlier drafts used for a slot directory and a body-mode byte.
Kind 12 MUST NOT carry a kind-local codec. The configured resource byte pipeline (CONF) applies to
the whole stored image, and readers MUST reverse it before they interpret the envelope. A later
outer codec takes a flag bit and wraps everything behind the envelope; the sections do not change
for it. The layout MUST use no store-feature negotiation or feature bit (FMT-204, FMT-205,
CONF-107). Store identity and beta refusal still follow FMT-401. Stored-image framing and
checksums follow FMT-202.

**Acceptance criteria.** Pin the golden images of FMT-211. Reopen a store whose history mixes
complete and sparse leaves of every index kind and compare point reads, ordered ranges and
historical reconstruction against independently recorded keys and values, under all four versioning
strategies and with identity and compressing resource pipelines. Read an image with and without a
standard extension. Reject each unassigned flag bit.

### FMT-211 — HOT leaf framing

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`deserializeHOTLeaf`, `serializeHOTLeaf`; [HOTLeafBody.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBody.java):`read`
- **Verified by:** [HOTLeafDecodeBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafDecodeBoundsTest.java); [HOTLeafPageRoutingIndexWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPageRoutingIndexWorkTest.java); [HOTLeafLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafLayoutConformanceTest.java); [HOTLeafEnvelopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafEnvelopeTest.java); [HOTLeafPageNativeWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafPageNativeWireTest.java); [HOTCompactFragmentReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/HOTCompactFragmentReadTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Replaces the u16 slot directory and the length-prefixed slots of the first draft (superseded wording in [RETIRED.md](RETIRED.md#superseded-wording-ids-retained)).

After the envelope a leaf holds, in this order:

| Field | Width | Rule |
|---|---|---|
| page key | stop-bit u64 | not negative as i64 |
| revision | i32 LE | |
| index kind | u8 | an assigned index ID |
| prefix length | u16 LE | |
| prefix | prefix length | the bytes every key of the leaf starts with |
| entry-count word | u32 LE | low 31 bits: `n`, 0 to 512; high bit: complete dump |
| forms | u8 | FMT-233; absent when `n = 0` |
| key section | self-delimiting | FMT-234; absent when `n = 0` |
| value section | self-delimiting | FMT-235; absent when `n = 0` |
| side-reference map | see below | present exactly when flag `0x01` is set |

A stop-bit integer uses seven payload bits per byte, least significant group first. Bit 7 is set
when another byte follows. A stop-bit u32 MUST terminate within five bytes and a stop-bit u64
within ten. Readers MUST reject overflow and unterminated fields.

When the high bit of the entry-count word is set, the fragment contains every leaf entry at that
revision. Reconstruction MUST stop merging older fragments at that complete dump (VER-301). A
sparse fragment MAY set this bit if it already contains every entry.

The side-reference map is a stop-bit u32 count of at most `512 × 65536`, followed by that many
pairs of i64 LE composite key and i64 LE persisted page offset. Writers MUST emit strictly
ascending signed composite keys. Readers MUST reject duplicate or nonascending composite keys and
negative page offsets. Each fragment carries the entire current map, including a sparse fragment. A
clear flag represents an empty map. Reconstruction MUST preserve this meaning under VER-301.

Readers MUST bound every field, section and trailer against the frame before allocating for it.
Bytes after the last defined section MUST be rejected. The *ordinary size* of a leaf is the sum of
`4 + suffix length + ordinary value length` over its entries. It MUST be at most 65,536, the
capacity of the ordinary slots. A reader MUST check it before it copies a leaf into ordinary slots.

**Acceptance criteria.** These images omit only the FMT-202 outer framing. All use page key 7 and
revision 3. The first two are PROJECTION leaves with an empty prefix; the second holds
`(07, 2a)` and `(09, 33)`. The third is a complete CAS leaf with prefix `aa` and the entries
`(aa01, {5})`, `(aa0100, {5, 300})`, `(aa02, tombstone)` and `(aa03, ff 01)`.

```text
empty       0c 00 00 07 03 00 00 00 0a 00 00 00 00 00 00
projection  0c 00 00 07 03 00 00 00 0a 00 00 02 00 00 00 01
            01 01 0e 01 23
            01 00 02 00 2a 33
postings    0c 00 00 07 03 00 00 00 06 01 00 aa 04 00 00 80 11
            01 02 03 00 00 00 02 e5
            00 03 00 05 00 09 01 00 fd 00 00 9c 04 03 00 02 00 ff 01
```

Reject every truncation of each image and one appended byte. Reject a count above 512, a forms byte
behind an empty leaf, and a leaf whose ordinary size is above the capacity when it is copied. Verify
that a complete dump ends fragment merging and an empty current side map replaces an older nonempty
map. Reject negative offsets, duplicate or descending trailer keys, and truncated, oversized or
unterminated stop-bit fields.

### FMT-216 — Projection overflow envelope and codecs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`OVERFLOWPAGE`; [ZeroRunByteCodec.java](../bundles/sirix-core/src/main/java/io/sirix/page/ZeroRunByteCodec.java); [ByteRunCodec.java](../bundles/sirix-core/src/main/java/io/sirix/page/ByteRunCodec.java); [SirixLZ77Codec.java](../bundles/sirix-core/src/main/java/io/sirix/page/SirixLZ77Codec.java)
- **Verified by:** [ProjectionOverflowEncodingTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ProjectionOverflowEncodingTest.java); [ByteRunCodecTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ByteRunCodecTest.java); [ZeroRunByteCodecTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ZeroRunByteCodecTest.java); [PageKindOverflowFrameBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageKindOverflowFrameBoundsTest.java) (both verification routes); [HOTLeafRefusalAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafRefusalAllocationTest.java) (refusal allocation); [OverflowPayloadDecodeWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/OverflowPayloadDecodeWorkBudgetTest.java) (token scans within and beyond the fixed decode scratch). **Planned:** ProjectionOverflowFormatConformance for every codec and raw/compressed projection and ordinary frame.
- **Evidence class:** code+test (source inspection of envelope and selected length checks)
- **Gap/note:** Local fixtures attest to the envelope and length checks, the three accept-fixtures of the acceptance criteria and the enumerated rejections, including after decode-scratch reuse. Every codec now bounds literal, extension and repeat spans by the declared stored length and refuses byte-run counts below two, zero repeat bytes in nonzero repeat runs and the unassigned opcode; the run codecs additionally require exact frame consumption, which the LZ77 grammar does not admit because its trailing literal-only token may go unread. Before reserving a destination, the shared overflow reader corroborates the codec size against the outer decoded length. A payload declaring at most 65,472 bytes is then verified by its bounded decode: it decodes into a fixed 64 KiB landing borrowed from the allocator, whose size no stored length chooses, and the payload array is allocated only after the decode has produced exactly the declared length. A larger payload has its stored token stream scanned first, without allocating or writing output. This scan skips literal bytes, validates literal and extension spans, run counts and repeat bytes, and LZ77 match lengths and distances against output validated so far; it requires the produced length to equal the declared length. The scan ran ahead of every decode until the 2026-12-02 native+PGO gate: walking a valid frame twice cost the short cold reads 2 to 11 %. LZ77 overflow frames take a bounds-checked native entry point whose input checks are compiled into the same loop as the trusted one, so stored bytes never reach an unbounded input loop and a valid frame keeps native decode speed; the Java decoder gives the same refusals where the bundled library is absent. The bounded decoders retain their own checks after the pre-allocation token scan. The full rejection matrix still needs default-lane evidence.

Kind 9 MUST start with `[kind=0x09][V0=0x00][flags:u8]`.
Flag `0x01` selects an outer codec. Flag `0x02` marks a typed
projection payload. These two flags are independent. Flag
`0x80` follows FMT-203. All other flag bits MUST fail at the
FMT-201 envelope. After any extensions, the body MUST start with
a nonnegative i32 LE decoded length. With `0x01` clear, the
writer MUST append exactly that many payload bytes. With the
compression flag set, the writer MUST append
`[storedLength:i32 LE][codec:u8][stored bytes]`. The stored length
MUST be positive and within the remaining frame. For compressed
projection frames it MUST equal the remaining frame length.

| Codec ID | Codec and initial frame marker |
|---|---|
| `0` | Zero-run (`ff`) |
| `2` | Byte-run (`fe`) |
| `3` | Sirix LZ77 (`fd`) |

The codec assignments are local to kind 9. Readers MUST reject
ID `1` and IDs `4..255` at the kind-9 codec header. Record-body
codec IDs and resource compression settings are separate registries.
ID `5` is reserved for Zstandard in kind 9 and in the record-body fields (FMT-220).
The codec frame MUST start with its marker and a stop-bit u32
decoded size using the bit order in FMT-211. For the run codecs, opcodes
`00..7f` MUST encode a literal run of opcode plus one bytes.
The remaining opcodes MUST follow this table.

| Codec | Opcode | Meaning |
|---|---|---|
| Zero-run | `80..fe` | Opcode minus `80` plus two zero bytes. |
| Zero-run | `ff` | Stop-bit zero count, two or more. |
| Byte-run | `80..bf` | Opcode minus `80` plus two zero bytes. |
| Byte-run | `c0..fc` | Opcode minus `c0` plus two copies of the following nonzero byte. |
| Byte-run | `fd` | Stop-bit zero count, two or more. |
| Byte-run | `fe` | Stop-bit repeat count, two or more, followed by the nonzero byte. |
| Byte-run | `ff` | Unassigned. |

Readers MUST reject Byte-run long counts below two and zero
repeat bytes in nonzero repeat runs. An LZ77 token MUST use its
upper nibble for the literal length and, when a match follows,
its lower nibble for the match length minus four. A nibble
of 15 extends its length using successive bytes summed until a
byte below 255, included in that sum. The literal length
extension, when present, precedes the literal bytes. When
decoded bytes are still needed after the literals, a u16 LE
distance precedes any match length extension. The distance
MUST be positive and refer into previously decoded bytes. A
match copies from that distance behind the current output
position and MAY overlap the bytes it is producing. Decoding
MUST produce exactly the declared number of decoded bytes.
A Sirix LZ77 frame ends with a token without a match. When a
match produces the last decoded bytes, a writer MUST therefore
append the empty token `00`. A reader MUST accept a frame with
this token and one without it, which ends with the match, and
MUST ignore the lower nibble of a last token without a match.

Readers MUST reject a truncated or invalid outer length before
allocating for decoding. On compressed frames, the codec size
MUST equal the outer decoded length. The reader MUST validate
both lengths and their agreement before allocating decoded bytes.
Before reserving a destination based on the decoded length,
the reader MUST verify that the token stream within the stored
region can produce that exact length. A reader MAY instead
grow storage as it validates tokens, bounded by the output
validated so far. A reader MAY also verify by decoding, with
every bound of this requirement enforced, into scratch storage
whose size no stored length determines. It MUST then reserve
the payload destination only after that decode has produced
exactly the declared length, and a declared length that does
not fit the scratch MUST be verified in one of the first two
ways. In every case the reader MUST enforce any limit specified
by the owning payload format, and MUST reject malformed or
truncated tokens and decoded-length mismatches before exposing
payload bytes.

**Acceptance criteria.** Pin the kind-9 envelope and decoding
with independently supplied payload bytes. The following are
projection-typed page images with no standard extension.

```text
raw          09 00 02 04 00 00 00 01 02 03 04
zero-run     09 00 03 40 00 00 00 03 00 00 00 00 ff 40 be
byte-run     09 00 03 40 00 00 00 05 00 00 00 02 fe 40 fe 40 2a
Sirix LZ77  09 00 03 40 00 00 00 07 00 00 00 03 fd 40 1f 2a 01 00 2c
```

The last image has no end token, which a reader accepts. A 1.0 writer
makes it one byte longer: stored length `08` and `00` behind `2c`.

The zero-run fixture produces 64 zero bytes. The other encoded
fixtures produce 64 copies of `2a`. Exercise the ordinary
flag combinations and reopen with writer compression disabled.
Reject unknown flags or codecs, disagreement between codec and
outer lengths, invalid repeat bytes or counts, malformed or
truncated tokens, and extra bytes beyond the stored length of a
compressed projection frame. Check the same malformed spans
with heap and segment inputs, including after scratch reuse.
Allocation evidence checks that an impossible decoded size is
rejected without reserving a destination of the declared size.
A reader that verifies in more than one way MUST meet every
criterion above in each of them, with the same accepted and
rejected token forms. Work evidence checks that a valid frame
verified by its decode is walked once: no token scan precedes
that decode, and a frame beyond the scratch is scanned.

### FMT-217 — HOT and projection writer conformance

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTLeafBodyWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBodyWriter.java):`prepare`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`serializeHOTLeaf`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`keepsProjectionOverflowCodec`
- **Verified by:** [ProjectionOverflowEncodingTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ProjectionOverflowEncodingTest.java); [ProjectionSortedFullImagePackingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionSortedFullImagePackingTest.java); [HOTLeafWriterConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafWriterConformanceTest.java); [HOTLeafSectionsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafSectionsPropertyTest.java); [HOTLeafEnvelopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafEnvelopeTest.java) **Planned:** paired latency and equivalent-workload size gates.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The 2026-11-30 native+PGO gate rejected an earlier packed leaf writer, whose leaves were expanded when they entered the leaf cache. FMT-236 forbids that expansion. No timing exists for the present layout; a paired measurement on a quiet machine is required before merge. [hot-leaf-timing.sh](../bundles/sirix-benchmarks/scripts/hot-leaf-timing.sh) prepares it, and [what costs more than on main](../docs/HOT_LEAF_SECTIONS.md#what-costs-more-than-on-main) lists the counted work. Projection outer compression inherits the existing default-on overflow setting. Its reads-first evidence is pending, including the scored leaf run, native-image allocation checks and comparison store measurements.

A writer MUST emit only frames valid under FMT-210, FMT-211 and FMT-216, FMT-233 to FMT-235.

**Leaf writer.** The writer encodes a leaf once, from its ordinary slots, when the page is written.
A complete image holds all entries, a sparse one the entries changed since the leaf was copied. The
sections hold live entries only; retired bytes of the slot region are not written. The writer MUST
choose the key form by this rule and no other: bit columns when every suffix of the emitted entries
is at most 64 bytes long and the section is not larger than with suffix bytes, else suffix bytes.
The choice is made per frame from the emitted entries. No setting, property or index kind changes
it. Equal entries therefore give equal bytes. Before it writes, the writer MUST check every
selected source slot against the used slot region and refuse a leaf whose keys are not strictly
ascending. It MUST leave the source leaf unchanged: its offsets, dirty marks and ownership. It
allocates nothing that grows with the number of leaves written.

For projection kind 9, consider outer compression after producing
the typed payload. This change's eligibility rule is an inclusive
20% saving after counting five bytes for stored length and codec ID.
The size comparison is `5 × (storedLength + 5) ≤ 4 × encodedLength`
using wide arithmetic. Apply the rule to the projection writer,
with the reads-first evidence below. Ordinary overflow keeps its
own selection policy. Readers accept valid frames regardless of
writer policy.

**Acceptance criteria.** Persist leaves of every index kind, full and sparse. For each compare the
section sizes with both key forms computed by hand and require the smaller one, bit columns at
equality. Cover suffixes of 64 and 65 bytes, one entry, equal and unequal key lengths. Write one
leaf twice, once after deletes and updates moved its slots, and require equal bytes. Refuse a source
slot that ends beyond the used region and keys out of order. With encoded length 100, stored lengths
74 and 75 pass the projection policy's size comparison and 76 fails. Mutation-test encoding and
decoding and disposition each survivor under CONV-103. Record the
[read, allocation and size evidence](../docs/VERIFICATION.md#hot-leaf-encoding-release-acceptance)
before the change is merged.

### FMT-218 — Update-diff sidecar identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`read`; [DiffHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffHandler.kt):`readValidPublicDiffFile`; [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`removeAbove`; [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java):`finish`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`truncateStorageToUnderCommitLock`; [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`drawRestoredIncarnationIds`
- **Verified by:** [JsonDiffSidecarIdentityTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarIdentityTest.java); [JsonDiffSidecarIdentityWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonDiffSidecarIdentityWorkBudgetTest.java); [JsonAsyncCommitSidecarTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonAsyncCommitSidecarTest.java); [JsonDiffSidecarRemovalTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarRemovalTest.java); [JsonBulkLoadSidecarTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonBulkLoadSidecarTest.java) (what a bulk import enters); [JsonDiffSidecarPublicationTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarPublicationTest.java); [JsonDiffSidecarReadValidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarReadValidationTest.java); [DiffCacheIdentityHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/DiffCacheIdentityHttpTest.kt); [IncarnationIdTruncateCrashOrderTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/IncarnationIdTruncateCrashOrderTest.java) **Planned:** SidecarIdentityConformance: the same matrix over XML resources and the query diff route.
- **Evidence class:** code+test (focused execution of the mapped suites)
- **Gap/note:** Added for the stale-sidecar defect found on 26 November 2026: truncate left the sidecars above the new frontier in place, their file name identified only `(resource, old revision, new revision)`, and a reissued revision whose commit published no sidecar of its own was therefore served the destroyed timeline's diff. The identity checks, both cache forms, removals and retained-pair restamps are implemented; focused core and offline REST regressions pass; the full conformance matrices remain planned. A sidecar of a restored resource is removed by the restore rather than refused per read, so core reads recompute diffs for copied history; REST repopulates its enriched cache on the first miss. Repopulating core sidecars for copied history is not specified. XML resources store no sidecars today (`storeDiffs` drives the JSON writer only), and the query diff route is covered only through the core reader it shares. Decided by the maintainer on 2026-12-06: a sidecar fragment that carries `data` is refused like a foreign one, rather than accepted with its data stripped; the refusal is not yet implemented.

The update-diff sidecar `update-operations/diffFromRev<old>toRev<new>.json` is a rebuildable cache of one revision pair's update operations and not authoritative history (TXN-616). It logs what the transaction did; a flat diff served from it serves the net effect of that log ([JAPI-306](JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)). Its name identifies a revision pair of a resource, and truncate reissues revision numbers over different content (TXN-404, VER-101), so the name cannot establish which content the sidecar describes.

The REST-owned `diffFromRev<old>toRev<new>-enriched.json` cache is subject to the same incarnation identity and lifecycle rules. It persists `incarnation-id` without the three integrity members defined in the [sidecar envelope](../docs/DISK_FORMAT.md#json-revision-diff-sidecars). Both REST response representations MUST omit `incarnation-id` and the three internal integrity members; enriched cache reads MUST continue to reject the three integrity members.

A sidecar MUST carry, beside `resource`, `old-revision` and `new-revision`, the member `incarnation-id`: the [CONF-102 encoding](CONF-configuration.md#conf-102--resource-settings-schema) of the resource incarnation whose revision pair it describes. A newly published sidecar uses the resource's live FMT-209 incarnation id; retained pairs migrate only through the restamping rule below. A reader MUST refuse a sidecar whose `incarnation-id` is absent, is not that encoding, or differs from the resource's current incarnation id, and MUST serve the computed diff of that revision pair instead. That refusal MUST NOT fail the request and MUST NOT depend on the sidecar's payload being damaged. No reader may accept the resource name and the two revision numbers alone as proof of identity. A reader MUST also refuse a sidecar in which an inserted or replacing entry of type `jsonFragment` carries `data`, and serve the computed diff instead: the writer never records a fragment's content, which a reader that needs it serializes from the new revision. The REST-owned enriched cache below is not a sidecar in this sense; its fragments carry their data. A sidecar written without the member is refused and recomputed, which is the ordinary cache-miss path; no compatibility reader is defined for one (FMT-401).

A sidecar MUST hold every change of its commit, whichever way the change was made. A way of writing that does not enter its changes one by one, such as a bulk import, MUST enter what it has built as the insertion of each new root, or the commit MUST publish no sidecar, so that the diff is computed. A sidecar without an operation therefore says that the commit changed no document node. The first content of a resource has no earlier revision to differ from and gets no sidecar.

Publishing a fresh incarnation id for a resource directory that already holds sidecars MUST drop those the ending incarnation owns: truncate to r MUST remove every sidecar whose new revision is greater than r (TXN-404), and a backup restore MUST remove every sidecar of each restored resource (TXN-613, TXN-614). These rules apply to both file forms, leaving other names, including temporary files, untouched. Maintenance is per resource and never touches a sibling resource. Truncate MUST atomically restamp each retained pair at or below the frontier from the ending incarnation to the fresh incarnation; it MUST NOT restamp a file with absent, malformed or foreign identity. A reader sees either the complete restamp or a refused file, never a partial rewrite. Neither removal nor restamping needs a directory barrier and neither may fail the operation that performs it, including on directory-open, directory-iteration or individual-file I/O failures (TXN-616): a sidecar that survives a crash between the frontier publication and its removal is refused by the identity check above, so the removal is a cache invalidation and the identity check is the correctness guarantee.

Diff admission and final result validation/publication MUST be coordinated with the whole truncate transition. Publishing the fresh id happens before data removal, so that id alone does not prove that the new frontier is installed. No diff may capture an incarnation during that intermediate state. Cache cleanup/restamping MUST run after installing the retained frontier and invalidating this resource's cached pages. A result computed across an incarnation change MUST NOT be published or served: recompute once against the completed current incarnation, or fail if the pair is no longer retained. Both representations, cache hits, filtered and computed results, and shared in-flight results follow this rule. Enriched-cache stamping MUST stream the internal member into the persisted document or use the producer's existing tree; it MUST NOT parse the completed public response into a second operation tree.

**Acceptance criteria.** Serve the diff of a revision pair whose sidecar carries the live incarnation id and observe the sidecar's own operations. Truncate to r and reissue the removed revision numbers with commits that publish no sidecar, then observe the computed diff of the new timeline for every reissued pair, and the pairs at or below r still served from their sidecars. Restore the removed sidecar file byte for byte and observe the same computed diff, with the refusal counted and the request still answered. Corrupt only the `incarnation-id` member, by absence, wrong length, upper-case digits, a non-string type and a different id, and observe a refusal in each case. Repeat the truncate/reissue sequence through REST with `include-data=true`, including a byte-for-byte surviving enriched cache; observe the new timeline and no internal fields. Observe both cache forms removed on restore and above a truncate frontier, both retained forms restamped, retained sidecar operations served with one cache read and no identity refusal, and a foreign retained file left refused. Inject directory iteration failure after opening and observe the caller still succeeds. Deterministically change the incarnation after computing an old enriched diff but before publication; observe recomputation, no destroyed operations served or persisted, and failure when the pair no longer exists. At the physical truncate boundary, observe admission excluded and caches still awaiting final cleanup. Observe that a sibling resource's sidecars and the truncated resource's retained pairs survive a truncate.

### FMT-219 — Number type tags

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NumberTypeTag.java](../bundles/sirix-core/src/main/java/io/sirix/node/NumberTypeTag.java); [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`serializeNumber`, `deserializeNumber`; [NumberNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/NumberNode.java):`writeNewRecord`, `deserializeNumberFromSegment`, `readPrimitiveNumber`; [ObjectNamedNumberNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/ObjectNamedNumberNode.java):`writeNewRecord`, `getValue`, `readPayloadFromPage`, `readPrimitiveNumber`, `computeHash`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`getFusedObjectNamedNumberValueLongFromSlot`, `getFusedObjectNamedNumberValueDoubleFromSlot`, `getFusedObjectNamedNumberValueDecimalFromSlot`, `isFusedObjectNamedNumberDecimalSlot`, `isFusedObjectNamedNumberOverflowDescriptor`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java) (value elision); [ElisionDeriver.java](../bundles/sirix-core/src/main/java/io/sirix/page/ElisionDeriver.java):`deriveTypeAndWidth`; [ColumnarPageExtractor.java](../bundles/sirix-core/src/main/java/io/sirix/page/ColumnarPageExtractor.java):`extractNumbersFromPage`
- **Verified by:** [NumberTypeTagConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/NumberTypeTagConformanceTest.java); [ColumnarPageExtractorTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ColumnarPageExtractorTest.java):`numberValueRecordsDecodeWithTheOneTagTable`, `numberTagOutsideTheTableIsRefusedNamingIt`, `overflowDescriptorIsANullFusedRowAndOtherUnknownTagsAreRefused`; [DerivedElisionSectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/DerivedElisionSectionTest.java) (the Integer and Long tags that value elision persists and restores, and the stored `Long.MIN_VALUE` slot it never elides); [NumberNodePrimitiveReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/json/NumberNodePrimitiveReadTest.java) (the `NUMBER_VALUE` primitive read in every representation); [NumberNodePrimitiveWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/json/NumberNodePrimitiveWireTest.java), [ObjectNamedNumberPrimitiveWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/json/ObjectNamedNumberPrimitiveWireTest.java) (each kind's primitive `int` and `long` writer byte-identical to its boxed writer at the type boundaries, and leaking no prior value or length into a reused frame). Written ahead of descendant-count step 2 and disabled until it lands in [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): the `NUMBER_VALUE` and `OBJECT_NAMED_NUMBER` codec and heap images of [DescendantCountGoldenImages.java](../bundles/sirix-core/src/test/java/io/sirix/format/DescendantCountGoldenImages.java), whose every caller is skipped today, so they pin the tag of a golden image only once step 2 enables the FMT-501 tests. **Planned:** that step enables them.
- **Evidence class:** code+test (focused execution of the six enabled suites; the golden images are mapped but disabled)
- **Gap/note:** Decided by the maintainer on 2026-12-06, before the format freeze. Until then the slotted-heap image of `NUMBER_VALUE` numbered the types with a second table (Integer 0, Long 1, Float 2, Double 3, BigDecimal 4, BigInteger 5), while the record codec, the fused `OBJECT_NAMED_NUMBER` image and every page-level number reader used the table below. That second table is retired; under FMT-401 no reader exists for images written with it. The same image also laid out the `BigInteger` and `BigDecimal` bodies differently (a zigzag length, and the scale before the unscaled value); the maintainer decided the same day to make them the codec's bodies, so every number payload is one format. Noted, not required here: the columnar extractor's only caller, `ColumnarScanAxis` under `VectorizedPipelineExpr`, copies the extractor's `double` column into its batch and compares it against the predicate constant for integral predicates too, so a stored `Long` above 2^53 would decide such a predicate on the widened value rather than on the stored one. Both vectorized stages are commented out in `SirixOptimizer`, so no default query reaches that path; enabling it over `Long` columns that reach beyond 2^53 needs an exact integral column first.

A number payload is the bytes that carry one JSON number of a record: the value of a
`NUMBER_VALUE` record and the number of an `OBJECT_NAMED_NUMBER` record. Every number payload MUST
begin with exactly one tag byte that names the payload's number type, and that byte MUST come from
the table below. The same table MUST be used by every encoding of every record kind that carries a
number payload: the record codec in `NodeKind`, the slotted-heap image of each kind, and every
reader that decodes a number payload from either one, including the page-level region builders,
value elision and the columnar extractor. No second numbering of these types may exist anywhere in
a persisted image.

| Tag | Number type | Body: the bytes after the tag |
|---|---|---|
| 0 | `Double` | 8 bytes: the raw IEEE 754 binary64 bits, little-endian (NaN payloads and negative zero preserved) |
| 1 | `Float` | 4 bytes: the raw IEEE 754 binary32 bits, little-endian |
| 2 | `Integer` | the zigzag form `(n << 1) ^ (n >> 31)`, read as an unsigned 32-bit value, as an unsigned varint |
| 3 | `Long` | the zigzag form `(n << 1) ^ (n >> 63)`, read as an unsigned 64-bit value, as an unsigned varint |
| 4 | `BigInteger` | the byte count of the minimal big-endian two's-complement form (`BigInteger.toByteArray()`, at least one byte) as an unsigned varint, then those bytes |
| 5 | `BigDecimal` | a `BigInteger` body of the unscaled value, then the scale as an `Integer` body |
| 0x7F | none: overflow descriptor | nothing; the number is stored in the record's same-key overflow page |

An unsigned varint stores 7 bits per byte, least significant group first, with the high bit of
every byte but the last set, and uses the fewest bytes that hold the value.

The value 0x7F is not a number type. It is legal only in the slotted-heap image of
`OBJECT_NAMED_NUMBER`, where it says that the record's number lives in the same-key overflow page;
no number type may ever be assigned to it.

A writer MUST choose the tag from the Java type of the value it stores and MUST NOT write any other
tag value. A decoder that materializes the number — the record codec's decoder, the `NUMBER_VALUE`
heap decoder and the fused record's value read — MUST refuse a payload whose tag names none of the
six number types, with an error that names the tag, rather than decoding it as some other type
(FMT-207). None of them may materialize 0x7F as a number either: only the overflow resolution of
`OBJECT_NAMED_NUMBER` interprets that byte, so a materializing decoder that meets it inline MUST
fail rather than return a value. The record codec's decoder and the `NUMBER_VALUE` heap decoder
refuse it as the out-of-table tag it is there; the fused record's value read refuses it as a
descriptor bound inline instead of resolved through its overflow page. A page-local scan that emits
one row per record of a page — the columnar extractor is the only such reader here — MUST instead
report 0x7F as a null row, because the number lives in the same-key overflow page that the scan does
not read, and MUST still refuse every other tag outside the table. A reader free to decline a slot
rather than emit a row for it, such as the page's slot readers, instead declines 0x7F together with
every type it does not serve.

A reader that decodes only some of the types, such as the integral or double number columns, MUST
recognize them by these tag values and leave the other types to the full decoder. It returns the
values of the types it serves in its own output domain, which need not hold every stored value
exactly. The two readers whose domain is `double` show both ends of that: the page's double column
carries only values with an exact double image, declining every other type and every inexact
decimal; the columnar extractor also serves `Integer` and `Long`, widening them with Java's
long-to-double conversion, so a `Long` above 2^53 comes back rounded.

A partial reader also declines values its own domain could hold, which is always safe because the
record path still answers the value. The page's double column turns a `BigDecimal` away when its
unscaled two's-complement form needs more than twelve bytes, before it tests exactness, so a decimal
as wide as 2^100 written with a fractional digit stays out although its double image is exact. The
exact-decimal column turns away an unscaled value wider than a `long` or a scale outside its
supported range, which is what keeps that same decimal out of a page's number region, since both
region builders route a slot by its stored type and send every decimal to that column. The integral
column answers `Long.MIN_VALUE` both for a type it does not serve and for a stored `Long` of that
value, so such a slot joins no column and value elision never elides it.

The table is frozen at 1.0: no value may be renumbered or reused, and a later number type needs an
unassigned tag together with the FMT-204 feature rules.

The body after each tag MUST be the bytes the table defines, and those bytes MUST be identical in
the record codec and in the slotted-heap image of every record kind: a number payload is one byte
sequence, whichever encoding carries it.

**Acceptance criteria.** For each of the six types, with ordinary and edge values (zero, the
minimum and maximum of `Integer` and `Long`, negative zero, NaN and the infinities for `Float` and
`Double`, a `BigInteger` and a `BigDecimal` wider than 64 bits, a negative scale), write the value
with the record codec and into the slotted-heap images of `NUMBER_VALUE` and `OBJECT_NAMED_NUMBER`,
through both the boxed and the primitive `int` and `long` writers. The tag byte of each payload equals the
table, written by hand in the test and not read from the encoder under test, and each payload decodes
back to an equal value of the same Java type. The whole payload is the same bytes in all three
encodings and ends the heap record. Hand-worked byte vectors match all three encodings for every
type. They cover negative and zero values of each type, `Integer` and `Long` at their minimum and
maximum, a `BigInteger` whose length needs a two-byte varint, a `BigDecimal` with the scale at
`Integer.MIN_VALUE` and at `Integer.MAX_VALUE`, a negative scale, and an unscaled value of 64 and
of 1,024 bits. A payload with tag 6, 0x7F or 255 is refused by the
record codec's decoder and by the `NUMBER_VALUE` heap decoder, naming the tag; the fused record's
value read refuses tag 6, 128 and 255 naming the tag too, and refuses 0x7F as a descriptor bound
inline instead of resolved through its overflow page. Every partial
reader agrees with the full decoder for every type: it returns the values of the types it serves,
in its own output domain, and declines the others. These readers are the `NUMBER_VALUE` record's
primitive read and the fused record's, each over a heap node, a lazily decoded record image and a
page-bound image; the fused record's hash, which must equal the hash of the decoded record; the
page's integral, double and exact-decimal slot readers; and the columnar extractor. The two readers
whose domain is `double` differ there, and each difference is pinned: the page's double column
carries a decimal with an exact double image, while the columnar extractor widens a `Long` of
2^60 + 1 to the double Java's conversion of that value yields, which is not the stored value. The
in-domain declines are pinned too: the double and the exact-decimal column both turn away
`1267650600228229401496703205376.0`, whose exact double image the test takes from
`Math.scalb(1.0, 100)` rather than from either column, and a stored `Long.MIN_VALUE` keeps its
payload inline where its neighbours elide. The columnar extractor reads 0x7F on an
`OBJECT_NAMED_NUMBER` record as a null row and refuses it on a `NUMBER_VALUE` record, while the
page's slot readers decline a 0x7F slot with the same sentinels they give a type they do not serve.
Every heap image is written into a reused frame that holds stale bytes.

### FMT-220 — Reserved Zstandard codec ID

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RESERVED_CODEC_ID_ZSTD`, `refusedCodecMessage`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`deserializeCompressedOverflowPayload` and the record-page body readers of `KEYVALUELEAFPAGE`; [LazyChunkedBody.java](../bundles/sirix-core/src/main/java/io/sirix/page/LazyChunkedBody.java):`decodeFrame`; [RegionTable.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/RegionTable.java):`unknownCodec`
- **Verified by:** [ReservedFormatIdsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedFormatIdsConformanceTest.java) (the overflow payload and the region payload, each read route); [ReservedCodecIdRecordPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/chunked/ReservedCodecIdRecordPageTest.java) (the monolith, inline and chunked record-page bodies); [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`reservedFormatIdsArePinned`. That no writer emits the ID follows from these refusals together with the round trips of every writer's output through the same readers: [ChunkedBodyConformanceSweepTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/chunked/ChunkedBodyConformanceSweepTest.java), [ProjectionOverflowEncodingTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ProjectionOverflowEncodingTest.java), [RegionTableCompressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/pax/RegionTableCompressionTest.java) and the golden images of [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java). **Planned:** a frozen-corpus census (FMT-208) that reads the ID byte of every frame of the 1.0 corpus.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-15 (footprint plan item S5, decision F1a): reserve the ID before the freeze, ship Zstandard in 1.x as an opt-in setting for cold data. The value 5 is the lowest ID that no page-local codec field assigns; before this requirement every such field already refused it as unknown, so no stored byte and no accepted image changes. Nothing else is reserved: 1.0 has no Zstandard codec, dependency, setting or store-feature bit. The resource byte pipeline is a separate registry keyed by handler name (CONF) and has no numeric ID; kind 12 has no kind-local codec field (FMT-210).

A *page-local codec ID field* is a one-byte field of a page image that names the byte codec of
the frame that follows it. The 1.0 format has these:

| Field | Page kind | IDs a 1.0 reader decodes |
|---|---|---|
| Monolith record-page body | 1 | `0` zero-run, `1` LZ4 block, `2` byte-run, `3` Sirix LZ77 |
| Inline record-page body | 1 | `0`, `2`, `3` |
| Chunked record-page body, the META frame and each chunk-table row | 1 | `0`, `2`, `3`, `4` stored |
| Region payload of a record page's region table | 1 | `0` raw, `3` Sirix LZ77 |
| Overflow payload (FMT-216) | 9 | `0`, `2`, `3` |
| Compressed body of a row page, there only with envelope flag `0x04` (FMT-260) | 22 | none: the flag is refused before the field is read (FMT-269) |

ID `5` MUST be reserved for Zstandard in every page-local codec ID field. A 1.0 writer MUST NOT
emit it, under any configuration. A 1.0 reader that decodes a frame MUST refuse a frame whose
field holds `5` before it decodes any byte of that frame, with an error stating that the ID is
reserved for Zstandard and is not supported by this version. A reader that only steps over a
frame by its stored length decodes nothing and need not inspect the field, unless the codec decides how
many bytes there are, as in a region (FMT-257). No release may give
ID `5` another meaning in any of these fields, and no release may give Zstandard another ID in
them. A codec field added to the format later MUST keep the same reservation.

The reservation is not support (FMT-204): it does not make a 1.0 reader accept the ID. The
release that first emits it MUST meet FMT-208 before emission and MUST decide the store-level
negotiation of FMT-204 for stores that hold such frames. Every other unassigned ID stays unknown
and MUST be refused as before.

**Acceptance criteria.** For each field of the table, take an image a 1.0 reader accepts, replace
the ID with `5` and require a refusal that names the reservation; replace it with another
unassigned ID and require a refusal that does not. The region payload is checked on each of its
read routes: a region that is materialised, one that is deferred and one that is stepped over
because the reader does not want its kind. The chunked body is checked on the META frame and on a
chunk-table row, and on a chunk that a lazy reader decodes only when a slot of it is first
accessed. The overflow payload uses images written by hand from FMT-216. A row page is refused for its
flag, whatever ID stands behind it. Pin the value 5.
Every golden image stays byte-identical.

### FMT-221 — Reserved indirect-page reference-form flag

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM`, `refuseReservedIndirectPageFlags`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`INDIRECTPAGE`, `readIndirectPageVersionAndFlags`
- **Verified by:** [ReservedFormatIdsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedFormatIdsConformanceTest.java) (the refusal for each reference layout, with and without an extension block, before the body is read; the flags byte of every written indirect page); [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`reservedFormatIdsArePinned`; [PageEnvelopeContractTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageEnvelopeContractTest.java) and [LegacyEnvelopeImagesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LegacyEnvelopeImagesTest.java) (unchanged kind-4 images and extension handling). **Planned:** a paired timing of the cold indirect-page read under CONV-302, with [IndirectPageReadBenchmark.java](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/IndirectPageReadBenchmark.java).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-15 (footprint plan item S6, decision F1a). Indirect pages store every present child reference at a fixed width; a later release may want a denser reference form (varint and delta encoding of keys and offsets, or the fragment chain moved out of the parent reference), and an indirect page then has to say which form it carries. Before this requirement kind 4 assigned no flag in bits 0 to 6 and refused each of them as unknown, so no stored byte and no accepted image changes. The check lies behind the test for a nonzero flags byte that the kind-4 reader already made, once per page and outside the loop over references: a page with a zero flags byte, which is every page a 1.0 writer produces, executes the same instructions as before. Decision F1a kept the fixed-width form for 1.0. FMT-228 is a candidate that reopens it and is not decided: it makes the one 1.0 form varint and delta encoded, for every page with child references and without a flag. This reservation is not touched by it; the flag then stands for a form beyond FMT-228, of which FMT-231 is the stated candidate.

Flag `0x01` of an indirect page (kind 4, FMT-201) MUST be reserved to announce a reference form
other than the 1.0 form. A 1.0 writer MUST NOT set it: every indirect page it writes carries the
flags byte `0x00`, or `0x80` alone when it carries a page-extension block (FMT-203). A 1.0 reader
MUST refuse an indirect page with flag `0x01` set, before it reads an extension block or any byte
of the body, with an error stating that the flag is reserved for a later reference form and is
not supported by this version. No release may give flag `0x01` of kind 4 another meaning. Flags
`0x02` through `0x40` of kind 4 stay unassigned and MUST be refused at the FMT-201 envelope.

The reservation is not support (FMT-204), and it changes no other page kind: kind 13 (HOT
indirect pages) assigns no envelope flag and refuses each of bits 0 to 6 as unknown, so its bit 0
stays unassigned and unreserved. The release that first sets the flag MUST decide the store-level
negotiation of FMT-204 for stores that hold such pages.

**Acceptance criteria.** Write an indirect page in each of the three reference layouts and
require the flags byte `0x00`. Set the flags byte of each image to
`0x01` and require a refusal that names the reservation and leaves the reader positioned directly
behind the flags byte; do the same for `0x81` followed by a well-formed extension block, and for
an image that ends directly behind a flags byte of `0x01` or `0x81`. Require
that `0x02` through `0x40` are refused without naming the reservation, and that `0x80` with an
empty or optional extension block still reads the page. Pin the value `0x01`. The kind-4 golden
and legacy images stay byte-identical.

### FMT-222 — Reserved store feature bit for access-group encryption

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION`, `refusedIncompatFeaturesMessage`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireReadable`
- **Verified by:** [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [ReservedEncryptionIdsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedEncryptionIdsConformanceTest.java) (the feature words on each access level); [ReservedStoreFeatureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ReservedStoreFeatureConformanceTest.java) (a store whose beacons carry the bit is refused at open with its bytes unchanged; a store written through the API carries no incompat bit); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`reservedFormatIdsArePinned`; [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java):`everyUnknownBitFollowsTheAccessMatrix` (the unchanged access matrix)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Requested by the maintainer on 2026-12-11 with FMT-223, for a later feature that is not designed in detail: access groups whose members hold keys for single subtrees, a key generation per revision so that revoking a member starts a new generation while earlier revisions stay readable with the earlier keys, and group keys wrapped for each member with a post-quantum key-encapsulation mechanism (ML-KEM). Before this requirement incompat bit 0 was refused as unknown, so no stored byte and no accepted store changes. Nothing else of that feature exists in 1.0: no key hierarchy, no wrapped-key file, no setting. Not reserved, each for a stated reason: a key ID on every record (it would cost bytes on every record of every store; FMT-223 keeps the option open with a marker), a header on the frame the byte pipeline's encryptor writes (it would change every encrypted 1.0 page; a later handler is named in the settings and an unknown name is refused, CONF-102), and any algorithm identifier, wrapped-key layout or settings member (they belong to files the later release defines whole).

In 1.0 encryption is one handler of the resource byte pipeline with one keyset for the resource
(CONF). The files a resource keeps outside its pages (FMT-101) carry no extension point of their
own: its key material, the update-diff sidecars, the index catalogues. A release that adds
access-group encryption changes what those files mean, so the fence for them has to be at the
store.

Bit 0 (`0x00000001`) of the `incompat` store feature word (FMT-204) MUST be reserved for
access-group encryption. A 1.0 writer MUST NOT set it. A 1.0 reader MUST refuse every access to a
store whose `incompat` word has the bit set, as FMT-204 requires for an unknown `incompat` bit,
with an error stating that the bit is reserved for access-group encryption and is not supported
by this version. No release may give `incompat` bit 0 another meaning. The reservation applies to
the `incompat` word only: bit 0 of `readOnlyCompat` is the FMT-209 conditional-write metadata and
bit 0 of `compat` is not reserved by this requirement (FMT-225 reserves it for a retention
horizon).

The reservation is not support (FMT-204). The release that first sets the bit MUST define what
the store then holds, MUST meet FMT-208 before it writes it, and MUST leave a store without the
bit readable exactly as 1.0 reads it.

**Acceptance criteria.** For every value of the `incompat` word with bit 0 set, alone and together
with other bits, require that reading, writing and tool access are refused with an error that
names the reservation; for every other single `incompat` bit require a refusal that does not name
it; require that bit 0 of the other two words is not judged as this reservation. Install the bit in both
beacons of a store on each persistent backend and require that opening the resource is refused
naming the reservation and that the data file is byte-identical afterwards. Require that a store
written through the public API, a revert included, carries no `incompat` bit. Pin the value.

### FMT-223 — Reserved page-extension tags for key generation, access group and per-record key IDs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RESERVED_PAGE_EXTENSION_KEY_GENERATION`, `RESERVED_PAGE_EXTENSION_ACCESS_GROUP`, `RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS`, `refusedPageExtensionMessage`, `refuseWritingReservedPageExtension`; [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`readOrRefuse`, `readRevisionRootLastRevert`, `Builder`; [UberPageFormat.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPageFormat.java):`readFeatures`
- **Verified by:** [ReservedEncryptionIdsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedEncryptionIdsConformanceTest.java) (the refusal at each reader of an extension block, the optional tags with the same low bits, the writer's refusal); [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`reservedFormatIdsArePinned`. That no written page carries a reserved tag follows from the writer's refusal together with the byte pins of the only two blocks 1.0 writes: [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java) (the uber feature entry) and [LastRevertRevisionEntryTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LastRevertRevisionEntryTest.java) (the revision-root last-revert entry).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Requested with FMT-222; see its note for the feature and for what is deliberately not reserved. The tags use the FMT-203 block that every page kind already accepts, so they add no byte to any 1.0 page, and before this requirement each was refused as an unknown required entry, so no accepted image changes. The third tag is a marker and not a field: record pages hold the records of many subtrees, and HOT leaves hold index keys taken from many subtrees, so one group and one key per page is not enough there, yet a key ID on every record would cost bytes in every store. Where the per-record IDs live, for instance in a region of the record page that exists only on pages that mix groups, is left to the release that implements them; the unknown-region rule of the region table (a reader skips a region kind it does not know) is the reason the marker has to be a required entry. In 1.0 the byte pipeline encrypts the whole page image, envelope included, so these entries are visible only after the pipeline has decoded the page; they are meant for encryption inside the page, under the pipeline.

A *shared required tag* is a page-extension tag (FMT-203) with bit `0x80` set and bit `0x40`
clear: it has one meaning in every page kind, and a reader that does not know it refuses the
page.

| Tag | Reserved for |
|---|---|
| `0x81` | the key generation the page is encrypted under |
| `0x82` | the access group the page belongs to |
| `0x83` | a marker that the page carries key IDs per record |

Tags `0x81`, `0x82` and `0x83` MUST be reserved, in every page kind, with the meanings of the
table. A 1.0 writer MUST NOT write them, and the writer interface for extension blocks MUST
refuse them before it changes its state. A 1.0 reader MUST refuse a page whose extension block
holds one of them, whatever its payload, before it reads any byte of the page body, with an error
stating what the tag is reserved for and that it is not supported by this version. This holds for
every reader of an extension block: the general envelope reader, the revision-root reader and the
uber-page reader. No release may give these tags another meaning. The payload of each entry is
defined by the release that first writes it.

The reservation is not support (FMT-204). It changes no other tag: the optional tags `0x01`,
`0x02` and `0x03` stay unassigned and are skipped (FMT-203), and every other required tag that is
neither assigned nor reserved (FMT-225) stays unknown and MUST be refused as before. A store that holds such entries MUST set the
FMT-222 bit.

**Acceptance criteria.** For each reader of an extension block take an image it accepts, add an
entry with each reserved tag and a payload of zero, one and eight bytes, and require a refusal
that names what the tag is reserved for; add another unassigned required tag and require a
refusal that does not name a reservation; add the optional tags `0x01`, `0x02` and `0x03` and
require that the general reader still reads the page. Require that the writer interface refuses
each reserved tag and afterwards builds exactly the block it would have built without the
attempt. Pin the three values.

### FMT-224 — Retired identifiers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RETIRED_PAGE_KIND_ID_7`, `RETIRED_PAGE_KIND_ID_14`, `RETIRED_NODE_KIND_ID_17`, `RETIRED_NODE_KIND_ID_18`, `RETIRED_NODE_KIND_ID_19`, `RETIRED_NODE_KIND_ID_26`, `RETIRED_NODE_KIND_ID_55`, `isReservedPageKindId`, `isReservedNodeKindId`, `refusedPageKindMessage`, `refusedNodeKindMessage`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`getKind`; [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`getKind`; [FlyweightNodeFactory.java](../bundles/sirix-core/src/main/java/io/sirix/page/FlyweightNodeFactory.java):`createAndBind`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`retiredAndReservedIdentifiersArePinned`, `noAssignedIdentifierUsesARetiredOrReservedValue`; [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [ReservedIdentifiersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedIdentifiersConformanceTest.java) (the refusal at each lookup)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** These values were refused as unknown before this requirement, so no stored byte and no accepted image changes. Page-kind ID 14 was already guarded by a private constant of `PageKind`; the other six were comments in a test. The refusal text does not say what a value once meant: under FMT-401 the engine names no format other than 1.0. Index type 2 and slot 1 were added on 2026-12-25 with finding S7 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze), after a search of every branch of the repository for a user; this is the one part of the requirement that changes stored bytes.

An identifier is *retired* when no 1.0 structure uses it and no release may ever assign it. The
retired identifiers of the 1.0 format are:

| Registry | Retired IDs |
|---|---|
| Page kind (FMT-201) | `7`, `14` |
| Record kind (FMT-201) | `17`, `18`, `19`, `26`, `55` |
| Index type | `2` |
| Reference slot of a revision root page | `1` |

Index type 2 and slot 1 belonged to a tree of changed nodes that was created with each store and never
got a record. A revision root page therefore MUST NOT hold a largest node key or a number of levels
for it, and a name page MUST NOT hold the number of arrays, which was always 0. A revision root page
that names slot 1 is refused before a reference is read.

A 1.0 writer MUST NOT emit a retired identifier. A 1.0 reader MUST refuse it wherever it reads an
identifier of that registry, before it interprets any byte that follows, with an error stating that
the identifier is permanently unassigned. No release may assign a retired identifier, to any
meaning. Each MUST be a named constant, and the engine MUST fail at class initialisation, before it
reads or writes any store, when a page kind, record kind or index type is declared with a retired
identifier.

**Acceptance criteria.** For each retired identifier require a refusal that states that it is
permanently unassigned, at the page-kind lookup, at the record-kind lookup, at the flyweight
binding of a slotted record, at the index-type lookup and at the reference bitmap of a revision root
page. Require that no declared page kind, record kind or index type carries one. Pin the nine
values.

### FMT-225 — Identifiers, feature bits and extension tags reserved for erasure, retention and ledger hashes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java): the `RESERVED_*` constants of the table below, `refusedPageKindMessage`, `refusedNodeKindMessage`, `refusedIndexTypeMessage`, `refusedHashFormMessage`, `refusedReferenceSlotMessage`, `refusedIncompatFeaturesMessage`, `refusedReadOnlyCompatFeaturesMessage`, `refusedCompatFeaturesMessage`, `refusedPageExtensionMessage`, `refuseWritingReservedPageExtension`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`getKind`; [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`getKind`; [IndexType.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexType.java):`getType`; [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`readHash`, `deserializeBitmapReferencesPage`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireReadable`, `requireWritable`, `requireToolCompatible`; [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`readOrRefuse`, `Builder`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`retiredAndReservedIdentifiersArePinned`, `noAssignedIdentifierUsesARetiredOrReservedValue`, `reservedFormatIdsArePinned`; [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java); [ReservedIdentifiersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedIdentifiersConformanceTest.java) (each refusal at its reader, the skipped optional tag, the writer's refusal); [FormatReservationsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsPropertyTest.java) (every feature word, every hash-form byte, every extension tag); [FormatCompatibilityFixtureTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatCompatibilityFixtureTest.java) (a store whose beacons carry a reserved bit of each word)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-15 (erasure design, decision E1a: the pre-freeze change set as proposed, with the eraser, the prune command and blinded hashes left to later releases). The values are the reservations that design asks for, moved where an earlier requirement had taken the position: `incompat` bit 0 belongs to FMT-222 and `readOnlyCompat` bit 0 to FMT-209, so the erasure bits start at bit 1 of those words; the shared required tags `0x81` to `0x83` belong to FMT-223, so the redaction entry is `0x84`; FMT-223 leaves the optional tags `0x01` to `0x03` unassigned, so the digest entry is `0x04`. Before this requirement every value except the optional tag was refused as unknown, and the optional tag was skipped; both stay so, and no stored byte and no accepted image changes. None of the features exists in 1.0: no eraser, no prune command, no blinded or wide hashes, no redirect pages. A raw-slot record carries its kind as a whole byte, so record-kind IDs above 63 stay usable by kinds stored that way, and no escape value is reserved for the six-bit kind field of the compact directory.

| Value | Registry | Reserved for |
|---|---|---|
| page kind `20` | page kinds (FMT-201) | a redirect page: a page that stands in for a rewritten one |
| record kind `46` | record kinds (FMT-201) | the tombstone left where a record was erased |
| record kind `47` | record kinds (FMT-201) | a protected value, kept under a key that can be destroyed |
| index type `14` | index types (FMT-201) | the erasure log |
| reference slot `13` | the reference slots of a revision root page | the root of the erasure log |
| hash form `2` | the hash-form byte of a page reference | a 32-byte digest |
| `incompat` bit 1 (`0x00000002`) | store feature words (FMT-204) | redactions: the store holds redacted pages |
| `incompat` bit 2 (`0x00000004`) | store feature words | protected values |
| `incompat` bit 3 (`0x00000008`) | store feature words | ledger hashes: page references carry hash form 2 |
| `incompat` bit 4 (`0x00000010`) | store feature words | redirect pages |
| `readOnlyCompat` bit 1 (`0x00000002`) | store feature words | blinded node hashes |
| `compat` bit 0 (`0x00000001`) | store feature words | a retention horizon |
| `compat` bit 1 (`0x00000002`) | store feature words | page digests |
| extension tag `0x84` | shared required page-extension tags (FMT-203) | the redaction record of a page |
| extension tag `0x04` | shared optional page-extension tags (FMT-203) | the digest of a page |

Each value of the table MUST be reserved with the meaning given. A 1.0 writer MUST NOT emit any of
them, under any configuration, and the writer interface for extension blocks MUST refuse both tags
before it changes its state. No release may give one of them another meaning.

A 1.0 reader MUST treat each value as the class of its registry requires for a value it does not
know, and where that is a refusal the error MUST state what the value is reserved for and that it
is not supported by this version:

- page kind `20`, record kinds `46` and `47`, index type `14` and hash form `2` MUST be refused
  where the identifier is read, before any byte that follows is interpreted;
- a revision root page whose reference bitmap names slot `13` MUST be refused before a reference
  is read;
- an `incompat` bit MUST refuse every access, a `readOnlyCompat` bit every write and every tool,
  a `compat` bit every tool (FMT-204); a `compat` bit MUST NOT refuse an ordinary read or write;
- extension tag `0x84` MUST refuse the page at every reader of an extension block, whatever its
  payload; extension tag `0x04` MUST be skipped within its declared bounds and discarded on
  rewrite, as FMT-203 requires for an optional entry.

The reservation is not support (FMT-204). The release that first writes one of these values MUST
meet FMT-403 for it. Every other unassigned value of these registries stays unknown and MUST be
treated as before.

**Acceptance criteria.** For each identifier of the table require a refusal that names the
reservation at every reader of its registry, and for a neighbouring unassigned identifier a
refusal that does not. For every value of each feature word require the access matrix of FMT-204,
and require that the refusal names every reserved bit that is set and no reservation when none is.
Install each reserved bit in both beacons of a store and require the matrix on the store, with the
data file byte-identical after a refused open. For tag `0x84` with a payload of zero, one and
eight bytes require a refusal that names the reservation at each reader of an extension block; for
tag `0x04` require that the page reads. Require that the writer interface refuses both tags and
afterwards builds exactly the block it would have built without the attempt. Pin every value.

### FMT-226 — Reserved header fields

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Superblock.java](../bundles/sirix-core/src/main/java/io/sirix/io/Superblock.java):`SPARE_BYTES_OFFSET`, `SPARE_BYTES_LENGTH`, `build`, `validate`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`REVISION_RECORD_TAIL_LOG_RESERVED_WORD_OFFSET`, `tailLogEntryValidAt`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`CORE_FEATURE_BITS`, `EXTENSION_FEATURE_BITS`
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`reservedHeaderFieldsArePinned`; [SuperblockSpareBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockSpareBytesTest.java); [ReservedHeaderFieldsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ReservedHeaderFieldsPropertyTest.java) (every nonzero value of each field is refused, zero round-trips)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Both fields were already written as zero and refused when nonzero (FMT-102, FMT-106); this requirement names them and pins their positions. The split of the feature words between the core and extensions was stated in `docs/DISK_FORMAT.md` only. The eight bytes at offset 24 of the record-page header, once reserved, are the salt of FMT-206 and are not a reservation any more.

A *reserved header field* is a field of a fixed-size header that carries no meaning in 1.0.

| Field | Position | Rule |
|---|---|---|
| superblock spare bytes | bytes 13 to 15 of the superblock (FMT-102) | zero |
| tail-log reserved word | bytes 4 to 7 of a revision-record tail-log entry (FMT-106) | zero |
| extension feature bits | bits 24 to 31 of each store feature word (FMT-204) | never assigned by the core |

A 1.0 writer MUST write the superblock spare bytes and the tail-log reserved word as zero. A 1.0
reader MUST refuse a superblock whose spare bytes are not all zero (FMT-102) and MUST treat a
tail-log entry whose reserved word is not zero as invalid (FMT-106). Neither field is an extension
point: a release that gives one a meaning changes the layout of its file and MUST do so under
FMT-403. Bits 24 to 31 of each feature word belong to extensions outside the open-source core; the
core MUST NOT assign them, and a 1.0 reader treats them as any bit it does not know (FMT-204).
Each position MUST be a named constant.

**Acceptance criteria.** For every nonzero value of the superblock spare bytes require a refusal
and for zero a superblock that validates; for every nonzero value of the tail-log reserved word
require an invalid entry and for zero, with an otherwise intact entry, a valid one. Require that no
feature bit the core knows or reserves lies in bits 24 to 31. Pin the positions.

### FMT-227 — Where a later release puts a new structure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`deserializeBitmapReferencesPage`, `serializeBitSet`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`REVISION_ROOT_PAGE_REFERENCE_COUNT`; [NamePage.java](../bundles/sirix-core/src/main/java/io/sirix/page/NamePage.java):`isNameDictionarySlot`; [PageConstants.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageConstants.java):`JSON_NAME_INDEX_OFFSET`, `XML_NAME_INDEX_OFFSET`; [IndexType.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexType.java):`getType`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`getKind`
- **Verified by:** [UnknownReferenceSlotConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/UnknownReferenceSlotConformanceTest.java) (stores with a reference in slot 16, 17 and 262,135 on both persistent backends, every read route and tool); [ReservedIdentifiersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReservedIdentifiersConformanceTest.java) (the page alone, unknown index types and page kinds); [NamePageSecondaryIndexAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NamePageSecondaryIndexAllocationTest.java) (the first number of a NAME index)
- **Evidence class:** code+test
- **Gap/note:** This requirement states a rule for later releases. It reserves nothing and changes no byte. No feature of 1.0 uses it, and the first one that does has to bring its own test against a 1.0 reader (FMT-403). A repair tool that rewrites single pages does not exist in 1.0.

**The dictionaries of the name page are closed.** The slots of a name page are the name dictionaries
and, behind them, the NAME indexes that a user declares:

| Resource | Dictionaries | First NAME index |
|---|---|---|
| JSON | 0 names | 1 |
| XML | 0 to 3 names | 4 |

No release may add a dictionary or another structure of the engine to a name page. The next number
belongs to the NAME index of some user. Dictionaries that do not hold names are below the value page
(FMT-274), whose sub-tries have numbers of their own.

**A new structure has a place of its own.** A special structure, a dictionary or an index that a later
release adds to the engine MUST have numbers that the table of FMT-300 calls free:

- a reference slot of its own in the revision root page. Slots 0 to 12 are assigned or retired,
  slot 13 is reserved for the erasure log (FMT-225), slot 14 is taken by the shape table of a row
  form (FMT-266), and slot 15 is the value page (FMT-274). A new structure takes slot 16 or a
  higher one, unless it is a dictionary for the value page, which takes a sub-trie there;
- an index-type ID or a page kind of its own, neither retired nor reserved;
- an `incompat` bit (FMT-403), published by the commit that first writes the slot.

A resource that does not use the structure MUST NOT hold a reference for it, so its bytes stay the same
as before. A resource that uses it pays one reference in every revision root, about 18 bytes with a
checksum, and one more byte of the bitmap for each eight slots above slot 15.

The number of slots has no limit but the two-byte length of the bitmap, which can name slots up to
262,135. Index-type IDs and page kinds are single bytes, of which 0 to 127 can be assigned.

**An unknown slot is refused and never dropped.** A reader MUST refuse a revision root page that names
a slot it does not know, before it reads a reference, with an error that names the slot. This holds on
every route that reads a revision root: a reader or writer that opens a revision, an export, a query
over several revisions, the recovery after a crash, revert, truncate, and every page tool. The refusal
MUST NOT change a byte of the store. A tool that copies, checks, compacts, prunes or rewrites pages MUST
refuse the store. It MUST NOT skip the slot, because the pages behind it would then count as unused, and
it MUST NOT write a root without the slot. The same holds for an index-type ID and a page kind that the
tool does not know. A tool that copies whole files keeps the slot, and it refuses such a store as well,
because it cannot check what it copied. Revisions whose root names no unknown slot stay readable when
the store has no feature bit that refuses it.

**Acceptance criteria.** Write stores of three revisions whose newest root holds a reference in slot 16,
in slot 17 and in slot 262,135, with a valid checksum of the root, on both persistent backends. Require a
refusal that names the slot when that revision is opened, exported or read by a storage reader, when a
writer is opened, when a writer finds the marker of an interrupted commit, and when the database is
backed up or a copy of it restored. Require that no byte of the store changed and that the revisions
before it still read. For every index-type ID and page kind that 1.0 does not assign require a refusal at the lookup.
Require that the dictionary slots of a name page are exactly those of the table.

### FMT-228 — Compact reference block

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ReferenceBlock.java](../bundles/sirix-core/src/main/java/io/sirix/page/ReferenceBlock.java):`summarize`, `writeHeader`, `writeReference`, `readBase`, `readHashForm`, `readReference`, `finish`; [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`DATA`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`HOT_INDIRECT_PAGE`
- **Verified by:** [CompactReferenceBlockTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockTest.java) (hand-written images of each body and field; the writer against [ReferenceBlockImages.java](../bundles/sirix-core/src/test/java/io/sirix/page/ReferenceBlockImages.java), a second encoder written from the table, for generated pages: I1); [ReferenceBlockWriteAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ReferenceBlockWriteAllocationBudgetTest.java) (writing a block allocates nothing); [ParentPageBytesBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ParentPageBytesBudgetTest.java) (the block of every stored parent page); the frozen store and page images of the format fixtures. **Planned:** a pin of one image per body in GoldenFormatTest.
- **Evidence class:** code+test (local execution)
- **Gap/note:** Proposed for issue 1395 and not decided: a paired cold and warm timing against the fixed-width form decides whether this form or the earlier one is frozen ([plan](../docs/COMPACT_REFERENCE_BLOCK.md#timing-plan)). Before this requirement a stored reference took 18 bytes plus 12 bytes for each older fragment (10 plus 12 without a hash; a HOT child 9 plus 12), every child of a page at full width, and each of the three delegate bodies and the HOT indirect page wrote that form with its own loop. The checksums of HOT children came with FMT-249, which also moved those of older fragments out of the block, from hash form 1 to form 3.

A *reference block* stores the child references of one page. For each child it holds the key of
the child's newest page image (the *head key*), the checksum of that image if the reference
carries one, and the older fragments a reader needs besides the head, each with its revision and
key, newest first. The checksums of the older fragments are not in the block; they stand in the head
(FMT-249).

The body of every page that holds its references in a reference delegate (page kinds 2, 4, 5, 6,
8, 10, 11 and 15 to 19, in the bitmap body, the four-slot body and the full body), the body of the
value page (kind 24) and the body of a
HOT indirect page (kind 13) MUST store its child references as one reference block. No other
form of a stored child reference belongs to the 1.0 format (FMT-404). The block stands where the
references stood: behind the presence bitmap of a bitmap or full body, behind the slot count of a
four-slot body and in front of its offsets, and behind the partial keys of a HOT indirect page.
The number of children *n* is given by that part of the body. A block of zero children has no
bytes.

A key is *regular* when it is not negative and a multiple of 8; every offset of a page frame in a
data file is regular (FMT-202). The *base* of a block is its largest regular head key, or 0 when
no head key is regular. `uvarint` is an unsigned integer in groups of seven bits, least
significant group first, the high bit of a byte set when another byte follows, in the smallest
number of bytes. `svarint` is a signed integer *v* written as the `uvarint` of
`(v << 1) ^ (v >> 63)`.

| Field | Type | Present | Meaning |
|---|---|---|---|
| `b` | uvarint | n > 0 | base divided by 8 |
| `form` | u8 | n > 0 | hash form of the block: 0 = no child carries a hash, 3 = the XXH3-64 of a head in eight bytes, and none for an older fragment; 2 is reserved (FMT-225); 1 was replaced (FMT-404) |
| per child, in slot order | | | |
| `a` | uvarint | always | bit 0 `F`: older fragments follow; bit 1 `H`: a hash follows; bit 2 `X`: special key. `X` = 0: the head key is base minus `a` with its low three bits cleared. `X` = 1: `a >> 3` is 0 for a reference without a key (key −15) or 1 for a raw key |
| `key` | i64 little-endian | raw key | the head key |
| `hash` | 8 bytes | `H` | the XXH3-64 checksum of the head, most significant byte first |
| `nf` | uvarint | `F` | `count << 1 \| R`; count is 1 to 255; `R` = 1: the fragment keys are raw |
| `rev` | uvarint | `F` | revision of the first fragment, as an unsigned 32-bit number |
| `fkey` | svarint, or i64 little-endian if `R` | `F` | first fragment: (head key − fragment key) / 8, or the raw key |
| then count − 1 times | | | |
| `drev` | svarint | | revision of the previous fragment minus this fragment's revision |
| `fkey` | svarint, or i64 little-endian if `R` | | (previous fragment key − this fragment key) / 8, or the raw key |

A writer MUST choose the base as defined. It MUST write a regular head key as a difference to
the base, a reference without a key in the one-byte form, and every other head key raw. It MUST
set `H` exactly for the references that carry a hash and `form` to 3 exactly when at least one
child has `H`. It MUST set `F` exactly for the references with at least one older fragment, and `R` to 0 exactly when the head
key and every fragment key of that reference are regular. It MUST refuse to write a reference
with more than 255 older fragments. A child that a HOT indirect page holds as absent is written as
a reference without a key.

A reader MUST rebuild, for every child, the same head key, the same hash or absence of one, and
the same fragments in the same order with the same revisions and keys. The page frame, the page
envelope and its flags (FMT-201, FMT-221), every part of a body in front of or behind the block,
and every page kind without child references are unchanged.

**Acceptance criteria.** For each of the four bodies write, by hand from the table, the image of a
page with an absent child slot, a child without a key, a regular key, a raw key, a hash, one older
fragment, several older fragments with equal and with falling revisions, a raw fragment list and
255 fragments; require that the writer emits exactly those bytes and that the reader returns the
references. For generated pages require that the writer's bytes equal those of a second encoder
written from the table, and that reading them returns the page. Require that an empty block has no
bytes. Pin one image per body.

### FMT-229 — Strict decoding of the reference block

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ReferenceBlock.java](../bundles/sirix-core/src/main/java/io/sirix/page/ReferenceBlock.java):`summarize`, `writeHeader`, `writeReference`, `readBase`, `readHashForm`, `readReference`, `finish`; [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`DATA`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`HOT_INDIRECT_PAGE`
- **Verified by:** [CompactReferenceBlockStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockStrictTest.java) (one hand-written image per refusal next to an accepted one; every one-byte change of a set of blocks is refused or is the image of what it decodes to: I2; heap and segment input); [StrictReferenceFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StrictReferenceFormatTest.java). **Planned:** the one-byte changes for the block of a HOT indirect page.
- **Evidence class:** code+test (local execution)
- **Gap/note:** Extends FMT-207 to the block of FMT-228. The design for issue 1395 also asked a reader to refuse a key at or above the offset the page itself was read from. A page decoder is not told that offset, so the rule is the writer's (TXN-619) and is tested on the file, not enforced on read; enforcing it would cost one comparison per stored key when a page is loaded ([open choice](../docs/COMPACT_REFERENCE_BLOCK.md#open-choices)).

Every image of a reference block that a reader accepts MUST be the image a 1.0 writer emits for
the references it decodes to (FMT-404). A reader MUST therefore refuse, before it hands out the
page:

- a `uvarint` or `svarint` that is longer than ten bytes, that is not in its smallest form, or
  whose value does not fit its field (`b` above 2^60 − 1, `nf` above 511, `rev` above 2^32 − 1, a
  revision outside the signed 32-bit range);
- a `form` other than 0 and 3, naming the reservation for 2 (FMT-225) and, for 1, the form that
  repeated the checksum of every older fragment (FMT-404); `form` 3 with no child that has `H`; `H`
  in a block with `form` 0;
- a difference in `a` that is larger than the base; a base that is not the largest regular head
  key of the block, which includes a base other than 0 in a block without a regular head key;
- `X` = 1 with `a >> 3` above 1; a raw head key that is regular or is −15;
- a fragment count of 0; `R` = 0 for a reference whose head key is not regular; a fragment key
  that `R` = 0 would place below 0 or outside the signed 64-bit range; `R` = 1 when the head key
  and every fragment key are regular;
- a block that ends before its last field.

Bytes behind the last child are refused by the page (FMT-207). The refusal MUST be the same for
heap and for segment input and MUST happen before the reader allocates from a count it has not
checked. A reader MUST NOT refuse a fragment list for the order of its revisions or keys: that
order is the writer's duty (VER-305), and a negative or zero difference is a legal value.

**Acceptance criteria.** One hand-written image for each refusal above, each differing from an
accepted image in the one field under test. For a set of accepted images of every body: change
each byte to every other value and cut the image at every length; each result is refused or
decodes to a page whose image is exactly the changed bytes.

### FMT-230 — Size of a stored reference block

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ReferenceBlock.java](../bundles/sirix-core/src/main/java/io/sirix/page/ReferenceBlock.java); [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`DATA`
- **Verified by:** [ParentPageBytesBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ParentPageBytesBudgetTest.java) (every stored indirect page and HOT indirect page of twelve commit series against the block of its children, the bound and the fixed-width form: I6)
- **Evidence class:** code+test (local execution)
- **Gap/note:** A work budget in bytes (CONV-301). The fixed-width form that was replaced cost 18 + 12·c bytes per child with c older fragments. What stays is the shape: a parent is still written whole when one child changes, so the bytes of a commit follow the number of children of the parents it touches ([counts](../docs/COMPACT_REFERENCE_BLOCK.md#counted-bytes)).

The size of a stored reference block MUST depend on nothing but the head keys, hashes and
fragments of its children. For a block whose keys are all regular and below 2^35 (a data file
below 32 GiB) it MUST NOT exceed 6 bytes plus, per child, 13 bytes with a hash or 5 without, plus
1 + 10·c bytes for c older fragments (c at most 63). It MUST NOT exceed what a fixed-width form of
the same fields takes: 18 + 12·c bytes per child with a hash and 10 + 12·c without. A commit MUST write an indirect page at most once, however
many records below it changed.

**Acceptance criteria.** For series of commits on a tree with about three leaf pages and on a tree
with about forty leaf pages under one parent, at restore windows 3, 8 and 32, walk the data file.
For every indirect page and every HOT indirect page of every commit require that its stored block
is exactly the block of its decoded children, and compare the size of that block with the bound
and with the fixed-width form. Require that every such page is named by a page of the commit that
wrote it. A parent with all 1,024 children is counted by a program, not by a test
([counts](../docs/COMPACT_REFERENCE_BLOCK.md#counted-bytes)).

### FMT-231 — Owner-link form of an indirect page

- **Level:** MUST
- **Status:** open
- **Since:** after 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM`
- **Verified by:** No existing test mapped. **Planned:** a pin of the form; OwnerLinkPropertyTest (I7); the refusal of the flag by a 1.0 reader exists (FMT-221).
- **Evidence class:** doc-only (open question; no behavior is chosen)
- **Gap/note:** Not decided and not implemented. Written down so that the flag FMT-221 reserves has a stated candidate, and so that FMT-228 can be judged as its base form. The bytes are a sketch; the release that sets the flag fixes them. Counted on 2026-12-29 in [PARENT_DELTAS.md](../docs/PARENT_DELTAS.md): a page with all changes since one complete older version, which the fragment list of FMT-228 names and the checksum list of FMT-249 covers, saves as much as the owner links below, needs no key of the owner in the page and no step after another.

If adopted: an indirect page with flag `0x01` stores only the references that changed since an
older image of the same page (its *owner*) and names that owner by key and checksum; every other
present slot is read from the owner. A slot is either local or names exactly one owner that holds
it locally, so a lookup visits at most one older page. A page names at most K owners. The form is
not written for a page whose FMT-228 image is below a size threshold, and a page without links is
an FMT-228 page, byte for byte. The store publishes one `incompat` feature bit with the commit
that first writes such a page (FMT-403).

### FMT-232 — Read cost of owner links

- **Level:** MUST
- **Status:** open
- **Since:** after 1.0
- **Code:** [KeyedTrieReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/KeyedTrieReader.java)
- **Verified by:** No existing test mapped. **Planned:** OwnerLinkReadWorkBudgetTest with the engine work counters.
- **Evidence class:** doc-only (open question; no behavior is chosen)
- **Gap/note:** Not decided and not implemented; the budget FMT-231 would have to meet. Counts of each form are in [PARENT_DELTAS.md](../docs/PARENT_DELTAS.md).

If FMT-231 is adopted: a cold lookup reads at most one page more per trie level than without
links. A second lookup of the same slot reads no page and does not search the page cache again:
the resolved reference is kept in the slot of the newer page.

### FMT-233 — HOT leaf sections

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java); [HOTLeafBody.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBody.java); [HOTLeafBodyWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBodyWriter.java)
- **Verified by:** [HOTLeafSectionsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafSectionsPropertyTest.java); [HOTLeafLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafLayoutConformanceTest.java); [HOTInsertCheckBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInsertCheckBoundsTest.java):`aLeafOf512EntriesTakesNoFurtherKeyInPlace` (a leaf of 512 entries takes no further key in place)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** This is the interface between the shared leaf and the index kinds that store values in it. It is written before the layouts so that a value section for the change log can be built against it. Value form 2 is set aside for that section and is refused until its requirement exists.

A nonempty HOT leaf holds `n` entries, `1 ≤ n ≤ 512`, in strictly ascending unsigned byte order of
their keys. Behind the header its body is two *sections*, the key section and the value section, in
this order. One byte in front of them names their *forms*.

| Bits of the forms byte | Meaning |
|---|---|
| 0–3 | key form: 0 suffix bytes, 1 bit columns |
| 4–7 | value form: 0 opaque bytes, 1 postings, 2 set aside for change-log columns |

A key form is open to every index kind. The value form follows from the index kind, never from a
setting: PATH, CAS, NAME and VALIDTIME leaves MUST use postings, and PROJECTION,
TEMPORAL_AGGREGATE and CHANGE_LOG leaves MUST use opaque bytes. Readers MUST refuse every other
pair and every unassigned form. A requirement that gives an index kind a new value form MUST replace
the old form of that kind (FMT-404); it changes no key form and no other kind.

A section, of either sort and in every form, MUST keep these rules:

1. **Self-delimiting.** The fixed-size start of the section and `n` give its length in constant
   time. No length of a section is stored outside it. Readers MUST refuse a section that is longer
   than the rest of the frame before they allocate or read anything sized by it.
2. **Lossless.** Entry `i` of the value section stands for one byte string, its *ordinary value*:
   the bytes the index code stores and reads. Encoding and decoding MUST return the same bytes,
   whatever they are. A form that has a compact shape for some values MUST be able to carry every
   other value as plain bytes.
3. **Positional.** Entry `i` of both sections belongs to the same key. Reading one entry MUST NOT
   require reading the entries before it: its place is computed from a constant number of column
   values.
4. **Read in place.** A reader keeps the section as stored and reads single entries from it. It
   MUST NOT build an array per entry, or an ordinary slot per entry, to answer a lookup or a scan.
5. **Tombstone.** The section tells for each entry whether its ordinary value is the tombstone of
   its kind (`fe` for postings, the empty string for opaque values), so that merging fragments
   (VER-301) needs nothing but the section.
6. **Independent.** A value section reads no byte of the key section and does not depend on the key
   form, and the reverse.

A *packed column* is the one building block of all sections: `n` unsigned integers of `w` bits,
`0 ≤ w ≤ 64`, value `i` in bits `[i·w, (i+1)·w)` of a little-endian bit string, padded with zero
bits to a whole byte. A column of width 0 takes no byte. This is the layout
[BitUnpackSimd](../bundles/sirix-core/src/main/java/io/sirix/page/pax/BitUnpackSimd.java) reads.

A *span column* gives `n` byte or element ranges of a pool in constant time. With `least` the
smallest length and `total` the sum of all lengths, the end of entry `i` is
`(i + 1) · least + r[i]`, where `r` is a packed column of the width of `total − n · least`. Equal
lengths take no byte. Entry `i` begins where entry `i − 1` ends, and the first at 0. Readers MUST
refuse a section whose `total` is below `n · least`, whose last end is not `total`, or an entry
whose begin and end do not satisfy `0 ≤ begin ≤ end ≤ total`; the last check is made on access.

While a transaction writes, a leaf MAY keep its entries in the *ordinary slots* of
[HOT_INDEX_SPECIFICATION §3.2.2](../docs/HOT_INDEX_SPECIFICATION.md#322-in-memory-layout). Splits,
merges and updates work on those. The sections are made from the ordinary slots once, when the page
is written, and are never updated in place. A change-log value section therefore needs three parts:
the size of its encoded form, its encoder from `n` ordinary values, and the read of ordinary value
`i`, either as a byte range of the page or field by field.

**Acceptance criteria.** For every index kind write leaves of 1 to 512 entries from a list of keys
and arbitrary values, read them back through every reader and compare with the list. Refuse every
pair of index kind and value form that is not assigned, both unassigned nibbles, a section that ends
behind the frame, and a span column whose total or last end is wrong.

### FMT-234 — HOT leaf key section

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTLeafBody.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBody.java); [HOTLeafBodyWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBodyWriter.java)
- **Verified by:** [HOTLeafEnvelopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafEnvelopeTest.java); [HOTLeafSectionsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafSectionsPropertyTest.java); [HOTLeafLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafLayoutConformanceTest.java); [HOTLeafPageRoutingIndexWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPageRoutingIndexWorkTest.java); [HOTLeafKeyContractTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafKeyContractTest.java); [HOTLeafPagePackedKeyBitsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPagePackedKeyBitsTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The bit columns keep little more than what differs between the keys of one leaf. A word stores at most two runs of bits, so that a probe is packed and a key is unpacked by two shifts and two masks per word. A free choice of bits would be smaller but needs a bit gather and a bit scatter per word (`Long.compress`, `Long.expand`), which OpenJDK 21 and 25 ran as loops of about 40 operations on a machine with BMI2 (see [HOT leaf sections](../docs/HOT_LEAF_SECTIONS.md#choices)).

The *suffix* of a key is what follows the common prefix. Suffixes are strictly ascending in
unsigned byte order; a suffix that is a prefix of another comes first.

**Form 0, suffix bytes.**

| Field | Width |
|---|---|
| least suffix length | u16 LE |
| suffix bytes in total | u16 LE |
| ends | span column of `n` entries (FMT-233) |
| suffixes | total, in key order, without gaps |

**Form 1, bit columns.** Let `L` be the longest suffix length, at most 64. Extend each suffix with
zero bytes to `L` bytes and cut the `L` bytes into words of eight bytes, the last one extended with
zeros. A bit position is *varying* when two of the extended suffixes differ there. The *stored*
bits of a word are at most two runs of adjacent positions that hold all its varying ones: all
positions from the first varying one to the last, without the longest run of positions between them
that do not vary. Of several longest runs the first one, the most significant, is left out. A
position that is not stored is *constant*.

| Field | Width |
|---|---|
| least suffix length | u8 |
| longest suffix length `L` | u8, 0 to 64 |
| stored bits | `L` bytes, 1 at each stored position |
| constant bits | `L` bytes, the common value at each constant position, 0 at each stored one |
| length column | `n` values `length − least`, in the width of `L − least` |
| code columns | see below |

Bit positions count from the most significant bit of the first byte. The *code* of a word is the
number formed by its stored bits in order. Starting with the first word, join the codes of adjacent
words into one *code group* as long as the group has at most 64 bits; a word that does not fit
starts the next group. Within a group the earlier word has the more significant bits. Each group is
one packed column of `n` values in the width of the group; the columns follow each other in word
order, each padded to a whole byte. A leaf of one key has no stored bit and no code column.

The order of the keys is the order of the tuples (code of group 0, code of group 1, …, suffix
length), compared as unsigned numbers. This holds without exception, because all keys agree on every
constant bit and two extended suffixes are equal only when one key is the other plus zero bytes.

**Search.** A reader MUST find a key by comparing codes, without decoding the keys of the leaf. It
extends or cuts the probe to `L` bytes. When the probe agrees with the constant bits, its own codes
and length are compared with the columns. A probe longer than `L` that agrees on `L` bytes sorts
after the entry with the same codes. When the probe differs at a constant position, it is in no
entry. Let `d` be the first such position. All keys have the same bit there, so the place of the
probe is behind every key that equals it in the stored bits before `d` if the probe has a 1 at `d`,
and in front of them if it has a 0. The result MUST equal that of a binary search over the full
keys, for present and absent keys, in the exact lookup and in the search for a lower or upper bound.

A reader MUST refuse a longest length above 64 or below the least one, a word whose stored bits form
more than two runs, a bit set both in the stored and in the constant bits, and, on access, a length
above `L`. It MUST refuse suffix bytes whose totals break FMT-233. Key order is not checked when a
leaf is read; the checksum of the page protects it (FMT-202), and a disordered image can only give a
wrong place, never a read outside the section.

**Acceptance criteria.** Pin both forms by hand. Compare every lookup with a sorted list of keys for
leaves of 1, 2, 32, 33 and 512 entries: every stored key, the empty key, each key with a byte added
and removed, each neighbour in the last bit, and probes that differ from the constant bits at the
first, a middle and the last position in both directions. Cover code widths 0 to 64, words of no,
one, two and more varying runs with equal and unequal gaps, one to eight words, a group that ends
exactly at 64 bits, and lengths 0 to 65. Require at most `⌈log2(n + 1)⌉` probed entries for one
lookup, as before.

### FMT-235 — HOT leaf value sections

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTLeafBody.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBody.java); [HOTLeafBodyWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBodyWriter.java); [NodeReferencesSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeReferencesSerializer.java)
- **Verified by:** [HOTLeafSectionsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafSectionsPropertyTest.java); [HOTLeafEnvelopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafEnvelopeTest.java); [HOTPackedPostingDeltaTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTPackedPostingDeltaTest.java); [PostingGroupBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/PostingGroupBoundTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Long lists and side-page markers keep their bytes. The earlier frame-of-reference postings are removed (FMT-404).

**Form 0, opaque bytes** (PROJECTION, TEMPORAL_AGGREGATE, CHANGE_LOG).

| Field | Width |
|---|---|
| least value length | u16 LE |
| value bytes in total | u16 LE |
| ends | span column of `n` entries |
| values | total, in key order, without gaps |

An empty value is the tombstone of these kinds.

**Form 1, postings** (PATH, CAS, NAME, VALIDTIME). An ordinary value is a *plain posting* when it is
`00`, a count byte `c` from 1 to 64, and `c` ordinals as i64 BE that are strictly ascending and in
`0..65535`. The value of one byte `fe` is the tombstone. Every other value is *carried as bytes*,
among them a list of more than 64 ordinals (`01` or `02`, [FMT-290](#fmt-290--long-posting-lists)) and the side-page marker `fd`.

| Field | Width |
|---|---|
| least count | u8 |
| ordinals in total | u16 LE |
| ordinal base | u16 LE, the smallest ordinal, 0 without ordinals |
| ordinal width `w` | u8, 0 to 16, the width of largest − smallest ordinal |
| values carried as bytes `m` | u16 LE, at most `n` |
| count ends | span column of `n` entries over the ordinals |
| ordinals | packed column of `ordinal − base` in width `w`, in entry order |
| carried entries | `m` × u16 LE entry index, strictly ascending |
| carried ends | `m` × u16 LE, the end of each carried value |
| carried bytes | in entry order, without gaps |

The count of a tombstone and of a carried value is 0. An entry with count 0 is a carried value when
its index is in the list and a tombstone otherwise. A writer MUST store every plain posting in the
ordinal column and MUST NOT list it as carried.

A reader MUST refuse, when it loads the leaf, `w` above 16, `m` above `n`, a last carried index not
below `n` and a last carried end outside the section. On access it MUST refuse a carried value whose
begin is behind its end or whose end is behind the carried bytes, an entry with more than 64
ordinals and an ordinal above 65,535. It does not check that the whole carried list ascends: that
would be work per entry while loading (FMT-236). The page checksum protects the list (FMT-202), and
a disordered list can only give a wrong value, never a read outside the section. The
index code still checks what a carried value means (posting tags, FMT-290, marker lengths).

**Acceptance criteria.** Round-trip random mixes of plain postings, tombstones, long lists,
markers, empty values and arbitrary bytes, near-misses of a plain posting included (count 0 and 65,
a repeated or descending ordinal, ordinal 65,536, a missing or an extra byte). Pin ordinal widths 0
to 16, base 0 and 65,535, 512 entries of 64 ordinals, a leaf of tombstones only and one of carried
values only. Refuse each damaged field listed above through every reader.

### FMT-236 — HOT leaves are read as stored

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`adoptCompleteHOTLeaf`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`deserializeHOTLeaf`; [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java)
- **Verified by:** [HOTLeafSectionsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafSectionsPropertyTest.java); [ValidTimeScanWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/interval/ValidTimeScanWorkTest.java); [HOTLeafStoreLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLeafStoreLifecycleTest.java); [HOTLeafCacheAdmissionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/HOTLeafCacheAdmissionTest.java); [HOTLeafCodecAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafCodecAllocationTest.java); [HOTLeafPageRoutingIndexWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPageRoutingIndexWorkTest.java); [HOTLeafEnvelopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafEnvelopeTest.java); [HOTCompactFragmentReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/HOTCompactFragmentReadTest.java); [HOTProjectionImageTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTProjectionImageTest.java); [PostingGroupBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/PostingGroupBoundTest.java); [HOTLookupShapeWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HOTLookupShapeWorkBudgetTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The reason for this requirement is the November measurement: a packed leaf that is expanded when it enters the cache costs a cold read more than the smaller page saves.

A leaf that one stored image describes completely MUST stay in the stored form in memory, in the
leaf cache and in every reader. Loading it MUST NOT expand it into ordinary slots and MUST NOT do
work or allocate memory that grows with the number of its entries, except to copy the image as one
block. Two bounded exceptions exist. A leaf in suffix bytes (FMT-234 form 0) with 16 to 32 entries
MAY build the same routing index a leaf in ordinary slots has; bit columns need none. The immutable
image of a projection leaf that the metadata cache retains MAY hold one word for each key of at most
eight bytes and one for the place of its value, charged to that cache; an image that is not retained
MUST NOT. Entry spans, lengths and ordinals are therefore checked when they are read, not when the
page is loaded. A read that fails such a check on a leaf whose stamp is still valid is corruption; on an
invalid stamp it is retried
([HOT_INDEX_SPECIFICATION §4.9.3](../docs/HOT_INDEX_SPECIFICATION.md#493-optimistic-leaf-reads-seqlock-over-frame-slot-versions)).

A leaf that is merged from several fragments, and a leaf that a transaction changes, is kept in
ordinary slots. It is encoded when its page is written (FMT-217). A read-only transaction MUST NOT
encode.

A read of a stored leaf MUST NOT allocate more, read more pages or probe more entries than the same
read did with the length-prefixed slots. The existing budgets keep their bounds. A leaf that is read
in the memory it was decompressed into MUST read a word of its sections with one load wherever that
memory has eight bytes from the word on; only the last words of the memory are read with a check of
each byte.

**Acceptance criteria.** Load a stored leaf through the leaf cache and require that the cached leaf
is still in the stored form, holds no ordinary slot directory, and answers every lookup. Change a
copy of it and require that the cached leaf keeps its content. Overwrite the frame of a leaf in the
middle of a read and require a retry, not a result. Run the HOT work and allocation budgets
unchanged.

### FMT-237 — Change-log slab columns

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ChangeLogSlab.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogSlab.java); [ChangeLogSlabEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogSlabEncoder.java); [ChangeLogSlabDecoder.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogSlabDecoder.java); [ChangeLogStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogStorage.java):`write`, `read`, `put`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`exceedsLeafLimit`; [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`readHOTProjectionEntry`; [BitUnpackSimd.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/BitUnpackSimd.java):`pack`, `unpack`
- **Verified by:** [ChangeLogSlabTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogSlabTest.java) (frozen bytes, limits, damaged bytes); [ChangeLogSlabPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogSlabPropertyTest.java) (round trip against the entries); [ChangeLogVersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogVersioningTest.java) (all versioning strategies, revert, reopen, crash); [ChangeLogPassedLeafTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogPassedLeafTest.java) (size of a leaf, leaves passed on the way); [ChangeLogSlotReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogSlotReadTest.java) (fragments loaded for one slot); [HOTLeafLimitConsolidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLeafLimitConsolidationTest.java):`consolidationRespectsLeafBytesAcrossPublications`.; [ChangeLogTextTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogTextTest.java) (texts kept exactly or refused, chunks of every length)
- **Evidence class:** code+test
- **Gap/note:** Sizes and choices: [CHANGE_LOG_ENCODING.md](../docs/CHANGE_LOG_ENCODING.md); the maintainer accepted choices 1 to 15 on 2026-12-24 and, on 2026-12-25, choices 16 and 17, the size of a leaf; choice 16, a rule for the leaves a new slot passes, is replaced by TXN-313, by which such a leaf is not stored at all; open to change until the 1.0 format is frozen, on the condition that no read and no commit becomes measurably slower. The size limit is tested on the output buffer with a small limit, and the chunks of a large slab on their numbers, not with a slab of 2^31 bytes. The change log exists for JSON resources only.

A slab is the set of record changes of one source projection in one revision. It MUST be stored as
the byte sequence below, in chunks of 2,048 bytes under the slab keys of the change-log tree
([DISK_FORMAT](../docs/DISK_FORMAT.md)). Exactly this form exists.

Notation. `uvar` is the canonical unsigned stop-bit integer of `VarInt`, `svar` the same over the
zig-zag value. `lane(w, n)` is `n` unsigned values of `w` bits, value `i` at bit `i * w`, bits
counted from the least significant bit of the first byte. It takes `ceil(n * w / 8)` bytes, zero
bytes for `w = 0`, and the unused high bits of its last byte are zero. `bits(x)` is the position of
the highest set bit of `x`, 0 for 0.

| # | Field | Encoding | Limits |
|---:|---|---|---|
| 1 | magic | `53 43 4c 47` | |
| 2 | format | uvar | 5 |
| 3 | projection id | uvar | 0 to 2^31 - 1 |
| 4 | revision | uvar | 1 to 2^31 - 1 |
| 5 | base revision | uvar | 0 to revision - 1 |
| 6 | columns `C` | uvar | 1 to 65,535 |
| 7 | cell kinds | lane(3, C) | 1 to 7 |
| 8 | entries `N` | uvar | 0 to 2^31 - 1; with 0 the slab ends here |
| 9 | record keys | uvar first key, then N - 1 uvar gaps | gap at least 1, last key at most 2^63 - 1 |
| 10 | shapes `E` | uvar | 1 to N |
| 11 | row kinds | lane(2, 2E): before, after of each shape | 0 absent, 1 object, 2 unsupported |
| 12 | cell flags | lane(4, 2EC): the before row, then the after row of each shape | an absent row has only zeros |
| 13 | changed cells | lane(1, EC) | |
| 14 | differing cells | lane(1, EC) | 1 only if both cells carry a value |
| 15 | shape of each entry | lane(bits(E - 1), N) | below E; shapes are numbered by first use |
| 16 | strings `S` | uvar | 0 to 2^31 - 1 |
| 17 | string lengths, then the UTF-8 bytes | number lane of S values, bytes | absent if S is 0; strings are numbered by first use in field 18 |
| 18 | column values, column by column | see below | |

A cell *carries a value* if it is present and either representable or of kind timestamp. The value
lane of a column holds, for each entry in order, the before value if that cell carries one, then
the after value if that cell carries one, except where both carry one and the differing bit is 0:
the after value then equals the before value and MUST NOT be stored again. A column without values
occupies no byte.

A *number lane* of `n > 0` values is `svar base`, `u8 width` and, if the width is not 0,
`uvar divisor` and `lane(width, n)`. Value `i` is `base + divisor * lane[i]`. The writer MUST use the
smallest value as base, the greatest common divisor of all distances from it as divisor, and the
smallest width from 0 to 64 that holds the largest quotient. Kinds long, boolean, double, timestamp
and date store the 64-bit value of the cell. Kind string stores string numbers. Kind string set
stores a number lane of set sizes, then, if their sum `T` is not 0, a number lane of `T` string
numbers whose width is at least 1.

Bits of a changed-cell mask beyond the last column carry no meaning and are not stored.

*Invariants.* Decoding an encoded slab yields its projection, revision, base, kinds, record keys,
masks (columns only), row kinds, flags and every carried value. Encoding is a function of that
content: equal content gives equal bytes.

*Limits.* A revision whose slab would need more than 2^31 - 9 bytes MUST be refused before any
of its slots is written. A slab of any smaller size MUST be stored in full. Every other limit of the table is
one the capture cannot exceed; the constructor of a slab refuses a violation. A string with half a surrogate
pair, which UTF-8 cannot say, MUST be refused before any slot is written; no stored value has one (TXN-921).

*Size of a leaf.* If a slot would give its change-log leaf an ordinary size (FMT-211) of more than
16,512 bytes, the insert MUST split the leaf first, unless the leaf has one slot only. If all slots
of the leaf and the new one belong to one slab, the limit is 33,024 bytes instead. A half that the
new slot joins may be larger by that slot. A value that replaces one at least as long splits no
leaf. Leaf consolidation MUST decline a pair whose merged ordinary size, calculated with the
common prefix of the combined keys, exceeds the same limit. The larger limit applies only if the
combined prefix identifies one slab. A declined pair retains both source leaves. The limits are eight
and sixteen times a full chunk with 16 bytes
for its key and lengths. A commit stores the slots of its leaves again that are about to leave the versioning
window, so what a small commit stores grows with the leaf it ends in. Slab columns take about a quarter of
the bytes that stored rows took, so a leaf of the smaller size holds about as many slabs as one of 64 KiB did
with stored rows. No later commit adds a slot to a leaf of one slab, and a reader of the slab needs all of it:
sixteen full chunks are as many as a page of 64 KiB gets, because leaves split at a bit of the key. The limits
are the writer's; a reader MUST accept every leaf that is a valid page.

*Reading a slot.* A leaf of the change log holds the slots of many revisions, so most leaves have older
fragments. Outside a write transaction, a read of one slot MUST take it from the newest fragment that
holds it and MUST NOT load an older one. The extent and the chunks of a slab are in the newest fragment of
their leaf at the revision that wrote them, so reading a slab at its own revision loads no older fragment.
A reader MAY build the complete leaf after it has read several slots of one leaf.

*Damage.* The reader MUST refuse, with an error and without returning any entry, a slab that has
another magic or format, a number outside its limits, a non-canonical stop-bit integer, a non-zero
unused bit, a shape or string that no entry uses or that is out of order, string bytes that are not UTF-8, a
value whose reconstruction leaves the signed 64-bit range, a truncated lane or a trailing byte, and a chunk
directory whose length, chunk count or chunk sizes disagree. It MUST NOT allocate for a set or an entry
count that the remaining bytes cannot hold.

**Acceptance criteria.** Round trips of generated slabs against the entries they were built from;
frozen bytes of an empty slab and of one slab with every kind; each width from 0 to 64; the extreme
values of every kind; refusal of every truncation, of a trailing byte and of each rule under
*Damage*; reads after commit, reopen, revert and an unfinished commit under every versioning strategy; the slots
stored by a commit whose keys pass a full leaf, the size of every stored leaf after small and large
commits; the older fragments loaded for a slab read at its own revision with empty caches, and reads of every revision after such commits have
filled the window several times. For consolidation under each versioning strategy, same-slab
and mixed-slab pairs above their respective byte limits stay separate, pairs below the limits
merge, and repeated publications preserve that shape and the stored slots.

### FMT-238 — Change-log flag blocks

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ChangeLogFlagBlock.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogFlagBlock.java); [ChangeLogStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogStorage.java):`provenance`
- **Verified by:** [ChangeLogFlagBlockTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogFlagBlockTest.java) (frozen bytes, limits, damaged bytes); [ChangeLogFlagBlockPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogFlagBlockPropertyTest.java) (sequences of changes against a map); [ChangeLogVersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogVersioningTest.java); [ChangeLogStorageTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogStorageTest.java) (wide rows, slots per maintenance, lookups per read); [ChangeLogLookupAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogLookupAllocationBudgetTest.java) (a lookup allocates its row only)
- **Evidence class:** code+test
- **Gap/note:** Sizes and choices: [CHANGE_LOG_ENCODING.md](../docs/CHANGE_LOG_ENCODING.md); accepted by the maintainer on 2026-12-24, open to change until the 1.0 format is frozen.

A record is *exceptional* if it is not an object or one of its cells carries a flag other than
presence. The change log MUST keep the kind and the flags of every exceptional record and nothing
about any other. The exceptional records of one range of 1,024 record keys, `block = key >>> 10`,
MUST share one flag block. Its slots have the 10-byte key
`01 | block u56 big-endian | part u16 big-endian`. Exactly this form exists.

Part 0 holds, in the notation of FMT-237:

| # | Field | Encoding | Limits |
|---:|---|---|---|
| 1 | records `n` | uvar | 1 to 1,024 |
| 2 | flag rows `D` | uvar | 1 to n |
| 3 | base | svar | -1,023 to 1,023 |
| 4 | stride | uvar | 0 to 1,023 |
| 5 | width `w` | u8 | 0 to 10 |
| 6 | residuals | lane(w, n) | |
| 7 | row of each record | lane(bits(D - 1), n) | below D |
| 8 | flag rows | D times lane(3, C + 1) | only if part 0 stays within 2,048 bytes |

The offset of record `i` in its block is `base + i * stride + residual[i]`; offsets ascend strictly
within 0 to 1,023. The writer MUST use `floor((last - first) / (n - 1))` as stride, 0 for one record.
Value `c` of a flag row holds the flags of column `c`: unrepresentable is bit 0, non-integral bit 1,
non-double bit 2. Value `C` is 0 for an object and 1 for anything else. Each row is used, and none is
that of an unexceptional record. Two rows MAY be equal: a writer MUST use a row it has read in place of an
equal new one, but MUST NOT read a part only to look for an equal row.

If field 8 would exceed part 0, part 0 ends after field 7 and the rows follow in parts of their own. With
`B` the bytes of a row, `K = max(1, floor(256 / B))` rows share a part and a row takes
`R = ceil(B / 2,048)` parts. Row `d` MUST begin in part `1 + floor(d / K) * R` at byte `(d mod K) * B`, and
every part is full except the last of a row and the last of the block. Fields 1 to 7 fit part 0 for every
legal block, and part numbers stay below 12,289.

A block without records has an empty part 0. Parts that a block no longer uses MUST be empty.
A flag row keeps its number while a record uses it, except that the last row takes the number of a row
that is no longer used. A new row takes the number of the row it replaces if nothing else uses that one.
A change of one record therefore writes part 0 and at most the parts of two rows, and only one part if
its row is replaced outside part 0.

*Reads.* Looking up one record MUST read part 0 and, only if the rows lie outside it, the parts of that
record's row. It MUST decode in place, without expanding the block, and MUST NOT need more slot
lookups than one directory slot and one slot per 2,048 columns. Outside torn reads that are repeated, it MUST
allocate nothing but the row it returns. It MUST search only the records that base,
stride and width allow to have the offset: one record if the residuals have width 0.

*Writes.* One maintenance MUST write each part at most once per 4,096 changed records or 1 MiB of
changed flags, and only if its bytes change. It MUST NOT hold more than that in memory; equal flags of
consecutive changes count once. Changes MUST be visible to reads of the same maintenance at once.
A record whose flags stay as they are MUST cost no more slot lookups than a read of that record, and a
block in which no flags change MUST NOT be expanded. A maintenance that changes one record MUST NOT look up
more than four slots per 2,048 columns, whatever number of rows its block has.

*Damage.* A lookup MUST refuse a part 0 whose fields 1 to 5 leave their limits, whose length is not
the one these fields determine, or whose offset or row number met on the way leaves its limit, and
a missing or shortened row part. A writer that changes a block MUST in addition refuse offsets that do
not ascend, a row that no record uses, non-zero unused bits, and in the rows it reads a row without a flag
and a kind above 1. It MUST NOT write a block it refuses. A lookup leaves those checks to the page checksum (FMT-202).

**Acceptance criteria.** Generated sequences of insert, change and delete against a map, with reads
between them; frozen bytes; every record count; blocks at the 2,048-byte boundary; 1 to 65,535
columns; each rule under *Damage*; counts of slots written and looked up, for blocks in which every record
has a row of its own too; commit, reopen, revert and
an unfinished commit under every versioning strategy.

### FMT-239 — Change-log leaves as integer lanes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTLeafBody.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBody.java); [HOTLeafBodyWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafBodyWriter.java)
- **Verified by:** [ChangeLogLeafLaneTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogLeafLaneTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The bound is a sum over lanes that the leaf does not store in this shape; the test and `ChangeLogCensusMain` compute it from the entries of each leaf.

A leaf of index type 13 MUST store its key suffixes, their lengths and the lengths of its values in
the sections of FMT-234 and FMT-235, value form 0. Let `n` be the number of slots. The bytes of the
two sections that are not slot values MUST NOT exceed 64 plus the sum of four lanes. The offsets of
the slots in the ordinary form of the leaf, the suffix lengths and the value lengths are one lane
each and count `ceil(n * w / 8)` bytes, where `w` is the width of the largest difference to the
smallest value in the lane; a lane whose values are all equal takes no byte per slot. The suffixes
count `ceil(n * b / 8)` bytes for each eight bytes of the longest suffix, where `b` is the number of
bit positions from the first in which two suffixes differ to the last, because the leaf keeps bit
positions and not differences (FMT-234). The bound is for suffixes of up to 24 bytes, which no key
of the change log exceeds.

Slot values MUST stay contiguous and unencoded, because flag blocks and operand blocks are read in
place. A lookup in a leaf that one stored image describes MUST search the encoded keys, and a cache
MUST keep such a leaf as it is stored. A leaf merged from several fragments is in ordinary slots
(FMT-236). Every rule of FMT-211 about order, limits and exact consumption applies.

**Acceptance criteria.** A leaf count over a store with slabs, flag blocks and operand blocks meets
the bound; every slot reads back after commit and reopen under every versioning strategy; a cached leaf
that one stored image describes is still in the stored form.

### FMT-240 — Integer lane of a projection column body

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionIntegerForms.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIntegerForms.java):`encode`, `decodeInto`, `translate`; [ProjectionIndexRowGroupCodec.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowGroupCodec.java):`encodeForBitPacked`, `decodeForBitPackedColumnInto`, `unpackInto`, `unpackScaledInto`, `unpackMappedInto`, `sumPacked`, `sumMapped`, `SegmentOutput`; [ProjectionColumnSegmentFoldScan.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionColumnSegmentFoldScan.java); [ProjectionIndexHOTStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexHOTStorage.java):`putColumnSegmentSlot`
- **Verified by:** [ProjectionIntegerFormsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsTest.java); [ProjectionIntegerFormsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsPropertyTest.java); [ProjectionIntegerFormsStoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsStoreTest.java); [ProjectionIntegerFormsAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsAllocationTest.java); [NarrowCodeUnpackTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/NarrowCodeUnpackTest.java); [ProjectionIntegerFormsScanTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsScanTest.java); [ProjectionIntegerFormsPlacementTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsPlacementTest.java); [ProjectionIntegerFormsWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIntegerFormsWorkBudgetTest.java); [LaneDecoderEquivalenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/LaneDecoderEquivalenceTest.java)
- **Evidence class:** code+test
- **Gap/note:** The forms, their limits and the placement were decided by the maintainer on 2026-12-24: all eight choices of [PROJECTION_INTEGER_FORMS.md](../docs/PROJECTION_INTEGER_FORMS.md#choices-decided-by-the-maintainer), as recommended there; they can still change until the 1.0 format is frozen. That document also counts the bytes each form saves. On 2026-12-25 the maintainer added a condition for every part of the 1.0 format: no measurable slowdown of a read or a commit. [What costs more than before](../docs/PROJECTION_INTEGER_FORMS.md#what-costs-more-than-before) lists the counted differences, and [the timing plan](../docs/PROJECTION_INTEGER_FORMS.md#timing-plan) names the kit that decides. Gaps: instructions are counted by hand, and a standing test sees only which loop runs, what is allocated and how far a search goes; the timed comparison has not run.

The BODY segment of a projection column whose cells are integers (long, timestamp in epoch
seconds, date in epoch days, global string identifier, per-segment string identifier) ends with
one *integer lane*. The lane follows the flags, bounds and presence of the segment and holds one
cell for each of the row group's `n` rows, 1 to 1,024, rows without a value included. It starts
with a nine-byte head and has one of three forms, chosen by the selector.

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | 8 | base: i64 LE, the smallest cell |
| 8 | 1 | selector: u8 |
| 9 | | the rest of the selected form |

| Selector | Form | Rest of the lane | Cell |
|---|---|---|---|
| 0 to 56, 64 | plain | `n` codes of *selector* bits | base + code |
| 66 | common divisor | divisor: i64 LE; width: u8; `n` codes of *width* bits | base + divisor × code |
| 67 | dictionary | count − 1: u8; entries 1 to count − 1: i64 LE each; `n` codes of `bits(count − 1)` bits | entry[code], entry[0] = base |

`bits(x)` is the number of significant bits of `x`. Codes are packed without gaps, the first code
in the lowest bits of the first byte, and the run is filled with zero bits to a whole byte. Plain
codes are unsigned; the sum is taken modulo 2^64. Selector 65 is the decimal form of double
columns and does not occur in an integer column. 57 to 63 and 68 to 255 are not assigned.

**Limits.** A lane of fewer than 64 rows is plain. The divisor is at least 2. Its codes have 1 to
28 bits. A dictionary has 2 to 256 entries, and at most one for every four rows, in strictly
ascending signed order, so its codes have 1 to 8 bits and order as the cells do. A 1.0 writer
MUST NOT emit a form outside these limits.

**Selection.** The writer MUST choose from the cells alone, so equal cells give equal bytes:

1. Take the plain form, with the smallest width that holds the range and 64 in place of 57 to 63.
2. If the plain width is 64, or a new form would exceed a limit, that form is not a candidate.
3. The divisor is the greatest common divisor of all differences to the base. The dictionary holds
   exactly the distinct cells.
4. Take the shorter candidate, the divisor on a tie, if the whole BODY segment then has at most
   nine tenths of its plain length. Otherwise keep the plain form.

What happens at a limit is therefore always the same: the plain form, with the bytes it had before
this requirement. No cell value, count of distinct cells or divisor makes a write fail.

The limits come from the reads. A code of at most 28 bits leaves room for two codes in one 8-byte
load, and one of at most 8 bits for eight, which pays for the multiplication or the table load. The
divisor and the entries are read once per row group, which 64 rows, and four rows for each entry,
pay for. A 64-bit lane is read without unpacking, so no other form reads it as cheaply.

**Reading.** The forms MUST give the same cells, bounds, presence and query answers as the plain
form of the same cells. Every read route that serves a plain lane MUST serve the new forms; none
may decline for them. A scan that filters straight from the segment MUST compare codes with the
literal translated once per row group, not decode the cells first:

| Comparison with `v` | Divisor: `q = (v − base) / divisor` | Dictionary |
|---|---|---|
| `> v`, `<= v` | code compared with `floor(q)` | code compared with the last entry `<= v` |
| `>= v`, `< v` | code compared with `ceil(q)` | code compared with the first entry `>= v` |
| `= v`, `!= v` | the exact quotient, or no code | the position of `v`, or no code |

A read MUST NOT execute more instructions per value, touch more cache lines per value, read more
pages or allocate more than the plain form does. A thread MAY keep one table of 256 entries.

**Work.** These costs change no result and are therefore bounded here. "Before" is the plain form
alone, as it was written and read before this requirement.

- *Sum.* A sum over plain or divisor codes MUST load each word of the run once, or once per code of
  32 bits and more where one instruction loads it. It MUST add up codes of up to 31 bits in blocks
  of eight, four or two within a word, whichever is the most that 63 bits hold. Sums and extremes of
  a lane without codes MUST come from its base and the number of rows, not from its cells.
- *Decoding.* The codes of a plain run and of a divisor form of up to 28 bits MUST be taken two from
  one load. A plain run of wider codes MUST load each of its words once, not once per code, where
  eight bytes are put together one by one, as on the JVM by default. Where one instruction loads
  them, as in a native image, it MUST load once per code. A sum of blocks MUST look for the end of
  the bytes only for those that end behind the last whole word. A run that ends behind its segment
  MUST be refused before the first cell is written. A decoder of a lane MUST take the bytes and a
  position and MUST NOT need an object to give back the next one.
- *Pruned row groups.* A scan that skips a row group by its bounds MUST read nothing else of its
  segment, and one that skips it by its presence nothing of its lane.
- *Literals.* A filter over a dictionary MUST read the entries of a row group once, also for a range:
  the first bound reads them in order and checks them, the second MUST look at no more than nine.
- *State of a scan.* A scan MUST NOT allocate for the lanes it reads: a thread keeps one state per
  column of a scan and uses it again. A scan without a filter allocates nothing.
- *Search for a divisor.* A writer MUST stop as soon as the divisor of the cells it has seen is too
  small for the form to be chosen, and MUST divide no cell by it: a division takes longer than all
  other work on a cell.
- *Search for entries.* A writer MUST look for the dictionary entry of a cell once, at no more than
  two places on average, however many entries there are, and MUST stop when the entries are too many
  for the form to be chosen.

**Refusals.** A reader MUST refuse a lane with an unassigned selector, a divisor below 2, a code
width of 0 or above 28 in the divisor form, a dictionary count byte of 0, entries not strictly
ascending from the base, or a run of codes or entries that ends behind the segment. It MUST do so
before it returns a cell. Damage inside a run of codes is not visible in the lane; the length and
XXH3-64 of the segment in the row-group descriptor refuse it, as they do for the plain form. A
dictionary code beyond the last entry MUST NOT read outside the table or deliver a value of another
segment.

**Placement.** A segment of at most 512 bytes lies in the HOT leaf, a longer one in a page of its own.
A BODY segment in a new form counts with the least length its plain form can have: for a dictionary
that of the range from the first to the last entry, for a divisor that of the range
`divisor × 2^(width − 1)`. A leaf is written again with every commit that touches it, so without this
rule a small commit would write bodies that the plain form keeps out of it. No body gets a page that
its plain form does without. A reader follows the slot's own marker and does not apply the rule.

An outer codec (FMT-216) stays possible for the segment as a whole and is not part of this
requirement.

**Acceptance criteria.** Round-trip generated cells against a plain array for all plain widths 0
to 64 and code widths 1 to 28 and 1 to 8, with extreme values, one row, a full row group and
missing rows. Pin the bytes of one lane of each form. Pin the selection on both sides of each
limit: divisor 1 and 2, code width 28 and 29, 256 and 257 distinct cells, a quarter of the rows
and one more, 63 and 64 rows, plain width 56 and 64, a saving just at and just below a tenth.
Compare every comparison, sum and extreme of the direct scan with the plain form. Refuse each
damaged head, and each flipped bit through the descriptor. Compare the place of each body with
that of its plain form. Repeat updates, deletes, revert, reopen and an interrupted commit under
all four versioning strategies against a model. Count allocations, page reads and executed
instructions against the plain form.

### FMT-241 — Node-history page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeHistoryEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryEncoder.java):`write`; [NodeHistoryLanes.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryLanes.java); [RevisionListCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/RevisionListCodec.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`NODE_HISTORY_PAGE`, `writeNodeHistory`; [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`REVISION_REFERENCES_NODE`
- **Verified by:** [RevisionListCodecConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RevisionListCodecConformanceTest.java); [NodeHistoryPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPageConformanceTest.java); [NodeHistoryPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPagePropertyTest.java); [NodeHistoryRunsStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeHistoryRunsStoreConformanceTest.java); [NodeHistoryCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/NodeHistoryCrashRecoveryTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java); [NodeHistoryFirstPageWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryFirstPageWorkBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-24. The maintainer decided on 2026-12-25 on the layout and on the recommendation in each of its [13 choices](../docs/NODE_HISTORY_LAYOUT_STUDY.md#choices-a-maintainer-could-take-differently); they can change until the format is frozen, and hold on the condition that neither a read nor a commit is measurably slower than on main. The encoding of long lists was changed after that decision to hold the condition, and awaits confirmation. It stays partial until a paired timing has shown that. It replaces the slotted record page (page kind 1) for index type 3; stores written before are not read (FMT-401, FMT-404). The counts behind it and the choices a maintainer could take differently are in [NODE_HISTORY_LAYOUT_STUDY.md](../docs/NODE_HISTORY_LAYOUT_STUDY.md). XML resources write no node history ([VER-207](VER-versioning-bitemporal.md#ver-207--node-history-across-reverts)), so the page holds JSON history only.

A leaf page of the record-to-revisions index (index type 3) MUST be written as a *node-history
page*: page kind `21`. A page of kind 1 MUST NOT carry index type 3 and a reader MUST refuse one
that does. A node-history page covers the 1,024 consecutive node keys of its page key. For each of
them it says one of three things: *no entry*, *removed*, or a *revision list*, which is one or more
strictly ascending revisions from 0 to 2^31 - 1. "Removed" and "no entry" differ in a page
fragment: a removed entry hides an older fragment's entry, a missing one does not. The document
root, node 0, has no history. The first page of a new resource MUST say "removed" for it and
nothing else: a fragment that says something of all 1,024 nodes is complete and is read without
older ones, and the first page would otherwise never be.

*Runs.* A *run* is a maximal group of neighbouring node keys that say the same. Only the first slot
of a run and what the run says are stored. Slots before the first stored run have no entry, and the
first stored run is never "no entry". Every distinct list is stored once per page.

*Bytes.* All multi-byte integers are little-endian. `varint` is an unsigned LEB128 integer of
minimal length. `bits(n)` is the number of bits of n without leading zeros, and `bits(0)` is 0. A
*packed lane* of n values of width w occupies ceil(n·w / 8) bytes; value i starts at bit i·w, least
significant bit first, and the unused bits of the last byte are zero. The image consists of the
fields below in this order and ends after the last one.

| Field | Bytes | Meaning and limits |
|---|---|---|
| page kind, version, flags | 3 | FMT-201. Flag `0x01`: some run is removed. `0x02`: the page has long lists. `0x04`: the page has overflow references. `0x08`: the page has joined lists (FMT-244). `0x40`: the checksums of the older fragments follow the envelope, in front of the page key (FMT-249). `0x80`: an extension block follows (FMT-203). Every other bit is zero |
| page key | varint | 0 to 2^53 - 1 |
| page revision | varint | 0 to 2^31 - 1 |
| salt | 8 | FMT-206 |
| run counts | 4 varints | how many runs start in slots 0–255, 256–511, 512–767 and 768–1023; each 0 to 256. Their sum is R |
| short lists | varint | S, the lists of 1 to 10 revisions, 0 to R |
| base, first width, delta count, delta width | varint, byte, varint, byte | only when S > 0. The smallest first revision of a short list; the width F of the lane *firsts*; the number T of deltas, 0 to 9·S; the width W of the lane *deltas*, a byte that is present only when T > 0. F and W are 0 to 31 |
| long lists | 2 varints | only with flag `0x02`: L, the lists of 11 or more revisions, 1 to R, and the number B of the bytes of all of them |
| codes | lane, R values | what each run says: 0 no entry, 1 to S a short list, S+1 to S+L a long list, S+L+1 removed. The width is bits(S + L), or bits(S + L + 1) with flag `0x01`. Joined lists take the numbers between the long lists and "removed" (FMT-244) |
| firsts | lane, S values, width F | first revision of each short list minus the base |
| ends | lane, S+1 values, width bits(T) | only when T > 0: value 0 is 0, value i the number of deltas of the short lists 1 to i |
| deltas | lane, T values, width W | for each short list in turn, each revision after the first minus its predecessor minus 1 |
| starts | R up to 128 runs, else 128 | with at most 128 runs one byte each: the first slot of the run, modulo 256, in ascending slot order. With more a map of the 1,024 slots, in which bit s modulo 8 of byte s / 8 is set when a run starts at slot s |
| long ends | lane, L+1 values, width bits(B) | only with flag `0x02`: value 0 is 0, value i the number of bytes of the long lists 1 to i |
| long bytes | B | only with flag `0x02`: each long list as a *packed history* |
| overflow count, hash form, key width, slots, frame numbers, hashes | varint, byte, byte, 2 each, width each, 4 each | only with flag `0x04`: how many slots have an overflow page, 1 to 1,024; the hash form and frame-number width of FMT-249; the slots in ascending order; the frame numbers of their overflow pages in the same order; with hash form 4 their checksums in the same order. Such a slot has no entry in the runs |

*Packed history.* The bytes of one long list: a varint n, the number of its revisions, a varint for the
first revision, and then blocks for the gaps in front of the further revisions, each gap a revision
minus its predecessor minus 1. The gaps are taken in groups of 32; the last group is what is left. A
block covers one group and holds its g gaps, or it covers several groups whose gaps repeat, and holds
the first g of them:

| Field | Bytes | Meaning and limits |
|---|---|---|
| head | 1 | Bits 0–4: the width w. Bit 5: the block has outliers. Bit 6: its gaps repeat. Bit 7 is zero |
| period, groups | 2 | only when gaps repeat. Bits 0–5 of the first byte: the period p, 1 to 32. Bit 6: the first gap of the block stands alone in front of the repetition, only in the first block of a list. Bit 7 is zero. The block holds g = p gaps, or p + 1 with bit 6, at most 32 and fewer than it covers. The second byte: how many groups it covers, 1 to 64, none of them empty |
| outlier width, outlier count | 2 | only with outliers: e, 1 to 31 - w, and x, 1 to g |
| low bits | lane, g values, width w | the lowest w bits of each gap |
| outliers | lane, x values, width 5 + e | only with outliers, for each gap of more than w bits, in ascending order: its number in the block in the lowest 5 bits, and above them the gap without its lowest w bits |

Each further gap that a repeating block covers equals the gap p places before it.

A few long gaps among short ones therefore do not widen the others, and a node that changes at
regular intervals costs the same few bytes however often it changed. The width e MUST be the
smallest that holds the outliers. Of all widths w the writer MUST take the one that makes the block
shortest, and of several the largest. Of all repetitions that begin at a block and cover at least 8
gaps more than they hold the writer MUST look at the one that covers the most groups, among these at
the one with the shortest period, and with a gap standing alone only if that period does not hold
for it. It MUST write that repetition if it takes fewer bytes than the block of the first group
alone would, plus one for each further group, and the block of one group otherwise. A repetition
therefore never makes a list longer. A record of kind 35 with more than 10 revisions, which exists
in overflow pages and in pages under modification, carries the same bytes behind its kind, a
compression flag of 1 and their number as an i32, so a list moves between record and page without
being decoded.

Short lists MUST be numbered from 1 in the order in which the runs first use them, and long lists
likewise from S+1. The first and delta widths MUST be the smallest that hold their lane. One
content therefore has one image, apart from the salt, on a page without joined lists.

*Limits.* A list whose record image (record kind 35) exceeds the inline limit of 1,023 bytes MUST be
kept in an overflow page, as every oversized record is. No list takes more bytes as a packed history
than in the integer encoding of the record kind before 1.0, so no list needs an overflow page that
did not need one. A page whose slotted working form had no room for an entry
keeps that entry in an overflow page as well. Every entry costs fewer bytes here than in the
slotted form, so whatever that form holds fits a node-history page and its largest page frame. A
writer MUST refuse to write, before any byte of the page is emitted, an entry that is neither a
removed marker nor a revision list, and a list that is empty, not strictly ascending or holds a
negative revision. A reader MUST refuse the record of a history in an overflow page, with the key of
its node, if it ends behind its kind, if its compression flag is neither 0 nor 1, or if its number is
not positive or counts more than the bytes behind it hold, before it allocates anything for the list.

*Room left.* Flag bits `0x10` and `0x20` are unassigned, and a 1.0 reader refuses them. A lane of
values beside the lists, or an encoding of the whole page, would take one of them under FMT-403.

**Acceptance criteria.** Pin the bytes of an empty page, a full page of one run, a page with every
section, and a page whose lists use width 0 and width 31. For arbitrary contents compare the page
with a plain map after writing and reading; cover every width, 0, 1, 128, 129 and 1,024 runs, lists of 10 and
11 revisions, blocks of 31, 32 and 33 gaps with and without outliers, gaps that repeat with every period up to 34 in front of, behind and between others, revisions 0 and 2^31 - 1 and both sides of the inline limit. Require equal images
for equal contents whatever the order of the writes. Require the same histories under each
versioning strategy, after deletes, reverts, a crash and a cold reopen. Require that a page of kind
1 with index type 3 is refused.

### FMT-242 — Refusal of a damaged node-history page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeHistoryFrame.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryFrame.java):`read`, `checkRunsAndMarkSlots`, `checkShortLists`, `checkLongLists`, `lookup`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`readSlottedIndexType`
- **Verified by:** [NodeHistoryPageRefusalConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPageRefusalConformanceTest.java); [NodeHistoryPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPageConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-24 with FMT-241, and decided with it on 2026-12-25. The page checksum (FMT-202) finds accidental damage first; these rules hold when the checksum is off or matches.

A reader MUST check a node-history page before it exposes any entry, and MUST refuse the page with
an error that names the page key and what is wrong when one of the following does not hold. A
refused page keeps no memory frame. It MUST check a count
against its limit and against the bytes that remain before it allocates for the count or reads the
field it describes, and it MUST NOT return an empty or shortened history for a refused page.

1. The envelope, every count and every width of FMT-241 is within its limits, every varint has its
   minimal length, and the image ends exactly after its last field. The lanes fit the largest page
   frame, 256 KiB.
2. Within each quarter of the slots the starts ascend strictly. A map of starts has in each quarter
   as many bits as the run count of the quarter says.
3. No run's code exceeds the largest code of the page, neighbouring runs have different codes, and
   the first run has an entry.
4. Lists are numbered in the order of first use and every list is used. With flag `0x01` some run is
   removed.
5. The smallest value of *firsts* is 0; the widths F and W are the smallest that hold their lanes;
   unused bits are zero.
6. *Ends* starts at 0, never descends, gives no list more than 9 deltas and ends at T. No revision
   of a short list exceeds 2^31 - 1.
7. *Long ends* starts at 0, ascends strictly and ends at B. A long list has at most 1,017 bytes, its
   number of revisions is a varint of minimal length and at least 11, and no more than its bytes can
   hold: 1 plus 683 for each byte behind the number and the first revision, because the shortest
   block that covers 64 groups has three bytes.
8. Overflow slots ascend strictly, are below 1,024 and have no entry in the runs. Their frame numbers and the shared width satisfy FMT-249.

The revisions inside a long list are decoded by the lookup that asks for the list. That lookup MUST
refuse a list whose bytes do not follow the rules of a packed history, do not end with its last block,
or lead to a revision above 2^31 - 1. A width that is not the best one is no damage that a lookup has
to find. A revision above the page revision is not damage: the first pages of a resource carry an
earlier revision than their entries.

**Acceptance criteria.** For each rule write by hand an image that breaks only this rule and
require a refusal. Refuse every proper prefix of a valid image and every image with a byte
appended. For seeded single-byte changes require a refusal or a page whose every lookup returns or
refuses; no other error and no allocation beyond the bounds above.

### FMT-243 — Node history is read in place

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeHistoryFrame.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryFrame.java):`lookup`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`readNodeHistory`, `mergeNodeHistory`, `copyNodeHistoryRuns`; [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`getEncodedNodeHistory`
- **Verified by:** [NodeHistoryPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPagePropertyTest.java); [NodeHistoryIntoSlotsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryIntoSlotsConformanceTest.java); [NodeHistoryLookupAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryLookupAllocationBudgetTest.java); [NodeHistoryReadWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryReadWorkBudgetTest.java); [NodeHistoryReadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryReadAllocationBudgetTest.java); [NodeHistoryRunsStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeHistoryRunsStoreConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-24 with FMT-241. Instruction and cache-line counts are in [NODE_HISTORY_LAYOUT_STUDY.md](../docs/NODE_HISTORY_LAYOUT_STUDY.md#work-per-lookup); they are counts of named pages on one machine. The maintainer accepted the form on 2026-12-25 on the condition that neither reads nor commits are measurably slower than on main; the paired timing that shows it has to follow, and the requirement is partial until then.

A page read from storage MUST keep the lanes of FMT-241 encoded in memory, as they are stored. A
lookup finds its run without a search, so that its work does not grow with the runs of the page,
and reads the run's code and its list; it MUST NOT expand the page or a lane. The memory frame MAY
hold, in front of the lanes, the ordinary page header, a populated-slot bitmap, the offsets of the
lanes, and a map of the 1,024 slots with one bit for each start and the number of starts before
each word, all derived on load. A lookup does not read the lane *starts*, which therefore stands
behind the lanes that it reads. A page under modification keeps the slotted form of an
uncommitted page and is encoded when it is written.

A lookup of one node's history MUST allocate nothing beyond the record it returns and its revision
array, for a list of at most 10 revisions, and MUST read no page that the same lookup in a slotted
page would not read. Reading a page whose fragments have to be merged MUST combine them in the
encoded form: for each node key the newest fragment that says something wins, whether it says a
list, "removed" or an overflow reference. The result MUST answer as the pages of the versioning
strategy (VER chapter) answer, and its frame MUST be the one that a page with the same entries has
when it is read from storage, unless a fragment has joined lists (FMT-244). A merged page that exceeds the largest page frame takes the slotted
form of a page under modification, and an entry without room there an overflow page in memory.

A fragment that is read for modification gives its entries to the slotted page run by run: the list
of a run MUST be decoded at most once, whatever the number of its nodes. The slotted page MUST then
hold what it would hold if each node had been copied by itself: the slots that a newer fragment has
filled keep their entries, the heap counts no byte of a replaced entry as used, and the marks of the
slots to preserve stand for the same nodes. The slotted page MUST take a larger frame only when the images
that it holds and the next one do not fit into the frame it has. An entry goes to an overflow page only when its
image, with the bytes for a Dewey ID, is longer than 1,023 bytes or the largest frame has no room for it.

**Acceptance criteria.** Budgets for page reads and for allocated bytes of a lookup, cold and warm.
For arbitrary fragments, in which a newer one adds, replaces, removes and moves entries to overflow
pages, compare the merged page with a plain map, and its frame with the frame of the same entries
read from one page. Copy arbitrary choices of slots from an arbitrary page into an arbitrary slotted
page and compare entries, heap counters, marks and the written image with a plain model. Fill a frame
to its last byte and one byte beyond, for each frame size, and compare the frame and the overflow pages.

### FMT-244 — Joined lists of a node-history page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeHistoryJoiner.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryJoiner.java):`join`; [NodeHistoryEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryEncoder.java):`write`; [NodeHistoryFrame.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryFrame.java):`joinedList`, `checkJoinedLists`; [NodeHistoryCommonLists.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeHistoryCommonLists.java):`of`, `get`; [SlottedCommonLists.java](../bundles/sirix-core/src/main/java/io/sirix/page/SlottedCommonLists.java):`get`, `with`; [RevisionListCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/RevisionListCodec.java):`join`
- **Verified by:** [NodeHistoryJoinedListsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryJoinedListsConformanceTest.java); [NodeHistoryJoinedListsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryJoinedListsPropertyTest.java); [NodeHistoryCommonListsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryCommonListsTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 on the maintainer's request, after a count of the joined 1.0 format: nodes that were added at different times and then change in the same commits stored up to 2.4 times the bytes of main. The maintainer accepted it on 2026-12-26, if a lookup is no slower than on main; the counts are in [NODE_HISTORY_LAYOUT_STUDY.md](../docs/NODE_HISTORY_LAYOUT_STUDY.md#joined-lists).

A page MAY hold long lists (FMT-241) of nodes that change together as *joined lists*. A *common
list* of the page says the revisions they share, and each joined list has an *own part*, which is a
list of one or more strictly ascending revisions as well. The first revision of the own part is the
first revision of the joined list. Behind it, a revision belongs to the joined list when it is in
the own part or in the common list, but not when it is in both. The revisions of the common list up
to the first own one say nothing. A node that was added later than others, that misses a common
change or that changes once by itself therefore costs only that revision.

With flag `0x08` the page has J joined lists and M common lists. The flag requires flag `0x02`; L may
then be 0. The page has these fields and changes to those of FMT-241; without the flag nothing of it
is there, and the image is the one of FMT-241:

| Field | Bytes | Meaning and limits |
|---|---|---|
| joined lists | 2 varints | behind L and B: J, 1 to R, and M, 1 to J |
| codes | as before | S+L+1 to S+L+J a joined list, S+L+J+1 removed; the width is that of the largest code |
| long ends | lane, L+J+M+1 values, width bits(B) | the bytes of the long lists, then of the own parts, then of the common lists |
| common numbers | lane, J values, width bits(M - 1) | behind the long ends: the common list of each joined list, from 0 on. No bytes with one common list |
| long bytes | B | each of the lists that the long ends count as a packed history |

Joined lists are numbered in the order in which the runs first use them, and common lists in the order
in which the joined lists first use them. No run names a common list. The own part and the common list of a
joined list MUST NOT have more than 1,015 bytes together, so that a page under modification can hold
both side by side in one slot.

*Writer.* Which lists it joins is the writer's choice, and no choice is damage. A writer MUST join only
long lists, MUST NOT join any where that makes the page longer, and MUST NOT join a list to a common
list of more than twice its own number of revisions, which bounds what a lookup decodes by what it returns. The choice may depend on the joins that the page had when it was read, so two pages with the same
entries can have different images here. A page whose long lists have fewer than 16 bytes on average, or
that has fewer than four of them, MUST be written without looking at the revisions of a list, unless it
already had joined lists. Without joined lists, a page on which no two of five sampled lists share four of their last
eight revisions MUST be written without looking at any other list. A writer MUST NOT compare a list of a page with
more than a fixed number of common lists, however many the page has.

*Reader.* A lookup of a joined list decodes its own part and its common list and no other list. However many
lookups a loaded page serves, one after the other, it MUST decode a common list for the first of them that needs it
only: the page keeps the decoded list as long as it lives, and a later lookup copies it and applies the own part.
Lookups that need the list at the same time for the first time MAY each decode it, and each of them MUST return the
right revisions. A page keeps at most 65,536 bytes of decoded common lists, counted as 4 bytes for each revision and
24 for each list: the longest run of its common lists from number 0 on that stays within it. A lookup decodes any
other common list each time. The size by which a cache charges the page MUST contain the whole of these bytes from
the time the page is loaded, whether the lists are decoded yet or not, and MUST NOT count them as an allocator frame
(MEM-202). A page without joined lists keeps nothing and has the size it had. A list that is no packed history is
refused by every lookup that needs it, and not kept. A lookup of the transaction in a page under modification
MUST NOT decode the common list of a slot either when the page still keeps the one with the same bytes: such a page
keeps at most eight lists and 65,536 bytes, their stored bytes included, and starts anew with the next list that finds
no room. A merge
of fragments MUST keep joined lists as the fragments hold them, without decoding one. A page under
modification MUST take the entry of a joined list without decoding it as well: its slot holds the bytes of
the own part and of the common list side by side. That form exists in memory only; the record of kind 35 in
an overflow page has the whole list, and a reader MUST refuse one that has not.

*Damage.* Beside the rules of FMT-242 a reader MUST refuse a page with flag `0x08` when J or M is
beyond its limits or flag `0x02` is missing; when a common number is not below M, a common list is
used by no joined list, or a bit behind the last common number is set; when joined or common lists are
not numbered in the order of first use or a joined list is not used; when an own part and its common list exceed
1,015 bytes; and when the count in front of an own part or a common list is no varint of minimal length,
0, or more than its bytes can hold. A lookup MUST refuse an own part or a common
list whose bytes are not a packed history.

**Acceptance criteria.** Pin by hand the image of a page with joined lists and compare every lookup
with a plain model: own parts of one and of many revisions, a first own revision in front of, equal
to, between and behind the common ones, one that leaves out a common revision, and two common lists.
For arbitrary groups of lists with missed and extra changes compare the written page, a merge of
its fragments and a copy into slots with a plain map, and require that the image is never longer than
that without joined lists. For each damage rule write an image that breaks only this rule. Require
that a page without such groups has the image of FMT-241, and that a page read for modification and
written again without a change of its joined lists keeps them. Look every joined list of a page up
once, overwrite the bytes of its common lists, and count the later lookups that need them: none. Require
the same revisions from threads that look up a page together, a size of the page that no lookup changes, and
the limit of the kept lists at its edge. For a page under modification count the lists that lookups of all
its joined slots decode.

### FMT-245 — The head of a record page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`validateHeader`, `readStructuralFlags`; [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java):`repeats`, `unknownFlags`; [RegionTable.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/RegionTable.java):`read`; [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`requireRequestedPage`, `requireRequestedColumns`
- **Verified by:** [RecordPageHeadConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageHeadConformanceTest.java); [ForeignColumnPageReleaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ForeignColumnPageReleaseTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding S4 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze). It changes no byte. A page of a HOT index is not covered: its parent knows neither its key nor its revision, so there is nothing to compare with. An older fragment of a record page is not covered either.

A record page states its key, revision and index type in front of its 160-byte header, and the header
states them again. A reader MUST refuse a record page:

1. whose header has another key, revision or index type than the fields in front of it;
2. whose header has a flag other than the stored DeweyIDs (bit 0), the string table (bit 1) and the
   absence of overflow references (bit 2), which tells a reader of columns that they cover every record;
3. whose structural flags have bit `0x40`, or whose extended flags have a bit other than `0x01` and
   `0x02`, or are zero;
4. whose region table has one region kind of this version twice, whether or not the reader wants that
   kind. A kind that this version does not define is stepped over, however often it stands there;
5. whose header names two heap sizes, that is a heap end and a heap used that differ, or whose heap
   used differs from the length of the heap in memory that the directory, the templates and the record
   lengths put together (FMT-252). The comparison comes before the memory for the page is taken.

Each path that reads a record page MUST apply these rules: the read of the whole page, the search for
its region table and the read of its columns alone. The second half of rule 5 belongs to the read of
the whole page: the other two paths put no heap together.

A reader that follows a reference to the newest fragment of a record page MUST compare the key of the
page with the key it was looking for, and the index type where it reads the records, and MUST refuse
another page. The refusal names both. An intact page that a damaged reference or a misplaced write
puts in the place of another one is found by this even when no checksum is verified. The comparison
is made once for each page that a transaction resolves and never for a record.

**Acceptance criteria.** For each unknown bit, each empty extended byte and each changed byte of the
two copies require a refusal from each of the three readers, and the same for a heap end or a heap used
that is changed alone. Change both to one other number and require the refusal that names it and the
length of the records from the read of the whole page. For a region kind that is there twice require a
refusal with and without interest in it. Point the reference of one record page at another intact page
of the same index, with its checksum, and require a refusal that names both keys from the record read
and from the column read, while the other page stays readable in its own place.

### FMT-246 — A length is compared with the bytes that remain

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`readCount`; [StoredRecordLengths.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoredRecordLengths.java); [StoredLength.java](../bundles/sirix-core/src/main/java/io/sirix/node/StoredLength.java); [PathSummaryReader.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryReader.java):`largestPathNumber`; [MemorySegmentBytesIn.java](../bundles/sirix-core/src/main/java/io/sirix/node/MemorySegmentBytesIn.java):`readUtf8`, `readBigInteger`; [ByteArrayBytesIn.java](../bundles/sirix-core/src/main/java/io/sirix/node/ByteArrayBytesIn.java):`readUtf8`, `readBigInteger`
- **Verified by:** [MetadataPageLengthsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/MetadataPageLengthsConformanceTest.java); [StoredLengthConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/StoredLengthConformanceTest.java); [StoredRecordLengthsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoredRecordLengthsConformanceTest.java); [RecordLengthsInPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordLengthsInPageConformanceTest.java); [PathStatsLengthsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathStatsLengthsConformanceTest.java); [LargestPathNumberConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/LargestPathNumberConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding S5 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze). It changes no byte. The count inside a list of live names is compared by [FMT-291](#fmt-291--keys-of-the-live-names). Node-history pages have the same rule in FMT-242.

A reader of a metadata page (revision root, name, path summary, path, CAS, DeweyID and vector page)
MUST compare each stored length and each stored number of entries with the bytes that remain in the
page before it allocates for it or skips by it. A negative one, and one whose entries at their
smallest size need more bytes than remain, MUST be refused with an error that names the field. The
same holds for the length of a string and of an arbitrary-precision integer in any page. Damage in a
length MUST NOT end in an out-of-memory error, which a caller cannot tell from a real lack of memory.

The same holds inside a record (FMT-295 to FMT-297), where it stands on a record page or an overflow
page: for the length of a value, of the digits of a number, of a symbol table and of a history, and for the
number of attributes, namespaces, dictionary entries, vector parts and neighbours. The bytes that remain are those of
the record: a length that ends in the next record of the page MUST be refused too.

A reader MUST make this comparison for every record of a record page when it takes the bytes of the record from
the store: when it decodes the page, or the chunk of a chunked page that holds the record, after the values in the
column regions are back in their records, and for each side image. One such record makes it refuse the
page or the chunk, so that no reader, also none that asks only for the number of attributes, meets the length. What
is in memory needs no second comparison. A chunk that nobody asked for is not decoded and not refused. A read that
was refused MUST be refused again when it is repeated.

The checksum (FMT-202) does not replace the comparison. A reader computes it over the stored bytes of the page each time
it takes them from the store, before it decodes them, unless the setting `verifyChecksumsOnRead` is false; it is true
by default. It proves that the bytes are those that were written. It says nothing about a length that was
already wrong when the page was written, and nothing at all about a store with the setting off or a reference without a
checksum. In these cases the comparison is the only thing that finds a wrong length.

A path summary names two numbers that no bytes stand behind: the largest path number of its page and the level of a
path. A reader sizes tables by them, so it MUST refuse a largest path number that is negative or that its
levels cannot address, and a level below 1 or above the largest path number.

**Acceptance criteria.** For the commit message, the user name, the maximum node keys, the levels, the
number of lists of live names and the size of one, require a refusal by name for the largest int32, for
one byte more than remains, and for negative values. Overwrite every four consecutive bytes of each
metadata page with such values and require that no read ends with an
out-of-memory error or a negative array size. For each length and number of a record, on a record page
and alone, take the length that fills the record as accepted, and one more, the largest int32 and -1 as refused
by name. Write such a page whole and in chunks, and require the refusal of the page or of the chunk, once and again at
a second read, while the other chunks stay readable.

### FMT-247 — The last revision number

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [UberPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPage.java):`MAX_REVISION`; [StorageEngineWriterFactory.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/StorageEngineWriterFactory.java):`createStorageEngineWriter`
- **Verified by:** [LastRevisionNumberConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/LastRevisionNumberConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding S9 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze). It changes no byte. The test gives the writer a revision count and builds no store with that many revisions.

Revision numbers are 32-bit fields in the revision root, the record pages, the fragment entries, the
tail-log entries and the node history, and the uber page stores the number of revisions, one more than
the newest number. A 1.0 writer MUST NOT write a revision number above 2^31 - 2, the last one whose
count is positive.

The engine MUST refuse to open a write transaction on a resource whose newest revision has that number,
with an error that names the resource and the number and says that the resource can still be read. The
refusal comes before anything is written. The commit of revision 2^31 - 2 itself is durable; only the
transaction that would follow it is refused.

A later release MAY read these fields as unsigned numbers under a store feature bit (FMT-204). No 1.0
writer sets their highest bit, so no stored value changes its meaning then.

**Acceptance criteria.** With 2^31 - 2 as the newest revision require the refusal and a closed storage
backend; with 2^31 - 3 require that the number is no reason to refuse.

### FMT-248 — A page that cannot be read

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`readPage`, `readTriePage`, `readOverflowPage`, `getSlottedValue`, `acquireDocumentPage`, `loadHOTPage`, `nameUnreadable`, `requireChecksumList`; [UnreadablePage.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/UnreadablePage.java):`named`, `namedForTrie`; [SirixCorruptionException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixCorruptionException.java):`causeOf`, `namesResource`; [PathSummaryReader.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryReader.java):`moveTo`; [LevelOrderSettingInMemoryInstancesAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/pathsummary/LevelOrderSettingInMemoryInstancesAxis.java); [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToLegacy`, `moveToSingletonWrite`; [NodeReferencesSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeReferencesSerializer.java):`resolveReferencedPayload`; [PathIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/PathIndexBuilder.java); [NameIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/NameIndexBuilder.java); [CASIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/cas/CASIndexBuilder.java); [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java); [ValidTimeBoundReader.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/ValidTimeBoundReader.java); [ToolHandlers.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ToolHandlers.java)
- **Verified by:** [UnreadablePageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/UnreadablePageConformanceTest.java); [NamedUnreadablePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/NamedUnreadablePageTest.java) (clauses 1 to 4); [EveryDamagedPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/EveryDamagedPageTest.java) (each stored page of a store of three revisions damaged in turn, for all versioning types); [UnreadablePagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/UnreadablePagePropertyTest.java) (against a plain list of values); [UnreadablePathSummaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/UnreadablePathSummaryTest.java); [UnreadablePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/UnreadablePageTest.java); [DurableBatchReadFailureReleaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/DurableBatchReadFailureReleaseTest.java) (batched reads); [SirixCorruptionExceptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/exception/SirixCorruptionExceptionTest.java); [ReferencedPostingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/ReferencedPostingTest.java); [ReadableRecordAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ReadableRecordAllocationBudgetTest.java); [UnreadablePageQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UnreadablePageQueryTest.java); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt); [UnreadablePageToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/UnreadablePageToolTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding S1 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze). The maintainer accepted on 2026-12-26 that such a page is reported as an error. It changes no byte. Clauses 2 to 5 were added on 2026-12-30 with the repair of pull request 1726 ([write-up and choices](../docs/postmortems/unreadable-page-read-as-absent.md)). A resource that is opened with `verifyChecksumsOnRead` off reports only what a decoder refuses: a changed byte that still decodes is returned as it is. A page whose damaged length makes a decoder exhaust the memory ends in an `OutOfMemoryError`, which names no page; a verified page is refused before it is decoded. Clause 5 has no test of its own; the projection suites cover the declining routes.

A stored page is *unreadable* when its frame does not lie inside its file, its checksum or its checksum
list does not match (FMT-249), its image cannot be decoded, it is not the page its reference stands for
(FMT-245) or of another kind, or the storage fails the read. "The record is absent" and "the page that
would hold it is unreadable" are two answers. The clauses hold for reads of an opened resource. A file
that is refused while the resource is opened fails with the errors of FMT-202 and FMT-204.

1. A read that needs an unreadable page MUST fail with that error, and it MUST end. It MUST NOT answer
   that the record, the value, the name, the path or the index entry does not exist, and MUST NOT
   return an empty or default answer. This holds for cursors, path summaries, indexes, comparisons and
   query functions, in read-only and in write transactions.
2. The failure MUST be a `SirixCorruptionException` or carry one as a cause. Its message MUST name the
   offset of the page, the resource and its database, and MUST NOT contain a path of the file system. A
   `SirixIOException` or `IllegalStateException` of the read MUST keep its type and carry the corruption
   as a cause. A failure that says nothing about the page, such as a closed transaction, an interrupted
   read or a pruned revision, MUST stay as it is. The name MUST be made after the read has failed: a read
   that succeeds allocates nothing for it.
3. After the failure the cursor MUST stand on the node it stood on before, the transaction MUST answer
   for every node whose pages are readable, and no page guard or frame of the failed read may remain
   held.
4. An operation that builds an index from the document MUST fail when it cannot read or index a record.
   It MUST NOT leave out the entry and complete.
5. A route that is only an optimization, such as a projection or a statistic, MAY decline an unreadable
   page of its own when the answer is then computed exactly from readable pages. A hint, such as a read
   ahead, MAY ignore the failure, because the read that follows reports it.

**Acceptance criteria.** In a stored resource make the length word of the overflow pages, and of the leaves
of an index, one that no reader accepts. Require the error from a move to the node, from the read of its
record, from the slot lookup that hands out the record, from a walk of the index and from the opening of a path
summary whose record is in such a page, and that the reader still reads another node. The slot lookup that hands
out the place alone reads no overflow page: require that it answers the place without a value, and not that the
record is absent. A node that does not exist, in a page that has other nodes, stays absent without an error.
Damage each page of a store of several revisions with three indexes, under each versioning type: a length word
that leads out of the file, a changed bit at the start, in the middle and at the end of the image, and a page of
another kind in its place. Require of every read of the store the answer of the undamaged store or the error
that names that page.

### FMT-249 — Which references carry a checksum

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [OlderFragmentChecksums.java](../bundles/sirix-core/src/main/java/io/sirix/page/OlderFragmentChecksums.java); [OverflowReferences.java](../bundles/sirix-core/src/main/java/io/sirix/page/OverflowReferences.java); [PageReference.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageReference.java):`setToFragment`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java)
- **Verified by:** [OverflowChecksumConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/OverflowChecksumConformanceTest.java); [OverflowChecksumWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/OverflowChecksumWireTest.java); [OlderFragmentChecksumsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/OlderFragmentChecksumsConformanceTest.java); [OlderFragmentChecksumsWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/OlderFragmentChecksumsWireTest.java); [OlderFragmentChecksumsReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OlderFragmentChecksumsReadTest.java); [OlderFragmentChecksumsColumnReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OlderFragmentChecksumsColumnReadTest.java); [OlderFragmentChecksumsAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/OlderFragmentChecksumsAllocationBudgetTest.java); [FragmentReplacementTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FragmentReplacementTest.java); [ValuePageFragmentChecksumsTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/ValuePageFragmentChecksumsTest.java) (every page below a value page); [PageChecksumConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/PageChecksumConformanceTest.java); [CompactReferenceBlockTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockTest.java); [CompactReferenceBlockStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockStrictTest.java); [NodeHistoryPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPageConformanceTest.java); [OverflowSlotSidecarWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/OverflowSlotSidecarWireTest.java); [OwnedRecordPageChecksumConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OwnedRecordPageChecksumConformanceTest.java); [ReferenceBlockWriteAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ReferenceBlockWriteAllocationBudgetTest.java) (an entry of a fragment list takes less memory); [HOTProjectionEntryReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/reader/HOTProjectionEntryReadTest.java); [OwnedFragmentChecksumsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OwnedFragmentChecksumsTest.java); [PageReferenceCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/PageReferenceCommitTest.java); [DocumentLongColumnTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/pax/DocumentLongColumnTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding M1 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#1-must-be-changed-before-the-freeze). The maintainer decides after a paired timing whether it stays; the commits of this requirement can be removed alone. The checksums of older fragments stood in the parent page at first, once for every revision that wrote the parent; they moved into the head on 2026-12-29, which saves 8 bytes for each older fragment of each child of each stored parent page and costs 1 + 8·c bytes for each stored fragment ([design, counts and choices](../docs/FRAGMENT_CHECKSUMS.md)). Not covered: the segment references of a projection, whose descriptors hold a checksum of their own, and a resource that is opened with `verifyChecksumsOnRead` off. The checksum of overflow pages is decided and not part of that question: on 2026-12-31 the project owner chose CRC32C in four bytes, hash form 4, over XXH3-64 in eight, together with the frame numbers of a shared width.

Every stored reference to a page of the same data file MUST have the checksum of that page's stored
image in one place, and in one only. For the head of a child in a reference block, HOT children included
(FMT-228), and for every overflow page that a record page or a node-history page names, that place is
beside the key in the reference. For an older fragment it is the page the older fragment belongs to: the
head stores the checksums of the older fragments its reference lists. A reader that has verification
enabled MUST compare the checksum of an image before a byte of that image is decoded, and a mismatch
MUST be reported as corruption (FMT-202, FMT-248).

*Older fragments.* A page of kind 1, 12, 21 or 22 whose reference lists c older fragments, c from 1 to 255,
MUST be stored with envelope flag `0x40` and with this *checksum list* behind the envelope, that is
behind the flags and, with flag `0x80`, behind the extension block, and in front of the body:

| Field | Type | Meaning |
|---|---|---|
| `c` | u8 | number of older fragments, 1 to 255 |
| c times | 8 bytes | the XXH3-64 of the stored image of an older fragment, most significant byte first, in the order of the reference: newest first |

A page whose reference lists none MUST have neither the flag nor the list. Every other page kind has no
fragments, and a reader refuses the flag there (FMT-201). The list lies inside of the stored image, so
the checksum of the head covers it, and through it every byte of every older fragment. A reader follows
the chain in the order parent, head, older fragments; the keys of all fragments stand in the parent, so
it MAY fetch them together, and it MUST NOT need one more page read than there are fragments.

A writer MUST take the checksum of the fragment it read as the head from the reference it read it
through, and that of each further one from the list of this head. It MUST NOT compute one from bytes it
read. It MUST refuse a page whose list does not have one checksum for each older fragment of its
reference before a stored reference can name the page.

A reader that reaches a page as a head MUST refuse it as corruption, whether verification is enabled or
not, when its list is *missing*, is *shorter* or is *longer* than the list of its reference; the refusal
MUST name which of them it is. A reader that reads a page as an older fragment MUST ignore the list of
that page: it belongs to the time at which the page was the head. Every reader MUST refuse a list with
c = 0 and a list that ends behind the image. A page can be decoded without its reference, because c is
stored.

*Overflow pages.* A record page with at least one overflow reference stores two bytes behind their count:
the *hash form*, 0 = no reference has a hash, 4 = CRC32C (Castagnoli, reflected polynomial
`0x82F63B78`, initial and final XOR `0xFFFFFFFF`), and the shared *key width* from 1 to 8.
The key is the file offset divided by the eight-byte page-frame alignment, stored in exactly that
width, least significant byte first. The writer MUST choose the smallest width that can hold the
largest frame number of the page, including when there is just one reference. Every frame number
MUST be positive and at most (2^63 - 1) / 8 (rounded down), so multiplying by eight cannot overflow
the signed offset. A reader MUST refuse widths outside 1 to 8, nonminimal widths, zero or overflowing
frame numbers, truncated fields and, when following a reference, a key outside the data file.
With form 4 the four bytes of the unsigned checksum, most significant byte first, follow each frame
number. A node-history page stores the same two bytes behind its overflow count, then the slots,
frame numbers and hashes in separate lanes (FMT-241). Zero is a present checksum. A reader MUST refuse every
other form, including retired form 1, and name the reservation for 2 (FMT-225). A page without overflow
references has none of these bytes. A writer MUST NOT store a page of which only some overflow references
have a hash. The CRC covers exactly the stored representation (including any byte-handler processing),
without the length prefix. The writer selects this checksum from the owning record or node-history page's
reference, and the reader from that reference's hash form, before decoding any of the covered bytes.
HOT side-map payload checksums in their descriptors and the XXH3-64 checksums of reference blocks and
older fragments retain their forms.

Hash form 4 is allocated to this use. Its price: random damage of an overflow page goes unnoticed with a chance of
about 1 in 4.3 billion (2⁻³²), while every burst of up to 32 bits is always found. It is not
cryptographic authentication.

A copy of a reference MUST take the checksum and its form along with the key, and a copy of a page
that stands for the page in memory MUST take its checksum list along. Resetting a record page for reuse MUST discard its
previous logical page's checksum list. Where the list comes from when a chain is cut, starts
again with a full page, is reverted, truncated or copied stands in the
[table of the design](../docs/FRAGMENT_CHECKSUMS.md#where-the-checksums-come-from).

**Acceptance criteria.** Write a resource with a HOT index, record pages of several fragments and an
overflow page, in several revisions, under each versioning type. For every page frame of the data file
change one byte of its image, open the store with empty caches and read everything the newest revision
holds: the answer is the one of the undamaged store or the read fails with a corruption error. Require
that error for a leaf of the index, for an older fragment of a record page, of a node-history page and
of an index leaf, for an overflow page, and for every byte of a checksum list. For overflow pages also
test every changed byte at every image offset, bursts of every length from 1 to 32 bits at deterministic
random positions, truncation, substitution with another valid image, and a present zero checksum.
Replace each fragment of a chain by an older fragment of the same page and by a valid page of another
place: no read gives an
answer. Walk every reference of every revision of such stores: the list of each head has the checksums
of exactly the fragments the reference names, in this order, and a page without older fragments has no
list. Remove a checksum from a list, add one, clear the flag, set it on a page without older fragments,
and give the page a correct checksum of its own: each is refused by name. Pin the bytes of a page with a
list for the four kinds and of a reference with a hash in every body. Do the same with chains whose fragments
are rows, and with chains that have fragments of both forms (FMT-260).

### FMT-260 — Row page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageEncoder.java); [RowPageImage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RowPageImage.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`ROW_PAGE`
- **Verified by:** [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java); [RowPageStoreRoundTripTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageStoreRoundTripTest.java); [RowFormWritersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormWritersConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-28 for the row form of document pages, FMT-260 to FMT-273. The encoder, the decoder, the page checks, the reader (FMT-272), the scans (FMT-279) and the writer (FMT-265) exist. What is built, the choices a maintainer could take differently and their price are in [ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md). Explained in plain words in [ROW_FORM_EXPLAINED.md](../docs/ROW_FORM_EXPLAINED.md), which decides nothing.

A leaf page of the document index (index type 0) of a JSON resource has one of two forms: the
*slotted form*, which is the record page of kind 1, or the *row form*, a *row page* of kind `22`.
FMT-265 says which one a writer takes. Both say the same: for each of the 1,024 node keys of the page
key a record, a removed marker, an overflow page, or nothing. A reader MUST give the same answer from
either, and a page fragment of one form may stand before or behind a fragment of the other.

*Terms.* A *row* is a run of neighbouring records that were changed together (FMT-261). Its first
record is its *root*. A *shape* is what rows have in common: record kinds, names, paths, the links
inside the row, child counts and the classes of the values. Shapes are stored once per resource, in the
*shape table* (FMT-266). A row page names shapes by number and holds only what differs from row to row.

All multi-byte integers are little-endian. `varint`, `bits(n)` and *packed lane* are those of FMT-241.
`size(v)` is the smallest of 1, 2, 4 and 8 bytes that holds v as a two's-complement integer, and `lg(v)`
is its logarithm, 0 to 3. A *signed varint* is the varint of the zigzag form of a number.

The image consists of these fields in this order and ends after the last one:

| Field | Bytes | Meaning and limits |
|---|---|---|
| page kind, version, flags | 3 | FMT-201. Flag `0x01`: the page has a salt. `0x02`: it has overflow references. `0x04`: its body is compressed, reserved (FMT-269). `0x40`: the page has older fragments. `0x80`: an extension block follows (FMT-203). Every other bit is zero |
| checksum list | 1 + 8 for each | only with flag `0x40`: the checksums of the older fragments (FMT-249) |
| page key | varint | 0 to 2^53 - 1 |
| page revision | varint | 0 to 2^31 - 1 |
| salt | 8 | only with flag `0x01`: the salt of FMT-206, not zero |
| overflow count, hash form, key width, slots, frame numbers, hashes | varint, byte, byte, 2 each, width each, 4 each | only with flag `0x02`: 1 to 1,024 references, in the form of FMT-241 and FMT-249; the hashes only with hash form 4 |
| codec, body length, dictionary | byte, varint, varint | only with flag `0x04`: see *Compressed body* |
| body | rest | FMT-262. It has at least one row and at most 262,080 bytes. With flag `0x04` its compressed form |

*Compressed body.* With flag `0x04` the last field is not the body but its compressed form, and three
fields stand in front of it: the ID of the codec (FMT-220: `5` is Zstandard), the number of bytes of the
body before it was compressed, 1 to 262,080, and the number of the trained dictionary that the codec
needs, 0 for none. The compressed form ends where the image ends, and gives exactly that many bytes, which are a body of
FMT-262. Everything in front of the body stays readable without the codec. The checksum of the page
(FMT-202) covers the image as it is stored. The three fields and the flag are reserved in 1.0: FMT-269 says
what a writer and a reader do with them.

The page has no index type: a row page is a page of the document index, and a page read for another
index MUST be refused.

*Overflow references.* A slot with a reference is in one of two states: no row covers it, and then
the whole record is in the overflow page; or a row covers it and its value class is *overflow text* or
*overflow number* (FMT-263), and then the record is complete but for the value. A record of these two
classes without a reference, and a referenced slot with another class, MUST be refused.

**Acceptance criteria.** Pin the bytes of a page of one record, of a page with every section, and of a
page with a salt and overflow references. For arbitrary records, and for every document page of a store
of the bitemporal generator and of a JSON store with texts, times of day, deep nesting and large values,
require that the decoded page has the record images of the page that was encoded, byte for byte, the same
removed markers and the same references. Require that a page of kind 22 is refused where a page of another
index is expected.

### FMT-261 — Rows and shapes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageEncoder.java):`findRows`, `buildShape`; [ShapeEntry.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeEntry.java)
- **Verified by:** [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java)
- **Evidence class:** code+test
- **Gap/note:** The prototype kept links of up to 30,000 keys and counts of up to 1,024 in the shape wherever they led. A list to which every commit appends then gave the table a new shape with every commit, and the table never shrinks. With the limit of 64 below such a list gives a handful of shapes. A limit of 0 was measured as well: the pages of an SH1 store of 100,000 contracts then take 28.3 MB and not 25.6 MB, with the same number of shapes. ROW_FORM_BUILD.md has the comparison.

The records of a page, removed markers included, MUST be divided into rows in ascending slot order. A
record starts a row when one of these holds, and otherwise belongs to the row of the record in front:

1. it is the first of the page, or the slot in front of it holds no record of the page;
2. it is an object (record kind 24) or a document root (kind 31);
3. its previous or its last-modified revision differs from that of the record in front;
4. it is a removed marker and the record in front is not, or the other way round;
5. it is not a removed marker, and its parent is neither a record of the row in front nor the parent of
   the root of that row;
6. it is a plain value (kinds 27 to 30) and so are the eight records in the eight slots in front of it;
7. it is a removed marker and the row in front has its full length. A run of n removed markers is
   divided into rows of 2^k markers: each takes the largest power of two that is at most 64 and at most
   what is left.

Rule 5 makes a row a piece of one subtree, or a run of siblings. Rule 6 keeps long arrays from giving
each length a shape.

The *shape* of a row of n records says of each record:

- its kind, one of 5 (removed), 24, 25, 27 to 31 and 48 to 53;
- the name key and the path node key, for the kinds that have them;
- the value class, for the kinds that have a value (FMT-263);
- each link that its kind has: parent, right sibling, left sibling, first child, last child. A link is
  *none*; or a distance d in node keys, not 0, when the target is one of the n records or the slot
  directly behind them, or when d is at most 64 in either direction; or, for the parent only, *as the root*, when it equals the parent of the root;
  or *listed* (FMT-262). The first of these that holds MUST be taken. The parent and the siblings of the
  root are not part of the shape: they stand in the link lanes of the page;
- the child count, for containers, when the last child is none or a distance and the count is at most
  1,024, and else *listed*;
- the descendant count, for containers: *absent* in a resource without descendant counts (FMT-501);
  the count, when the last child is none or a distance and the count is at most 64 or at most the
  number of records behind this one in the row; and else *listed*.

Two rows have the same shape exactly when all of this is equal.

**Acceptance criteria.** For each rule write a page where only this rule divides two records and one
where it does not, and compare the rows with the ones written by hand. For arbitrary pages compare the
division with a model that applies the rules record by record. Append to one list in 100 commits and
require that the shape table gets no shape once the list has more than 64 records.

### FMT-262 — Body of a row page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageLayout.java); [RowPageEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageEncoder.java); [RowPageDirectory.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageDirectory.java)
- **Verified by:** [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java); [RowLaneWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/RowLaneWorkBudgetTest.java); - **Verified by:** [RowLaneWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/RowLaneWorkBudgetTest.java); [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** Offsets in this requirement count from the first byte of the body. The body is made to be read in place (FMT-272): every address follows from the header, the shapes and the descriptors by additions.

R is the number of rows and T the number of different shapes of the page. The body consists of these
fields in this order:

| Field | Bytes | Meaning and limits |
|---|---|---|
| header | 8 | one word. Bits 0–7: flags. Bits 8–15: free flags, zero. Bits 16–25: R - 1. Bits 26–35: T - 1. Bits 36–45: the first slot of the first row. Bits 46–63: free, zero |
| shapes | 3 each, T | the number of each shape in the shape table, in the order in which the rows first use them |
| codes | lane, R values, width bits(T - 1) | which of the T shapes each row has |
| gaps | see below | only with flag `0x01` or `0x02` |
| link lanes | 3 descriptors | parent, right sibling and left sibling of the root of each row |
| revision lanes | 2 descriptors | previous and last-modified revision of each row |
| listed values | see below | only with flag `0x04` |
| text width | 1 | only with flag `0x08`: the width H of a text start, bits(S) but at least 1, where S is the number of bytes of *own texts* |
| columns | descriptor each | one per column, in the order of FMT-264 |
| row words | groups | the five lanes, packed per row (FMT-264) |
| value words | groups | for each of the T shapes in turn, the values of its rows (FMT-264) |
| dictionaries | see below | for each column with a page dictionary or with letters in bits, in column order |
| own texts | S | the texts that rows keep themselves: row by row, within a row in the order of the shape |

Flags: `0x01` gaps as a lane, `0x02` gaps as a list, `0x04` listed values, `0x08` own texts. Flags
`0x01` and `0x02` exclude each other. `0x10` to `0x80` are free.

*Gaps.* Without a gap each row starts at the slot behind the row in front. A *gap* is a row that does
not. With G gaps, G > 0, the page has either a list, u16 G and a lane of G values of 20 bits, the
number of the row in the low 10 and its first slot in the high 10 bits, in ascending order; or a lane of
R values of 10 bits, the first slot of every row. The writer MUST take the list when it is shorter.

*Link lanes.* A descriptor is a u16 and a base. Bits 0–6: the width w, 0 to 56. Bit 8, *null*: some row
has no such link. Bit 9, *outliers*. Bit 10, *relative*. Bits 11–12: lg of the base. Bits 13–14: lg of
the outliers, 0 without outliers. Bits 7 and 15 are zero. The base follows in 2^lg bytes. When no row
has the link, the descriptor is null with width 0 and has no base. The code of a row is 0 for no link
when *null* is set; then comes the code for an outlier, when *outliers* is set; the codes after them are
the target minus the base, where the target counts from the node key of the root when *relative* is set
and is a node key otherwise. With *outliers* there follow a u16 with their number, 1 to R - 1, their rows
as u16 in ascending order, and their targets, always relative to the root, in 2^lg bytes each. The root
of a row of removed markers, and a document root, has no link.
The writer MUST take the form with the fewest bytes, counting the lane as ceil(R·w / 8). Among equals
it MUST prefer relative over not relative, then the smaller width, then the smaller base. A form with
outliers has at least one, and its base is the smallest target that has a code. For this comparison
each outlier counts with 2 bytes and with those that the widest relative target of the lane needs; a
form without room for a code beside *null* and the outlier does not take part.

*Revision lanes.* A descriptor is a u16. Bits 0–6: the width. Bit 11: a dictionary. Bits 12–13: lg.
Every other bit is zero. Without a dictionary the base follows, the smallest revision of the lane, and
the code is the revision minus the base; the width is the smallest. With a dictionary there follow the
number D of different revisions, 1 to 64, as one byte, and the revisions in the order of first use,
2^lg bytes each, lg being the smallest that holds all; the code is the place in the dictionary and the
width bits(D - 1). The writer MUST take the dictionary when D is at most 64 and it is shorter, codes
included. Rows of removed markers have no revision and code 0; when there are only such rows the
descriptor and the base are three zero bytes.

*Listed values.* A u16: bits 0–13 the number L, 1 to 7,168; bits 14–15 lg. Then L keys as u16 in
ascending order, each the slot times 8 plus 0 for the parent, 1 right sibling, 2 left sibling, 3 first
child, 4 last child, 5 child count, 6 descendant count. Then the L values in 2^lg bytes each, lg being
the smallest that holds all: a link as the distance from the record's own key, a count as it is. There
is one entry for each *listed* of a shape and each of its rows, and no other.

*Columns.* The values of the page with the same path node key and the same value class form a *column*.
A number column has a u16, bits 0–1 lg of the base, bit 2 divisor, bits 8–14 the width, every other bit
zero; then the base, the smallest value of the column, in 2^lg bytes; then, with a divisor, a u32 from 2
to 2^27 - 1. The code of a value is the value minus the base, divided by the divisor. Differences are
taken modulo 2^64. The width is the smallest that holds the codes; 57 to 63 become 64. The divisor
is the greatest common divisor of all differences. The writer MUST use it when it lies in that range,
the largest difference is below 2^63 and the narrower width saves more than 40 bits over all
values of the column, and MUST NOT use one for the class *time with milliseconds*.
A text column has a u16. Bit 1: numbers. Bit 2: own texts. Bit 6: letters. Of these at most one is set; a
column with bit 1 or bit 6 is *packed*, any other is *plain*. Bits 8–14: the width. Bits 3 to 5 and 7 belong to a
packed column and are zero in a plain one. Bit 15 is zero, bit 0 reserved for coded texts (FMT-269).
In a plain column without own texts, which has a page dictionary, two more fields follow: the width of
the offsets, one byte, and the number D of different texts, 1 to 1,023, as a u16. Its code is the place
of the text in the dictionary, in the order of first use, and its width bits(D - 1). FMT-278 says which plain columns have
a page dictionary, what a packed column is and which columns are packed.

*Dictionaries.* Of a plain column: a lane of D + 1 offsets of the width in the descriptor, which is that of the last offset
but at least 1; offset 0 is 0, offset i the number of bytes of the first i texts. Then the bytes.

The first use, wherever this requirement names one, is in the order of the shapes on the page, then of
the values in the shape, then of the rows with this shape.

One set of records has one body for given numbers of its shapes.

**Acceptance criteria.** Pin a body with every section and check each field against the table by hand.
For arbitrary pages compare with a plain model after decoding, and require that encoding the decoded
page gives the same bytes. Reach by example every flag, every lg, widths 0, 1, 56 and 64, the longest and
the shortest list of each kind, 1 and 1,024 rows, 1 and 1,024 shapes, and both sides of each choice.

### FMT-263 — Value classes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValueClass.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ValueClass.java); [TimestampText.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/TimestampText.java); [MonthTable.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/MonthTable.java); [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java):`refusedValueClassMessage`
- **Verified by:** [TimestampTextConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/TimestampTextConformanceTest.java); [TimestampTextPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/TimestampTextPropertyTest.java); [TimestampTextAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/TimestampTextAllocationTest.java); [NumberOfBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/NumberOfBytesTest.java); [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java); [RowReadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowReadAllocationBudgetTest.java); [PackedColumnDamageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PackedColumnDamageConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** The older [TemporalTextCodec.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/TemporalTextCodec.java) belongs to the string region of the slotted form and knows two of the five text forms. It goes when that region goes.

A value of a record belongs to exactly one class. The class is part of the shape, so the page says
nothing about it.

| Class | Value | What the column holds |
|---|---|---|
| 1 | integer: number tag 2 (FMT-219) | the number |
| 2 | boolean | 0 or 1 |
| 3 | text | the UTF-8 bytes |
| 4 | text `YYYY-MM-DD` | days since 1970-01-01 |
| 5 | text `YYYY-MM-DDThh:mm:ss` | seconds since 1970-01-01T00:00:00 |
| 6 | text `YYYY-MM-DD hh:mm:ss` | the same |
| 7 | text `YYYY-MM-DDThh:mm:ssZ` | the same |
| 8 | integer: number tag 3 | the number |
| 9 | any other number | as a text: the tag and the bytes behind it (FMT-219), tags 1, 4 and 5 |
| 10 | overflow text | nothing: the value is in the overflow page of the record |
| 11 | number tag 0 | the eight stored bytes as an integer |
| 12 | text `YYYY-MM-DDThh:mm:ss.fffZ` | two fields: days since 0000-03-01 times 2^27, plus the millisecond of the day |
| 13 | overflow number | nothing, as 10 |

Classes 3 and 9 are *text columns*, 10 and 13 have no column, all others are *number columns*. Class 14
is reserved for times with microseconds, class 15 for times with a zone offset, and class 16 for a
field whose class is stated for each value (FMT-269).

*Texts that become numbers.* A text MUST get one of the classes 4 to 7 and 12 exactly when it has the
length and the separators of the form, an ASCII digit in every other place, a year from 0001 to 9999, a
month, a day that the month has in the proleptic Gregorian calendar, an hour up to 23, and a minute and
a second up to 59. Writing its number in the form of its class then gives the same bytes. Every other
text, however close, is class 3: a leap second, 24:00, another zone or number of digits, a sign, a
space, a digit outside ASCII. In every class the order of the numbers is the order of the times.

*Numbers.* A number MUST keep its tag and its exact stored bytes. Nothing is converted between tags, and
two spellings of one number stay two values. A negative zero, an infinity and each NaN keep their bits.

*Table of months.* An implementation that turns numbers into texts SHOULD find the month in a table of
the months of all years, one per process, and not work it out by division. Such a table MUST be part of
a native image and not be built by its first read. It takes no byte in the store.

*Reading a time.* The characters of a time are made when somebody reads it. A reader SHOULD ask once which class
the value has, and divide by nothing but by multiplications with a constant. A comparison of a time with a text MUST make no
array: the bytes are compared as they are made, and a text of another length is not compared at all. Each way to
read a time, as a string, as bytes, into a buffer and by a comparison, SHOULD take no more instructions than
a copy of its characters from a slotted page that is held takes.

A reader MUST refuse a number that no text of its class gives: a date or time outside the years 1 to
9999, a millisecond of the day of 86,400,000 or more, a boolean other than 0 and 1.

**Acceptance criteria.** For every day of the years 1 to 9999 and each form compare the number with
`java.time` and the text written back with the text read. The same for every second of a day and every
millisecond of a second. For every form replace each byte of a valid text by each of the 256 values, and
cut and lengthen it: the text is refused, or it is another valid one and comes back. Take each number
outside the range at both ends and require a refusal. Reading and writing a text allocate nothing, and
neither does a comparison of a stored time, whether the texts are the same or differ in one byte. For the first and the
last second of every day compare the text with `java.time` and with itself changed in each byte.

### FMT-264 — Words of rows and values

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageEncoder.java):`writeGroups`; [RowPageDirectory.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageDirectory.java)
- **Verified by:** [RowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java)
- **Evidence class:** code+test
- **Gap/note:** Values of a row share a word so that reading an object touches one cache line and not one per field. A reader derives every position from these rules, so they belong to the format.

*Order of columns.* Go through the T shapes in the order of the page and through the values of each in
the order of its records. Each path and class not met before is the next column. The values of a column
are numbered in the same order, for each shape and place with all rows of this shape, in row order.

*Groups.* A sequence of fields with given widths is written for a number of rows as *groups*. A group
takes fields as long as their widths add up to at most 56 bits, and at least one. For each row the
fields of a group are put together into one word, the first in the lowest bits, and the words of all
rows form a packed lane whose width is the sum. A group of width 0 takes no byte. Each group starts
at a whole byte.

*Row words.* The fields are the codes of parent, right sibling, left sibling, previous and last-modified
revision, for all R rows.

*Value words.* For each shape the fields are its values in the order of its records, for the rows of
this shape in row order; the width of a field is that of its column, and an overflow value has none.
A row keeps its own texts side by side. The field of such a text is its end, counted from the start of
the first own text in the same group. In front of the first of these fields in a group stands that
start, counted from the start of *own texts*, with H bits; it counts towards the 56 bits. The width of
an own-text column is that of the largest end of its texts, counted from the first own text of their
row, but at least 1. Texts of a packed column are not own texts. The field of a packed column has the width that
FMT-278 gives it, and 0 bits for letters without a page dictionary.

**Acceptance criteria.** Write by hand the words of a shape whose fields fill 56 bits exactly, of one
that needs one more, of one with a 64-bit value between others, and of one with own texts in two groups,
and compare. The property test of FMT-262 covers arbitrary mixtures.

### FMT-265 — Choice of the form, and limits

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageEncoder.java):`encode`; [ShapeCredits.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeCredits.java); [RowFormChoice.java](../bundles/sirix-core/src/main/java/io/sirix/page/RowFormChoice.java); [DocumentPageForms.java](../bundles/sirix-core/src/main/java/io/sirix/page/DocumentPageForms.java); [RowSizeBound.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowSizeBound.java)
- **Verified by:** [ShapeAppenderTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeAppenderTest.java); [RowFormChoiceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormChoiceConformanceTest.java); [RowFormWriterPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormWriterPropertyTest.java); [RowFormWritersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormWritersConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java); - **Verified by:** [RowFormChoiceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormChoiceConformanceTest.java); [ShapeAppenderTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeAppenderTest.java)
- **Evidence class:** code+test
- **Gap/note:** The accounts were added to the rule of the design: with that rule alone 18 of 20,725 ClickBench pages got the row form, with them 20,578 ([ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md)).

A page that a transaction is changing has the slotted form in memory. The form on storage is chosen
each time the page is written. It decides about bytes only: whichever form a page gets, every read gives the
same answer (FMT-272). A writer MUST take the row form when none of the following holds and the
image of the row page, together with the bytes that its new shapes count for, takes no more bytes than the slotted form
counts for, both before the byte pipeline of the resource. It MUST take the slotted form otherwise. The choice of one
page never fails a commit. No setting of a user decides about it.

The slotted form counts for the larger one of these two:

- the bytes of its image;
- the bytes of that image without its body, which are the fields that every page has, the regions with their table and the references of
  overflow pages, and a quarter of a byte for each record on the page, all of them together rounded down.

The second one is known before the body is made, and the body is about half of the work. It makes a store larger only where the body of the slotted form has less than a quarter
of a byte for each record, and then by at most 256 bytes for a page. A body has the kinds, links, revisions and names of the records;
the smallest one that was measured had 0.42 bytes for each.

| Limit | At the limit |
|---|---|
| a resource with XML data, DeweyIDs or stored node hashes; a page of another index | slotted form |
| a page without a record in it. It may name overflow pages that have whole records | slotted form |
| 65,536 shapes per resource | a page that needs one more: slotted form. Pages of known shapes keep the row form |
| 1,048,576 records in all shapes of a resource, a removed marker included | the same |
| 1,024 records in a shape, 1,024 rows, 1,024 shapes on a page | cannot be passed: a page has 1,024 slots |
| a name key or path node key outside the range of a signed 32-bit integer | slotted form |
| a link to a node key below 0, or a page key above 2^53 - 1 | slotted form |
| a body of more than 262,080 bytes, which with its table would not fit the largest frame of page memory | slotted form |
| a record in the overflow-slot sidecar of FMT-201's record page | slotted form |
| rows that share no shape, as told below | slotted form |
| a text compressed with FSST (string payload flag 1) | the row form has the text as it was before; with more than 1,023 bytes then, or without its symbol table: slotted form |
| a value above the inline limit of 1,023 bytes | overflow page, as in the slotted form |
| a record in the general form, without a field table and with kind 0 in the slot directory. The writer gives it to a record that fits into 1,023 bytes only so, such as a text of 1,009 to 1,014 bytes | slotted form |
| a record whose image is not the one the 1.0 record writer gives: a varint that is not minimal, a field that is not where the field table says, a kind, tag or flag that is not listed in FMT-261 and FMT-263, a stored hash other than 0 | slotted form |

*When a page is asked.* The choice is made where the image of a record page is made, and nowhere else. Every
way that writes document pages makes its images there, so a page is asked once for each image:

| Way | When the image is made |
|---|---|
| commit | when the page is written, one page after the other in the order of the tree, each behind its overflow pages |
| commit with a byte pipeline, or of a page with a symbol table or a global dictionary | ahead of the first page of the tree and on several threads; for a page with an overflow page that is not written yet, when the page is written |
| flush within a transaction, asynchronous commit | on several threads, from a copy of the page, or from the page itself if nobody can change it any more |
| parallel import | its workers hand over whole pages, which a flush or the commit then writes as all others |
| page that a storage epoch spilled | when it is spilled, and its shapes count when the commit copies the image: see *A spilled page* |
| revert | as a commit. Pages of the older revision that did not change are named again and keep their form |

An image that names an overflow page without a place in the data file is never stored. A page MUST NOT be
asked for it, so that it leaves no shape and nothing on an account. A page that is flushed, changed and
written again in one transaction is asked again. If the first image is in the data file, its shapes stay in the
table of the transaction then.

*A spilled page.* A storage epoch writes pages into a file of its own, and a transaction may change them
again before it commits. Such an image MUST NOT add a shape to the table, put anything on an account or keep the
slotted form for want of room in the table. A commit that makes its images one after the other MUST store the
same forms, shape numbers and table whether pages were spilled before it or not.

When a page is spilled it therefore gets the row form if its image takes no more bytes than the slotted form counts for,
whatever its shapes would cost or share, and names them by numbers that mean something in this transaction only. When
the commit copies the image, in the order of the tree, it MUST put the numbers of the table into it if the table has
all of its shapes. Otherwise the page is asked again as if it had not been spilled. No number of the first kind may
reach the data file.

*What is compared.* The bytes of the slotted form are those of the image that this writer would write at this
moment, with its regions, and with its texts compressed with FSST or replaced by numbers of a global
dictionary where the resource has that. Where the encoder of that form prefers one of several codecs because
of pages that it has written before, this preference counts as it is. Neither side counts what is outside
of the page, such as the symbol table or the global dictionary. The writer MAY choose without making
both images when bounds of their sizes already decide; the choice, the shapes that are added and the accounts
MUST be the same as with both images.

*A row page that changes.* The first change in a transaction gives the page the slotted form in
memory. Nothing remembers that it was a row page: when it is written, it is asked like a new one. A fragment
has the records that it stores and no others, and is asked by itself, so a chain of fragments can have
both forms.

*Nothing is guessed.* The encoder MUST either produce an image from which every record comes back
byte for byte, a text that was compressed with FSST as it was before, or say that the page keeps the slotted form. It MUST NOT store a value that is only equal
or near. Where the encoder of the row form finds that the state of the page contradicts itself, such as
an overflow value without its reference, the writer MUST refuse the commit. A writer that took the slotted form because
of a bound has not looked.

A shape that only a page in the slotted form would have used MUST NOT be added to the table.

*Shapes that several pages want.* A page of long rows has few of them, so what it saves is less than its
shapes take, although all pages together save much more. Were each page declined on its own, no shape
would ever get into the table. The writer therefore MUST keep an account for the shapes that declined
pages asked for:

- *Saved* is what the slotted form counts for, less the image of the row page.
- A new shape counts with its bytes less what its account holds, and not at all when the account holds them.
- A page whose new shapes count for more than it saves is declined. If it saves something, this amount is
  put on the accounts of its new shapes, in proportion to what each still counts for, rounded up.

A shape of b bytes on pages that each save d therefore enters the table with the ceil(b / d)-th of these
pages, and one that no other page has never does. The bytes that a page does not pay for itself were lost
before by declined pages, so a store is, but for the rounding, never larger by more than declined pages would have saved.
The accounts are in memory only. They outlive a transaction, a process MAY forget them at any time, and
it does so with its shapes. After a restart every account is empty: shapes that are in the table stay in it, and pages
of known shapes get the row form at once; a shape that was not yet paid for begins again, so some more pages get the
slotted form. Two processes that write the same history can therefore store different forms, and never different answers. They hold a limited number of shapes. A new one takes the place of the smallest account of four that its
hash allows, of the first of equal ones, and a shape that is pushed out begins again.

*Rows that share no shape.* Where nearly every object has fields of its own, no shape ever pays for itself, and a page would be made in
both forms to find that out. The writer therefore looks at the first rows of a page, in the order of their keys, in two steps:

1. at the rows that end within the first 64 records. If there are at least eight, and the shape of none of them is known, the page MUST get the slotted form;
2. otherwise at the rows that end within the first 256 records. If there are at least eight, and for fewer than one in eight of them its shape is known, the page MUST get the slotted form.

No more of the row form of such a page is made, and none of its records behind the step that decides is read. A shape is known if a row in front of it on the page has it, if the table has it, or if there is an account
for it. Every shape of the rows of that step that has no account and is not in the table gets one of a single byte, so that it is known when it comes again. A page that is being spilled is not looked at in this way.

**Acceptance criteria.** For each row of the table build the page on both sides of the limit. Require
the choice for a row page of exactly the bytes that the slotted form counts for and one byte more, by either of the two numbers, and for a page that is smaller only without its
shapes. For the rows of the first 64 and of the first 256 records require it with seven and eight rows; for the first 64 with no known shape and with one; for the first 256 with a share of known shapes of one in eight
and one row fewer, for each of the three ways in which a shape is known; and that such a page is asked in full when its shapes come again. Repeat a page that saves d, whose shape takes b bytes, and require the row form with the ceil(b / d)-th,
also over several commits. Require that a page that saves nothing without its shapes puts nothing on an
account, and that a store without a repeated shape gets no shape. In a store of objects with 105 fields
require the row form for all but the first pages. For arbitrary pages compare form, image, shapes and accounts
with those of a writer that makes both images of every page. For each way of the table above require row pages in the
store, and for an image that is not stored that the shape table and the accounts are as before. Write one history with and without
storage epochs, with pages that change after they were spilled and shapes that only a replaced image had, and require the same
data file. Fill the table and require that known shapes still encode, that a new one is declined, and that
the table is the same afterwards.

### FMT-266 — Shape table

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ShapeTablePage.java](../bundles/sirix-core/src/main/java/io/sirix/page/ShapeTablePage.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`SHAPE_TABLE_PAGE`; [ShapeCodec.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeCodec.java); [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`getShapeTableReference`
- **Verified by:** [ShapeTablePageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeTablePageConformanceTest.java); [ShapeCodecPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeCodecPropertyTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java); [ShapeAppenderTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeAppenderTest.java)
- **Evidence class:** code+test
- **Gap/note:** The table is in the data file and not in a file of its own: recovery, truncation, backup and the checksum chain then hold for it without a rule of their own, and a commit needs no second sync.

The shapes of a resource are numbered from 0 in the order in which they were added. Reference slot `14`
of the revision root names the newest *shape-table page* (page kind `23`). A resource without a shape
has no reference in this slot, and its revision root is the one it would have without this requirement.

A shape-table page holds a segment of the table and the references of all older segments:

| Field | Bytes | Meaning and limits |
|---|---|---|
| page kind, version, flags | 3 | FMT-201. No flag is assigned; `0x80`: an extension block follows |
| older segments | varint | N, 0 to 1,024 |
| references | reference block | only when N > 0: the pages of the older segments, oldest first (FMT-228), each with its checksum (FMT-249) |
| sizes | 2 varints each, N | for each older segment the number of its shapes, 1 to 65,536, and of its shape bytes, 1 to 2^26 |
| shapes | varint | how many shapes this page holds, 1 to 65,536 |
| shape bytes | rest | the shapes, one after the other |

The first shape of the page has the number that the older segments have shapes; all together have at
most 65,536 shapes and 1,048,576 records. A shape is:

| Field | Bytes | Meaning and limits |
|---|---|---|
| records | varint | 1 to 1,024 |
| for each record: kind | 1 | FMT-261. A removed marker has no further field |
| value class | 1 | kinds with a value only, and one that the kind can have: 27 and 48 class 2; 28 and 49 classes 1, 8, 9, 11, 13; 30 and 50 classes 3 to 7, 10, 12 |
| links | varint each | parent, right sibling, left sibling (not for the first record), first child, last child, as far as the kind has them: 0 none, 1 listed, 2 as the root (parent only), otherwise the zigzag form of the distance, plus 2 |
| name key, path node key | signed varint each | as far as the kind has them |
| child count | varint | containers: 0 listed, else the count plus 1 |
| descendant count | varint | containers: 0 listed, 1 absent, else the count plus 2 |

A distance of 0 does not exist, so the smallest value of a distance is 3. No two shapes of a table are
equal. A record of kind 24 or 31 is the first of its shape. Removed markers stand only with removed
markers, 1, 2, 4, 8, 16, 32 or 64 of them. A record whose last child is listed has a listed
child count, and a descendant count that is listed or absent.

*Adding shapes.* A commit that adds shapes MUST write exactly one shape-table page. Its segment holds
the new shapes. It also takes over the newest older segment as long as that one has fewer than 65,536
shape bytes and not more than the segment has so far. The numbers of the shapes do not change. A table
of n bytes is therefore read in at most n / 65,536 + 17 pages, and a shape is written again only when
the segment it stands in at least doubles. A commit without a new shape MUST NOT write a shape-table
page; its revision root names the page of the revision before.

**Acceptance criteria.** Pin a page without and one with older segments. For arbitrary series of commits
compare the shapes of every revision with a list, and check the number of pages, the bytes written and
the numbers of the shapes. Load, change and commit a resource that has no shape and require the bytes of
every file, the page reads and the page writes of the same resource without the feature.

### FMT-267 — Life of the shape table

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ShapeTable.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeTable.java); [ShapeLoader.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeLoader.java); [ResourceShapes.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/ResourceShapes.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java); [StorageEngineWriterFactory.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/StorageEngineWriterFactory.java)
- **Verified by:** [ShapeTableStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ShapeTableStoreConformanceTest.java); [ShapeLoadingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeLoadingConformanceTest.java); [ShapeTableHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeTableHistoryPropertyTest.java); [ShapeTableCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ShapeTableCrashRecoveryTest.java); [ResourceShapesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ResourceShapesTest.java); [ShapeTableAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeTableAllocationBudgetTest.java); [ShapeAppenderTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeAppenderTest.java); [RowFormShapeLifeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/RowFormShapeLifeConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** The document pages add their shapes when they are written (FMT-265). Some tests add shapes of their own through the storage-engine writer.

*Numbers are for ever.* A number that a committed revision gave to a shape MUST NOT mean another shape
in any later revision. A shape is never changed or removed. A page may therefore name its shapes by
number whatever revision reads it.

*Durable first.* Everything that a revision root reaches MUST be durable before the beacon that
publishes the revision (FMT-103, FMT-108). The shape-table page is reached from the root like every
page, so a row page is never visible without the shapes it names. Within a commit the table page is
written after the last page that can add a shape and before the revision root. A crash before the beacon
leaves neither the pages nor the table reachable, and the shapes that the interrupted commit added do
not exist; the next commit gives their numbers again.

*Order.* Threads that make images at the same time number new shapes as they come to them, so two runs of one
import can give one shape different numbers. Their pages differ without that too: the
salt is random, and each thread has codec preferences of its own. A commit that makes its images one
after the other gives the same numbers for the same history.

*Rollback.* The shapes that a transaction adds are visible to itself only. A rollback or a failed
commit forgets them.

*Revert.* A revision that reverts to an older one MUST carry on the table of the newest revision and
not that of the older one, as it carries on the largest node keys. Otherwise the shapes added in
between would lose their numbers to others.

*Truncation.* Truncating to a revision removes the shapes that were added behind it, together with
every page that names them, and their numbers are given again. A process MUST then forget the shapes it
holds in memory, together with its cached pages.

*Readers.* One table in memory serves all transactions of a resource, whatever revision they read. Opening a
resource or a transaction reads nothing of it. The newest page of a table is read when the first page of a
revision that names a shape is opened, because it says where the other segments are. An older segment is read
when a page names a shape of it, and never before. From a segment that was read only the shapes that
were asked for are taken into the memory of the table. Those in front of the largest one are read over, for a shape has no
length of its own: the kind of a record says how many fields it has, and no more is looked at than it takes to find their end. It is kept where
each of them starts, four bytes for a shape; those behind the largest one are not looked at. A shape that is asked for
later is read and checked (FMT-268) at its place, and the segment stays as it was stored until all its shapes are taken. So the memory that a cold read takes for shapes
grows with the shapes that its pages name and not with those that the resource has, nor with their numbers. This is true of memory as well: the room for
loaded shapes is made for those that the first page names, doubles when it is full, and does not grow beyond what the whole table
seems to need.
A segment that a table in memory has too is not read again. A process keeps the table with the most shapes,
whatever older ones are read, and up to 64 others; a page of a table that it keeps is not read again, also not when
several transactions ask for it at the same time. A reader of shapes that are loaded takes no lock and allocates
nothing. A read that fails leaves the table as it was, and the next one tries again.
A writer that adds shapes MUST know all of them, because no two shapes of a table are equal. It loads
the whole table once.
A page that names a number that the table of its revision does not have is damaged (FMT-268).

**Acceptance criteria.** For arbitrary histories of commits that add shapes, commits that do not,
rollbacks, reverts, truncations and reopenings, under each versioning type, compare the numbers and the
shapes of every revision with a model outside the store. Cut and crash a commit at every write and
sync of the data file and require that the reopened store has the table of the last durable revision
and gives the numbers after it again. Let a reader of an old and one of a new revision read while a
writer adds shapes. Count locks and allocations of a read: none.
Count the pages read for the tables of many revisions that are asked for in turn, and by two threads at once.
Ask tables of several segments for shapes in any order, by several threads too, and compare with the model: each
segment is read once, and one of which no shape was asked for is not read. Open a page that names the first shape of
a table of a thousand, and pages that name 40, 100 and 300 of them, and bound what is allocated. Ask for the last shape of a table
of a thousand, and for a few that stand far from each other, and require that no other is taken, and room for no more than these. Merge fragments that were opened with tables of different
revisions, which loaded their shapes in different orders.

### FMT-268 — Refusal of a damaged row page or shape table

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPageDirectory.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageDirectory.java); [RowPageDecoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageDecoder.java); [RowPageCheck.java](../bundles/sirix-core/src/main/java/io/sirix/page/RowPageCheck.java); [ShapeReader.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/ShapeReader.java)
- **Verified by:** [RowPageDamageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageDamageConformanceTest.java); [ShapeTablePageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeTablePageConformanceTest.java); [RowPageReaderConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageReaderConformanceTest.java); [NumberOfBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/NumberOfBytesTest.java)
- **Evidence class:** code+test
- **Gap/note:** The page checksum (FMT-202, FMT-249) finds accidental damage first. These rules hold when it is off or matches. They cannot tell a changed letter of a text from the right one; the checksum can.

A damaged page MUST be reported as an error that names the page key and what is wrong. It MUST NOT lead
to a missing record, a shorter answer, an endless loop, an access outside the image or an allocation
sized by an unchecked number.

*When a page is opened.* A reader MUST check these rules before it exposes a record, and MUST refuse the
page when one does not hold:

1. every field of FMT-260 and FMT-262 is within its limits, every varint is minimal, every bit
   described as zero is zero, unused bits at the end of a lane included, every reserved value is absent,
   and the image ends exactly behind its last field;
2. every shape number is below the number of shapes of the table, no two are equal, every code is below
   T, and the shapes are numbered in the order of first use;
3. rows ascend, do not overlap and end at or before slot 1,023; every gap that is listed is one;
4. the root of a row of removed markers or of a document root has no link, and a lane that is not *null*
   has none of these rows; outlier rows ascend, and exactly the rows with the code of an outlier are
   listed;
5. listed values are exactly those that the shapes of the rows ask for, and a listed count is not
   negative;
6. the groups, dictionaries and own texts end where the image ends; the offsets of a dictionary start at
   0, do not descend and end at the number of its bytes; a packed column keeps every rule that FMT-278 lists for opening;
7. overflow references ascend and agree with the rows (FMT-260);
8. the target of every link is a node key, that is not negative: of each link of a root, whether it is a code of
   its lane or an outlier, of each listed link, and of each link inside a shape at the place where the row has it.

*When a value is read.* A reader MUST check at the latest then that a code is within its dictionary,
that a text lies within *own texts* and does not end before it starts,
that a number is one that its class has (FMT-263), that a scale is not negative (FMT-278), and that the bytes of class 9 are one number of FMT-219 from
the first to the last.

*Whole check.* A tool that checks pages MUST decode every record, encode them again and compare the two
images. A page that passes is the one the writer gives for its records and has one form (FMT-404). A
reader does not need to find out that a writer could have chosen a shorter form.

*Shape table.* The fields in front of the shapes are checked when the page is read, and against the page that names it
when a shape of it is asked for. A reader MUST check every field of a shape before it uses the shape (FMT-267 says when it
is loaded): limits, minimal
varints, known kinds, classes that fit the kind, distances that lead to a record of the shape, to
the slot behind it or at most 64 away, a parent *as the root* only behind the first record, counts within the bounds of
FMT-261, and the order and number of kinds that FMT-266 allows. With the last shape of a segment it MUST check the exact end.
That no two shapes are equal is checked by whoever loads the whole table, thus by every writer that adds a shape. Two equal shapes
do not make an answer wrong. A page is refused for damage in a shape that it names. It is refused too for damage in front of that shape in its segment that hides
where a shape ends: an unknown kind, a number of records that is 0 or above the limit, or an end of the bytes within a shape. Other damage in front of it is found by
whoever asks for the damaged shape, and damage in another segment does not concern the page. A tool that checks a shape-table page MUST check all its shapes.

**Acceptance criteria.** For each rule write an image that breaks only this rule and require the
refusal with its reason. For pages with every section and for shape-table pages change each byte to
other values and cut each length: with the checksum every change is refused before it is decoded;
without it the page is refused with the error of this requirement, or it passes the whole check, which
means that it is an undamaged image of other records with the same slots or fewer named errors. No other
exception, no access outside the image and no allocation beyond that of the undamaged page.

### FMT-269 — Room left in the row form

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java)
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`rowFormReservationsArePinned`; [RowPageDamageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageDamageConformanceTest.java); [FormatReservationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsTest.java)
- **Evidence class:** code+test
- **Gap/note:** Until 2026-12-29 bits 48–63 of the body header were reserved for the dictionary number. They are inside of what would be compressed, so a reader would have needed the dictionary to read its number. No writer had emitted a row page. The values for XML, labels and hashes were reserved on 2027-01-02. Until then they were refused as unknown, so no image changes.

A 1.0 writer MUST NOT emit any of these values, and a 1.0 reader MUST refuse each with an error that
says what it is reserved for:

| Value | Where | Reserved for |
|---|---|---|
| flag `0x04` | envelope of a row page | a compressed body: the codec, the length and the dictionary number of FMT-260 stand behind it |
| bit 0 of a text descriptor | columns of a row page | texts coded with a symbol table |
| value class `14` | shapes | a time with microseconds, as two fields: day and microsecond of the day |
| value class `15` | shapes | a time with a zone offset |
| value class `16` | shapes | a field whose class is stated for each value |
| flag `0x10` | header of a row page | labels: the DeweyIDs of the records |
| flag `0x20` | header of a row page | stored node hashes |
| value `7` of a listed value | list of a row page | the key of an attribute or namespace of an XML element |
| record kind `1` | shapes | an element of XML |
| record kind `2` | shapes | an attribute of XML |
| record kind `3` | shapes | a text of XML |
| record kind `7` | shapes | a processing instruction of XML |
| record kind `8` | shapes | a comment of XML |
| record kind `9` | shapes | the document root of XML |
| record kind `13` | shapes | a namespace of XML |

A reader MUST refuse flag `0x04` before it reads any byte behind the flags, an extension block
included: it knows neither the codec nor the dictionary. Of flag `0x04` the layout is fixed, so that a later release
only has to change this requirement and the list of codecs of FMT-220. Of the other values only the
purpose is fixed. A list with the value `7` does not fit the shapes of this release, whatever else it has; its refusal names the purpose where the reader
meets an entry with this value instead of the one that the shapes ask for, or behind the last one that they ask for.

Free, and refused as unknown: flags `0x40` and `0x80`, bits 8–15 and bits 46–63 of the header, flags `0x08` to `0x20`
of the envelope of a row page, all flags of a shape-table page, bits of descriptors described as zero,
value classes 0 and 17 to 255, and the record kinds that neither FMT-261 nor this table names. A version other than 0 is refused by the common envelope (FMT-201). A
later release takes them under FMT-403. A compressed body changes no byte of FMT-261 to FMT-264 and of FMT-278.

**Acceptance criteria.** Pin each value. For each value require a refusal that names its purpose, and
for a free neighbour one that does not. For flag `0x04` require the refusal of an image that ends behind the
flags, of one whose three fields are damaged, and of one with an extension block.

### FMT-270 — Recovery, export and page tools with shapes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceShapes.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/ResourceShapes.java); [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`shapes`
- **Verified by:** [ShapeTableStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ShapeTableStoreConformanceTest.java); [ShapeTableCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ShapeTableCrashRecoveryTest.java)
- **Evidence class:** code+test
- **Gap/note:** No known gap.

A row page does not describe itself. Whoever reads one MUST find its shapes through the revision root:
the revision under which the page is read, slot 14 of its root, the shape-table page, its older
segments. There is no other place and no copy.

- *Recovery* chooses a revision by its beacon and root as before (FMT-103). The table needs no step of
  its own.
- *Export* (FMT-402) reads records through a transaction and writes no shape. An import gives new
  numbers.
- *Backup and copy* take the data file, and with it the table of every revision in the copy.
- *A page tool* that decodes a single row page needs a revision that has it. The table of any later
  revision serves as well, because numbers are for ever. Without a readable table the tool MUST report
  the page as not readable for this reason, with the numbers it names, and MUST NOT guess.
- A page tool that walks a revision MUST count slot 14 and the older segments among the pages that the
  revision reaches.

If a segment of the table cannot be read, every page that names one of its shapes cannot be read
(FMT-248), and pages of the slotted form can. A store is therefore as readable as the least readable of
its few table pages; the references carry their checksums, and the segments of older revisions remain
in the file.

**Acceptance criteria.** Copy a store with shapes through backup and restore and compare every shape of
every revision. Damage the newest table page, and an older segment, and require that a read of the
shapes fails with an error that names the page, that it does so again on the next try, and that the
rest of the resource reads.

### FMT-271 — Cost of the row form where it is not used

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceShapes.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/ResourceShapes.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java)
- **Verified by:** [ShapeTableUnusedWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ShapeTableUnusedWorkBudgetTest.java); [ShapeTableAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ShapeTableAllocationBudgetTest.java); [RowBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/RowBytesTest.java); [RowPageAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageAllocationBudgetTest.java); [RowFormChoiceAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFormChoiceAllocationBudgetTest.java); [RowFormWriterWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RowFormWriterWorkBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Counts, not times. The paired timing follows on a quiet machine.

A resource without a row page MUST store the bytes, read the pages and write the pages that it would
without FMT-260 to FMT-270, for its creation, for opening it, for every commit, and for every read.
Opening a transaction MUST NOT look for a shape table. A commit has two additional steps: it asks each document
page for its form (FMT-265), and it sees whether a shape was added. For a page that stays in the slotted form, a
bound that follows from what its image needed anyway answers the question unless both forms are nearly equal
in size; only then is the size of the row form worked out. Which form is made first MAY follow from
what earlier pages of the resource became. It is a guess about work and MUST NOT change an answer.

Encoding a page MUST NOT allocate per record, row, column or value. An encoder keeps its working memory
between pages.

**Acceptance criteria.** Budgets for allocated bytes of encoding a page, decoding it, looking up a shape
and writing a time as text, each with the absolute number. Compare the files of a resource without
shapes byte for byte with those of a build in which the feature cannot be reached. Budgets for a commit whose pages stay in the slotted form:
how many pages were encoded in both forms, and the allocated bytes.

### FMT-272 — Row pages are read in place

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPage.java); [RowPageOpener.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowPageOpener.java); [RowRecord.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowRecord.java); [RowLeaf.java](../bundles/sirix-core/src/main/java/io/sirix/page/RowLeaf.java); [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java); [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java)
- **Verified by:** [RowPageReaderConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageReaderConformanceTest.java); [RowPageReaderPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageReaderPropertyTest.java); [RowLeafConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowLeafConformanceTest.java); [RowFragmentMergePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowFragmentMergePropertyTest.java); [RowCursorConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/RowCursorConformanceTest.java); [RowReadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowReadAllocationBudgetTest.java); [RowPageColumnsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/RowPageColumnsConformanceTest.java); [RowPageQueryConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowPageQueryConformanceTest.java); [RowReadWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RowReadWorkBudgetTest.java); [RowPageMemoryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPageMemoryConformanceTest.java); [ScratchBytesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/ScratchBytesTest.java); [RowPageOwnershipConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/RowPageOwnershipConformanceTest.java); [RowPageDetachedRecordConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/RowPageDetachedRecordConformanceTest.java); [RowRecordWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowRecordWorkBudgetTest.java); [RowAxisWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RowAxisWorkBudgetTest.java); [LargeRowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LargeRowPageConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** What the scans read is FMT-279. The place where every other reader of loaded pages stands is listed in [ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md).

1. *Same answer.* For each of the 1,024 node keys of a page a reader MUST give from a row page the
   answer that it gives from the slotted form of the same records: the kind, every link, both counts, the
   name, the path, both revisions, and the value with its type and its exact bytes.
   Who reads records in the memory of the slotted form itself, as TXN-915 does on the pages of the log, which hold no
   rows, MUST be refused or find none on a page that has rows only, and MUST NOT get another answer.

2. *States of a slot.*

   | On the page | Answer |
   |---|---|
   | a row covers the slot, with any class but the two overflow classes | the record of the row |
   | a row covers it with class *overflow text* or *overflow number* | the record in the overflow page of the slot |
   | a row of removed markers covers it | no record, whatever an older fragment has |
   | no row covers it, the page has an overflow reference for it | the record in the overflow page |
   | neither | this fragment says nothing; without another fragment there is no record |

3. *Opening.* The body stays as it is stored. A reader MUST make every check of FMT-268 for opening
   once, before anything is read from the page, and not once more for each read. It adds a small table
   and MUST NOT build anything for a record: the table grows with the rows, with the different shapes
   and with the values of these shapes, and a page with the same rows, shapes and values has a table of the same size
   however many records a shape has. Body and table are page memory: they are in one block, are counted in the memory of the page and are released with it.
   Opening leaves nothing on the heap that grows with the page. Every thread MUST be able to read a page that another one
   opened or merged, and to release it, whatever its size.

   The table has room for the place of each value and for the texts of packed columns (FMT-278), but opening a page MUST NOT write these places, nor merging one: a page is often
   read for a few columns only. They are written when a cursor, or somebody who wants a record by its key, first
   finds one on the page, all of them and once, by whoever holds the page. A scan that needs one lane asks
   for the place of that lane alone (rule 9 of FMT-279). When the places are written MUST NOT show in an answer, whichever threads
   come to the page first and at the same time.

4. *Unknown shape.* A page that names a number that the table of its revision does not have MUST be
   refused when it is opened, with the page key, the number and the size of the table. It is not kept in a
   cache, and every other page stays readable.

5. *Lookup.* The row of a slot MUST be found in one block of 64 bytes of the table and without a search
   when no more than five rows start in the 32 or 64 slots of the block, and with one more read
   otherwise. The record is the one at the same distance in the shape of the row. A record of a shape
   takes 32 bytes in memory, so a move inside a row is an addition.

6. *Fragments.* What a page says is merged from its fragments, newest first, and each slot is decided by the newest
   fragment that says something about it (rule 2): a row, a removed marker or an overflow reference of a
   newer fragment hides every older one. This holds for fragments of both forms in any order and under
   each versioning type. A row page MUST NOT be expanded for a merge: the bodies are kept as they are,
   and what is left of an older row is one row for each run of slots left. A fragment
   from which nothing is left is not kept. A fragment with another page key MUST be refused. The merged page
   MUST be read with the shape table of the revision that is read, whatever table a fragment was opened with: a
   fragment from a cache can know shapes of revisions that were cut off since. A live row with a shape
   that this table does not have MUST be refused. A chain with more fragments than the restore window admits MUST be
   refused before anything is merged, as VER-307 demands for slots.

7. *Links* are node keys, whether they stay in the row, leave the row or leave the page. An object
   whose fields reach over several pages reads as in the slotted form.

8. *Typed views.* A node of any kind of FMT-261 that a reader hands out MUST answer every accessor of
   its type as the node from the slotted form does, and an answer MUST NOT depend on what was asked before.
   A link cannot fail when it is read, because opening the page has checked it (FMT-268): a page with a damaged
   link is refused whole, the move to any of its records fails, and the cursor stays where it was. The reader need
   not read a link before it is asked for one. A view may read everything when it is asked, from the page that the
   cursor holds. If the cursor has gone to another record of the page by then, the view MUST still speak of its own
   record; if it has left the page, the view MUST fail or answer for its own record. A record whose value is in an
   overflow page is not on the page: the cursor that goes there holds the page no longer, and nobody may read it.

   A *copy* is a node that a reader gives for a key without a cursor. It has its key and its kind at once.
   Everything else it MAY read from the page when it is asked, wherever the reader has gone since, as a copy of a slot does. It MUST NOT hold the page for that. If the page was given back by then, the copy MUST
   fail with an error that says so, and MUST NOT answer from memory that may belong to another page. While a copy refers to a page it MUST
   say that it is bound. A copy that was unbound, changed, written or taken a snapshot of while the page was there has everything,
   MUST NOT refer to the page any more, and answers every accessor after the page was given back. A record that a caller gets from a page that is released before the record is
   used MUST NOT refer to the page. This holds for every record of a page of rows, also for one that comes from a
   fragment in the slotted form (rule 6).

9. *Values.* A number has the type of its tag and the same bits. A text has the bytes it was written with;
   a text that is stored as a time is written from the table of months (FMT-263), and as a number it is what any
   text is, no number. That table is part of a native image.

10. *Changing a page.* The first change of a page in a transaction gives it the slotted form, record by
    record, exactly as it was before it was encoded (FMT-260). The page in the cache that readers use does not change for them.

11. *Everything else that reads a loaded page*, but the scans of FMT-279, MUST get the slotted form of the page, or MUST
    refuse the page with an error that names it. It MUST NOT take a row page for an empty page, nor for one without
    the slot it asks for. The slotted form is made at most once for a page in memory, on the first
    need, and is counted in its memory.

12. *Regions.* A row page has no region table. A reader that asks for regions only MUST get the answer that the page has
    none, which sends it to the page itself; what a scan then reads there are lanes (FMT-279).

*Work.* A move of the cursor, reading a number, a link, a name or a revision allocates nothing. Reading a
text allocates the text and nothing else. A copy of a record allocates the node, and the guard of the page when that is not the page
the reader holds. It reads nothing of the record before it is asked, and then only what it is asked for. A text that repeats on the page is found without reading the
descriptor of its dictionary. A reader of row pages reads the pages that a reader of the slotted form reads,
and once for each opened resource the segments of the shape table that have a shape of the page. Reading a page of the slotted form takes no instruction, no byte and no
page read more than in a build without row pages, but for one test of a field where a page is loaded.
A cursor that holds a row page reads nothing from it for a move inside the row on which it stands, nor for a move to the
next row when that has the same shape and the same length. A row is looked up only for a move to any other row, and a link is read only
when somebody asks for it. A step of an axis asks for the pages that it asks for with slots.

**Acceptance criteria.** Rules 1, 7, 8 and 9: for every record kind, value class and link form compare
every accessor with the view of the slotted form, for pages written by hand and for arbitrary pages, through a page and
through a cursor over a store. Rule 8 for copies: ask each accessor of each kind first, after the reader has gone to another record
and to another page, after the page was given back and its memory was written over, unbound and not. Rule 2: a page with a slot in each state. Rule 3: the memory
of a page before and after opening and closing, tables of two pages that differ only in the records of a shape, and each damaged
page of FMT-268. Rule 4: a page with the number behind the last one. Rule 5: moves to every slot in random
order, with 1, 5, 6, 64, 65 and 1,024 rows. Rule 6: arbitrary chains of 1 to 8 fragments of both forms against a model that
applies them slot by slot, under all four versioning types. Rule 10: change one record and compare
all others with their images. Rule 11: compare every public method of a page that reads slots with the page in the slotted
form, and require that a store with row pages gives the answers of the same store without. Rule 12: a reader of
regions on a store with row pages. Work: budgets for allocated bytes and page reads of a
point read, a walk of an object, a scan of one path and a merge; and for each axis, read-only and in a write
transaction that has changed nothing, budgets for row lookups, longs from shapes and loads from the page for each step.

### FMT-273 — No record is lost by the row form

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** A proof obligation; its code is that of FMT-260 to FMT-272.
- **Verified by:** [ModelHistoryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ModelHistoryConformanceTest.java); [ShapeTableCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ShapeTableCrashRecoveryTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java)
- **Evidence class:** test
- **Gap/note:** The requirement is a proof obligation for each step that changes what is written or how it is read. The histories run with the choice of the writer, and with either form forced on every page or on some of them.

For every history of a resource the store MUST give back every committed revision completely and
unchanged, whichever form its pages have. A change to the row form, to the shape table or to the choice
between the forms MUST be proved against a model that is kept outside the store:

- random histories of inserts, updates of every size, deletes, moves, empty commits, reverts,
  truncations and reopenings, under all four versioning types and with restore windows of 1, 2, 3 and
  8 revisions. After every commit every revision is read completely, with empty caches, through the
  cursor and through each declared index;
- the same with a crash at every write and every sync of a commit. After recovery the last committed
  revision is whole and every earlier one unchanged.

The first difference MUST fail the run and print the seed, the revision and the smallest difference.

**Acceptance criteria.** A short run in the default suite with fixed seeds, a long one behind the
property `sirix.rowform.histories`. A defect planted in the encoder, in the decoder and in the carrying
on of the table at a revert is found by the short run. For a truncation there is no such defect to
plant: a table is found by its place and its checksum, and a commit puts its own in the place of an older
one, so a table that is kept too long costs memory and is never the answer.

### FMT-250 — Numbers and lanes of a record page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DeltaVarIntCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/DeltaVarIntCodec.java); [VarInt.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/VarInt.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** FMT-250 to FMT-259 and FMT-292 to FMT-297 write down what the 1.0 engine stores; they change no byte. They were taken from the stored bytes with a reader that shares no code with the engine and compared with the writer afterwards. [Where the two sources differed](../docs/FORMAT_LAST_LOOK.md#where-the-bytes-and-the-writer-differed) lists each difference. The engine does not refuse every form these requirements call illegal; the known gaps are named in the notes.

The terms of this requirement hold in FMT-251 to FMT-259 and FMT-292 to FMT-297.

- A fixed-width integer is *little-endian*, least significant byte first, unless the text says BE. `u8`, `u16`
  are unsigned; `i16`, `i32`, `i64` are signed two's complement; `f32` and `f64` are IEEE 754.
- `uvarint` and `svarint` are those of FMT-228: groups of seven bits, least significant first; `svarint` is the
  `uvarint` of the zigzag form, so 0, -1, 1, -2 are the bytes `00`, `01`, `02`, `03`. Both have at most 64 bits,
  and sums of them wrap at 64 bits. A writer MUST use the smallest number of bytes. A reader MAY refuse a longer
  form; the 1.0 engine does not in a record page.
- A *node key* is a signed 64-bit number. -1 means *none*. Slot `s`, 0 to 1,023, of the record page with key `p`
  belongs to the node key `p * 1024 + s`.
- A `nodekey` field is one node key stored relative to the key `own` of the record it is in: `uvarint` 0 for
  none, otherwise 1 plus the zigzag form of `value - own`. In the page of key 0, record 5 stores the key 4 as
  `02` and the key 6 as `03`.
- A *bitmap* of `n` bits takes `ceil(n / 8)` bytes. Bit `i` is bit `i & 7` of byte `i >> 3`, where bit 0 is the
  lowest of a byte. Bits from `n` on MUST be 0. A *slot bitmap* has 1,024 bits, 128 bytes.
- A *lane* of `n` values of `w` bits takes `ceil(n * w / 8)` bytes. Value `i` stands in the bits `i * w` to
  `i * w + w - 1`, counted as in a bitmap, its lowest bit first. Unused bits at the end are 0. With `w` = 0 a
  lane has no bytes and every value is 0.
- A *short bitmap* is an `i16` byte count and that many bytes of a bitmap, of which the last is not 0. A count
  of 0 means no bit.
- The *entries* of a page are its records in ascending order of their slots. Entry 0 belongs to the lowest slot
  that is there.
- `bits(x)` is the number of significant bits of the unsigned number `x`: 0 for 0, 3 for 5.

**Acceptance criteria.** The decoder of FMT-251 to FMT-259 and FMT-292 to FMT-297, written by somebody who knows only this text, reads
every record page of the frozen corpus (FMT-405) and gets the records the engine gets.

### FMT-251 — Parts of a record page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`serializeKeyValueLeafPage`, `decodeSlottedPage`; [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

A *record page* is a page of kind 1. It holds the records of up to 1,024 consecutive node keys. The page of a
versioned resource can be a fragment: it then holds only some of its slots, and VER decides how fragments are
put together. Behind the envelope (FMT-201; with flag `0x40` the checksums of FMT-249) the page MUST have these
parts in this order:

| # | Part | Bytes | Meaning |
|---|---|---|---|
| 1 | page key | uvarint | `p` |
| 2 | revision | i32 | the revision whose state the writer started from when it made the page, or the one it wrote; see below |
| 3 | index type | u8 | the tree the page belongs to: 1 document, 4 path summary, 7 names, 8 nodes by DeweyID, 9 vector index, 15 value page. The other index types have no record pages; 3 is retired (FMT-224) |
| 4 | header | 32 | below |
| 5 | slots | 128 | slot bitmap: which slots have a record in this page |
| 6 | records | i32 | number of bits set in part 5 |
| 7 | heap bytes | i32 | length of the record heap as it is stored (FMT-253) |
| 8 | templates | u8 | number of templates, 0 to 255 |
| 9 | structural flags | u8 | only if part 8 is not 0 (FMT-253) |
| 10 | extended flags | u8 | only if part 9 has bit `0x80` |
| 11 | template bytes | i32 | length of the template pool; 0 if part 8 is 0 |
| 12 | body | | FMT-252 |
| 13 | regions | | FMT-257 |
| 14 | overflow references | | FMT-294 |
| 15 | remains | | only with page flag `0x02` (FMT-294) |
| 16 | symbol table | i32 | only without page flag `0x01`: 0 = none; -1 = the number of the table follows as uvarint, above 0. No other value is assigned |

No byte follows part 16. The page flags are `0x01` *chunked body*, `0x02` *remains*, `0x40` checksums of older
fragments (FMT-249) and `0x80` extension block (FMT-203).

*The revision of part 2* is a remark and no key. A page that a transaction makes new can carry the revision
before its own; its records then have a `revision` that is 1 higher. A reader MUST NOT refuse such a page, MUST
NOT choose a symbol table or a fragment by this number, and takes the revision of a page from the revision root
it came from.

*Index type 15* (the value page) does not say to which sub-trie the page belongs (FMT-274); the way to the page
says it. Both sub-tries give out their own keys.

*The header* repeats some fields (FMT-245):

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | i64 | page key |
| 8 | i32 | revision |
| 12 | u16 | records, as part 6 |
| 14 | i32 | heap end: length of the heap *in memory* |
| 18 | i32 | heap used: the same number again |
| 22 | u8 | index type |
| 23 | u8 | flags: `0x01` records end with a DeweyID; `0x02` string table (assigned, not written by a 1.0 writer); `0x04` the page has no overflow reference |
| 24 | 8 | salt (FMT-206) |

The *heap in memory* is the heap a reader gets when it puts everything back that FMT-253 to FMT-256 take out:
for each record the kind, one offset byte for each field, every field at its full width, and the DeweyID with
its number of bytes, without alignment. A record on an overflow page counts only with what the page itself has
of it. For a page without templates this is the stored heap, so the number equals part 7. A reader that does not
build this heap can ignore the two fields. Without flag `0x04` nothing is said about overflow references: part
14 decides.

*The symbol table* is the FSST table with which texts of the page are compressed: the record of kind 36 with
this key in sub-trie 0 of the value page (FMT-274). In a page with a chunked body its number stands in front of
the body instead (FMT-252).

**Acceptance criteria.** Read each record page of the corpus part by part to its last byte. Parts 5, 6 and the
header name the same number of records; the two copies of key, revision and index type agree.

### FMT-252 — The body of a record page and its frames

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`emitSmallestBody`, `emitChunkedFrames`, `readChunkedBody`; [ChunkedBodyConfig.java](../bundles/sirix-core/src/main/java/io/sirix/page/ChunkedBodyConfig.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The writer emits the chunked form and codec 1 only under a process property. Both are forms of 1.0 (FMT-404).

The decoded body is one run of bytes: the *sections* (FMT-253 to FMT-256), then the *heap*. The heap is its last
part, and its length is part 7 of FMT-251. The length of the sections is what remains in front of it.

*In one piece*, without page flag `0x01`:

| Field | Bytes | Meaning |
|---|---|---|
| stored length | i32 | length of the last field |
| codec | u8 | FMT-220: 0 zero-run, 1 LZ4 block, 2 byte-run, 3 Sirix LZ77. 1 only in a page with templates |
| body | stored length | the coded sections and heap |

The frames of codecs 0, 2 and 3 are those of FMT-216; they name their decoded length. Codec 1 is an LZ4 block
without a header, whose decoded length is found by decoding it to its end.

*In chunks*, with page flag `0x01`:

| Field | Bytes | Meaning |
|---|---|---|
| symbol table | uvarint | number of the table of part 16 of FMT-251, 0 = none |
| length | i32 | length of all fields below |
| sections: decoded length, stored length | i32, i32 | |
| sections: codec, checksum | u8, i64 | XXH3-64 with seed 0 of the stored bytes, least significant byte first (FMT-249 stores its own the other way round). When there are no stored bytes: codec 4, checksum 0 |
| chunks | u8 | 0 to 128 |
| for each chunk: first entry, entries | u16, u16 | the entries whose records are in it |
| decoded length, stored length | i32, i32 | |
| codec, checksum | u8, i64 | as above |
| the stored sections, then the stored chunks | | in the order of the table |

The codecs here are 0, 2, 3 and 4. Codec 4 means the bytes are stored as they are. A chunk holds whole records,
at least one. The decoded chunks one after the other are the heap. The chunks MUST cover the entries from 0 on
without gap and overlap; their decoded lengths MUST add up to part 7 of FMT-251.

A page without records has a heap of 0 bytes and no templates; its body is still there. In one piece it is a
frame that decodes to nothing, `02 00 00 00 02 fe 00`. In chunks it is a section part of 0 decoded and 0 stored
bytes and 0 chunks.

**Acceptance criteria.** The profiles of the corpus with LZ4 and with chunks give the same records as the
default one. Every length of a frame changed by one is refused.

### FMT-253 — Slot directory, templates and heap

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java):`writeCompactDirEntry`; [OffsetTableTemplatePool.java](../bundles/sirix-core/src/main/java/io/sirix/page/OffsetTableTemplatePool.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`writeEncodedBody`, `writeInlineBody`, `stageEncodedHeap`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone; [RecordPageTemplatesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageTemplatesConformanceTest.java) for the refusals of templates
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

The sections begin with the *slot directory*: for each entry a `u16` BE. Its low 6 bits are the *directory
kind*, its high 10 bits the length of the record in the stored heap, 0 to 1,023. The records stand in the heap
in the order of the entries without gaps. There is no offset: the place of a record is the sum of the lengths in
front of it.

The directory kind is the record kind for a record that has a *field table* (FMT-295). For every other record it
is 0; the record is then *raw* (FMT-296, FMT-297), and its first byte is its kind.

**A page without templates** has no other section. Its records are

- raw: the kind and the fields of FMT-296 or FMT-297;
- with a field table: the kind u8; one offset u8 for each field of the kind; the fields. The offset of a field
  is the distance from the first byte behind the offsets to its first byte. A field ends where the next one
  begins, the last one at the end of the record.

**A page with templates** has no raw record. A *template* is the kind and the offsets that records of one shape
share. Behind the directory stand these sections, each only if its condition holds, in this order:

| Section | Condition | Bytes |
|---|---|---|
| template pool | always | for each template: kind u8, number of fields u8, the offsets u8 each. Its length is part 11 of FMT-251. The first offset is 0 and none is below the one before |
| template numbers | always | u8 for each entry, counted from 0 |
| zero hashes | flag `0x01` | a bitmap with one bit for each entry: the hash of the record is 0 and is left out. The bit of a record whose kind has no hash is 0 |
| parent keys | flag `0x02` | i32 BE length, then a column (FMT-254) |
| right siblings | extended flag `0x01` | the same |
| left siblings | extended flag `0x02` | the same |
| path numbers | flag `0x04` | i32 BE length, then a column (FMT-255) |
| values | flag `0x08` | FMT-256 |
| names | flag `0x10` | FMT-256 |

Flag `0x20` selects the form of the last two sections and is set only with one of them. Flag `0x40` is not
assigned. Flag `0x80` says that extended flags follow (FMT-245).

A stored record is then the kind u8, its template number u8, and the fields that are not left out, without its
offsets. The offsets of the template are those of the record with *all* fields, so the width of a field is the
difference of two offsets, whether it is left out or not. The width of the last field is what remains of the
record; a last field that is left out has 8 bytes when it is `hash` and the width of FMT-256 when it is `value`.
Only `descendants` can have the width 0. A reader goes through the fields in the order of the table and takes
each one either from its section or from the heap:

- `parent`, `right`, `left`: from the column when the page has the column, the kind has the field and its width
  by the template is not 0;
- `path`: from the column when the column has an entry for the slot; the column has the node key itself, not the
  distance to `own`;
- `hash`: 0 when the bit of the entry is set;
- `name`, for kinds 48 to 51 only: from the regions when flag `0x10` is set;
- `value`, for kinds 48, 49 and 50 only: from the regions when the value section names the entry;
- every other field, and these in every other case: from the heap.

**DeweyIDs.** With header flag `0x01` every record, raw ones too, ends with the bytes of its DeweyID and their
number as u16. Both belong to the length of the record and to no field. An ID of 0 bytes is that of the document
root, or none. The bytes are the divisions of the ID behind the first one, which is always 1 and not stored, as
bits, highest bit of the first byte first, filled with 0 to a whole byte:

| Division | Bits |
|---|---|
| 0 to 126 | `0`, then division + 1 in 7 bits |
| 127 to 16,510 | `10`, then division - 127 in 14 bits |
| 16,511 to 2,113,662 | `110`, then division - 16,511 in 21 bits |
| 2,113,663 to 270,549,118 | `1110`, then division - 2,113,663 in 28 bits |
| from 270,549,119 | `1111`, then division - 270,549,119 in 31 bits |

The filling is at most 7 bits. A suffix of 7 zero bits, which it can produce, is no division.

**Refusals.** The lengths of the directory MUST add up to the heap. The kind in front of a record and that of
its template MUST be the one of the directory, and the number of fields the one of the kind. A template number MUST be
below the number of templates, the offsets of a template MUST keep the order of the table above, and the bit for a
hash that is left out MUST NOT stand for a kind without one. The sections MUST end where the heap begins.

**Acceptance criteria.** For each page of the corpus: the stored records end at the end of the heap and the
sections at its start, and each field is read to its last byte.

### FMT-254 — Column of node keys

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StructuralKeyColumnCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/StructuralKeyColumnCodec.java):`encodeByteArray`, `decodeAll`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The parent column is written by default, the sibling columns only under a process property (`json-sibling-key-columns` of the corpus). A 1.0 writer takes the shortest of the forms and no column when the column is not shorter than the fields.

A column has one node key for each entry of the page, in their order, also for an entry whose kind lacks the
field; what it says there is not used. It starts with a form u8 and the number of entries as u16 **BE**, which
MUST be that of the page. Then:

| Form | Rest | Key of entry `i` |
|---|---|---|
| `0x01` | nothing | none |
| `0x02` | i64 BE `v` | `v` |
| `0x04` | i64 BE `v` | `v + i` |
| `0x08` | bitmap, steps | bit 1: the key of the entry before. Bit 0: that key plus the next step, an svarint. In front of entry 0 stands -1 |
| `0x10` | distance svarint, codes, own distances | code 0: none. 1: own node key plus the distance. 2: the key of the entry before. 3: own node key plus the next own distance, an svarint. In front of entry 0 stands -1 |
| `0x28`, `0x30` | as `0x08`, `0x10`, with the bits or codes as *runs* | |

The codes of form `0x10` are a lane of 2 bits. As *runs* the bitmap or the lane is a uvarint number of runs and
for each the bit or code as u8 and the number of entries as uvarint; the runs MUST cover the entries exactly. A
run has at least one entry. The steps and own distances follow the bitmap, lane or runs. In every form a key of
-1 means none. No other form is assigned.

**Acceptance criteria.** Decode a column of each of the seven forms: those the corpus has and one written by
hand for each other. A column of another number of entries, with bytes behind its last field or of another form
is refused.

### FMT-255 — Column of path numbers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathNodeKeyRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/PathNodeKeyRegion.java):`encode`, `compact`, `expand`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The long form appears where the short one is not shorter.

The column holds the field `path`, the node key of a path in the path summary, for the slots whose path is above
0. It names each distinct path once. The *long form* begins with the number `n` of paths, 1 to 255; the *short
form* with 0.

| Long form | Bytes | Short form | Bytes |
|---|---|---|---|
| `n` | u8 | 0 | u8 |
| paths | i32 each | flags | u8 |
| | | `n` | u8 |
| | | smallest path `m` | i32 |
| | | paths | 1, 2 or 4 bytes each |
| slots | u16 | slots | u16 |
| which slots | slot bitmap | which slots | slot bitmap |
| path index of each slot | u8 each | path index of each slot | below |

Flags of the short form: bits 0 and 1 are 0, 1 or 2 for 1, 2 or 4 bytes. With bit 3 (`0x08`) clear a path is `m`
plus the stored unsigned number. With it set this holds for the first path only; each other one is the path
before it plus the number whose zigzag form is the stored number. There are `n` stored numbers, the first one
included, and `n` is not 0. The paths stand in no order and none twice. With bit 2 (`0x04`) clear the indices
are u8 each. With it set they are a uvarint number of runs, and for each a step as svarint and a length as
uvarint: each of the next *length* indices is the one before it plus the step, starting from 0 in front of the
first. Bits 4 to 7 are not assigned.

An index counts from 0 in the order of the paths. A reader MUST refuse an index of `n` or more and a bitmap with
another number of slots.

**Acceptance criteria.** Decode a column of each form, by hand where the corpus has none. The path of each slot
is that of the record as the engine reads it.

### FMT-256 — Values and names that stand in a region

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ElisionDeriver.java](../bundles/sirix-core/src/main/java/io/sirix/page/ElisionDeriver.java):`parseValueSection`, `parseNameKeySection`, `deriveValueMetadata`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`appendValueElision`, `appendNameKeyElision`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The listed form is written only under a process property. No 1.0 writer produces an exception for a width.

A record of kind 48, 49 or 50 can leave its value to region 5, 0 or 1 (FMT-258, FMT-259 and FMT-292); a record of kind 48
to 51 its name to region 4. A region holds its values in the order of its tags, and the values of one tag in the
order of their slots. The *place* of a value counts from 0 over the whole region.

**Values, derived form** (structural flag `0x20`):

| Field | Bytes | Condition |
|---|---|---|
| flags | u8 | |
| which entries | bitmap, one bit for each entry of the page | flag `0x01` clear. With it set they are all entries of kind 48, 49 and 50 |
| types | exceptions, value u8 | flag `0x02` |
| places | exceptions, value svarint | flag `0x04` |
| widths | exceptions, value svarint | flag `0x08` |

Call the entries that left out their value the *chosen* ones and count them from 0. A list of *exceptions* is a
number of exceptions as svarint, at least 1, and for each its distance to the exception before it, counted in
chosen entries, as svarint, at least 1 (the first counted from -1), and the value.

The place of a chosen entry is that of its exception. Without one it follows from the tag: take the *tag* of the
entry, which is its field `path`, from the column or the heap, for a region with tag kind 1 and its name key
(region 4, or the heap when the names are there) for one with tag kind 0. The place is the first place of this
tag in the region plus the number of chosen entries of the same kind and tag in front of this one whose tag the
region has, those with an exception for their place included. An entry without an exception whose tag the region
does not have MUST be refused.

The region alone gives the value; *types* and *widths* say how the field in the record was written. A reader
that wants the value can skip them, but for the number tag of kind 49. The *type* of a value is, for kind 49,
its number tag (FMT-219), 2 or 3; for kind 50, 1 for a text the region has compressed and 0 for another; for
kind 48 always 0, for true as well. The *width* is that of the whole field: for kind 49 the tag and the varint,
for kind 50 the byte of the form, the length and the stored bytes, for kind 48 one byte. The derived form
expects the tag 2 for a number that fits an i32 and 3 for another, 0 for a boolean, and 0 for *every* text, so
each compressed text stands among the exceptions with the value 1; for the widths it expects what this paragraph
says. A record whose field cannot be put together from the region and these two MUST NOT leave out its value.

The field is rebuilt like this: kind 49, the number tag, which is the type, and the svarint of the number; kind
50, the byte 1 for a compressed text or 0, the length as svarint and the stored bytes; kind 48, the byte 0 or 1
*from the region*, not from the type. A day or second text (FMT-259) is a text that is not compressed.

**Values, listed form** (flag `0x20` clear): a number i32 **BE**, and for each value the distance of its slot
from the one before as svarint (the first counted from -1), the type u8, the width svarint and the place
svarint.

**Names, derived form:** flags u8. With flag `0x01` a list of exceptions for the widths, value u8, counted over
the entries of kind 48 to 51. **Listed form:** a number i32 **BE** and a width u8 for each entry of kind 48 to
51. In both forms the name of each such entry is that of its slot in region 4. The width is that of the svarint
of the name; no exception can occur as long as names are written in the smallest form.

A reader MUST refuse a page that leaves a value or a name to a region it does not have, a place behind the last
value of the region, and flags that are not named here.

**Acceptance criteria.** The records of the corpus whose value or name stands in a region have the value the
engine reads, in both forms. A page whose region is removed, with its length and count set right, is refused.

### FMT-257 — The region table and region kinds a reader does not know

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RegionTable.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/RegionTable.java):`write`, `read`, `skipRegion`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The rule for later releases is that of FMT-403; this requirement gives the reason why it is safe for regions.

A *region* holds one kind of value of a page apart from the records. The region table is a number of regions as
i32 and for each region

| Field | Bytes | Meaning |
|---|---|---|
| kind | u8 | below |
| codec | u8 | 0 = as it is, 3 = Sirix LZ77 (FMT-216) |
| length | i32 | decoded length |
| stored length | i32 | only with codec 3. The frame names its decoded length again; both MUST agree |
| content | | *length* or *stored length* bytes |

in any order. No kind of the table below stands there twice (FMT-245).

| Kind | Region | Can records depend on it |
|---:|---|---|
| 0 | numbers (FMT-258) | yes, values of kind 49 |
| 1 | texts (FMT-259) | yes, values of kind 50 |
| 4 | name keys (FMT-292) | yes, names of kinds 48 to 51 |
| 5 | booleans (FMT-292) | yes, values of kind 48 |
| 8 | filter over the texts (FMT-293) | no |
| 9 | bounds of the numbers (FMT-258) | only through region 0 with encoding 7 |
| 10 | record numbers (FMT-293) | no |
| 11 | real numbers (FMT-293) | no |
| 2, 3, 6, 7 | assigned, not written by a 1.0 writer, without content defined here | |

**Kinds a reader does not know.** A reader MUST step over a region whose kind it does not know, 12 to 255, by
its stored length and MUST NOT refuse the page for it. The same holds for 2, 3, 6 and 7. This never changes an
answer, for two reasons:

1. *A region that records depend on is named by the records.* A record leaves out a value or a name only when the value or name section of the page says
   so (FMT-253, FMT-256), and that section names regions 0, 1, 4 and 5 and no other. If one of these
   is missing, the page is refused. A later release that lets records depend on a new kind needs a new section
   or flag, and a 1.0 reader refuses an unknown one (FMT-245). It can therefore never miss the values of an unknown region without noticing.
2. *Every other region repeats or summarises what the records hold.* A reader that does not have it reads the records and gets
   the same answer with more work.

An unknown *codec* is another matter: it is refused in every region, known or not, because it leaves open how
many bytes follow.

A release that adds a region kind MUST keep both: the records of the page give every answer without the region,
or the page has a flag that a reader without the region refuses.

**Acceptance criteria.** Put a region of each unknown kind, raw and coded, into pages of the corpus: every
answer stays the same. Take away each of regions 0, 1, 4, 5 and 9 from a page whose records depend on it: the
page is refused. Take away each of regions 8, 10 and 11, and each of the others where no record depends on it:
the answers stay the same.

### FMT-258 — Regions of numbers and of their bounds

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NumberRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/NumberRegion.java); [NumberRegionCompact.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/NumberRegionCompact.java); [NumberRegionDelta.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/NumberRegionDelta.java); [NumberZoneMapRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/NumberZoneMapRegion.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** A 1.0 writer emits encodings 6 and 7 by default and 2 to 5 where they are shorter or a process property says so. Encodings 0 and 1 are refused (FMT-404).

Region 0 holds numbers of kind 49 with number tag 2 or 3 (FMT-219) as signed 64-bit integers, in groups. The
number -2^63 is not in it (FMT-219): a record with it keeps its value. A group has a *tag*, a signed 32-bit
number. All values of a tag stand together, in the order of their slots. The first byte is the *encoding*, the
second the *tag kind*: 0 = a tag is a name key, 1 = a tag is a path number. No tag stands there twice. The tags
stand in no particular order.

**Encoding 6.** Behind the two bytes a *short list of tags*:

| Field | Bytes | Meaning |
|---|---|---|
| tags | uvarint | |
| for each tag: tag | svarint | difference to the tag before, the first to 0 |
| count | uvarint | number of its values |
| smallest | svarint | smallest value |
| spread | uvarint | largest value minus smallest, unsigned |

Then for each tag in this order its values. With `w = bits(spread)`, 0 when all values are equal: for `w` up to
56 a lane of `w` bits with the value minus the smallest; for `w` above 56 the values themselves, i64 each. Each
tag starts at a new byte.

**Encoding 7.** The same without the short list. The tags, counts, smallest values and spreads are those of
region 9, whose order of tags is the one here.

**Encodings 2 to 5:**

| Field | Bytes | Condition |
|---|---|---|
| count, smallest, largest of the region | i32, i64, i64 | |
| base, width | i64, u8 | encodings 2 and 3 |
| number of tags `t` | i32 | |
| tags; first places; counts | i32 each, `t` times each | |
| smallest values; largest values | i64 each, `t` times each | |
| values | below | |

A first place is the sum of the counts in front of it. The width is 0 to 64 and large enough for every number;
in encoding 3 a 1.0 writer uses at least 1, in encodings 4 and 5 it can be 0.

| Encoding | Values |
|---:|---|
| 2 | i64 each; base 0, width 64 |
| 3 | one lane over all values, of *width* bits, with the value minus the base |
| 4 | version u8 = 1, width u8, count uvarint, base i64, one lane over all values, of *width* bits, with the value minus the base |
| 5 | version u8 = 1, width u8, count uvarint, first value i64, first step i64, a lane of *width* bits for the third value on: the zigzag form of the step minus the step before it |

In encodings 4 and 5 there is one block for the whole region: the count is that of the region, and the steps of
encoding 5 go on from the last value of a tag to the first of the next. The first step is there with one value
too; it is 0 then. Sums and differences are taken modulo 2^64.

**Region 9** has the bounds of region 0 for a reader that does not want the numbers. Its first byte is the
version, the second the tag kind. Version 2: a short list of tags as above. Version 1: smallest and largest of
the page, i64 each; `t` i32; the tags i32 each, the counts i32 each, the smallest values i64 each, the largest
values i64 each.

**Acceptance criteria.** Read every region 0 and 9 of the corpus to its last byte, and by hand one of each
encoding and version it does not have. The bounds are those of the values.

### FMT-259 — Region of texts

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StringRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/StringRegion.java):`parseVarintFramed`, `Encoder.finish`; [TemporalTextCodec.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/TemporalTextCodec.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** The corpus has encodings 0, 1 and 2 with texts and times; it has no tag with numbers of a global dictionary, which a 1.0 writer emits only for a projection with global dictionaries over a resource without byte handlers.

Region 1 holds texts in groups by tag, with the tag kinds and the order of FMT-258. It has the texts of kind 50,
and it can have the elements (kind 30) of arrays that are the value of a field (kind 53), whose tag is that of
the record of kind 53: its path number, or its name key with tag kind 0. When a text of the page is an element
of any other array, the region has no elements of arrays at all. Of an array on a page before, a reader sees
only that its element has a tag; it can take the kind as given. The tag -2^31 marks elements of an array whose
own record is on the page before.

A text is stored as *stored bytes* and a signed length. A negative length says that the bytes, as many as its
amount, are compressed with the symbol table of the page (FMT-251). Within one tag each text can stand once in a
*dictionary*, and the values are numbers of its entries, counted from 0 within the tag.

**Encodings 0 and 1:**

| Field | Bytes | Meaning |
|---|---|---|
| encoding, tag kind | u8, u8 | |
| count, width | i32, u8 | number of values, bits of an entry number |
| `t` | i32 | number of tags. When it is negative, the number is `t + 2^31` and a list of left-out tags follows |
| tags; first places; counts; dictionary sizes | i32 each, `t` times each | a size below 0 is refused |
| left-out tags | i32 number, then i32 each | only with `t` negative |
| for each tag its dictionary | | the lengths, i32 each, then the stored bytes of all |
| values | lane of *width* bits | over all tags |

**Encoding 2:**

| Field | Bytes | Meaning |
|---|---|---|
| encoding, tag kind, flags | u8 each | flag `0x01` as encoding 1 against 0, below |
| number of tags, number of left-out tags | uvarint each | |
| for each tag: tag | svarint | difference to the tag before, the first to 0 |
| count | uvarint | number of its values |
| form | uvarint | bit 0 *plain*; bits 1 and 2 *length code* `c`; the bits above: dictionary size, not used when plain |
| more fields | | only with `c` = 3, below |
| for each left-out tag | svarint | difference to the one before, the first to 0 |
| for each tag its texts | | below |
| values | lane | for all tags that are not plain, one after the other |

- `c` = 0, 1, 2: the texts of the tag are its lengths, signed, in 1, 2 or 4 bytes each, then the stored bytes of
  all. *Plain* means that there is no dictionary: there is one text for each value, in the order of the values,
  and the tag has no numbers in the last lane.
- `c` = 3 with bit 0 set, *times*: three more fields, a time form uvarint, a base svarint and a width uvarint.
  Bits 0 and 1 of the time form are 1 for a day or 2 for a second; bit 2 is *plain* in place of bit 0; without
  it the texts are a dictionary whose size stands in the bits above of the form, as for other texts. The texts
  are a lane of *width* bits; each is the base plus the stored number, a number of days or seconds since
  1970-01-01T00:00:00 in the Gregorian calendar, continued backwards to the year 0 (proleptic, ISO 8601),
  without leap seconds, for the years 0 to 9999. Its text is `YYYY-MM-DD` or `YYYY-MM-DD hh:mm:ss`.
- `c` = 3 with bit 0 clear, *numbers of a global dictionary* (FMT-307): three more fields, the key of the
  dictionary uvarint, above 0, its number of entries `e` uvarint, and a length code uvarint, 0, 1 or 2 as above.
  The texts are a lane of `bits(e)` bits with the number of each text in this dictionary, then its signed
  lengths in 1, 2 or 4 bytes. The bytes are not on the page. A number is the id of the value, 1 to `e`
  (FMT-307), the lengths are above or equal to 0, and the way from the key of the dictionary to the value is in
  FMT-297.

The width of the last lane, and that of encodings 0 and 1, is `bits(d - 1)`, at least 1, with `d` the largest
dictionary of a tag that is not plain. Without such a tag there is no lane.

**What the region promises.** For a tag that is there it holds every text of this tag on the page. A *left-out
tag* is one whose texts are on the page but not in the region, because one of them lies on an overflow page.
Encoding 1, and flag `0x01`, say that elements of arrays were collected as well: only then does a missing tag
-2^31 mean that no array of the page before continues here. A reader that takes the values of records needs none
of this.

**Acceptance criteria.** Read every region 1 of the corpus to its last byte. By hand: a list of left-out tags in
each encoding, days and seconds, plain and with a dictionary, before 1970, and a tag with numbers of a global
dictionary.

### FMT-292 — Regions of name keys and of booleans

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ObjectKeyNameKeyRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/ObjectKeyNameKeyRegion.java); [BooleanRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/BooleanRegion.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

**Region 4** has the name key of every record of kind 48 to 53 on the page: number of distinct keys u8, 1 to
255; the keys i32 each; number of slots u16; the slots as a slot bitmap; for each of these slots, ascending, the
index of its key u8, counted from 0. A page with more distinct keys has no region 4.

**Region 5** has the booleans of kind 48: encoding u8 = 0; tag kind u8; number of values i32; number of tags `t`
i32; the tags, the first places and the counts, i32 each, `t` times each; a bitmap of the values, 1 = true.
Tags, places and order are those of FMT-258.

**Acceptance criteria.** Read every region 4 and 5 of the corpus to its last byte; the keys are those of the
records where these hold them.

### FMT-293 — Regions that repeat the records

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StringDictSketch.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/StringDictSketch.java); [RecordOrdinalRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/RecordOrdinalRegion.java); [DoubleRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/DoubleRegion.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

No record depends on these regions (FMT-257). A reader can step over them. One that uses them MUST decline
another version than 1 and read the records.

**Region 8, filter over the texts of region 1.** Version u8 = 1; probes `k` u8; number of texts i32, an entry of
a dictionary counted once; number of bits `m` i32, a multiple of 8; a bitmap of `m` bits. For each stored text
(the stored bytes, compressed or not; a day or second and a value of a global dictionary by its text) with `h` =
XXH3-64 of these bytes, `a` = its low 32 bits and `b` = its high 32 bits with bit 0 set, both as i32, the bits
`a mod m`, `(a + b) mod m`, up to `(a + (k - 1) * b) mod m` are set. The sums wrap in 32 bits; `mod` gives 0 to
`m - 1`. A text with a bit that is not set is not in region 1.

**Region 10, record numbers.** Version u8 = 1; number of slots `n` u16, those of region 4 in their order;
skipped slots `q` u16; number of objects `r` u16; width u8, `bits(r - 1)`, 0 for `r` up to 1; a lane of `n - q`
numbers. It says which fields belong to the same object. The first `q` slots belong to an object on the page
before. For each other one it holds the number of its parent, counted from 0 in the order of first appearance.

**Region 11, real numbers.** The numbers of kind 49 with number tag 0 or 1 except not-a-number, and those with
number tag 5 whose scale is 0 to 14 and whose unscaled number has at most 8 bytes in its record, by tag. A
writer MAY leave out a tag. The region does not say whether it has every number of a tag: a number that is
neither in region 0 nor in region 11 is only in the record, so a reader that wants all of them compares the
counts with the records of kind 49 of the page.

| Field | Bytes |
|---|---|
| version = 1, tag kind | u8, u8 |
| count, number of tags `t` | i32, i32 |
| tags; first places; counts | i32 each, `t` times each |
| lower bounds; upper bounds | f64 each, `t` times each |
| where the block of each tag begins; where its places begin | i32 each, `t` times each, from the first byte of the region; -1 = no places |
| the blocks, then the places | below |

The bounds of a tag are its smallest and largest value. When one or more of its numbers have number tag 5, the
smallest and the largest are first rounded to the nearest f64, and the bounds are the next f64 below the one and
the next above the other (156.32 gives 156.31999999999996), so that a decimal never lies outside by rounding.

A block starts with an encoding u8, for `n` values of the tag:

| Encoding | Rest of the block | Value |
|---:|---|---|
| 0 | f64 each | |
| 1 | `e` u8, `f` u8, base i64, width u8, exceptions `x` u16, a lane of `n` numbers, `x` positions u16, `x` values f64 | (base + number) * 10^f / 10^e in f64, first the product; at a position the exception |
| 3 | as 1, with `f` and `x` 0 | exactly (base + number) / 10^e, a decimal number. The scale of the record, which tells 294.0 from 294, is not kept: the largest scale of the tag is `e` |
| 2 | right width `s` u8, size `d` of the dictionary u8, width of a code u8, exceptions `x` u16, `d` entries i64, a lane of `n` codes, a lane of `n` right parts of `s` bits, `x` positions u16, `x` left parts u16 | the f64 whose bits are left * 2^s + right; left is the entry of the code, at a position the exception |

The places of a tag are u16 for each value: the number of the value's record among all records of kind 49 with
this tag on the page. -1 means the value `i` belongs to record `i`.

**Acceptance criteria.** Read every one of these regions in the corpus to its last byte and compare it with the
records of its page.

### FMT-294 — Records outside of their page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`writeOverflowSlotSidecar`, `readOverflowSlotSidecar`; [OverflowReferences.java](../bundles/sirix-core/src/main/java/io/sirix/page/OverflowReferences.java); [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`installCanonicalOverflowCarrier`
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

A record that needs more than 1,023 bytes, or for which the page has no room, lies on an overflow page (kind 9)
of its own. The payload of that page is the raw record: its kind and the fields of FMT-296 or FMT-297, a text in
it uncompressed, without a DeweyID. The key `own` of its fields is the node key of the slot. Flag `0x02` of the
overflow page (FMT-216) is not set.

*Overflow references* are a short bitmap of the slots with such a record and their number as i32. If this is not
0, there follow the hash form u8, the key width u8 and for each slot, ascending, the frame number in that many
bytes and, with form 4, the CRC32C u32 BE (FMT-249).

What the page itself says of such a slot:

| The page has | Meaning |
|---|---|
| nothing | the record is on the overflow page |
| a record of kind 50 whose value field is `02 00`, or of kind 49 whose value field is `7f` | the value is on the overflow page. Every other field is right in both |
| remains | below |

A slot with a reference whose bit in the slot bitmap (FMT-251) is set is of the second row. Where the record of
the page and the overflow page both have a field, they MUST agree.

*Remains* are there with page flag `0x02`: a short bitmap of slots, at least one; their number i32; the length
of what follows i32; and for each slot, ascending, a kind u8, a length i32, 1 to 1,023, and that many bytes. The
kind stands there and again as the first byte of the bytes, except for kind 0. Kind 0: the bytes are only the
DeweyID with its length (FMT-253); this occurs only with header flag `0x01`. Kinds 48 to 53: they are a record
with a field table as in a page without templates, with a DeweyID if the page stores them, whole or in the form
of the second row. Such a slot MUST have an overflow reference and MUST NOT have a bit in the slot bitmap of the
page. A reader that wants the record takes it from the overflow page. A page with remains has no regions.

**Acceptance criteria.** Records with values of 1,023 bytes and more, texts and numbers, in a page with and
without DeweyIDs, and a page without room for its records: each gives the value the engine reads.

### FMT-295 — Fields of the records with a field table

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeFieldLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeFieldLayout.java); [PageLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageLayout.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** See FMT-250 for the origin of the text.

These kinds have a field table in a record page (FMT-253). The number in front of a field is its place in the
table, so the last one plus 1 is the number of offsets. The columns below name the type once for all kinds:

| Field | Type | Meaning | Absent |
|---|---|---|---|
| `parent`, `right`, `left` | nodekey | parent, next and previous sibling | none: `00` |
| `first`, `last` | nodekey | first and last child | none: `00`. A document record can have a first child and no `last`; a reader finds the last child by the siblings. The document record of the path summary has no descendants counted: 0 |
| `path` | nodekey | node of the path summary: its key is relative to the record like the others, but it is a key of the path summary (index type 4) | 0 if the resource has no path summary; -1 means the same |
| `name` | svarint | key of the name in the dictionary of names (FMT-503) | never |
| `prefix`, `local`, `uri` | svarint | keys of the parts of a qualified name | -1; the `uri` of kinds 2 and 7 is 0 |
| `previous` | svarint | revision before `revision` in which the record was changed | -1; in the document records 0 |
| `revision` | svarint | revision that last changed the record | never |
| `hash` | i64 | hash of the node | 0 when the resource has no hashes; the 8 bytes are there |
| `children` | svarint | number of children | 0 when the resource does not store it; the byte is there |
| `descendants` | uvarint | number of descendants (FMT-501) | **no bytes** when the resource does not store it. In kind 7 always |
| `value` | below | the last field of its kind | never |

| Kind | Name | Fields in their order |
|---:|---|---|
| 1 | element | 0 parent, 1 right, 2 left, 3 first, 4 last, 5 path, 6 prefix, 7 local, 8 uri, 9 previous, 10 revision, 11 hash, 12 children, 13 descendants, 14 lists |
| 2 | attribute | 0 parent, 1 path, 2 prefix, 3 local, 4 uri, 5 previous, 6 revision, 7 value |
| 3 | text | 0 parent, 1 right, 2 left, 3 previous, 4 revision, 5 value |
| 7 | processing instruction | 0 parent, 1 right, 2 left, 3 first, 4 last, 5 path, 6 prefix, 7 local, 8 uri, 9 previous, 10 revision, 11 children, 12 descendants, 13 value |
| 8 | comment | as 3 |
| 9 | XML document | 0 first, 1 last, 2 children, 3 descendants, 4 previous, 5 revision, 6 hash |
| 13 | namespace | 0 parent, 1 path, 2 prefix, 3 local, 4 uri, 5 previous, 6 revision, 7 hash |
| 24 | object | 0 parent, 1 right, 2 left, 3 first, 4 last, 5 previous, 6 revision, 7 hash, 8 children, 9 descendants |
| 25 | array | 0 parent, 1 right, 2 left, 3 first, 4 last, 5 path, 6 previous, 7 revision, 8 hash, 9 children, 10 descendants |
| 27 | boolean | as 3 |
| 28 | number | as 3 |
| 29 | null | 0 parent, 1 right, 2 left, 3 previous, 4 revision |
| 30 | string | as 3 |
| 31 | JSON document | as 9 |
| 48 | field with a boolean | 0 parent, 1 right, 2 left, 3 name, 4 path, 5 previous, 6 revision, 7 value |
| 49 | field with a number | as 48 |
| 50 | field with a string | as 48 |
| 51 | field with null | as 48 without 7 |
| 52 | field with an object | 0 parent, 1 right, 2 left, 3 first, 4 last, 5 name, 6 path, 7 previous, 8 revision, 9 hash, 10 children, 11 descendants |
| 53 | field with an array | as 52 |

The document records stand under node key 0 and have no parent.

*Values.* `value` of the kinds 27 and 48 is a u8, 0 or 1; of the kinds 28 and 49 a number payload (FMT-219). Of
the kinds 2, 3, 7, 8, 30 and 50 it is a *text*: form u8, length svarint, 0 or more, and that many bytes, in form
1 at least one. Form 1 with a symbol table needs a page that names one (FMT-251). Any other form is refused.
Form 0 is UTF-8. Form 1 is compressed: with the symbol table of the page in JSON (kinds 30 and 50), as a zlib
stream in XML (kinds 2, 3, 7 and 8). In kind 50 form 2 with length 0, and in kind 49 the byte `7f`, say that the
value is on an overflow page (FMT-294).

*Texts compressed with a symbol table.* The stored bytes, in a record and in region 1 (FMT-259) alike, are the
byte 1 and then codes. The code 255 stands for the byte behind it. A code below the number of symbols stands for
the bytes of this symbol, counted from 0. Any other code is refused.

*Lists* of an element: number of attributes svarint and the key of each as nodekey, then number of namespaces
svarint and the key of each as nodekey.

**Acceptance criteria.** Every record with a field table in the corpus is read to its last byte, and the
document made from the records is the one the engine writes, for JSON and XML, with and without hashes, counts
of children, counts of descendants and path summary.

### FMT-296 — Raw form of document records

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`serialize` of each constant
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** For kinds 1, 9, 13, 24, 25 and 31 the raw form has other fields or another order than the field table. In the corpus the raw form occurs on overflow pages for the kinds 3, 30, 49 and 50, and on record pages for kind 5 alone.

A document record is stored *raw* on an overflow page and wherever a record page gives it the directory kind 0:
its kind u8, then its fields without offsets. The types are those of FMT-295, so `name`, `previous` and
`revision` are svarint. On a record page a raw record ends with its DeweyID like every other (FMT-253). Three
fields depend on the resource alone: `children?`, `hash?` and `descendants?` have no bytes when the resource
does not store children counts, hashes or descendant counts.

| Kind | Fields in their order |
|---:|---|
| 1 | parent, right, left, first, last, path, prefix, local, uri, previous, revision, children?, hash?, descendants?, lists |
| 2 | parent, path, prefix, local, uri, previous, revision, value |
| 3, 8, 30 | parent, right, left, previous, revision, value |
| 5 | nothing: the record was removed |
| 7 | parent, right, left, first, last, path, prefix, local, uri, previous, revision, children?, value |
| 9 | first, hash?, descendants? |
| 13 | parent, path, prefix, local, uri, previous, revision |
| 24 | parent, right, left, first, last, previous, revision, children?, hash?, descendants? |
| 25 | parent, right, left, first, last, path, previous, revision, children?, hash?, descendants? |
| 27, 28 | parent, right, left, previous, revision, value |
| 29 | parent, right, left, previous, revision |
| 31 | first, descendants? |
| 48, 49, 50 | parent, right, left, name, path, previous, revision, value |
| 51 | parent, right, left, name, path, previous, revision |
| 52, 53 | parent, right, left, first, last, name, path, previous, revision, hash?, children, descendants? |

Kinds 52 and 53 always have `children`, and there it stands *behind* `hash`. Kind 5 stands in every tree of
record pages: a slot with it hides the record of an older fragment, and no record is there.

**Acceptance criteria.** Every raw document record of the corpus is read to its last byte. One of each other
kind of the table is written by hand and by the engine and compared.

### FMT-297 — Records of the engine's own structures

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`serialize` of each constant; [PathStats.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathStats.java):`writeTo`; [ValueDictionaryValueBlockCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/ValueDictionaryValueBlockCodec.java)
- **Verified by:** [test_format_reader.py](../tools/format-reader/tests/test_format_reader.py) reads every page of the corpus and compares records and answers with those of the engine; [test_record_page_decoder.py](../tools/record-page-decoder/tests/test_record_page_decoder.py) runs a decoder written from this text alone
- **Evidence class:** code+test
- **Gap/note:** Kinds 38, 40 and 44 are assigned and read but no 1.0 writer emits them (FMT-404). Kind 45 needs two values with the same 64-bit hash, and kind 34 belongs to an index the engine does not offer; the corpus has neither. The bitmap of path statistics is the subject of a proposal of its own ([report](../docs/FORMAT_LAST_LOOK.md#s3-bytes-that-belong-to-the-version-of-a-library)).

These records are always raw: the kind u8, then the fields of the table one after the other. `own` is the key of
the record; a *varlong* is a uvarint of the 64 bits of a signed number, without zigzag, so a negative number
takes 10 bytes. A key of 0 in kinds 39, 41 to 43, 45, 58 and 62 means that there is no such record. Integers
without another remark are fixed-width.

| Kind | Record | Fields |
|---:|---|---|
| 16 | node of the path summary | `own` - parent varlong, so `own` + 1 without a parent; previous i32; revision i32; right i64; left i64; first i64; last i64: not used, -1 in JSON and -2 in XML; children i64, only if the resource stores children counts; descendants uvarint, only if it stores descendant counts; uri i32; prefix i32; local i32; 0 varlong, not used; kind of the nodes on the path u8; number of these nodes uvarint (FMT-502); level i32; *statistics*, only if the resource has path statistics |
| 32 | name | key of the name i32; its text (below) |
| 33 | count of a name | uvarint (FMT-502) |
| 34 | node by DeweyID | nothing: the DeweyID behind the record is all |
| 35 | history of a node | form u8; length i32; list. Form 0: *length* revisions, i32 each. Form 1: a packed list of *length* bytes (FMT-241) |
| 36 | symbol table | length i32 of what follows; number of symbols u8, 1 to 255; length of each symbol u8, 1 to 8; the bytes of the symbols, one after the other |
| 37 | value of a dictionary | length i32; bytes |
| 38 | (not written) | `n` i32; `n` hashes i64; `n` ids i32 |
| 39 | head of a dictionary | version i32 = 0; number of values i32; root of the hash tree i64; root of the id tree i64; generation i32; then nothing, or: length of the ordered prefix i32, key of the block index i64, key of the rank table i64 |
| 40 | (not written) | i64; i32; i32; i64; i64; i32 |
| 41 | inner node of a hash or id tree | tree u8, 0 hashes or 1 ids; depth u8; `n` u16; `n` times (branch u8, key i64), ascending |
| 42 | bucket of the hash tree | bucket i32; depth u8; prefix i64; key of the next bucket i64; `n` i32, 1 to 128; `n` hashes i64; `n` ids i32 |
| 43 | bucket of the id tree | first id i32; number of ids i32; blocks `b` i32; single values `v` i32; `b` times (first id i32, ids i32, key of the record of kind 59 i64); `v` times (id i32, key of the record of kind 37 i64) |
| 44 | (not written) | length i32; bytes |
| 45 | values with the same hash | id i32; height i32; left i64; right i64 |
| 56 | node of a vector index | version u8 = 1; key of the document node - `own` varlong; dimension `n` varlong; `n` f32; highest layer `m` u8, 0 to 30; for each of the layers 0 to `m`: number of neighbours varlong and their keys ascending, each as difference to the one before, the first to 0, varlong; previous revision varlong; removed u8, 0 or 1 |
| 58 | head of a vector index | version u8 = 1; key of the entry node i64; highest level varlong; dimension varlong; length of the name of the distance varlong and its UTF-8; number of nodes i64; previous revision varlong |
| 59 | block of values | first id i32, then one of three forms, below |
| 60 | index over ordered blocks | `n` i32; `n` times (first id - first id of the block before uvarint, the first from 0; length of the separator uvarint); the separators |
| 61 | part of a rank table | first key i32; `n` i32; width `w` u8, 1 to 32; the words i64 of a lane of `n` numbers of `w` bits, which has `ceil(n * w / 64) + 1` words; the last word is 0 |
| 62 | directory of the dictionaries of segments | `n` i32; `n` first row groups i64; for each segment: number of slots i32, and for each slot number of tags i32, the tags i32 each, key of the head i64, number of values i32 |

*Text of a name:* length i32, -1 for none, and that many bytes of UTF-8.

*Block of values.* A block has up to 256 values with consecutive ids. `n` is their number. Plain: `n` i32;
length of all bytes i32; the end of each value i32, counted from the first byte; the bytes. *Shared prefixes:*
`n` i32; minus the length of the rests i32, below 0; for each value the length it shares with the value before
uvarint; for each the length of its rest uvarint; the rests. *Coded:* -`n` i32, below 0; stored length i32;
decoded length i32; a frame of codec 3 (FMT-216) of the three last parts of the form before.

*From an id to its value.* Values stand in the order of their *positions*, 1 to the number of values. In a
dictionary without a rank table the position is the id. With one, this holds for ids above the ordered prefix
`P` only; the position of another id is in the table: it has `r` = `P / 16384`, rounded up, records of kind 61
under the key of the table and the keys that follow, the position of an id each, and behind them `r` more with
the id of each position. Record `i` of both halves begins with the number `16384 * i + 1`.

The id tree and the kinds 43, 59 and 60 count positions where they say id. Kinds 42 and 45 hold ids; a
dictionary with a rank table has no hash tree, so the two never meet. With `b = (position - 1) >> 8`, 0 to 2^24
- 1, go from the root of the id tree through three nodes of kind 41, depth 0, 1 and 2, by the branches
`b >> 16`, `(b >> 8) & 255` and `b & 255`. The last branch names the record of kind 43 with the ids
`256 * b + 1` to `256 * b + 256`, as far as they are given out; it names the block of kind 59 or the value of
kind 37 that has the position.

*From a value to its id.* With `h` = FNV-1a with 64 bits (start `cbf29ce484222325`, factor `100000001b3`) of the
bytes of the value, go from the root of the hash tree through three nodes of kind 41, depth 0, 1 and 2, by the
highest three bytes of `h`, the highest first. The last branch names a record of kind 42 with depth 0 and those
three bytes as its bucket; its hashes ascend as unsigned numbers. When more values share the bucket than it can
hold, the branch names a node of kind 41 with depth 3 instead, the first of eight, depth 3 to 10, that are
followed by the eight bytes of a second hash `g` = XXH3-64, seed 0, of the value, the highest first. Behind them
stands a record of kind 42 with depth 8 and the prefix `g`, whose hashes are still `h` and which can name a next
one, or a record of kind 45: a binary tree of values with the same `g`, ordered by their bytes as unsigned
numbers. An equal hash is no equal value; the bytes decide.

The values of the ordered prefix, positions 1 to `P`, ascend by their UTF-8 bytes as unsigned numbers and can be
missing in the hash tree. They are found by a binary search over the positions, and the id of the position found
by the second half of the rank table. The record of kind 60 shortens the search: its separators ascend, a value
stands in the last of its blocks whose separator is not above the value, and the first separator is empty. A
block here is 256 positions.

*Statistics of a path:* count i64; number of nulls i64; low and high 64 bits of the sum, i64 each; smallest i64;
largest i64; smallest text, largest text: each a length i32, -1 for none, and bytes; estimator of distinct
values: length i32, -1 for none, else 2,048, and one byte for each register; smallest is stale u8; largest is
stale u8; fraction of the sum f64; sum is stale u8; has real numbers u8; count is stale u8; keys of the record
pages with nodes of the path: length i32, -1 for none, and a 32-bit RoaringBitmap in the format of its library.

*Estimator of distinct values.* A HyperLogLog sketch. For a value with `h` = XXH3-64 of its bytes (a number: the
8 bytes of its i64), register `h & 2047` holds the largest seen value of 1 plus the number of leading zero bits
of `h >> 11`, counted in 53 bits; 54 when `h >> 11` is 0.

**Acceptance criteria.** Every such record of the corpus is read to its last byte. The kinds it does not have
are read from images written by hand.

### FMT-298 — Byte handlers: order, deflate and LZ4

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ByteHandlerPipeline.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/ByteHandlerPipeline.java):`serialize`, `deserialize`, `compress`; [DeflateCompressor.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/DeflateCompressor.java); [FFILz4Compressor.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/FFILz4Compressor.java):`compress`, `decompressScoped`; [JavaLz4BlockDecoder.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/JavaLz4BlockDecoder.java)
- **Verified by:** [ByteHandlerBytesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/bytepipe/ByteHandlerBytesConformanceTest.java); [test_pipeline.py](../tools/format-reader/tests/test_pipeline.py)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-31 for finding S4 of [the last look at the format](../docs/FORMAT_LAST_LOOK.md#s4-the-byte-handlers-are-named-not-specified). It changes no byte. That a list names its streams from the outside to the inside comes from the way the streams are nested; a maintainer could turn it round before the freeze, at the price of a change in the writer and in the reader. A list that mixes LZ4 with a stream is refused only because the LZ4 handler has no stream form, and the message says that and not which list is wrong.

The member `byteHandlers` of a resource (CONF-113) is a list of handlers. A writer applies the whole list to
the image of every page, from its page kind to its last byte, and to the payload of each root copy
(FMT-107). What comes out is the frame that the length in front of it counts (FMT-202) and that the checksum
of a reference covers. Superblocks, revision records and the length itself are never wrapped. An empty list
changes nothing.

**Order.** The first name of the list is the *outermost* on disk. A reader undoes the handlers in the order
of the list; a writer applies them from the last to the first. So `["encryptor", "deflate"]` is a page that
was deflated and then encrypted, and `["deflate", "encryptor"]` a page that was encrypted and then deflated,
which saves nothing. A list that names `lz4` MUST name nothing else, and a resource with another one MUST be
refused before it exists.

**`deflate`.** One zlib stream ([RFC 1950](https://www.rfc-editor.org/rfc/rfc1950)) with deflate data ([RFC
1951](https://www.rfc-editor.org/rfc/rfc1951)) for each page:

| Parameter | Value |
|---|---|
| head | CMF `78` (method 8, window 32 KiB), FLG `9c` (level 2, no preset dictionary) |
| trailer | Adler-32 of the page, big-endian |
| level of a 1.0 writer | 6, the default of zlib. The bytes of a stream depend on the zlib of the platform |
| what a reader takes | any zlib stream without a preset dictionary |

**`lz4`.** One frame of Sirix, not an LZ4 frame of the public frame format, for each page:

| Field | Bytes | Meaning |
|---|---|---|
| length | i32, little-endian | above 0: the decoded length, at most 268,435,456, and a block follows. Below 0: minus the number of bytes that follow, and they are the page as it is |
| content | | one block of the [LZ4 block format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md), without dictionary, to the end of the frame; or the page |

A length of 0 does not occur. A 1.0 writer stores the page as it is below 64 bytes, when the block with its
length does not save at least 5 %, or when it has no LZ4 library. A reader MUST refuse a block that decodes
to another length than the one named. *LZ4 block* means the same format in FMT-252, where the lengths stand
in the page.

**Acceptance criteria.** Undo each handler with a decoder that is not the engine's: the zlib of the
platform, and an LZ4 block decoder written from the public text. Wrap a page with both orders of `encryptor`
and `deflate` and require the first name outermost. Require that a resource with `lz4` beside another
handler is refused and leaves nothing behind.

### FMT-299 — The encrypted stream

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Encryptor.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/Encryptor.java); [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`createAndStoreKeysetIfNeeded`
- **Verified by:** [ByteHandlerBytesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/bytepipe/ByteHandlerBytesConformanceTest.java); [test_pipeline.py](../tools/format-reader/tests/test_pipeline.py)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-31 for finding S4 of [the last look at the format](../docs/FORMAT_LAST_LOOK.md#s4-the-byte-handlers-are-named-not-specified). It changes no byte. The associated data is empty, so the encryption does not bind a page to its place in the store: an intact encrypted page that is put in the place of another one decrypts. The checksum in its reference and FMT-245 find that; neither uses a key.

The handler `encryptor` is the streaming AEAD *AES-CTR-HMAC* of the Tink library, whose wire format is
[public](https://developers.google.com/tink/streaming-aead/aes_ctr_hmac_streaming), with the parameters
named `AES256_CTR_HMAC_SHA256_4KB` there:

| Parameter | Value |
|---|---|
| input key | 32 bytes |
| derived AES key, derived MAC key | 32 bytes each |
| key derivation | HKDF ([RFC 5869](https://www.rfc-editor.org/rfc/rfc5869)) with SHA-256; salt from the head, `info` empty, 64 bytes: the AES key, then the MAC key |
| cipher | AES-256 in counter mode ([NIST SP 800-38A](https://csrc.nist.gov/pubs/sp/800/38/a/final)) |
| tag | HMAC-SHA-256 ([RFC 2104](https://www.rfc-editor.org/rfc/rfc2104)), all 32 bytes |
| segment on disk | 4,096 bytes; the last one is shorter or equal |
| associated data | empty |

Every page is a stream of its own, with its own salt and nonce prefix, both random:

| Part | Bytes |
|---|---|
| length of the head | u8 = 40 |
| salt | 32 |
| nonce prefix | 7 |
| segment 0 | up to 4,056 bytes: encrypted bytes, tag |
| segments 1, 2, … | up to 4,096 bytes each: encrypted bytes, tag |

So a segment holds up to 4,024 bytes of the page in the first and 4,064 in the others. An empty page has one
segment with a tag alone. The nonce of segment `i` has 16 bytes: the prefix, `i` as u32 big-endian, `01` for
the last segment and `00` for every other, and four bytes `00`. It is the first counter block; the next ones
count up as a 128-bit big-endian number. The tag covers the nonce and then the encrypted bytes of the
segment. A reader MUST check the tag of a segment before it uses the segment, and MUST refuse a stream that
ends without a last segment.

**The key.** It lies in `encryption/encryptionKey.json` of the key resource (CONF-113), as a Tink keyset in
its JSON form and *in the clear*: whoever has the resource can read it. The file holds one key with
`typeUrl` `type.googleapis.com/google.crypto.tink.AesCtrHmacStreamingKey`, status `ENABLED` and prefix type
`RAW`. Its `value` is, in Base64, the protocol-buffer message

| Field | Content |
|---|---|
| 1 | version, 0, therefore absent |
| 2 | message: 1 = segment size 4096; 2 = size of the derived AES key 32; 3 = hash of the key derivation 3 (SHA-256); 4 = message with 1 = hash of the tag 3 (SHA-256) and 2 = its size 32 |
| 3 | the input key, 32 bytes |

Without this file no page can be read again.

**Acceptance criteria.** Decrypt a stream of the engine with an implementation written from the public text,
for a page of 0, 1, 4,024, 4,025 and 8,088 bytes, and require a refusal after a change of any byte and after
the loss of the last segment.

### FMT-300 — Assigned numbers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java); [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java); [IndexType.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexType.java); [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java); [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java)
- **Verified by:** [AssignedNumbersConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/AssignedNumbersConformanceTest.java) reads this table and compares it with the code
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-31 for finding S6 of [the last look at the format](../docs/FORMAT_LAST_LOOK.md#s6-no-table-of-the-assigned-numbers). The values themselves are pinned by FMT-201.

A number of this table MUST keep its meaning in every release. *Retired* numbers (FMT-224) and *reserved*
ones (FMT-225) MUST NOT be given to anything else, and *taken* ones belong to work outside of 1.0. A later
release takes a *free* number, under the rules of FMT-227 and FMT-403, and adds it here. A name in code font
is the constant of the engine. *In memory only* means that no store holds the number, *read only* that no
1.0 writer emits it.

| Number | Page kind | Record kind | Index type | Slot of the revision root |
|---:|---|---|---|---|
| 0 | not assignable | not assignable | `REVISIONS`, on no page | `DOCUMENT` |
| 1 | `KEYVALUELEAFPAGE` | `ELEMENT` | `DOCUMENT` | retired |
| 2 | `NAMEPAGE` | `ATTRIBUTE` | retired | `RECORD_TO_REVISIONS` |
| 3 | `UBERPAGE` | `TEXT` | `RECORD_TO_REVISIONS` | `PATH_SUMMARY` |
| 4 | `INDIRECTPAGE` | `WHITESPACE`, in memory only | `PATH_SUMMARY` | `NAME` |
| 5 | `REVISIONROOTPAGE` | `DELETE` | `PATH` | `CAS` |
| 6 | `PATHSUMMARYPAGE` | `NULL`, in memory only | `CAS` | `PATH` |
| 7 | retired | `PROCESSING_INSTRUCTION` | `NAME` | `DEWEYID` |
| 8 | `CASPAGE` | `COMMENT` | `DEWEYID_TO_RECORDID` | `VECTOR` |
| 9 | `OVERFLOWPAGE` | `XML_DOCUMENT` | `VECTOR` | `PROJECTION` |
| 10 | `PATHPAGE` | free | `PROJECTION` | `VALIDTIME` |
| 11 | `DEWEYIDPAGE` | free | `VALIDTIME` | `TEMPORAL_AGGREGATE` |
| 12 | `HOT_LEAF_PAGE` | free | `TEMPORAL_AGGREGATE` | `CHANGE_LOG` |
| 13 | `HOT_INDIRECT_PAGE` | `NAMESPACE` | `CHANGE_LOG` | reserved: erasure log |
| 14 | retired | free | reserved: erasure log | taken: row form |
| 15 | `VECTORPAGE` | `ATOMIC`, in memory only | `VALUE` | `VALUE` |
| 16 | `PROJECTIONPAGE` | `PATH` | free | free |
| 17 | `VALIDTIMEPAGE` | retired | free | free |
| 18 | `TEMPORAL_AGGREGATEPAGE` | retired | free | free |
| 19 | `CHANGE_LOGPAGE` | retired | free | free |
| 20 | reserved: redirect page | `DUMB`, in memory only | free | free |
| 21 | `NODE_HISTORY_PAGE` | free | free | free |
| 22 | taken: row form | `UNKNOWN`, in memory only | free | free |
| 23 | taken: row form | `DEWEYIDMAPPING`, in memory only | free | free |
| 24 | `VALUE_PAGE` | `OBJECT` | free | free |
| 25 | free | `ARRAY` | free | free |
| 26 | free | retired | free | free |
| 27 | free | `BOOLEAN_VALUE` | free | free |
| 28 | free | `NUMBER_VALUE` | free | free |
| 29 | free | `NULL_VALUE` | free | free |
| 30 | free | `STRING_VALUE` | free | free |
| 31 | free | `JSON_DOCUMENT` | free | free |
| 32 | free | `HASH_ENTRY` | free | free |
| 33 | free | `HASH_NAME_COUNT_TO_NAME_ENTRY` | free | free |
| 34 | free | `DEWEY_ID_NODE` | free | free |
| 35 | free | `REVISION_REFERENCES_NODE` | free | free |
| 36 | free | `FSST_SYMBOL_TABLE` | free | free |
| 37 | free | `VALUE_DICTIONARY_ENTRY` | free | free |
| 38 | free | `VALUE_DICTIONARY_DIRECTORY`, read only | free | free |
| 39 | free | `VALUE_DICTIONARY_HEADER` | free | free |
| 40 | free | `VALUE_DICTIONARY_SEGMENT`, read only | free | free |
| 41 | free | `VALUE_DICTIONARY_RADIX` | free | free |
| 42 | free | `VALUE_DICTIONARY_HASH_BUCKET` | free | free |
| 43 | free | `VALUE_DICTIONARY_VALUE_BUCKET` | free | free |
| 44 | free | `PROJECTION_INDEX_LEAF`, read only | free | free |
| 45 | free | `VALUE_DICTIONARY_COLLISION` | free | free |
| 46 | free | reserved: erased record | free | free |
| 47 | free | reserved: protected value | free | free |
| 48 | free | `OBJECT_NAMED_BOOLEAN` | free | free |
| 49 | free | `OBJECT_NAMED_NUMBER` | free | free |
| 50 | free | `OBJECT_NAMED_STRING` | free | free |
| 51 | free | `OBJECT_NAMED_NULL` | free | free |
| 52 | free | `OBJECT_NAMED_OBJECT` | free | free |
| 53 | free | `OBJECT_NAMED_ARRAY` | free | free |
| 54 | free | free | free | free |
| 55 | free | retired | free | free |
| 56 | free | `VECTOR_NODE` | free | free |
| 57 | free | free | free | free |
| 58 | free | `VECTOR_INDEX_METADATA` | free | free |
| 59 | free | `VALUE_DICTIONARY_VALUE_BLOCK` | free | free |
| 60 | free | `VALUE_DICTIONARY_BLOCK_INDEX` | free | free |
| 61 | free | `VALUE_DICTIONARY_RANK_TABLE` | free | free |
| 62 | free | `SEGMENT_DICTIONARY_DIRECTORY` | free | free |
| 63 | free | free | free | free |
| above | free to 127 | free to 127, only for records that are stored raw (FMT-253) | free to 127 | free to 262,135 |

The other registries have their numbers in one place each: page flags FMT-201, extension tags FMT-203,
feature bits FMT-204, number tags FMT-219, codecs FMT-220, hash forms FMT-228 and FMT-249, region kinds
FMT-257.

**Acceptance criteria.** Read the table and require for every number from 0 to 63, in each of the four
columns, that the constant is the one the code has for it, that a number without a constant is retired,
reserved, taken or free as the code says, and that a reader refuses every number that is not a constant.

### FMT-290 — Long posting lists

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PackedGaps.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/PackedGaps.java); [NodeReferencesSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeReferencesSerializer.java); [HOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIndexWriter.java):`applyPostingDelta`
- **Verified by:** [PackedGapsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/PackedGapsConformanceTest.java); [PackedGapsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/PackedGapsPropertyTest.java); [ChunkLookupPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/ChunkLookupPropertyTest.java) (with deltas: count, runs, common ordinals); [LongPostingListHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/LongPostingListHistoryTest.java) (through the engine, with reverts, for each versioning type); [LongPostingListAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/LongPostingListAllocationBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Decided on 2027-01-02 under two conditions, the time on the laptop and the proof that nothing is lost. The form before was the serialized form of a class of the RoaringBitmap library, which no document describes. The numbers and the forms that were not taken are in [PACKED_GAPS.md](../docs/PACKED_GAPS.md).

The postings of a key are cut into chunks of 65,536 node keys; a chunk holds the low 16 bits of its node keys, its
*ordinals*. A chunk of more than 64 ordinals is a *long list*. It is the value of a leaf slot (FMT-235), or the payload of the side page that the marker `fd`
of the slot names. All numbers are little-endian. It has one of two forms.

**Packed gaps.** With `n` ordinals in `b` blocks:

| Field | Width | Meaning and limits |
|---|---|---|
| tag | u8 | `01` |
| count | u16 | `n − 1` |
| last | u16 | the greatest ordinal |
| directory | `b` × (u16, u16) | of each block its first ordinal and the distance of its first byte from the start of the directory |
| blocks | | in order, without gaps, up to the end of the value |

The first distance is `4 × b`, so it gives the number of blocks; there is at least one. A block holds 1 to 256 ordinals that follow one another:

| Field | Width | Meaning and limits |
|---|---|---|
| gaps | u8 | ordinals of the block minus 1 |
| width `w` | u8 | 0 to 16 |
| least gap `g` | 1 to 3 bytes | unsigned LEB128 in its shortest form, 1 to 65,535; 0 if and only if the block has one ordinal |
| packed | ⌈gaps × `w` ÷ 8⌉ bytes | for each gap `gap − g` in `w` bits, each byte filled from its lowest bit, each number with its lowest bit first |

The first ordinal of a block is in the directory; each further one is the ordinal before it plus its gap. A writer
MUST write 0 into bits of the last byte that no gap uses; a reader ignores them.

**Bitmap.** The tag `02`, the count as `n − 1` in a u16, and 1 to 8,192 bytes up to the end of the value: ordinal `o` is in the list if and only if
byte `o ÷ 8` is there and bit `o mod 8` of it (the lowest is bit 0) is 1. The last byte is not 0, so the greatest ordinal gives the length.

A writer MUST store a chunk of up to 64 ordinals as a plain posting and a longer one in one of these two forms. A value
MUST NOT be longer than 8,195 bytes. How many ordinals go into a block is left to the writer, and so a reader MUST NOT expect a certain number.
The writer of 1.0 fills blocks of 128. A change touches the blocks that it falls into and copies the bytes of all others. Such a block keeps its `g` and `w`, and
only the numbers of the new gaps and the place of those behind them change, where three things hold: its first ordinal stays; the new gaps fit to `g` and `w` after each of its changes; and after the last one a gap is `g`, and some
number needs `w` or `w − 1` bits, but at least one. Else it is packed again. So a list does not grow for good by ordinals that go and come back: a block has at most one bit too many for each gap, and none where its gaps are equal. The writer cuts a block that has more than 256 ordinals after a change, and joins one that has less than 64 with the next. More than 64 changes at once come only from uniting two lists; then
all of the chunk is packed again. Where the bytes of a value decide how it is placed, on a side page or
in which leaf of a load, and whether its changes are deltas, a long list counts two bytes for each ordinal and 59 more, but not more than 8,195, whatever it takes. So a commit writes no more
lists again than with that many bytes. It takes the bitmap when packed gaps are longer, and leaves it
when it has fewer ordinals than bytes of bits.

Where a block is packed, `g` is its least gap and `w` the smallest width that holds all its numbers. A reader does not depend on that: it takes the value
of a wider or lower form, of a block of one ordinal with a width, and of a long list of 64 ordinals or fewer.

A reader that takes all ordinals MUST refuse, by name and without an answer: another tag than `01` and `02`; a value of more than 8,195 bytes; a value that is empty or ends inside a field; a first distance that is
0 or no multiple of 4; a distance that is not the end of the block before it; a first ordinal that is not above the last one of the block before it; a width above 16; a least gap that is out of its limits
or not in its shortest form; an ordinal above 65,535; ordinals of all blocks that are not `n`, or whose greatest is not
*last*; bytes behind the last block; a bitmap without bytes, with a last byte of 0, or with another number of bits than `n`. A reader that looks for one ordinal reads the
directory and one block, and MUST refuse a block that does not end inside the value. A reader that counts the ordinals MUST compare `n` with the sum over
all blocks, or with the bits of the bitmap. One that looks for an ordinal that two lists share reads only blocks that can hold one. What a reader does
not read it does not check; the page checksum (FMT-202) protects it.

**Acceptance criteria.** Store lists with gaps of 1, of 1 to 15, of 1 to 1,000 and random ones, with 65, 100, 1,000, 10,000 and 65,536
ordinals, and the ordinals 0 and 65,535; read them back whole and one by one. Over random histories of additions and removals, with returns to an
earlier state, compare each state with a set that knows nothing of this form, and require that a change leaves the bytes of other blocks as they are, and that
ordinals that are removed and added again leave the bytes of a list of equal gaps, and at most one bit for each gap more elsewhere.
Pin the bytes of both forms. Damage every field and require the refusal. A decoder written from this text alone reads what the engine stores.

### FMT-291 — Keys of the live names

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [LiveNameKeys.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/LiveNameKeys.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`NAMEPAGE`
- **Verified by:** [LiveNameKeysConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/LiveNameKeysConformanceTest.java); [NamesReconstructionDifferentialTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NamesReconstructionDifferentialTest.java)
- **Evidence class:** code+test
- **Gap/note:** Decided together with FMT-290.

A name page ends with one list for each dictionary, in the order of their numbers: the number of lists as an i32 LE, and for each list its length
in bytes as an i32 LE and the list. A list holds the keys of the records that are the entries of live names, so that a reader need not
try every key below the greatest. `varint` is an unsigned LEB128 number in its shortest form, at most 9 bytes.

| Field | Width | Meaning and limits |
|---|---|---|
| count `n` | varint | the number of keys; a list without keys ends here |
| first | varint | the least key |
| blocks | | of 128 gaps each, the last one of the rest of the `n − 1` gaps |

A block is the width `w` (u8, 0 to 63), the least gap `g` (varint, at least 1) and for each gap `gap − g` in `w` bits, packed as FMT-290 packs
them: a writer writes 0 into bits that no gap uses, a reader ignores them. The writer takes the least gap of the block as `g` and the smallest
width that holds all its numbers; a reader takes others as well. One key has no block, and no block is empty. Keys ascend, and no key is above 2^63 − 1.

A reader MUST refuse, when it loads the page, a list that ends inside a field, a width above 63, a least gap of 0, a key above the limit, a varint that is not in its
shortest form or longer than 9 bytes, and bytes behind the last key, or behind the count of a list without keys. A page whose dictionary was not changed MUST keep the bytes of its list.

**Acceptance criteria.** Store no key, one key, 2^63 − 1 alone, both 0 and 2^63 − 1, gaps above 2^32 and lists of 1 to 1,000 random keys;
read them back. Damage each field and require the refusal. Reopen a store after names were added and removed and require the
dictionary that a scan of all records gives.

### FMT-274 — Value page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValuePage.java](../bundles/sirix-core/src/main/java/io/sirix/page/ValuePage.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`VALUE_PAGE`; [IndexType.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexType.java):`VALUE`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`getValuePageReference`
- **Verified by:** [ValuePageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ValuePageConformanceTest.java); [ValuePagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ValuePagePropertyTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java)
- **Evidence class:** code+test
- **Gap/note:** Proposed by the project owner, so that the name page holds names only. Until then the symbol tables and the values of projections stood in the name page, at other numbers in JSON than in XML.

A *value page* holds the dictionaries of a resource that are not dictionaries of names. Reference slot
`15` of the revision root names it. Each dictionary is a *sub-trie*, a keyed trie of record pages with
index type `15`, and has the same number in JSON and in XML:

| Sub-trie | Holds | Key of a record |
|---|---|---|
| 0 | the symbol tables that compress texts of document pages | the number that a page names its table by |
| 1 | the whole text values of projections (FMT-307) | the key that a header or a radix node names it by |

A resource without a symbol table and without such a value MUST NOT have a value page: its revision root
names no slot 15 and is byte for byte the one it would be without this requirement. A sub-trie without a
record MUST NOT be in the page. The numbers of the sub-tries that are there need not follow one another.

The page is page kind `24`:

| Field | Bytes | Meaning and limits |
|---|---|---|
| page kind, version, flags | 3 | FMT-201. No flag is assigned; `0x80`: an extension block follows |
| sub-tries | u16 and that many bytes | the bitmap of the numbers that are there, in the form of the revision root: its length, then its bytes, of which the last is not 0 |
| references | reference block | the root of each sub-trie that is there, in ascending order of the numbers (FMT-228), each with its checksum (FMT-249) |
| for each of them: largest key | varint | the largest key that was given out, 1 to 2^63 - 1 |
| height | 1 | the levels of indirect pages above the record pages, 0 to the number that the page of the largest key needs, which is at most 6 |

Key 0 of a sub-trie is the record of the document root with which every keyed trie of the resource begins,
not a record of the dictionary. Keys are given out in ascending order and never
twice within the history that a revision reaches. A key can be given out before its record is written, so
the height can be less than the largest key needs.

*Room.* A later release that needs another dictionary of this sort, for instance trained compression
dictionaries or symbol tables for single paths, takes the next free number under FMT-403. A sub-trie that
is absent costs nothing. Numbers 2 and above are free. They are refused and not reserved.

*Refusal.* A reader MUST refuse a value page, before it interprets a reference, when its bitmap is empty
or names a sub-trie that the reader does not know. The error names the number and says which sub-tries
this version knows. It MUST refuse a largest key or a height outside its limits, a varint that is not
minimal, a sub-trie without a stored root, a flag that is not assigned, and bytes behind the last field.
It MUST refuse a record page below the value page that does not have index type 15 (FMT-245).

**Acceptance criteria.** Pin the bytes of a page with either sub-trie and with both. For arbitrary keys,
heights and references write and read the page and compare it with the model. For each rule write an image
that breaks only this rule and require the refusal with its reason. Change each byte to other values and
cut each length: the page is refused with an error of the reader, or it is a page within all limits. For
every number from 2 to the largest one of the bitmap that is written require a refusal that names it.

### FMT-275 — Life of the value page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValuePage.java](../bundles/sirix-core/src/main/java/io/sirix/page/ValuePage.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`prepareValuePage`
- **Verified by:** [ValuePageStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ValuePageStoreConformanceTest.java); [StoredValueHistoryDifferentialTest.java](../bundles/sirix-core/src/test/java/io/sirix/durability/StoredValueHistoryDifferentialTest.java); [StoredXmlHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/durability/StoredXmlHistoryTest.java); [StoredHistoryPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java)
- **Evidence class:** code+test
- **Gap/note:** The symbol tables and the values had these properties below the name page. They are written down here because they moved. A commit of an XML resource wrote a name page in every case, because its writer counted the name of the node type anew; [FMT-505](#fmt-505--the-type-name-of-an-xml-resource) ended that.

*A commit writes what it changes.* A commit that adds a symbol table or a value MUST write exactly one
value page. A commit that adds neither MUST NOT write one; its revision root names the value page of the
revision that it is made from. A table or a value MUST NOT make a commit write a name page, and a name or
an entry of a NAME index MUST NOT make it write a value page. Looking for a table, a value or a name, in a
write transaction as well, is not a change, and a commit MUST NOT write a page for it.

A projection value write with an unreserved key MUST be refused before preparing a private value
page. A subsequent commit that adds no table or value MUST retain the previous value page reference
(including its absence).

*Old revisions.* A symbol table and a value are never changed in place. A revision MUST read each text
with the table and each cell with the value that it was written with, whatever later revisions add. The
header of a value dictionary keeps its key and is rewritten; each revision reads its own version of it
(FMT-307).

*Rollback.* The tables and values that a transaction added are visible to itself only. A rollback or a
failed commit forgets them with the rest of its pages.

*Revert.* A revision that reverts to an older one MUST carry on the value page of the older one. What the
revisions in between added is no longer below it, together with the document pages and projections that
named it, and its keys are given out again. A key therefore has a meaning only below the revision root
that it is read under, and nothing may keep a table or a value in memory under its key alone.

*Truncation.* Truncating to a revision removes the value pages behind it and with them every page that
names their records. A process MUST then forget the tables and values it holds in memory of the removed
revisions, because their keys and their revision numbers are given out again.

*First use.* A reader MUST NOT read the value page before it needs a symbol table, a value, or its first
document page: a document page can name whole values instead of texts, and whether the revision has any
decides how the page is read. The value page is read
once for all revisions that name it, and not again as long as it is in the cache. A reader of a resource
without a value page finds this out from the revision root and reads no page for it. A reader that needs a table or a value of the value
page, or a document page, MUST NOT read the name page for it.

**Acceptance criteria.** For arbitrary histories of commits, rollbacks, reverts, truncations and
reopenings, in JSON and XML, with and without symbol tables, with projections that keep whole values, under
each versioning type, compare every revision with a model outside the store after the store was
opened again. Cut and crash commits at every write and sync and require the last durable revision and
every one before it. Count the pages of each kind that commits with new names only, new values only, both
and neither write, and the pages that the first and the next use of a table and of a value read.

### FMT-276 — Recovery, export, page tools and erasure with a value page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValuePage.java](../bundles/sirix-core/src/main/java/io/sirix/page/ValuePage.java); [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`getValuePage`
- **Verified by:** [ValuePageStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ValuePageStoreConformanceTest.java); [StoredHistoryPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java); [ValuePageFragmentChecksumsTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/ValuePageFragmentChecksumsTest.java) (every byte of these pages is under a checksum)
- **Evidence class:** code+test
- **Gap/note:** 1.0 has no eraser. The last clause binds the release that brings one.

The value page is in the data file and is reached from the revision root like every page.

- *Recovery* chooses a revision by its beacon and root as before (FMT-103). The value page needs no step
  of its own. Everything below it is durable before the beacon that publishes the revision (FMT-108).
- *Export* (FMT-402) reads texts through a transaction and writes no table and no key of a value. An import
  makes its own.
- *Backup and copy* take the data file, and with it the value page of every revision in the copy.
- *A page tool* that walks a revision MUST count slot 15, the value page and every page below it among the
  pages that the revision reaches. A tool that decodes a single record page with compressed texts needs
  the revision root that the page is read under to find the symbol table. Without it the tool MUST report
  the texts as not readable and MUST NOT guess.
- *Erasure.* Both sub-tries hold text of documents: a value of a projection is a whole text, and a symbol
  table holds pieces of up to eight bytes of the texts it was made from. An erasure of a text (FMT-225)
  MUST treat both sub-tries of every revision that it covers as places where the text stands. That a
  dictionary is not below the name page any more does not make it free of personal data.

The checksum rules of FMT-249 hold below the value page without exception. The revision root has the
checksum of the value page, the value page has those of the roots of its sub-tries, and a record page of a
sub-trie that has older fragments lists their checksums. The value page is always stored whole and has no list.

If a page of a sub-trie cannot be read, what names its records cannot be read either, and the read fails
(FMT-248). Texts without compression, names and other values stay readable. If the value page itself cannot
be read, no document page of the revision can: nothing says whether it names whole values.

**Acceptance criteria.** Copy a store with both sub-tries through backup and restore and compare every
revision. Damage the value page, and a record page of each sub-trie, and require that a read which needs
it fails with an error of the reader, that it does so on the next try too, and that the rest of the resource reads.

### FMT-277 — Cost of the value page

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`getValuePage`, `readWithNeighbours`, `readPathSummaryWithNames`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`namePageForLookup`
- **Verified by:** [ValuePageWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ValuePageWorkBudgetTest.java); [ValuePageAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ValuePageAllocationBudgetTest.java); [RootPagesReadTogetherWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RootPagesReadTogetherWorkBudgetTest.java); [PagesReadTogetherConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/PagesReadTogetherConformanceTest.java); [VALUE_PAGE.md](../docs/VALUE_PAGE.md) has the counts against the name page
- **Evidence class:** code+test
- **Gap/note:** Counts, not times. The paired timing follows on a quiet machine.

A resource without a symbol table and without whole values of projections MUST store the bytes, read the
pages and write the pages that it would without FMT-274, for its creation, for opening it, for every
commit and for every read. The numbers of its NAME indexes are not bytes that it did not have before.

A resource with a value page pays for it one reference in every revision root, at most 18 bytes, and one
page read for each stored value page, at the first document page, table or value that is read through it, unless it
comes with another page as follows. The name page, which was read for these before, is read for the first name. A commit that changes names and adds a
table or a value writes two small pages where one would hold both; a commit that does only one of the two
writes one, and the smaller for it. No other read and no other commit may cost more pages. A look at the
value page MUST NOT allocate.

**Pages of one revision root that lie together.** A commit writes the small pages under its root one after the
other. They form two groups: the path summary page and the name page, and the value page and the newest page of the
shape table (FMT-266). The uppermost inner page of the document tree belongs to both. A reader of a committed
revision that has to fetch the path summary page, the name page or the value page from the file MUST fetch with the
same read the pages of its group that its revision root names, that are not in memory, and that lie at most 4 KiB
away. It MUST NOT fetch one that lies farther away or one of the other group: the first text of a document needs no
names. If a page of the group cannot be read, the page that was asked for is read alone, and the error of another one
is left to the read that asks for it. A writer's reader reads each page alone, as before.

Whoever opens the path summary of a committed revision needs its names as well. The first record page of the path
summary MUST therefore be fetched with one read together with the first page of each name dictionary that lies at most
4 KiB away from it, and the older fragments of all these pages with one request. The rules for a page in memory, for
one that is farther away and for a damaged one are those above.

**Acceptance criteria.** Count bytes, page reads, page writes and allocations of commits and reads of
resources of each sort. Require the counts as bounds in a work-budget test. Count the cold reads of a revision whose
commit wrote all these pages, of one that took some of them over from an older one, and of one with a damaged page
in the group: the last reads what the damaged page does not concern.
Count the same for the path summary of a revision whose pages have fragments.

### FMT-278 — Packed text columns

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PackedColumnEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/PackedColumnEncoder.java); [PackedTexts.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/PackedTexts.java); [PackedLetters.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/PackedLetters.java); [WholeNumberText.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/WholeNumberText.java); [DecimalBytes.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/DecimalBytes.java)
- **Verified by:** [PackedColumnConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PackedColumnConformanceTest.java); [PackedColumnPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PackedColumnPropertyTest.java); [RowPagePlacesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePlacesConformanceTest.java) (each text written out once); [PackedColumnDamageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PackedColumnDamageConformanceTest.java); [RowPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowPagePropertyTest.java); [PackedColumnAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PackedColumnAllocationBudgetTest.java); [LargeRowPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/LargeRowPageConformanceTest.java); [ModelHistoryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ModelHistoryConformanceTest.java)
- **Evidence class:** code+test
- **Gap/note:** What it saves and costs is in [ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md#packed-text-columns). A held page writes the texts of a packed column out when a value of it is asked for; the file has them packed.

A column of texts (class 3) or of numbers that are stored as bytes (class 9) can hold numbers, or texts of one
length made of few letters. Such a column is *packed*. Whatever is asked for comes back byte for byte.

*Numbers.* Descriptor bit 1. A text of class 3 *is a number* when it is the shortest decimal spelling of a signed
64-bit integer: ASCII digits, a minus sign in front of a negative one, no plus sign, no zero in front of
another digit, not `-0`. A value of class 9 is a number when its tag is 5 (FMT-219), its unscaled number fits
64 bits and is stored in as few bytes as it needs, and its scale is 0 to 63. A column can hold numbers only if every value is one.
Bit 3: a divisor; only in class 3 and without a page dictionary. Bits 4–5: lg of the base. Bit 7: a page dictionary.
Without a page dictionary the *head* follows the descriptor:

| Field | Bytes | Meaning and limits |
|---|---|---|
| largest scale E | 1 | only in class 9: 0 to 63 |
| scale bits z | 1 | only in class 9: bits(E - smallest scale), at most bits(E) and at most the width |
| base | 2^lg | the smallest number of the column, for class 9 the smallest unscaled number |
| divisor | 4 | only with bit 3: 2 to 2^26 - 1 |

The *code* of a value has E minus its scale in the low z bits, and above them the number minus the base,
divided by the divisor. The width of the descriptor is the smallest that holds all codes; 57 to 63 become 64. A column
whose codes need more than 64 bits cannot hold numbers. The code stands in the value words.
With a page dictionary the number D of different values, 2 to 1,023, follows the descriptor as a u16. The value words have
the place of the number in the dictionary, in the order of first use, in bits(D - 1) bits. Among the dictionaries stand the
head and directly behind it a lane of D codes of the width in the descriptor.

*Letters.* Descriptor bit 6, only in class 3. A column can hold letters only if it has at least two different texts, all have
the same length L from 8 to 128, and the rules below give an alphabet. Bits 3 to 5 are zero. The width w is that of a letter,
1 to 6. Bit 7: a page dictionary; then D follows as above and the value words have the place of the text. Without it
the value words have nothing: the place of a text is that of its value in the column (FMT-264).
Among the dictionaries stand the head and the lane:

| Field | Bytes | Meaning and limits |
|---|---|---|
| L | 1 | the length of every text, 8 to 128 |
| A | 1 | the bytes in front that all texts have in common |
| M | 1 | the letters between the two common parts, 0 without a second one |
| C | 1 | the bytes of the second common part, 0 or at least 8 |
| first letter f | 1 | the letter of code 0 |
| steps R | 1 | 0 to 4 |
| steps | 2 each | a code c and a size j, one byte each; the codes ascend from 1 to at most 2^w - 1, a size is at least 1 |
| common parts | A + C | their bytes |
| letters | lane | one value of (L - A - C)·w bits for each text: the codes of its letters, the first in the lowest bits |

A text is the first common part, M letters, the second common part, and the letters that are left. The letter of a
code is f plus the code plus the sizes of all steps whose c is not above the code. Every code of w bits is a letter: f plus all sizes
plus 2^w - 1 is at most 127.

*The parts in common.* A is as large as possible. Behind it the second part is the longest run of at least 8 places at which all
texts have the same byte, the first one among equals; it may end with the text. Every byte outside of the two parts is a letter,
also where all texts agree.

*The alphabet.* It holds every letter of the column. None is above 127 and there are at most 64. The width is the smallest that
gives each a code, at least 1. Codes that are left over become letters too, so that no reader has to look for a code without one:
first all letters of the smallest gap between two letters, the lowest among equal gaps, as long as a whole gap fits; then the letters
behind the largest up to 127; then those in front of the smallest. When some are still left over, or the alphabet needs more than
four steps, the column cannot hold letters.

*Choice.* The writer MUST take the form with the fewest bits by the table below, and of equal ones the first in the order plain with a
page dictionary, plain with own texts, numbers, numbers in a dictionary, letters, letters in a dictionary. A column of numbers is not asked for letters. n is the number of values, D that of the different ones,
B the bytes of all texts, B_D those of the different ones, m the bytes of all texts of the classes 3 and 9 on the page divided by its rows and rounded down, W the width of the codes with, and W' without a divisor, h
the bytes of the head, bytes(k, w) = ceil(k·w / 8). There is a dictionary only when D < n.

| Form | Bits |
|---|---|
| plain, own texts | 8·(2 + B) + n·max(1, bits(m)) |
| plain, page dictionary | 8·(5 + B_D + bytes(D + 1, max(1, bits(B_D)))) + n·bits(D - 1) |
| numbers | 8·(2 + h) + n·W |
| numbers in a dictionary | 8·(4 + h + bytes(D, W')) + n·bits(D - 1) |
| letters | 8·(2 + h + bytes(n, (L - A - C)·w)) |
| letters in a dictionary | 8·(4 + h + bytes(D, (L - A - C)·w)) + n·bits(D - 1) |

The first line is an estimate, for the word of an own text counts from the start of its row and so has a width that depends on the texts
in front of it. It MUST be taken as it stands.

The divisor is the greatest common divisor of all differences to the base. The writer MUST use it when it is 2 to 2^26 - 1, the
largest difference is below 2^63 and the narrower width saves more than 40 bits over all values.

*Refusal when a page is opened.* A reader MUST refuse a descriptor with more than one of bits 1, 2 and 6, with a bit
that its form does not have, or with bit 6 in class 9; a width of numbers from 57 to 63 or above 64, a width of letters that is 0 or above
6; D below 2 or not below n; E above 63, z above bits(E) or above the width; a divisor outside of its range; L outside of 8 to 128, A + C not below L; C from 1 to 7, M other than 0 without C, M of 0 or above L - A - C with C;
more than four steps, codes that do not ascend, start at 0 or reach 2^w, a size of 0, a largest letter above 127; and a head or a lane
that ends behind the body or has a bit set behind its last value.

*Refusal when a value is read.* At the latest then: a place that is not below D, a code that the divisor takes above 2^63 - 1, a scale below 0.

*Reading.* To make a text out of the bits of its letters, or out of a number, takes several times the instructions of copying it, so
the texts of class 3 are not packed in a page that is held: a reader writes each different text of a packed column
once behind the body, all of a column at one distance, and frees them with the page. Opening the page, or merging it, only leaves the room. The texts
are written with the place of the first value of the column that somebody asks for (rule 3 of FMT-272), those of other columns not. The distance is the length of the
texts; for numbers it is that of the longest one that the width of their codes allows and one more byte, which says the length. Reading a text of a held page MUST NOT cost more
than a text of a plain column of the same page, in instructions, cache lines and allocated bytes, on a machine without vector
instructions too, and allocates the text and nothing else. The numbers of a column of class 9 stay packed: a number is made of its code in place.
The body stays as it was read, so that a scan takes the numbers of a column of texts from their codes, and a fragment
can be decoded again. A page that another process or a tool decodes to the slotted form needs none of this.

**Acceptance criteria.** Pin by hand a body with each of the four forms, with every field of the heads, and check the bytes against
the tables. For arbitrary columns compare with a plain model after decoding and require the form of the table: whole numbers of every
number of digits and both ends of 64 bits, spellings that are no number, scales of 0, 63 and 64, texts of 7, 8, 128 and 129 bytes, alphabets
of 1 to 65 letters and with four and five steps, common parts of 7 and 8 bytes in front, in the middle and at the end. Change each field of
a head to every value and require the refusal, or a page that passes the whole check. Read every value through a page, a cursor and a view
of the column, and compare each text with itself and with texts that differ in one byte. Budgets for allocated bytes of reads and of encoding.

### FMT-279 — Scans read rows

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowLanes.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowLanes.java); [LaneKernels.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/LaneKernels.java); [RowComparison.java](../bundles/sirix-core/src/main/java/io/sirix/page/row/RowComparison.java); [RowFieldScan.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/RowFieldScan.java); [RowPredicate.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/RowPredicate.java); [SirixVectorizedExecutor.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/SirixVectorizedExecutor.java); [DiffReadPageCandidates.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadPageCandidates.java)
- **Verified by:** [RowLanesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowLanesConformanceTest.java); [RowLanesReadSetTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowLanesReadSetTest.java); [LaneKernelsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/LaneKernelsPropertyTest.java); [RowLanesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/row/RowLanesPropertyTest.java); [RowPredicateConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowPredicateConformanceTest.java); [RowFieldScanConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowFieldScanConformanceTest.java); [RowComparisonConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RowComparisonConformanceTest.java); [DiffReadOfRowPagesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadOfRowPagesConformanceTest.java); [RowPageQueryConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowPageQueryConformanceTest.java); [RowScanValuesConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowScanValuesConformanceTest.java); [RowScanWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowScanWorkBudgetTest.java); [RowScanAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RowScanAllocationBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-29. Before it, every scan read a row page through its slotted form (rule 11 of FMT-272). It holds for the scans that a query reaches; two readers of whole pages that no query uses, and the elements of an array that a predicate asks for, are left. The scans, their counts and the choices are listed in [ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md).

A *scan* is a reader that goes over the pages of a document and asks each page for the records of a
name or a path, not for one node key.

1. *What a scan takes from the rows.* Of a loaded row page a scan MUST NOT ask for the slotted form for
   any of these: which slots have a record, and of which kind; the slots of a name; the name, the path,
   the parent, the children and the child count of a slot; the values of a name or a path as numbers,
   booleans or texts; the number of values that satisfy a comparison, a conjunction, a disjunction or a
   negation of comparisons; sum, smallest, largest and average of values; groups and different values;
   the values from which an index is built; whether a slot has the same record in two revisions.
   The last holds also where a revision has the page in the slotted form and the other in rows, for the
   form of a page is chosen each time it is written: the records that did not change MUST NOT be read
   one by one, but those whose text is compressed or in an overflow page.
   Rule 11 of FMT-272 stays for what is not named here.

2. *Lanes.* The values that one record of a shape has in all rows of this shape on one body are a *lane*.
   A lane has a number of rows; the value of row *r*, counted from 0 in the order of the slots, starts at
   bit *b + r · s* of the body, *s* being the width of the word of FMT-264 that holds the value, and has
   *w* bits. A lane belongs to one path and one value class, so base and divisor are the same for
   all of it. A scan finds the lanes of a path from the shapes of the page alone.

3. *Same answer.* For each page a scan MUST give the answer that it gives for the slotted form of the
   same records, bit for bit and type for type. How the values are read (many at once or one by one) MUST NOT
   show in the answer, for any width from 0 to 56 and 64, any stride, and any set of live rows.

4. *Numbers.* A comparison with a constant is made on the codes: the bounds are turned into bounds
   of the codes once for each lane. If the bounds of the codes of a lane, 0 and 2^w - 1, decide it, no
   value is read. A sum that leaves 64 bits MUST NOT wrap. Classes 1 and 8 are compared as integers and 11 as what
   its bits say; class 9 is decoded for each value.

5. *Times and texts.* The order of the numbers of a class of times is the order of the texts of this class.
   A comparison of such a lane with a text MUST be made in numbers: the text is turned into a bound once for
   each class, also when it is not of the form of the class. A comparison of a lane with a dictionary tests each text of the
   dictionary at most once for each scan of the page, whatever the comparison is, and then only codes.
   A constant with half of a surrogate pair has no bytes of its own: UTF-8 writes a question mark for it, which is
   another text. A scan MUST NOT compare such a constant with the bytes of a lane.
   Who wants to know which texts a path has takes them in one pass over the shapes of a page: every text of a dictionary
   that a row has once, and those of rows with texts of their own. If the page is one body, all of its rows are live and the column
   of the path has a dictionary, that has exactly these texts, and no row is read. That all rows are live is found out once for a loaded page; from then on
   the shapes and the dictionary are all that such a question reads.

6. *A page without the path.* A page of which no shape has the path has no value of it. A scan MUST
   find that out from the shapes of the page and MUST NOT read its rows or its values.

7. *Fragments.* On a page merged from fragments a value counts when its slot is live in its fragment
   (rule 6 of FMT-272). What a page has only in an overflow page or in a slotted fragment is read there, record by
   record, and nothing else of the page is.

8. *Several fields of an object.* A scan for one field takes it from its lane also where its object is in another
   row, as after a later change of the field. A scan may take fields of one object from lanes only if the
   row has the object and all of its fields and all of them are live. Any other object is read record by record, and
   so is one with an array in a field that is compared, for then the elements decide. A scan
   MUST NOT take a field for missing because it is in another row, on another page or in another fragment.

   All rows of a group have the same kind of value under a field. Where the table of QRY-208 says `true` or `false` for that
   kind (no value, or null), the group answers for all of its rows without reading one. Where it says "error", and for a number or a
   text that is itself the condition, the rows of the group MUST be left to the evaluator of single records, in the order of the
   conditions, unless a condition in front has already turned all of them away. They MUST NOT count as records that do not match.

9. *A page that is read for a few columns.* A scan that comes to a page whose places of values are not written (rule 3 of FMT-272)
   MUST find the place of a lane from the values of its shape and the descriptors of the columns, and MUST NOT write a place
   of a value that it does not ask for. What it has found out about the page is gone when it goes to the next one. A scan
   that comes back to a page after another one was opened in between writes more than it needs: the next 64 places of the page, or those that
   are left. So a page that is scanned again and again gets all of its places, no scan after that looks for one, and no scan pays for a
   whole page that may not be read again. Whoever has all places written starts with the first one that is missing.

*Work.* A scan of a store with row pages reads the pages that it reads in a store without, and expands none. The
reference to the shape table is read with the revision root, and of the table what the pages name (FMT-267). The form of a page is known
when its image is read, and one read has to do: a scan that can do with the columns of a slotted page MUST NOT read such a page
whole because the store also has pages of rows, and MUST NOT read a page of rows a second time because it asked for its columns first.
Of a page with several fragments a scan that asks one field
reads each fragment in the form that it has, newest first, and takes from it what no newer one has a slot for: from its stored columns if it is
slotted, from its lanes if it is one of rows. It MUST NOT put the page together for that, and does so only when it is not the first that
comes to a page whose oldest fragment is one of rows. A field that a shape has more than once,
or with its value in an overflow page, has to be read record by record, and then the page is put together after all. A thread that meets
the first such page may have read its fragments for nothing; on the pages after it, it MUST NOT read a fragment of rows twice, and a
slotted one only if an older fragment is slotted as well or it is the head, which is read first for the checksums of the others (FMT-249). For a page and a path,
with *S* shapes on the page and lanes of *R* rows, it reads at most

| Part | Cache lines of 64 bytes |
|---|---|
| shapes of the page | ⌈*S* / 4⌉ + 1 |
| rows, once for all lanes, when the page has more than one shape or fragment | the codes of the shapes when the page is one body and all of its records are live, else the blocks and runs of the table. A fragment that is opened for one scan gets no blocks |
| each lane | 1 for its descriptor and ⌈*R* · *s* / 512⌉ + 1 for its values |
| a dictionary that is tested | its offsets and its texts |

once the places of the values are written. The first scan after a page was loaded writes one place for each lane that it reads, reads the
body again if another page was opened in between, and follows for each lane the values of its shape up to the one that it wants. It
allocates nothing for a page, a lane or a value; a text that becomes part of the answer is allocated
once for each entry of a dictionary, not for each row. A page without the path costs the first line of this table.
A thread MUST NOT take room for the records of a page before it sees a page of rows, and takes it only for what its query reads then, and for as many
values as a shape of the page has rows: a store with a few such pages has threads that see one, and a page of wide records has 25 rows and not 1,024.
A page of the slotted form costs what it cost before this requirement.

**Acceptance criteria.** Rules 2 to 4: for each width and each stride compare every kernel with a plain
loop over the values, with none, some and all rows live, at both ends of the number range. Rule 5: each class with texts of its
own form, of another, shorter, longer, and at both ends; and the texts of pages in turn whose column is packed, has no dictionary, or has numbers, by one scan. Rules 1, 3, 7 and 8: every query of the
query tests on a store of each form, under all four versioning types, and random histories with stores that
mix both forms. Rule 9: count the places that are written for a page of many columns by one scan, by scans of two pages in turn until none is missing, by a second scan
and by a cursor before and after them, for pages of one and of several fragments, and compare what lanes, cursor and copies answer whichever of them comes first
and with several threads at once. Rule 6 and the table: fill every byte of the page that is not in the table with other values
and require the same answer. Work: budgets for page reads, expansions and allocated bytes.

### FMT-280 — What a change costs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RowFormChoice.java](../bundles/sirix-core/src/main/java/io/sirix/page/RowFormChoice.java); [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`copyRows`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java)
- **Verified by:** [RowUpdateWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RowUpdateWorkBudgetTest.java); [RowFormWriterWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RowFormWriterWorkBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Written on 2027-01-01. The counts for five kinds of data are in [ROW_FORM_BUILD.md](../docs/ROW_FORM_BUILD.md), under *What an update costs*. Instructions are counted there and not by a test; the test holds the work that they come from. Latency is measured on a quiet machine.

A *change* is a new value of the same class or of another one, a record that is inserted at the end or in the middle, a
record that is deleted, a field that gets another name, or one more field. The same history is compared in a store whose writer chooses the form (FMT-265) and
in one where every page keeps the slotted form.

1. *Stored bytes.* The document pages of a commit MUST NOT take more bytes than in the slotted form, for commits of one record, of many and of every
   record, and in every versioning type. A new shape is stored once, in a page of the shape table. With that page the commit MUST NOT take more than 96 bytes more than with the
   slotted form, except for the bytes of shapes that earlier pages have paid for (FMT-265) or that are written again (FMT-266).
2. *Pages.* It MUST write as many document pages as with the slotted form, and as many other pages, and one more if it adds a shape: a page of the shape table. A
   transaction reads as many pages as with the slotted form, and the shape table if it is the first of its writer. One that adds a shape
   also reads the segments of the table that it writes again (FMT-266).
3. *Chains.* When a page is written whole again, and how many fragments a reader has to lay together after any number of commits, follows from
   the versioning type and never from the form.
4. *The first change of a page* in a transaction MUST take the rows into the page that is changed without making the slotted form of a page that was read.
5. *The first read after the commit* MUST NOT read more pages than with the slotted form, whether the pages are in memory or not.

**Acceptance criteria.** For every versioning type, for flat records and for records with a list, for each kind of change and for commits of one record, of some and of all: compare bytes and the pages that the
transaction and the first read after it write and read with those of the slotted form, and require that no slotted form is made beside a page that changes. Do the same after each of many
commits in a row that change one record, and that change one record of a page after the other, and compare the number of fragments of each page that
is written. For arbitrary documents and histories require the bytes of rule 1.

### FMT-301 — HOT fanout legality

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [HOTMalformedSubtreeDetector.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTMalformedSubtreeDetector.java):`firstViolation`; [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java); [NodeUpgradeManager.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeUpgradeManager.java):`determineNodeType`
- **Verified by:** [HOTInvariantValidator.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidator.java); [HOTInvariantValidatorChecksTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidatorChecksTest.java); [HOTHeightOptimalTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTHeightOptimalTest.java) **Planned:** HOTFanoutConformance: inject one-child nodes at every production constructor/decoder/publish boundary; delete down to one child, cold reopen, then scan and point lookup.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Maintainer call 6 resolved to illegal and enforced. Validator rejects n<2, but production detector lacks that predicate and determineNodeType(1) is accepted in an existing test. These are implementation/test gaps, not an open product choice.

A reachable or persisted HOT indirect node MUST have at least two children and at most its node-type capacity (SPAN_NODE 16; MULTI_NODE 32). A one-child indirect node MUST be rejected or collapsed before publication, including decode, mutation and bulk-build paths; it MUST NOT be accepted as a legal steady state.

### FMT-302 — HOT discriminative-bit height bound

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [HOTInvariantValidator.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidator.java):`walk`; [HOTInvariantValidator.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidator.java):`validateI11TrieCondition`; [HOTMalformedSubtreeDetector.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTMalformedSubtreeDetector.java):`firstViolation`; [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java):`getMostSignificantBitIndex`; [DiscriminativeBitComputer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/DiscriminativeBitComputer.java):`computeDifferingBit`
- **Verified by:** [HOTInvariantValidatorChecksTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidatorChecksTest.java); [HOTHeightOptimalTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTHeightOptimalTest.java); [HOTStructuralPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStructuralPropertyTest.java) **Planned:** HOTHeightBoundConformance: independent encoded-key discriminative-position oracle; empty/leaf-only/one-indirect conventions; ascending, descending, shuffled, long common-prefix and variable-length/prefix keys; valid boundaries and malformed repeated/decreasing/undefined/out-of-range leading positions; assert h <= D and D <= 8*L after mutation and cold reopen, across node types; compare lookup/scan with an ordered-map oracle.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision 17 November 2026 fixes the numeric bound and requires invariant-validator enforcement. HOTInvariantValidator.walk currently compares depth with supplied maxHeight (default 32), not D or 8*L. validateI11TrieCondition and the production detector enforce increasing defined parent/child MSBs, but skip undefined positions; they do not independently establish the key-derived height bound. HOTHeightOptimalTest minimum-height/canonical-shape Javadoc is not the adopted contract.

Let `h` be the maximum number of indirect nodes on any root-to-leaf path in the logical HOT: an empty trie or leaf-only root has `h = 0`, and one indirect root above leaves has `h = 1`. Leaf pages, overflow chains and non-routing metadata MUST NOT count as indirect levels. Let `D` be the number of distinct distinguishing (discriminative) bit positions among the indexed keys under their key encoding, and `L` the longest such encoded key length in bytes (zero for an empty trie). The guaranteed bound MUST be `h <= D <= 8 * L`. Bit positions MUST use absolute MSB-first numbering: bit 0 is the most significant bit of the first key byte; larger positions are later. Each successive indirect level on a path MUST test a strictly later leading discriminative bit: its smallest discriminative position MUST be greater than its parent’s. Every reachable indirect level MUST have a defined discriminative position within the encoded-key bit range. These strictly increasing positions give each indirect level a distinct position in D and establish the bound. The invariant validator MUST enforce both the bit progression and the derived height bound; an arbitrary fixed depth cap MUST NOT substitute for that verification. Measured typical heights are informative only. The 1.0 contract MUST NOT claim globally minimal height or insertion-order-independent canonical shape; lookup and sorted scan results MUST remain independent of insertion order.

### FMT-303 — No DeweyID HOT index promise

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IndexType.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexType.java)
- **Verified by:** [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`indexTypeIdsArePinned`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Maintainer call 4 drops this proposal from 1.0. This does not remove stored DeweyIDs or existing document traversal support.

The 1.0 format/API capability set MUST NOT advertise a DeweyID HOT forward/reverse index. Existing DEWEYID_TO_RECORDID support remains distinct; index IDs already assigned to VECTOR and PROJECTION MUST NOT be reassigned to the abandoned proposal.

### FMT-304 — HOT mutation leaf lifetime

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`enterMutation`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`resolveHOTPageForTraversal`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`compareSubtreeExtreme`; [HOTIncrementalInsert.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java):`consolidateNodeLeaves`
- **Verified by:** [HOTIndexWriterLeafRetentionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTIndexWriterLeafRetentionTest.java); [HOTIncrementalInsertLeafRetentionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTIncrementalInsertLeafRetentionTest.java); [HOTIndexWriterLeafRetentionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTIndexWriterLeafRetentionTest.java):`whenAMutationEndsTheLeavesItHeldBecomeReclaimable` (clause 5), `aRequiredReadThatKeepsLosingItsLeafFailsByName` (the interim bound); [HOTStructuralPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStructuralPropertyTest.java):`mutationsSurviveLeafEviction`; [HOTStructuralValidatorLeafRetentionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStructuralValidatorLeafRetentionTest.java) (clause 3's "a mutation MUST NOT report the index malformed because a leaf was evicted": the structural validation that follows a published splice, with every unheld leaf retired at the publication boundary and evicted again at every engine call); [HotWriterLeafRetentionAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HotWriterLeafRetentionAllocationBudgetTest.java) **Planned:** HOTWriterLeafLifetimeConformance: a second thread evicting through the shared page cache while two resources write, with released frames poisoned, on every versioning type. **Planned:** the same eviction sweeps with leaves in both key forms (FMT-234), as described in [release acceptance](../docs/VERIFICATION.md#hot-leaf-encoding-release-acceptance).
- **Evidence class:** code+test (the eviction sweeps evict at every engine call of a mutation, with released frames poisoned, and compare the whole index with a model; the clause 6 allocation budget passes before the fix as well, by design -- the violation it distinguishes is the fix itself adding per-put allocation or a sibling hold, which is what it caught twice during this change)
- **Gap/note:** Deferred reclamation is not implemented yet; it is a separate task, and until it lands this requirement is met only in part. In the interim a required re-resolution is bounded, and at the bound the mutation raises `SirixLeafRetiredException`, which names leaf retirement and is distinct by type from corruption, I/O, exhausted frame memory and an absent key. No published revision changes, a reader opened after the failure sees the same contents as before, and explicit rollback stays available. Commit is refused if the transaction's private index state may have changed. The shared `assertTransactionWritable` seam surfaces that refusal as `SirixIOException` with the leaf-retirement failure as its cause; changing that shared exception type is outside this change. The refusal is implemented in the writer but has no single-threaded witness, because the only reachable instance of the bound is the required read a put performs before it enters its mutation, where nothing private has been built. A 24-point starvation sweep over the consolidation shape shows why: points 1 to 3 fail on that pre-mutation read and every later point completes, since inside a mutation leaves arrive through the guarding resolver, which takes the guard as part of resolution and leaves no window for a handed-out leaf to be retired. The refusal arm, and the lost-guard retry it belongs to, are covered only by the planned concurrent-evictor conformance case, where deferred reclamation removes the window altogether. The eviction tests otherwise evict on the writing thread. The requirement covers one index mutation (put, posting removal, posting-chunk replacement). A writer read outside a mutation takes its own guard or validates an optimistic stamp and is outside these tests. The caller duty behind clause 4 is checked by an assertion that runs only where assertions are enabled, so a standalone caller that violates it in production is not detected. See the [postmortem](../docs/postmortems/2026-11-hot-writer-unheld-leaf-reads.md).

A HOT mutation MUST NOT fail because the page cache evicted a leaf it needs. Eviction MUST NOT
reclaim or reuse a frame while any reader or writer may still read it: reuse is deferred until no
such reader remains (an epoch or cooling stage), a leaf that may still be read is cooled rather than
reclaimed, and a read taken without a hold MUST be validated against the frame's version and
discarded when that validation fails. Within that, while it applies one index mutation, a HOT writer
MUST satisfy all of the following.

1. **No read of reclaimable memory.** A mutation MUST NOT read a leaf's contents -- its keys, values
   or side-reference markers -- from memory that eviction can reclaim or hand to another page during
   that read. A read whose memory cannot be ruled out MUST be validated afterwards by a check that
   proves the memory was not released while it was read, and its result MUST be discarded when that
   check fails.
2. **Eviction changes no logical result.** Eviction during a mutation MUST NOT change the logical
   contents the mutation reads or publishes. After the mutation and after its commit, every key MUST
   map to exactly the values it would map to had no eviction occurred, and the index MUST satisfy
   FMT-301 and FMT-302. Eviction MAY change only the physical shape left by optional maintenance
   that declines under clause 3. No entry MUST be published from, and no structural decision based
   on, memory that was reclaimed under the read.
3. **Only optional work declines; required work waits.** Optional maintenance -- consolidation and
   similar -- MAY decline when a leaf it would read is unavailable, and MUST decline rather than
   proceed on an unsafe read. Work the mutation requires MUST NOT decline and MUST NOT fail: it
   waits for the frame it needs, which deferred reclamation guarantees will still be there. A
   mutation MUST NOT report the index malformed because a leaf was evicted.
4. **Consolidation reads only safe leaves.** Optional consolidation MUST read only leaves that are
   held for the duration of the read, owned by the transaction-intent log, or private to the
   mutation. This includes every surviving child it resolves again while rebuilding the parent. How
   a direct caller of the consolidation primitive discharges that duty, and how the writer does so,
   belong to that method's contract and not to this requirement.
5. **Lifetime of a hold.** A hold MUST NOT be released while the mutation may still read that leaf
   unheld, and every hold MUST be released by the time the mutation ends, normally or by exception.
   Releasing a hold between attempts within a mutation is allowed, and re-reading such a leaf later
   requires holding it again. Evicting a held leaf MUST NOT release or reuse its memory before that
   release; memory MUST NOT be released before the leaf is marked orphaned; and an orphaned leaf
   MUST NOT become live again.
6. **Cost.** A mutation that reads no leaf of the page cache MUST NOT allocate or take a hold for
   this rule, and a put that only merges into its own leaf MUST NOT hold a sibling.

Clauses 1 and 2 are observable, and the acceptance evidence is the poisoned-frame eviction sweeps,
which strike at every call a mutation makes on its storage engine, compare the whole index with a
model, require the structural validator to accept the result, and then commit and verify the
history. Clause 3's decline arm is observable the same way. Clause 5 is observable through the page
cache: once a mutation ends, pressure eviction must be able to take back every leaf it held, and a
hold left unreleased keeps that leaf resident for the session. Clause 6 is observable as allocated
bytes in a clean-JVM budget test. Clause 4 is observable through clause 3's declines, while the
caller duty behind it is checked by a test-only assertion.

### FMT-305 — HOT routable key bound

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTKeySerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTKeySerializer.java):`ROUTABLE_KEY_BYTES`; [NameKeySerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NameKeySerializer.java):`MAX_NAME_KEY_BYTES`; [NameIndexRecheck.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/NameIndexRecheck.java):`exactPostings`; [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java):`canNameDiscriminativeBytes`; [HOTBulkBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTBulkBuilder.java):`assembleOverLevels`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`routeCanNameBranchBit`; [CASKeySerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/CASKeySerializer.java):`MAX_STRING_VALUE_BYTES`; [HOTBulkBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTBulkBuilder.java):`assembleIndirect`; [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java):`computeMostSignificantBitIndex`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`HOTINDIRECTPAGE`
- **Verified by:** [HOTExtractionDistancePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTExtractionDistancePropertyTest.java) (routing against a bit-by-bit model at any place in the key, one stored form); [NameIndexPrefixLengthShapeTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NameIndexPrefixLengthShapeTest.java) (the levels of a stored index behind a short and a long prefix); [NameIndexNamespaceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NameIndexNamespaceTest.java):`longNamespacesRemainExactAcrossBuildMutationAndColdHistory`; [NameIndexRecheckAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NameIndexRecheckAllocationBudgetTest.java); [NameIndexLongSharedPrefixRoutingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NameIndexLongSharedPrefixRoutingTest.java); [NameIndexRecheckWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NameIndexRecheckWorkBudgetTest.java); [NameKeySerializerRoutableBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/NameKeySerializerRoutableBoundTest.java); [NameKeyEveryNamePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/NameKeyEveryNamePropertyTest.java); [NameIndexEveryMemberNameTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/NameIndexEveryMemberNameTest.java):`everyNameFindsItsOwnMembers` **Planned:** HOTRoutableKeyBoundConformance: a differential index-versus-scan case per index kind over key families whose discriminative bytes sit below, at and above each layout's addressable end (a distance of 255 for an extraction byte, 4095 for a leading bit position), built both by the bulk builder and incrementally, at several revisions and after cold reopen; a key at the bound indexes and reads exactly, a key past it reads exactly through its re-check, and no persisted node names a byte it does not route on.
- **Evidence class:** code+test (the committed differential tests fail on the baseline without the level split and pass with it; the budget's zero has a nonzero long-name control)
- **Gap/note:** The bound, level split and exact NAME re-check are implemented. JSON routing/bound cases, XML namespace truncation across build, mutation and cold history, and record/allocation budgets are committed; the cross-kind sweep over every layout boundary remains planned. The maintainer decided the numeric bound and truncate-and-re-check behavior on 24 November 2026. Root cause and regression history belong to the [NAME routing-range write-up](../docs/postmortems/2026-11-hot-name-key-routing-range.md). Counting the extraction positions from the leading bit instead of from the start of the key is finding S8 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze), decided by its counts there.

A HOT indirect node MUST be able to name, in the layout it persists, every discriminative key byte
it routes on. Discriminative positions are absolute and MSB-first (FMT-302). The `SINGLE_MASK`
layout persists one base byte position and an 8-byte window mask, so it can name key bytes 0 to
65535 and spans at most 8 bytes; the `MULTI_MASK` layout persists one extraction position per
discriminative key byte in a single byte, as the distance from the key byte of the node's leading
discriminative bit, so it can name any key bytes that lie at most 255 apart and MUST NOT be chosen
for a node that routes on bytes further apart. The distances MUST start at 0 and increase, and the
first bit of the masks MUST be the persisted leading bit; a reader MUST refuse a page in another form.
How many nodes a lookup visits therefore does not depend on the length of a prefix that all keys
share. A builder or splitter that would assemble such
a node MUST narrow the node's discriminative-bit set and leave the remaining bits to deeper levels,
which FMT-302 permits because lookup and scan results do not depend on where the frontier is cut.
Reducing a distance to its layout's width MUST NOT happen: a reduced distance routes the node
on an unrelated key byte, which is a wrong lookup result and not a slower one.

Both layouts persist the node's leading discriminative bit position, which FMT-302's strictly
increasing per-level progression and the range-scan walk-up both read. That value MUST be persisted
without loss over the whole addressable range, or be recomputed on decode from the layout it
belongs to; a value that overflowed its field MUST NOT be accepted as a leading position.

The routable key bound MUST be 4096 bytes, measured on the stored key including its four-byte chunk
index and any posting-delta suffix. That is where the signed 16-bit leading-bit field runs out — bit
32767, key byte 4095 — so the bound costs no change to the persisted layout, and every leading
position a 1.0 engine can write stays inside the field it is written to. Every index kind MUST bound
its keys to it and MUST state that bound rather than inherit it by accident; CAS and VALIDTIME
already truncate their encoded value to one.

For the NAME index every member name JSON allows MUST have a key, two different names MUST have
different keys, and a key MUST read back as its name (truncation, below, excepted). Three bytes that
never occur in UTF-8 stand in for what the raw bytes of a name cannot say. A single `0xFE` in place of
the local name is the empty name. `0xFD` is U+0000 inside a local name: the chunk index behind the name
begins with zeros, so a name that ended in zeros could not be separated from a shorter one. `0xFF` is
the truncation marker and the namespace sentinel. A name without U+0000 that is not empty keeps its raw
UTF-8 bytes as its key.

For the NAME index the bounded object is the serialized key — namespace sentinel, escaped URI,
terminator and local name — and the bound MUST hold for programmatically supplied names, not only
for names a document parser is likely to produce. A name whose key would exceed the bound MUST NOT
fail an insert. It MUST be stored under a character-aligned prefix of its components with an unambiguous
truncation marker inside the same bound. A truncated key MUST NOT equal any complete key, including
a complete name ending at or immediately below the bound. The marker is a trailing `0xFF` byte,
which cannot end a complete UTF-8 local name; decoding the preceding bytes yields the shortened
expanded name. Namespace framing and the chunk and posting-delta suffixes retain their meanings.
Namespace truncation MUST reserve only the actual UTF-8 width of the first local-name character.
Such a key MAY therefore stand for several names,
so its postings are candidates: a read that answers for a name MUST re-check each candidate against
the name the addressed node actually carries, resolved from the name dictionary rather than from a
cached name on a page-backed view, and MUST return only the postings that match. The local-name key,
URI key and node kind MUST be copied while the candidate record's page is held, before dictionary
access can reconstruct other records and release that hold. A filtered read whose entry key may be
truncated MUST decide inclusion per node for the same reason.

Both public point lookups, `HOTIndexReader.get` and `HOTIndexWriter.get`, MUST apply that same
marker-driven exact re-check after candidate chunk assembly. Stored-key cursors (`iterator`, both
`range` overloads, `iteratorFrom`, `iteratorTo`, and the underlying trie cursors) deliberately expose
serialized buckets and their raw-key metadata, not exact expanded-name ranges. A NAME consumer that
selects names from those cursors MUST apply the marker-driven residual; `NameIndex.openIndex` does so
for includes/excludes. An unfiltered full scan includes every candidate and needs no name residual.
Internal assembly and caches MUST retain candidates so one name cannot remove another's postings
from a shared bucket.

That re-check MUST cost nothing for a name inside the bound: such a name is stored whole, its key
answers exactly, and the read MUST NOT read a record to confirm it. Only a name past the bound pays,
and then one record read per candidate posting. Re-check matching MUST compare the resolved URI
and local-name components without allocating a name object per candidate; include/exclude lookup
preparation belongs to the read, not to each posting. Serializing a complete name MUST NOT add a
character-counting pass to its existing encoding work. Truncation is determined from the bytes
produced by encoding, or from the character length already established by the ASCII fast path;
an exact read MUST reuse that serialization decision rather than re-count the requested name.

Within the bound an index read at revision `r` MUST equal a scan at `r` for keys of any length,
whether the index was bulk-built or maintained incrementally, before and after commit and after cold
reopen. No layout choice, frontier cut or key length inside the bound MAY change which postings a
lookup returns.

### FMT-306 — HOT stored height and spine continuity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java):`setHeightForWrite`; [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java):`getHeight`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`refreshOuterHeight`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`propagateStructuralSpliceUpSpine`; [HOTCommitNormalizer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTCommitNormalizer.java):`normalize`; [SiblingMerger.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/SiblingMerger.java):`mergeSiblings`
- **Verified by:** [HOTSubInsertSpineTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSubInsertSpineTest.java):`sequentialLeavesFoldIntoOneBlockAtCommit`, `localInsertionRetainsNonzeroOuterChildSlots`, `skewedDescendingMaintainsExactAncestorHeights`, `structuralInsertionRearmsAnUnchangedHeightCommittedSpine`; [HOTOuterHeightMaintenanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTOuterHeightMaintenanceTest.java):`propagatesOnlyTheChangedMaximum`; [HOTConstructedShapeIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTConstructedShapeIntegrationTest.java):`consolidationAfterValueUpdatesRearmsTheOuterSpine`; [HOTStoredHeightSpineTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredHeightSpineTest.java); [HOTLookupShapeWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HOTLookupShapeWorkBudgetTest.java); `HOTStoredHeightSpineTest.aWrongStoredHeightMisroutesNothingAndIsStillRejected` asserts that the invariant validator rejects an injected off-by-one stored height. **Planned:** HOTStoredHeightConformance: an independent structural walk asserts exact stored heights and ancestor continuity after every mutation shape that replaces a subtree below a committed ancestor (branch insert, subtree-local split, fold, consolidation, sibling merge, node-type upgrade, posting removal, revert), for growing and shrinking subtrees, on every versioning strategy, live in the writing transaction and after cold reopen; the walk rejects an ancestor still addressing a replaced subtree.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** The height is per-node wire state inside the page image, so this is a format decision rather than an algorithm choice. Writer propagation and commit-time normalization exist and the listed regressions assert exact heights live and cold. The shared test-side invariant validator compares every walked indirect node's stored height with the structure below it when its children can all be walked, so every test that validates a trie enforces exact stored heights. No decoder check exists: a store whose bytes carry an inexact height is accepted. The broader planned conformance case remains outstanding. The height bounds inside those regressions are workload bounds, not this requirement.

Each indirect HOT node carries its own height: the number of indirect levels on the longest path
from that node down to a leaf page below it, counting itself, so a node whose children are all leaf
pages has height 1. For the index root this equals the logical height `h` of FMT-302.

A reachable or persisted indirect node's stored height MUST equal that structural height. This MUST
hold at every point the engine can traverse the node: after each completed index mutation inside the
writing transaction, in every published revision, and after cold decode. Heights MUST be maintained
exactly in both directions, so a subtree that shrinks MUST NOT leave a larger stored height behind,
and an inexact height MUST NOT be left for a later maintenance pass to discover.

A structural change below a node MUST be carried back along the entire parent chain up to the index
root. After the mutation completes, no reachable ancestor may still describe the subtree that the
change replaced: each ancestor on that chain MUST address the published replacement, its routing
metadata MUST describe that replacement's keys, and its stored height MUST be recomputed exactly —
including when the change leaves that ancestor's own height unchanged, because an unchanged maximum
does not imply an unchanged subtree. Publishing a replacement into a locally built spine while its
outer ancestors keep their pre-change references MUST NOT occur, and a mutation that cannot complete
the propagation MUST fail the transaction rather than publish the partial chain.

Locating a key MUST NOT depend on a stored height: a point lookup, a range scan and a writer descent
MUST reach the same leaf for a key whatever the stored heights are, so an inexact height MUST NOT be
able to misroute a key. Mutation and maintenance MAY read stored heights for structural decisions —
merging siblings, upgrading a node type, folding a compatible child, scheduling normalization — which
is why an inexact stored height MUST be treated as a malformed subtree, on the same footing as
FMT-301, rather than as a cost matter. The invariant validator MUST compare each walked node's stored
height with the structure below it and MUST reject any difference.

Optional maintenance that reduces height, such as consolidation or commit-time normalization, MAY
decline under FMT-304 clause 3, and a decline MUST leave every clause above satisfied. The height
such maintenance leaves behind is otherwise unconstrained here: FMT-302 states the only height
guarantee, and in particular a committed trie MAY exceed the smallest height admissible for its own
leaf partitioning.

### FMT-307 — Contents of the global value dictionary

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [GlobalValueDictionaryWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionaryWriter.java); [GlobalValueDictionaryRadix.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionaryRadix.java); [GlobalValueDictionary.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionary.java):`probe`; [ValueDictionaryHeaderNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/ValueDictionaryHeaderNode.java):`supportsValueProbe`
- **Verified by:** [GlobalValueDictionaryHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHistoryTest.java); [GlobalValueDictionaryHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHistoryPropertyTest.java); [GlobalValueDictionaryHeldIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHeldIndexTest.java); [GlobalValueDictionaryTailCowTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryTailCowTest.java)
- **Evidence class:** code+test
- **Gap/note:** This requirement writes down the behaviour the 1.0 format already has; no stored byte is new. The clauses are implemented and the tests above run in the default core lane, but none of them cites this requirement with `@Verifies`, so the status stays below `enforced` (CONV-402).

A global value dictionary belongs to one string column of one projection. Its records are in sub-trie 1
of the value page (FMT-274). It maps the distinct
values of that column to ids and back. It has a header, a value index (id to value) and a lookup
index (hash of the value to id).

1. Ids MUST be dense and start at 1. They follow the order in which the values were first given to the
   dictionary, which is that of the values themselves when a load sorts them first. An id
   MUST NOT change or be reused in a later revision, and two ids MUST NOT name the same value.
2. The value index MUST cover every id from 1 to the header's entry count, at every point where the
   header is readable, inside the writing transaction as well as in a published revision.
3. The lookup index MUST be complete or absent. A header that names a lookup index promises that it
   finds every value outside the ordered prefix. A dictionary whose lookup index does not yet cover
   all values MUST carry no lookup root.
4. A lookup in a dictionary without a lookup root, and without a complete ordered prefix, MUST answer
   "unknown". It MUST NOT answer "absent", because "absent" permits a second id for a stored value.
5. A dictionary that the live metadata of a projection names in a published revision MUST have a
   complete lookup index, unless its values are fully ordered. A load that has not finished publishes
   no live metadata, so an intermediate commit of a load MAY hold a dictionary without one.
6. A later revision MUST NOT change what an earlier revision answers, in either direction. Every
   record an earlier revision addresses keeps its key and its content; only the header is rewritten
   under its own key, and each revision reads its own version of it.

### FMT-308 — Write cost of the global value dictionary

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexBuilder.java):`StreamingGlobalDictionary`; [ProjectionIndexChangeListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexChangeListener.java):`MaintenanceGlobalDictionary`; [GlobalValueDictionaryHeldIndex.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionaryHeldIndex.java); [GlobalValueDictionaryProbeFront.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionaryProbeFront.java):`orderByHash`; [GlobalValueDictionaryRadix.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/GlobalValueDictionaryRadix.java):`appendLookup`
- **Verified by:** [GlobalValueDictionaryWriteWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/GlobalValueDictionaryWriteWorkBudgetTest.java); [GlobalValueDictionaryHeldIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHeldIndexTest.java); [GlobalValueDictionaryProbeFrontTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryProbeFrontTest.java); [ProjectionStreamingGlobalDictionaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionStreamingGlobalDictionaryTest.java); [GlobalValueDictionaryWriterBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryWriterBudgetTest.java)
- **Evidence class:** code+test (counted records and store bytes)
- **Gap/note:** A published node can only be copied, so the cost of a commit that adds few values is dominated by the copied path (clause 4). That is copy-on-write and not repeated work. A load writes its whole lookup index just before the commit. Measured on 2026-12-23 with 1,000,000 distinct values in heaps of 1,200 and 800 MB: the heap peak of the commit was 506 and 499 MiB, against 470 and 474 MiB when each flush wrote its part, and the resident set was 10 and 102 MB larger. The clauses are implemented and the tests above run in the default core lane, but none of them cites this requirement with `@Verifies`, so the status stays below `enforced` (CONV-402).

What a transaction leaves on disk for a dictionary MUST depend on the values it adds and MUST NOT
depend on how often the transaction flushed its log. This holds for a load and for the maintenance
of an existing projection.

The lookup index scatters values by their hash, so any few hundred new values touch most of its
large nodes. Writing it at each flush therefore copies the index at each flush. Changing an
unpublished node under its own key does not help either once a flush has written its page: the page
is then written again. So the entries are **held back** in memory and added in few, large passes.

Let a transaction add `n` values to a dictionary.

1. **Values** MUST be written in batches. A batch ends when it holds 16,384 values, when the next
   value would exceed the memory budget of the batch, or when the values are needed on disk: at the
   end of a load, and at each maintenance pass, whose rows are readable inside the transaction. A
   batch MUST rewrite at most one partly filled value block, one id bucket and the three nodes above
   it. A flush during a load that ends no batch MUST write no dictionary record.
2. **Lookup entries** MUST be added in passes: one pass at the end of the load or at the commit, and
   an earlier one only when the held entries reach their memory budget or when a query inside the
   transaction opens the projection, so that this query has a complete lookup index.
3. A pass MUST write every lookup bucket once. It works through the entries in hash order, in slices
   of at most 16,384 entries that never split a third-level node, unless that node alone receives
   more. It MUST write each third-level node once, and each second-level node and the root at most
   once per slice that changes it. For a new dictionary built in one pass, with no bucket above 128
   values, this bounds the lookup records by
   `n + min(n, 65,536) + min(n, 256) + 1 + 2 * (n / 8,192)`.
4. A pass over an existing index additionally copies each published node it changes, once, and
   nothing else.
5. **Memory.** The entries a load holds MUST be those its value-to-id map keeps in memory anyway,
   within the budget of that map; holding them MUST NOT keep a second copy. A maintenance
   transaction MUST hold at most 16 MiB per column before its first early pass. The budget doubles
   after each early pass, up to half of the column's dictionary budget, so that the number of times
   a node is copied grows with the logarithm of `n` and not with `n`, until that limit is reached.
   The planning memory of a pass MUST be bounded by its slice and by four bytes per held entry. The
   records a pass writes stay in the transaction's intent log until the commit writes them, like the
   records of any other write, so they are bounded by the number of held entries and with it by the
   budget above.
6. **Failure.** Held entries belong to their transaction. Rollback, an abandoned load and a crash
   discard them, and what they leave behind MUST satisfy FMT-307. A failed pass MUST make the
   transaction rollback-only.

### FMT-309 — A HOT index takes every value a leaf page can hold

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`splitLeafAndDischargeOverflow`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`leafSplitKeepsTrieCondition`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`subInsertKeepsTrieCondition`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`affectedKeysPartFromKeyAt`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`refreshHeightsAboveTouched`; [HOTIncrementalInsert.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java):`upperHalfPartial`; [HOTIncrementalInsert.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java):`dropCutAwayBranches`; [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java):`updateValue`
- **Verified by:** [HOTLargeValueInsertTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLargeValueInsertTest.java); [HOTLargeValuePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLargeValuePropertyTest.java); [HOTStraddlingLastChildTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStraddlingLastChildTest.java); [HOTUpperHalfTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUpperHalfTest.java); [HOTNodeCutPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTNodeCutPropertyTest.java); [HOTSmallValueInsertTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSmallValueInsertTest.java); [HOTSubInsertAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSubInsertAllocationTest.java); [HOTStoredNodeSpliceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredNodeSpliceTest.java); [HOTKeyInFrontOfUpperHalfTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTKeyInFrontOfUpperHalfTest.java)
- **Evidence class:** code+test
- **Gap/note:** Partial until a passing default-lane result is attributed to the tests (CONV-102). No stored byte changes its form. The bounded property test runs in the default lane; the search over 20 million operations which accompanied the change is recorded in its write-up and is not repeated in CI.

A leaf page has 65,536 bytes and stores two length fields of two bytes with each entry. A value of
at most 65,532 bytes therefore fits a page of its own, and is called *storable* here.

1. Inserting a storable value under a new key, and replacing the value of a stored key by a storable
   one, MUST succeed whatever else the index holds: whatever the sizes of the other values, and
   whatever the size of the value it replaces. The old and the new value of one key need not fit one
   page together.
2. A value which is not storable MUST be refused, and the index MUST then be as it was before.
3. After every such operation the index MUST satisfy FMT-301 to FMT-306 and hold exactly the keys and
   values of a sorted map to which the same operations were applied.
4. Neither a refusal of clause 1 nor a shape which breaks clause 3 may be answered by rebuilding the
   index or by skipping a check. A split which has no place in its parent MUST be discharged by
   splitting the smallest part of the path which has one.

Four rules follow for the writer. A published HOT keeps one key in a leaf, so it needs none of them;
a leaf page with many keys does.

- **Where a leaf split may go.** The keys of one leaf page can differ at a bit which is *more*
  significant than the most significant bit of the leaf's parent node. The bit of a node MUST be less
  significant than the bit of its parent (I11), so the split of such a leaf MUST NOT become a node
  below that parent. Nor may its bit become the parent's own most significant bit unless it is still
  less significant than the bit of the node above.
  This holds as well for an insert which starts below a node and does not
  see it: the node MUST be asked before anything is published.
- **What a new branch may stand beside.** A new key gets a leaf of its own on one side of a new bit,
  and the children it parts from go on the other side. When one of them holds a key on the side of the
  new key, a lookup of that key would go to the new leaf and miss it. The branch MUST NOT be
  published then, whether or not the node has to be split for it.
- **A one-bit names a branch.** A child's partial key MUST have a one at a bit only if a child in front
  of it, equal to it at all more significant bits of the node, has a zero there. Two operations have to
  see to it. A node which is cut between two children loses the branches whose zero-side lies in front
  of the cut; the rear part MUST NOT carry their bits, and its first partial key is zero (I4). A leaf
  which is split at a bit above the branches that lead to it leaves them to its lower half; the upper
  half MUST NOT carry their bits.
- **A half of several pages.** A half of a split leaf can be too large for one page and is then a
  subtree. The heights of all nodes above MUST count it (FMT-306).

### FMT-310 — Order labels of projection rows

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionStructuralOrderDirectory.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionStructuralOrderDirectory.java):`Spread`, `relabelCluster`; [ProjectionIndexChangeListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexChangeListener.java):`applyPendingMaintenance`; [ProjectionOrderLabelPatch.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionOrderLabelPatch.java):`apply`; [ProjectionIndexRowGroupCodec.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowGroupCodec.java):`encodeOrderLabels`; [ProjectionIndexRowGroupPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowGroupPage.java):`forRewrite`; [ProjectionIndexHOTStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexHOTStorage.java):`putOrderLabels`; [RowGroupDescriptor.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/RowGroupDescriptor.java):`withKeysSegment`
- **Verified by:** [ProjectionOrderLabelTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelTest.java); [ProjectionOrderLabelAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelAllocationTest.java); [ProjectionOrderLabelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelPropertyTest.java); [ProjectionOrderHistoryPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ProjectionOrderHistoryPropertyTest.java); [ProjectionOrderLabelWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelWorkBudgetTest.java); [ProjectionStructuralOrderAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionStructuralOrderAllocationTest.java); [ProjectionOrderLabelEncodingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelEncodingTest.java); [ProjectionOrderLabelPatchTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOrderLabelPatchTest.java)
- **Evidence class:** code+test (counted relabelled rows)
- **Gap/note:** One run of more than 2^30 - 2 new siblings between two labelled ones is refused.

A projection keeps its rows in document order without the document's DeweyIDs. It gives each record,
and each node on the way from the document root to a record (a **container**), a **local label**
among its siblings. A local label is a sequence of divisions: a leading 1, which counts as one, then
even ones, and an odd one at the end. The label of a row is the local labels from the root down to its
record. FMT-404 applies: this requirement changes which labels are chosen and not how one is stored.

1. **Order.** In every revision the rows of a projection MUST be in document order, no two rows MUST
   share a label, and the label stored with a row MUST be the one its record and containers have.
   A moved node whose local label equals either new neighbour's MUST get a new label. The two
   bounds used to mint a label MUST be in strictly increasing order when both are present.
   Maintenance MUST refuse equal or reversed bounds before writing into that interval.
2. **No limit on edits.** Maintenance MUST NOT fail, and MUST NOT publish another order, because of
   how many commits came before, how many records one commit or one transaction inserts, moves or
   deletes, or where among their siblings they are placed. This holds for records and for containers,
   as in `/orders/[]/lines/[]`, for inserts, moves and target-state imports, in JSON and XML.
   During a batched structural change or identity import, labels MUST remain stable until every
   removal and insertion batch has consumed its saved labels. Shortening MUST run only after all
   final rows are installed, so relabelled descendants always have persisted membership.
   For identity import the publication boundary is the importing commit. Its maintenance pass
   MUST finish pending shortening before the new revision becomes visible.
3. **Length.** At the end of a commit a local label that the transaction assigned MUST have at most 8
   divisions, including the tail of an append run that crosses a division boundary.
   `n` new siblings between two whose labels first differ in a division by at least
   `2 * (n + 1)` MUST get labels that end in that division.
4. **Cost.** Maintenance MUST NOT change the label of a row it neither inserted nor moved, unless a
   new local label exceeds 8 divisions. It then relabels one **cluster**: the siblings whose local
   labels start with the same `k` divisions, `2 <= k <= 7`, and which therefore have all been placed
   there since that prefix came into use. `k` is the largest value for which the cluster holds at
   most `32 * 8^(7-k)` rows (a container without rows counts as one), with no bound for `k = 2`. A
   row that a load labelled is never in a cluster of another row. While fewer than 1,048,576 rows were placed under
   one two-division prefix, a history relabels at most 48 rows for each row it places.
5. **Usual patterns.** Placing single records or batches one after the other before the first sibling,
   before one fixed sibling or after one fixed sibling MUST NOT relabel any row while fewer than
   100,000 siblings are placed there.
6. **Allocation.** Once storage has capacity, minting a run MUST need only the encoded slot per
   sibling. Assembling a stored row label MUST reuse scratch space for the path and local labels.
   An append sequence MUST need only its returned local IDs and their divisions. Insertion sorting
   MUST use the label bytes directly without allocating a wrapper per record. Returned labels own
   their bytes and divisions even after the next lookup. With the needed fences and key lanes
   cached, finding the last leaf whose first label is strictly below a bound MUST allocate no
   per-lookup storage and MUST NOT construct a splice position.
   Front-coded KEYS readers MUST reuse bounded scratch for prefix and suffix lengths. Hydration
   MUST transfer the reconstructed bytes and any correctly sized offsets to the result without
   copying. Results MUST remain independent of the input segment and every other decode. All length
   and order checks MUST apply even after reuse or a failed decode.
   The KEYS writer MUST measure each adjacent pair's shared prefix once and reuse the result
   in bounded scratch for mode selection, costing and emission. It MUST preserve the encoded
   bytes, including the choice on equal sizes, even across nested or concurrent encodes.
   A label copy MUST fill an exact fit. If space is short, it MUST return the negated byte
   count and leave the destination unchanged, for stored and synthesized labels alike.
   When rewriting a leaf with known labels, maintenance MUST reserve the label lane once for
   the rows that fit, including the temporary four-byte ordinal of the last row. It MUST NOT
   grow the buffer while copying those rows or reserve bytes for a following leaf. The same
   row and byte limits apply to splitting, regardless of the reserved capacity.
7. **Shortening in place.** When only labels change on ordinary sealed leaves, the writer MUST
   keep every key and exception bit at its existing ordinal. It MUST check exact membership, fence
   mirrors, label capacity and strict order within and between affected leaves and their neighbours
   before publishing any replacement. This pass MUST NOT search for insertion positions, sort,
   extract rows, allocate a label per row, modify membership, rewrite value columns or log value
   changes. If a replacement cannot fit, conflicts with the persisted order or needs an open tail
   folded, maintenance MUST use the general membership path. Corrupt input MUST still fail closed.
   On this fallback a pure shortening batch MUST reuse its set of identities and one shared
   all-columns mask. Membership tables with a known batch size MUST reserve that capacity up front.
   With a cached lookup, staging MUST reuse label scratch whenever it fits. Growing a
   leaf MUST copy at most a linear number of bytes, even when only the first label grows.
   A successful label-only pass MUST advance the maintenance epoch once and respect the
   telemetry setting. A publication failure MUST mark the writer for rollback and prevent
   further maintenance in the failed transaction.

### FMT-311 — What a HOT insert checks before its pages enter the transaction log

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`registerFreshSubtree`, `requireUntouchedChildrenKept`, `madeNodesMalformed`, `changedChildrenOutOfPlace`, `keptPartialKeysDefect`, `keptChildOutOfPlace`, `outerKeyMisled`, `validatePublishedStructuralPath`, `validatePublishedStructuralScopeBounded`, `ensurePathChildrenLoaded`, `setExhaustiveStructuralChecks`; [HOTIncrementalInsert.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java):`heightOfTallest`
- **Verified by:** [HOTInsertConservationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInsertConservationTest.java); [HOTKeptChildComparisonTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTKeptChildComparisonTest.java) (clause 1.4: which untouched child is read, by count, and what a refusal names); [HOTInsertDamagedPartTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInsertDamagedPartTest.java) (clauses 1, 2 and 4 as one table of damaged parts: the check which refuses each and its words); [HOTInsertCheckBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInsertCheckBoundsTest.java) (which stored pages an insert reads, how deep the checks follow a part, and what they leave behind); [HOTInsertComparisonAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInsertComparisonAllocationBudgetTest.java) (clause 6, an exact-zero budget of CONV-306 in a JVM of its own); [HOTExhaustiveStructuralChecksTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTExhaustiveStructuralChecksTest.java); [TemporalAggregatePublicationWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/TemporalAggregatePublicationWorkBudgetTest.java); [HOTLoneHalfFoldPublicationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLoneHalfFoldPublicationTest.java); [HOTStructuralPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStructuralPropertyTest.java)
- **Evidence class:** code+test (counted page reads)
- **Gap/note:** Partial until a passing default-lane result is attributed to the tests (CONV-102). No stored byte changes its form. An untouched child is judged by its partial key as it was and by its place among the other children, and where those do not decide by the keys at its two edges; no check, the exhaustive one of clause 5 included, reads every key below a child. The height of the tree itself grows with a history of ascending keys (clause 3 bounds the pages by it, and does not bound it).

A *structural* insert is one that makes a node: a split of a leaf or of a node, a new branch, a
rebuilt part. It replaces a part of the tree by pages it made, and hangs children it never read below
them. A child is *changed* when the insert made it or the transaction log holds it, and *untouched*
when its reference names a stored page only. The checks of an insert were once made on every child of
every node of the route, each read from the store; a commit of one record then read the more pages
the more leaves the index had, although it changed one of them.

1. **Before the pages enter the log.** Before the pages that a structural insert made enter the
   transaction log, the writer MUST have shown, on pages in memory:
   1. every node it made has 2 to 32 children, partial keys which ascend strictly and the smallest of
      which is zero, and a most significant bit above that of every changed child node;
   2. every changed child of such a node lies, by its keys, behind the last key of the child in front
      of it and before the first key of the child behind it, and the node leads each of the keys read
      for that to the child which holds it. Of an untouched neighbour exactly the leaf at that edge
      is read, by one descent; two untouched children side by side are not read. A child without a
      key says nothing by itself, and the child on its other side counts in its place. An edge between
      two changed children is judged once;
   3. the reference a handler publishes is one of the route and holds the page the handler made, and
      every untouched child of the part which the insert replaced is in the new part exactly once,
      under the same reference (page key, log key with the generation of the log, and checksum), and in
      the same order. The keys of the log begin at zero again in each generation, so that a log key
      alone names no page; and a reference names the page it named before when that page has been
      written since and the other reference knows its place already. What counts is the place in the
      log a reference was forwarded to: two references that a snapshot pinned to one slot name one
      page, and a number that the log gives again after a rollback names another. A child of the
      old part which is not there MUST have been taken over: if it is a node, its children are judged
      in its place; if it is a leaf, its first and its last key MUST be readable in the new part on
      pages in memory. An insert which did not read a page cannot have taken it over; that page is
      read once, for the refusal. A page the handler put into the old node itself is none it has to
      keep, and a child which resolves to no page is refused;
   4. an untouched child stands where its keys lead. Two things show that on pages in memory. Each
      one of its partial key has its branch in the node (a child in front, equal at all more
      significant bits of the node, with a zero there), or was a one of that child before, at the same
      key bit: a stored node may hold a one whose zero side an earlier cut took away, and it stays
      true of the keys below the child. And two untouched children which stood in one node and stand
      in one node again are told apart by the same key bit as before: which bit parts two ranges of
      keys is a matter of the keys alone. A child for which the two do not hold is read: the last key
      in front of it, its own first and last key and the first key behind it MUST be in order, and
      the node MUST lead each of them to the child which holds it. No child stands in front of the
      first child of a node and none behind the last: the first key of the one and the last key of
      the other are judged all the same. That key is in the leaf which the edge beside it read if the
      child is a leaf, and one more descent away if it is a node. No insert is refused for a partial
      key alone. An untouched child node below a new parent whose most significant bit is less
      significant than that of its old parent is read, and its own most significant bit MUST be
      below the parent's.
2. **After the pages entered the log.** The writer walks the route of the key once more: every node
   on it MUST satisfy clause 1.1, and after a put that made a node the leaf at its end MUST hold
   the key. The part the insert made is then judged by the rules of a stored trie (FMT-309), one of
   which no check before it asks: a node leads every key of a leaf, not its first and last alone, to
   that leaf. The walk and the check of the replaced part after it MUST NOT read a page from the store
   which is neither on the route nor in memory.
3. **Cost.** The pages which an insert reads from the store for these checks and for the heights of
   the nodes it makes MUST be bounded by the height of the tree and by the pages the insert made, and
   MUST NOT grow with the number of children of the nodes on the route or with the number of earlier
   commits. A node of height 1 holds leaves only (FMT-306), so neither its split nor a fold into it
   reads a child; a fold into a taller node needs the pages of what is folded in and no other. Two
   things read more and are not part of this bound: the split of a full node whose children are
   nodes reads those children, for their most significant bits and their heights; and the handlers
   which rebuild a part of the tree between two keys read the pages of that part.
4. **A violation** of clause 1 or 2 MUST fail the put and mark the transaction for rollback. Nothing
   is repaired and no check is skipped for it (FMT-309, clause 4). The refusal of a child which does
   not stand where its keys lead (clause 1.4) MUST name the slot of that child, the partial keys, the
   discriminative bits and the height of its node, and the same of the node it stood in before if
   it stood in one. No check follows a part deeper than a route goes, which is 64 nodes: a part
   made more than 65 nodes deep MUST be refused before the log, a route of more than 64 nodes by the
   walk of clause 2, and a child of the replaced part is followed through 65 nodes and refused
   below them.
5. **The exhaustive check.** With the switch `hot.validate.structural.exhaustive` the writer
   additionally judges every child of every node on the route and every page of the replaced part, as
   it did before this requirement, reading what it needs. The property, stress and crash tests of the
   HOT index MUST run with it, and a test MUST prove that they do.
6. **Allocation.** A put which makes no node MUST NOT allocate for these checks. A put which makes
   one uses scratch space of the writer which does not grow with the index, and which holds no page
   and no reference once the put has ended, whether it was taken, refused or failed.

### FMT-312 — Column flags, row keys and labels of an XML projection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionIndexRowExtractor.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowExtractor.java); [RowGroupDescriptor.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/RowGroupDescriptor.java)
- **Verified by:** [XmlProjectionFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlProjectionFormatTest.java); [XmlNumberTextTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlNumberTextTest.java); [ProjectionIndexXmlRowsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIndexXmlRowsTest.java)
- **Evidence class:** code+test
- **Gap/note:** No XML query reads the flags yet.

An XML projection is stored in the same bytes as a JSON projection: the same definition record,
metadata, row groups, column kinds, order labels and dictionaries. The database type in
the index definition tells them apart. The flags of a column in a row group mean for XML:

| Flag | Column | Set when, in this row group |
|---|---|---|
| `0x01` | every kind | some present cell has no value (TXN-916, items 3 and 4) |
| `0x02` | long, double | some cell has a value whose text is not the plain form of the number |
| `0x04` | double | every cell with a value was cast to `xs:double`; always set for XML when no other source contributes |
| `0x01` | dateTime | also when some cell has an instant whose text ends in `Z`, as for JSON |
| `0x04` | dateTime | every cell is a canonical text that ends in `Z`, as for JSON |

The instant of a dateTime column does not say whether its text ended in `Z`. So such a text sets `0x01`, and
together with `0x04` it means: the instants are right, the texts are in the document.

The plain form of a number is `-?(0|[1-9][0-9]*)(\.[0-9]*[1-9])?`, with at most 15 significant digits
in a double column, and not `-0`. The number and this flag together give back the text. For a long
column a cell with a value is integral, so `0x02` never means a truncated number as it does for JSON.
A writer MAY set `0x01` or `0x02` in a row group where no cell needs it any more; it MUST NOT
leave one clear that a cell needs.

The index definition is the authority on the names in the paths: it stores the namespace URI, the prefix
and the local name of each step. The path texts in the projection's metadata carry the prefix alone and
MUST NOT be used to decide whether two XML paths are the same.

The record key of a row is the node key of the record's element. It identifies the row as long as the element
exists, whatever is changed in, around or about it, and it says nothing about the order of the rows.

The label of a record inside another record begins with the label of the outer record
([FMT-310](#fmt-310--order-labels-of-projection-rows)); the shorter label sorts first, which is document
order.

### FMT-401 — 1.0 format baseline

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceFormatCompatibility.java](../bundles/sirix-core/src/main/java/io/sirix/io/ResourceFormatCompatibility.java); [Superblock.java](../bundles/sirix-core/src/main/java/io/sirix/io/Superblock.java):`validate`; [BinaryEncodingVersion.java](../bundles/sirix-core/src/main/java/io/sirix/BinaryEncodingVersion.java):`fromByte`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireWritable`
- **Verified by:** [FormatVersionBaselineTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatVersionBaselineTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java); [StorageTypeTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/StorageTypeTest.java); [InterruptedFirstCommitProofTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/InterruptedFirstCommitProofTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java); [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java) **Planned:** FormatBaselineConformance: mandatory later-reader compatibility with the frozen 1.0 corpus.
- **Evidence class:** code+test (targeted ordinary-open and repair/recovery regressions on both persistent backends; full discovery and CI evidence remain incomplete)
- **Gap/note:** Shared read-only discovery validates both file identities, the uber page, the latest committed-root envelope and live root envelopes within the bounded tail-log window, including checksum-valid historical records. Before empty-bootstrap truncation, with or without revision-zero beacons, it checks the surviving framed prefix, including any readable version in an incomplete frame; malformed or incomplete first-commit tails remain recoverable when no foreign version is readable. The unreadable-settings fallback checks any readable top-level `binaryEncoding` by name, independently of settings field order. Resource-bound proofs carry these checks through storage initialization, orphan-spill cleanup, derived rebuilding and bootstrap recovery; direct reader healing and writer truncation validate the exact descriptors they will modify before writing. An empty revisions file may use the validated data-file identity and compatible tail-log roots; a present revisions header must validate against that identity. Explicit truncate checks its target envelope and the bounded root window ending at the prospective frontier before publishing either downgraded beacon or changing the session revision. Zero-UUID/zero-stride acceptance is removed. Discovery of foreign envelopes outside the latest root and the bounded salvage subset remains incomplete: a complete envelope scan before destructive repair (including a foreign revision-1 envelope below a compatible latest root and outside the bounded window) belongs to task `sirix-repair-format-gate`, which cannot close. The framed-prefix check does not discover envelopes beyond a malformed frame or an unwritten gap. The immutable 1.0 corpus of FMT-208 is also absent, so the later-reader clause has no evidence.

Bounded discovery MUST classify directory records and salvaged tail-log records through `IOStorage.decodeRevisionRecord`. Only a checksum-valid record carrying both prune markers is a tombstone; a positive root offset with a hash equal to the prune tag remains live and its envelope MUST be checked, including at the latest revision.

Compatibility reads MUST make progress: an EOF or zero-byte read while bytes remain to be checked reports incomplete input rather than retrying or treating unread bytes as compatible. This applies to file headers, frame lengths and envelope payloads. Bootstrap recovery still follows the incomplete-frame table below.

Resource-bound proofs accept filesystem aliases of the verified resource, while refusing a different resource. Storage-provider dispatch MUST enforce this ownership and readable-feature contract before invoking an external provider. A failed resource-session completion MUST release newly acquired ownership, preserve existing ownership, and propagate the refusal with any cleanup failure suppressed on it; retrying the open MUST repeat the refusal. Repair acceptance covered here: the mapped tests combine unreadable derived settings, orphan spills, commit markers, torn revision records and missing bootstrap pointers with foreign versions discoverable through the checks above, on both persistent backends, and assert whole-resource byte preservation. With feature-free revision-zero beacons or no beacons, missing directory records and tail-log copies plus an incomplete framed tail follow this shared prefix-boundary rule:

| Envelope header bytes carrying the version | Version value | Outcome for an incomplete first-commit frame |
|---|---|---|
| Present and readable | Not 1.0's | REFUSE, files unchanged |
| Present and readable | 1.0's | RECOVERABLE |
| Not present, or unreadable | n/a | RECOVERABLE |

The available envelope header MUST be inspected even when the advertised body is incomplete; frame completeness alone MUST NOT decide recoverability. Recoverable means the compatibility gate permits the existing empty-bootstrap proof to authorize recovery, not that an incomplete committed root is valid. No scan proceeds beyond the malformed frame. Envelopes outside that frame remain the deferred FMT-401 gap owned by task `sirix-repair-format-gate` (maintainer decision A, 2026-11-22). Discovery uses read-only descriptors without healing records; destructive recovery requires a resource-bound proof. This evidence does not establish discovery of every surviving envelope before destructive repair; FMT-401 remains partial.

When ordinary settings deserialization fails, every top-level `binaryEncoding` member of any JSON type counts as present. Only the exact string `"V0"` is compatible. Numbers, objects, arrays, booleans, null and every other string MUST cause an unsupported-format-version refusal before a compatibility proof can authorize rebuilding, deletion or another mutation. The fallback MUST apply the same version-value validation as ordinary parsing, regardless of field order; a missing or unreadable value provides no compatible version by itself.

The 1.0 format MUST be the only on-disk format this engine reads or writes. A store's format version is its superblock layout version (FMT-102), its page-envelope binary encoding version (FMT-201) and its persisted `binaryEncoding` settings member (CONF-102). A store carrying any other format version MUST be rejected before any mutation, with a plain error naming the unsupported format version found. The engine MUST NOT detect, name or special-case any pre-1.0 development format, MUST NOT reinterpret bytes written by another format version, and MUST NOT provide a compatibility, upgrade or in-place conversion path for one. Moving data between stores is export and import under FMT-402. Every later release MUST read the immutable 1.0 corpus under FMT-208. Existing IDs, reserved fields and required features MUST NOT be silently reinterpreted.

### FMT-402 — History-preserving export and import

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HistoryExport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryExport.java); [HistoryImport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryImport.java); [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`setCommitTimestamp`, `ensureCommitTimestampMicros`
- **Verified by:** the tests of [FMT-701](#fmt-701--exported-form-of-a-history) to [FMT-705](#fmt-705--export-and-import-on-the-command-line); [HistoryPreservingExportImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/HistoryPreservingExportImportTest.java):`everyRevisionRoundTripsWithContentAuthorMessageAndTimestamp`, `exportLeavesTheSourceStoreUnchanged` (known content, authors, messages, revision order, already-increasing timestamps and unchanged source files); [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java):`twoCommitsInsideOneMillisecondKeepDistinctOrderedTimestamps`, `suppliedInstantRoundTripsAcrossColdReopen` (microsecond persistence), `aTieAndABackwardsClockStepAreAdjustedToOneMicrosecondAfterThePredecessor` (commit adjustment, not a history-import round trip); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java). **Planned:** XML source histories; source histories with equal and regressing timestamps, cascaded adjustments and queries of the original metadata.
- **Evidence class:** code+test (local execution)
- **Gap/note:** Implemented for JSON resources by FMT-701 to FMT-705. Open: XML resources, which an export refuses, and the adjustment of tied or regressing source timestamps with the original kept as metadata. The adjustment needs a persisted field that the 1.0 format does not have (VER-205), and no 1.0 store can hold such timestamps (VER-204, TXN-310), so an import refuses a stream that does instead of adjusting it silently. A first timestamp at or before the creation of the copy is preserved: revision 0 is imported with the source's own timestamp.

Export MUST write every revision of a 1.0 resource with its committed content, commit timestamps, authors and messages. Import MUST load them into a newly created 1.0 store in source revision order without dropping revisions. The first imported timestamp MUST retain its source value. For each later revision, if its source timestamp is greater than the preceding imported effective timestamp, import MUST preserve it unchanged; if it would tie or go backwards, import MUST set its effective commit timestamp to the preceding imported timestamp plus 1 microsecond. For every adjusted revision, its original timestamp MUST be preserved as queryable revision metadata. Only necessary timestamp adjustments are permitted; content, authors, messages and revision order MUST be preserved. Open-by-time MUST use the effective strictly increasing timestamps, not the original metadata values (VER-204). The source resource MUST remain unchanged. Unavailable history MUST be reported rather than claiming a complete export or import. The exported form is FMT-701, what an export covers is FMT-702, what an import guarantees is FMT-703, and what of a resource it carries, rebuilds or leaves out is FMT-704.

### FMT-403 — Compatibility after 1.0

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireReadable`, `requireWritable`, `requireToolCompatible`; [UberPageFormat.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPageFormat.java):`read`; [PageExtensions.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageExtensions.java):`readOrRefuse`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [FormatReservations.java](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java); [ResourceFormatCompatibility.java](../bundles/sirix-core/src/main/java/io/sirix/io/ResourceFormatCompatibility.java)
- **Verified by:** [FormatCompatibilityFixtureTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatCompatibilityFixtureTest.java): one fixture for each rule of the table below, on a store checked in as bytes ([compat-1-0-store.zip](../bundles/sirix-core/src/test/resources/format/compat-1-0-store.zip), described by [compat-1-0-store.txt](../bundles/sirix-core/src/test/resources/format/compat-1-0-store.txt)) with beacons and settings written by hand from FMT-107, FMT-205 and CONF-102; [FormatReservationsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/FormatReservationsPropertyTest.java) (an unknown bit is refused in its class for every value of the three words); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java):`everyUnknownBitFollowsTheAccessMatrix`; [PageEnvelopeContractTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageEnvelopeContractTest.java) (the skip and refuse rules of the envelope for every page kind); [ResourceSettingsExtensionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsExtensionsTest.java). **Planned:** the released 1.0 reader run in CI against stores written by the current head with each later feature switched on; the frozen corpus of FMT-208.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** This requirement adds no mechanism. It states, in one place, what the mechanisms of FMT-203, FMT-204, FMT-205, FMT-401 and CONF-102 promise together, and makes each rule executable. The older-store fixture is a store written by this code base before the release; until the 1.0 release it changes only together with a deliberate format change, like the golden pins, and from the release on it is immutable and the frozen corpus of FMT-208 takes over its role. The second half of the contract cannot be executed before a later release exists: no fixture can show today that a later writer keeps these rules, only that the 1.0 reader does what they rely on.

*1.0 reader* and *1.0 writer* mean the engine of any 1.0.x release. A *later release* is any
release after 1.0 that still has format version 1.0 (FMT-401). A *known* bit, identifier or entry
is one the 1.0 format assigns; a reserved one (FMT-220 to FMT-225) is not known.

**What a later release promises.** A later release MUST read and write every store that a 1.0
writer produced, with no conversion step, and MUST leave the bytes of its committed revisions
unchanged (FMT-401, FMT-208). It MUST NOT give an assigned, reserved or retired value another
meaning (FMT-224, FMT-225). It MUST NOT write a value that a 1.0 reader refuses, and MUST NOT set a
feature bit, before the store first uses the feature that needs it. A store that uses no feature
beyond 1.0 therefore stays readable and writable by a 1.0 engine after a later release has written
to it. A feature bit MUST be published by the commit that first writes the feature, atomically with
that commit (FMT-205), and MUST NOT be cleared afterwards.

**Which change needs which feature-word class.** A later release that changes what a store holds
MUST classify the change by what a 1.0 engine does with it:

| The change | What a 1.0 engine would do without a bit | Needs |
|---|---|---|
| data that a 1.0 reader skips and a 1.0 writer may drop on rewrite: an optional page-extension entry, a member of the settings `extensions` object | read correctly; lose nothing that matters | no bit |
| data that readers and writers can ignore but a maintenance tool has to preserve or check | backup, restore and other tools would copy or drop it unaware | a `compat` bit |
| data that a 1.0 reader reads past correctly but a 1.0 writer would drop, leave stale or contradict | later writes would damage it | a `readOnlyCompat` bit |
| anything a 1.0 reader refuses or would misread: a new page kind, record kind, index type, reference slot of a revision root page (FMT-227), hash form, codec ID, page flag, required page-extension entry, settings member outside `extensions`, or a new version or encoding of a persisted structure (FMT-404) | fail at whichever page holds it, or misread it | an `incompat` bit |
| the superblock, the beacon and tail-log geometry, the revision-record layout, the page frame prefix, a reserved header field (FMT-226) | refuse the file | a new layout version (FMT-102); a 1.0 reader refuses it as an unsupported format version (FMT-401) |

A value whose use needs an `incompat` bit MUST NOT appear in a store whose `incompat` word lacks
that bit; a 1.0 reader that meets one there treats it as it treats any value it does not know. A
bit is allocated once, to one feature, in bits 0 to 23 by the core and in bits 24 to 31 by an
extension (FMT-226).

**What a 1.0 reader and writer do.** The fixture of each row is named in *Verified by*.

| Store | A 1.0 reader and writer MUST |
|---|---|
| written by 1.0, opened by 1.0 or by a later release | read every revision, verify checksums as configured, accept further commits, and leave the bytes of earlier revisions unchanged |
| written by a later release, no feature bit a 1.0 engine does not know | accept it exactly as a 1.0 store: skip an optional page-extension entry it does not know and the settings `extensions` object, read every revision and accept further commits; a page it rewrites loses the skipped entries (FMT-203) |
| written by a later release, an unknown `compat` bit | read and write as above; refuse every maintenance tool, changing no byte |
| written by a later release, an unknown `readOnlyCompat` bit | read every revision; refuse every write, including revert, truncate and index creation, and do no healing or cleanup; refuse every maintenance tool; change no byte |
| written by a later release, an unknown `incompat` bit | refuse every access when the resource is opened, changing no byte |

A refusal for a feature bit MUST name the word and the bits and MUST ask for an upgrade; for a
reserved bit it MUST also say what the bit is reserved for (FMT-222, FMT-225). Besides unknown
feature bits a 1.0 reader MUST refuse, where it reads them: a format version other than 1.0's
(FMT-401); a page kind, record kind or index type it does not know (FMT-201); a reference slot it does not
know (FMT-227); a page flag outside
the mask of its page kind and a required page-extension entry it does not know (FMT-203); a hash
form other than those of FMT-228 and FMT-249 (0, 3 and 4) and a malformed reference (FMT-207); a codec ID it does not decode
(FMT-220); a settings member it does not know outside `extensions` (CONF-102); bytes behind the
body of a page kind that is read whole; a nonzero reserved header field (FMT-226); and a version or
encoding of a persisted structure that no 1.0 writer emits (FMT-404). There is no downgrade path:
a store that carries a feature a 1.0 engine does not know stays refused or read-only for it, and
the engine MUST NOT offer to remove the feature.

**Acceptance criteria.** Check in a store written by this code base with several revisions and at
least one index. On it, with nothing changed, require every revision to read with checksum
verification, a further commit to succeed and the page bytes of the earlier revisions to stay
unchanged. Replace its beacons by images written by hand that carry an optional entry the reader
does not know, add an `extensions` object to its settings, and require the same. Replace its
beacons by images that carry one unknown bit in each word in turn, and require the row of the
table for that word, with the data and revisions files byte-identical after every refusal.

### FMT-404 — One form of every persisted structure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`VALUE_DICTIONARY_HEADER`; [ValueDictionaryHeaderNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/ValueDictionaryHeaderNode.java):`RANK_TRAILER_BYTES`; [PathStats.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathStats.java):`readFrom`; [NumberRegion.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/NumberRegion.java):`Header.parseInto`; [ProjectionSortedDirectory.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionSortedDirectory.java); [ProjectionSortedLeafBounds.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionSortedLeafBounds.java)
- **Verified by:** [SingleFormConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/SingleFormConformanceTest.java) and [PathStatsSingleFormConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathStatsSingleFormConformanceTest.java) (each removed form is refused, each form a 1.0 writer emits still reads); [ValueDictionaryHeaderLayoutTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/ValueDictionaryHeaderLayoutTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`pathStatsRecordBytesArePinned`, `emittedVersionIdentityIsPinned`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-19: exactly one on-disk format for 1.0, no old databases, no migration code. An inventory of the readers of persisted bytes found three that still decoded a form no writer emits; they are removed with this requirement and listed below. The sorted projection view already reads one directory version and one bounds version and refuses every other. Not changed here, each needing its own decision: the read defaults of settings members that the writer always writes, the lenient `hashFunction` spelling and the optional `databaseId` (all CONF-102 and CONF-103); attributes of a persisted index definition that are read with a default although the writer always writes them; three record kinds that only a decoder constructs (IDs 38, 40 and 44) and the stale-reason codes of the projection metadata that no writer emits; and structures whose reader declines an unknown version without an error (the value-dictionary header, flag-summary and Bloom chunks, three record-page regions). Forms that a 1.0 writer emits only under a process property, such as the LZ4 body codec, the chunked record-page body and the column-major projection layout, are forms of the 1.0 format and stay readable.

A *form* of a persisted structure is one value of a version, layout, encoding or codec
discriminator it carries, or one length of a field whose length selects a layout. A form belongs to
the 1.0 format exactly when a 1.0 writer can emit it, under some persisted setting, some data or
some process property.

A 1.0 reader MUST NOT decode a form that does not belong to the 1.0 format. Where it meets one it
MUST refuse the structure, or decline it where the structure's own requirement defines a decline
for a version it does not know, and it MUST NOT convert, upgrade or reinterpret it. A reader MUST
NOT accept the absence of a field that every 1.0 writer writes. The engine MUST NOT contain a
reader, a flag or a conversion for a form that was replaced before 1.0 (FMT-401).

The forms removed with this requirement:

| Structure | Removed form | A 1.0 reader now |
|---|---|---|
| value-dictionary header record (record kind 39) | a 12-byte trailer without the rank-table key | refuses every trailer length other than 0 and 20 |
| path-statistics trailer of a path-summary record | a record that ends before the page-key bitmap length | refuses the truncated record |
| number region of a record page | encodings 0 and 1, without per-tag bounds | refuses them as it refuses any encoding it does not know |
| HOT leaf page (kind 12) | a u16 slot directory with length-prefixed slots (flag `0x04`) | refuses the flag as unassigned |
| HOT leaf page (kind 12) | a body-mode byte (flag `0x08`): one-byte lengths, frame-of-reference postings with tag `01` | refuses the flag as unassigned |
| change-log flags | two slots per exceptional record, keys of 13 bytes | never looks these keys up; the header of format 4 is refused first |
| change-log header and slab | format 4, entries as rows | refuses every format other than 5 |
| group keys of temporal aggregates and of the change log | item codes 1, 2 and 3 with eight-byte integers and four-byte string lengths; change-log slab format 4 | refuses the codes (FMT-603) and the slab format |
| leaf page of the record-to-revisions index | a record page (page kind 1) with index type 3 (replaced by FMT-241) | refuses the page |
| overflow references of a record or node-history page | hash form 1: eight-byte XXH3-64 (replaced by form 4, FMT-249) | refuses the form and names the replacement |
| reference block of a parent page | hash form 1: the checksum of every older fragment beside its key (replaced by form 3, FMT-228) | refuses the form and names the replacement |
| page stored as a fragment with older ones | no checksums of the older fragments behind the envelope (FMT-249) | refuses the page where a reference with older fragments leads to it |
| temporal aggregate slots | format 5: parts with the `TAP1` and `TAD1` magic, heads and part keys with eight-byte numbers | refuses the header slot, and each such part and head by itself (FMT-602, FMT-604) |

**Acceptance criteria.** For each row write, by hand, an image in the removed form and require a
refusal; write the image a 1.0 writer emits for the same content and require that it reads back.

### FMT-405 — Inventory of the frozen corpus

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FMT-corpus-inventory.md](FMT-corpus-inventory.md); [CorpusInventory.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusInventory.java); [DeclaredForms.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/DeclaredForms.java); [StoredForms.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/StoredForms.java)
- **Verified by:** [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java):`everyDeclaredFormHasARowAndEveryRowIsDeclared`, `everyMemberHoldsWhatTheInventorySays`, `anUnlistedFormIsReported`; [CorpusInventoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusInventoryTest.java) (each kind of contradiction is reported)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Three rows are open and block the freeze, four are left out; the inventory gives the reasons. The identifiers of the page-body, region, chunk and overflow codecs, of the projection slot layouts and of the forms the inventory names with a colon are literals in the code, not constants. A new one is found only when a store holds it, not when the code declares it. A form listed as part of another one is not looked for separately.

The [inventory](FMT-corpus-inventory.md) MUST list every form (FMT-404) of every page kind, every
record kind in each form of a document page that can hold it (FMT-265), every value class of a row (FMT-263), index kind and index key type, every versioning type with the restore windows 1, 2, 3
and 8, every resource setting with each value of a boolean one, and these extremes: a resource
without a commit, an empty document and an emptied one, a full record page and a full inner page, a
record and a key too large for their page, a deleted record, more revisions than the ring of a
beacon holds, a revert, a truncate and valid times. For each it MUST name a member of the corpus that holds it,
or say why none does.

The check MUST read the identifiers from the compiled code: every constant of an enum and every
integral constant whose name marks it as an identifier, in the packages that read or write
persisted bytes. It MUST fail when one of them has no row, when a row names a constant the code no
longer has, when a member does not hold a form a row says it holds, when a member holds a form
that has no row or whose row says no store holds it, and when no row needs a member.

**Acceptance criteria.** Add a constant to an enum or a page kind to the code: the check names it.
Remove a row: the check names the form and, when a member holds it, that member. Name a member that does not hold
the form: the check names both.

### FMT-406 — Reproducible corpus generator

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CorpusGenerator.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusGenerator.java); [CorpusMembers.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusMembers.java); [CorpusProfile.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusProfile.java); [CorpusVariation.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusVariation.java); [CorpusFiles.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusFiles.java):`digest`
- **Verified by:** [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java):`twoRunsWriteTheSameFiles`; [format-corpus.yml](../.github/workflows/format-corpus.yml) (the same digests on Linux x86 and ARM, macOS and Windows)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The four platforms wrote the same files on 2026-12-25. The comparison between them runs weekly and on request, not for each pull request. The scripts state what a user does and no byte of the format, so a format change before the freeze changes the stores and not the generator.

The generator MUST write every member through the public write interface, from a script with a fixed
seed, fixed identities and commit times that count up from 2026-01-01T00:00:00Z. Two runs MUST
write the same files on Linux, macOS and Windows and on x86 and ARM, except for the differences in this
table:

| What may differ | Where | Why |
|---|---|---|
| the incarnation id | `ressetting.obj` and the change files | drawn from the random source of the system (FMT-209) |
| the identity of the hidden resource of a temporal aggregate | its `ressetting.obj` | drawn when the engine creates it |
| the order of the paths of one index definition | `indexes/*.xml` | the engine keeps them as a set |
| the checksum of a settings file and of an index catalogue (CONF-114) | `dbsetting.obj`, `ressetting.obj`, `indexes/*.xml` | it covers what the rows above let differ; the comparison checks it and leaves it out |
| the pages and revision records | members with random page salt, the time of the machine, a vector index, a change log, encryption, or LZ4 or Deflate of the platform | each is that member's subject, or no interface fixes it |

No file of a store names the place of the store, so a member is read wherever it is unpacked.

A member whose pages may differ MUST say so in the generator with its reason. What a member answers
to a reader MUST NOT differ, except for the commit times of a member that uses the time of the
machine.

### FMT-407 — Answers of the frozen corpus

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CorpusReader.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusReader.java); [ExpectedContents.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/ExpectedContents.java)
- **Verified by:** [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java):`everyAnswerIsTheRecordedOne`, `aReaderThatDiffersIsReported`, `everyEncodingGivesTheSameAnswers`; [ExpectedContentsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/ExpectedContentsPropertyTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Before the freeze the recorded answers are those of the process that wrote the store, and the reader is another process with the default process properties. For vectors, for XML indexes and for the ids inside a segment dictionary the recorded answer is the only oracle; contents and every other index are also compared with the model.

Beside each store the generator MUST record what its script put into every revision, kept by a model that
never reads the store, and what the writer answered after closing and reopening it. A reader MUST
give the same answers for every member and every revision: the content; author, time and message of the
commit; key, kind, path, hash, counts and Dewey ID of every node, as far as the resource stores
them; every path of the path summary with its count; every entry of every PATH, NAME and CAS index
in the order of the keys; the records valid at an instant; every row of every projection; the
nearest neighbours of a vector; the groups of a temporal aggregate; the revisions that changed a
record; and the changes of each revision. The number of entries of each index MUST also equal the number the
model expects. Reading MUST NOT change a page of the store.

An answer MUST be stated in logical values and not in stored bytes, so that a later release
gives the same line however it stores new data.

Vector definitions are not catalogued by a store; the corpus reader must know the caller-owned definitions.
Inner-product search is approximate; its corpus answers record the stable live-candidate count, while tests compare each returned distance with all forty input points.
Vector corpus histories must supply all three distance definitions and answer all
sampled queries after reopening. At each sampled aggregate instant the reader must compare the
complete active group set with the document model, including count, sum and maximum; missing
groups are errors even when the index returns no callbacks.

### FMT-408 — The freeze and the frozen files

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CorpusFreeze.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusFreeze.java); [CorpusFiles.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusFiles.java); [frozen_corpus.py](../.github/scripts/frozen_corpus.py); [build.gradle](../bundles/sirix-core/build.gradle):`freezeFormatCorpus`
- **Verified by:** [CorpusFreezeTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusFreezeTest.java); [test_frozen_corpus.py](../.github/scripts/tests/test_frozen_corpus.py); [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java):`everyFrozenFileIsUnchanged`; the CI job *Frozen format corpus*
- **Evidence class:** code+test (local execution)
- **Gap/note:** The freeze has not happened, so the job guards an empty set today. The guard compares with the base of a pull request; a push to `main` without one is covered only by the digests in `SHA256SUMS`.

One command, run once by the maintainer when the format is final, MUST write the corpus:
`./gradlew :sirix-core:freezeFormatCorpus -Prelease=1.0`. It MUST generate every member that no
earlier release froze, check it against the inventory and read it back as FMT-407 says, and then
write one archive a member and `SHA256SUMS` to
`bundles/sirix-core/src/test/resources/format/corpus/<release>/`. It MUST refuse, and leave no file
behind, when that directory exists, when a row of the inventory is open, when a check fails or when the archives
exceed 8 MiB. No archive may hold a path of the machine it was written on.

From then on a file of that directory MUST NOT change. CI MUST refuse a pull request that adds,
changes, renames or removes a file below a release directory that exists on its base. A later
release that adds a form freezes a directory of its own with the members that hold it; the older
directories stay.

The guard's `check` command MUST take the base commit only from the environment variable
`BASE_SHA`; there is no `--base-sha` option. Directly before Git runs, it MUST validate that value
in one place with `re.fullmatch` as exactly 40 lower-case hexadecimal digits and pass only the
validated match to Git. A missing, empty or invalid value MUST end the check with a clear error
and a nonzero exit code before starting any process, never with a pass. Branch names, abbreviated
IDs, leading dashes, trailing newlines and upper-case digits are not accepted. The pull-request
job sets `BASE_SHA` to `github.event.pull_request.base.sha`; push events skip this job.

### FMT-501 — Descendant-count field of container records

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeFieldLayout.java](../bundles/sirix-core/src/main/java/io/sirix/page/NodeFieldLayout.java); [ObjectNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/ObjectNode.java):`writeNewRecord`, `setDescendantCount`; [ArrayNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/ArrayNode.java); [ObjectNamedObjectNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/ObjectNamedObjectNode.java); [ObjectNamedArrayNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/ObjectNamedArrayNode.java); [JsonDocumentRootNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/json/JsonDocumentRootNode.java); [ElementNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/xml/ElementNode.java); [XmlDocumentRootNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/xml/XmlDocumentRootNode.java); [PINode.java](../bundles/sirix-core/src/main/java/io/sirix/node/xml/PINode.java); [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`serialize`, `deserialize` (including `PATH`); [PathNode.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathNode.java); [DeltaVarIntCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/DeltaVarIntCodec.java):`writeVarLongToSegment`, `resizeField`; [CountedFlyweightNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/interfaces/CountedFlyweightNode.java) (the image of every counted kind carries the setting); [AbstractTrailingCountFlyweightNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/AbstractTrailingCountFlyweightNode.java) (the length of a record bound outside a page, where the count ends); [DescendantCountCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/DescendantCountCodec.java):`requireStorable`, `encode`, `decode`, `write`, `writeInPlace`, `read`, `readField`
- **Verified by:** [DescendantCountRecordLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/DescendantCountRecordLayoutConformanceTest.java):`containerImagesCarryTheHandWrittenField`, `countsOffDropsTheFieldAndLeavesNeverCarryIt`, `imagesRoundTrip`, `decoderRefusesMalformedCounts`, `writerRefusesNegativeCounts`, `inPlaceGrowthPreservesNeighbours`, `pathSummaryRecordsFollowTheSameGate`, `coldReopenRoundTrip`; [DescendantCountSlottedRecordConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/DescendantCountSlottedRecordConformanceTest.java):`slottedRecordsCarryTheGoldenVectors`, `slottedFieldOmission`, `malformedSlottedFieldsAreRefused`, `boundCountGrowthResizesTheSlot`; [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`descendantCountFieldVectorsArePinned`, using the complete codec and heap literals in [DescendantCountGoldenImages.java](../bundles/sirix-core/src/test/java/io/sirix/format/DescendantCountGoldenImages.java) and its [field ledger](../bundles/sirix-core/src/test/java/io/sirix/format/descendant-count-golden-layout.md); enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). [DetachedCountFieldOverflowTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/DetachedCountFieldOverflowTest.java):`countGrowsOnAFullPage` always runs: a count that outgrows its bytes on a full page keeps the whole record. For every container kind listed below and each legal setting pair (`descendantCounts` true with `hashKind` NONE, true with ROLLING, false with NONE), a record holding the counts 0, 127, 128, 16383, 16384 and 2^63 − 1 is compared with a golden vector written by hand from this requirement, not produced by the encoder under test. Each image is decoded under its own setting and every field round-trips. Each leaf kind's image carries no count field under either setting, so the images for true and false are byte-identical. Decoding refuses a count varint of eleven bytes, one that runs past the record end, one that encodes 2^63 and a non-minimal zero. The writer refuses a negative count and leaves the page unchanged. Growing a count in place from 127 to 128 and from 16383 to 16384 preserves every other field and the neighbouring records, as in [ResizeFieldCorrectnessTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ResizeFieldCorrectnessTest.java). The same holds for a path-summary record (`NodeKind.PATH`), whose images for true and false differ only by the count field, and whose image is identical for `hashKind` NONE and ROLLING under the same `descendantCounts`. Last, a resource created under each setting, committed, closed and reopened cold reads back every container's expected count, or refuses under JAPI-112 when counts are off.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q2 A). Implemented since descendant-count step 2: the count is an unsigned LEB128 field of container records and of path-summary records exactly when `descendantCounts` is true, in the slotted-heap image and in the record codec of `NodeKind`, whatever the hash setting. Before, the slotted-heap image of every structural kind always carried a zigzag-signed count and the codec carried one only when `hashKind` was not NONE; the unsigned encoding keeps counts up to 127 in one byte instead of 63. A processing-instruction image carries no descendant count; it keeps its child-count field, although a processing instruction has no children. The 8-byte stored-hash field is not changed by this requirement. A path-summary record (`NodeKind.PATH`) carried a fixed 8-byte count only when `hashKind` was not NONE, and that count was never maintained. The maintainer's review of 2026-11-28 decided that path-summary counts follow the same `descendantCounts` gate as document records, so no second format change is needed after the freeze. Their maintenance is in TXN-901. The frozen-corpus members (FMT-208) are pending.

A *container record* is a document record that can have children: JSON `OBJECT`, `ARRAY`,
`OBJECT_NAMED_OBJECT`, `OBJECT_NAMED_ARRAY` and `JSON_DOCUMENT`, and XML `ELEMENT` and
`XML_DOCUMENT`. Every other document record kind is a *leaf*: the JSON primitive values, the
fused primitive members `OBJECT_NAMED_STRING`, `OBJECT_NAMED_NUMBER`, `OBJECT_NAMED_BOOLEAN` and
`OBJECT_NAMED_NULL`, and XML `TEXT`, `COMMENT`, `PROCESSING_INSTRUCTION`, `ATTRIBUTE` and
`NAMESPACE`.

On a resource whose persisted `descendantCounts` is true (CONF-110), every container record image
MUST carry exactly one descendant-count field holding the count defined by TXN-901. The field MUST
be encoded as an unsigned LEB128 varint of minimal length: seven value bits per byte, least
significant group first, the high bit set on every byte except the last. Counts 0 to 127 therefore
take one byte. On a resource whose `descendantCounts` is false, container record images MUST NOT
carry the field. It occupies zero bytes, and no byte of the image is decoded as a count. A leaf
record image MUST NOT carry a descendant-count field under either setting. A leaf's count is 0 by
definition; it is derived, not stored.

Whether the field is present MUST be decided by the persisted `descendantCounts` member alone;
`hashKind`, `storeChildCount` and process properties MUST NOT influence it. This MUST hold in every
encoder and decoder of these kinds: the slotted-heap layout, the record codec in `NodeKind` and
in-place field resizing.
A decoder MUST reject a count field that is longer than ten bytes, does not end within its record,
or encodes a value above 2^63 − 1 (FMT-207). A writer MUST reject a negative count before it
changes any page state. Growing a count across a varint width boundary MUST preserve every other
field of the record and every other record of the page. The exact image of each container kind
under each legal setting MUST be pinned by a golden vector (FMT-208) before the format freeze.
A path-summary record (`NodeKind.PATH`) MUST follow the same rule. It carries one descendant-count
field, encoded as above, exactly when `descendantCounts` is true, and none when it is false.
`hashKind` MUST NOT influence it. The document record of a path summary has the field too, and it
holds 0: TXN-901 counts for path records and for documents, not for the root of the summary. This is the only layout of these kinds: under FMT-401 no reader
exists for images written under the earlier rule, which tied the field to `hashKind`.

### FMT-502 — Reference counts of paths and names

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`PATH`, `HASH_NAME_COUNT_TO_NAME_ENTRY`; [DescendantCountCodec.java](../bundles/sirix-core/src/main/java/io/sirix/node/DescendantCountCodec.java):`encode`, `decode`; [PathNode.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathNode.java):`incrementReferenceCount`, `addReferences`; [HashCountEntryNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/HashCountEntryNode.java):`incrementValue`, `incrementValueBy`; [Names.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/Names.java)
- **Verified by:** [ReferenceCountConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/ReferenceCountConformanceTest.java); [ReferenceCountPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/ReferenceCountPropertyTest.java) (random increments, batches and decrements against exact integers); [RenamedNameCountsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RenamedNameCountsTest.java) (a rename, in XML and JSON); [BulkAssemblyEquivalenceOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/BulkAssemblyEquivalenceOracleTest.java):`parallelMatchesCursorForAnyNumberOfNames`, `aNameOfAnImportStaysAsLongAsOneFieldHasIt` (a bulk import)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Both counts were a signed 32-bit field that was incremented without a check. One value more than 2,147,483,647 on one path stored a negative count, and the path summary of the store could not be read afterwards ([audit, M2](../docs/FORMAT_FREEZE_AUDIT.md#m2-counts-that-wrap)). No test stores two billion values: a count is set to the limit through the production classes and one value is added.

Two records count how often something occurs in a revision:

- a path-summary record (record kind 16) counts the nodes of its path;
- a name-count record (record kind 33) counts the nodes that carry its name.

The count MUST be a number from 0 to 2^63 − 1 and MUST be exact. It MUST be stored in the form of
FMT-501: an unsigned LEB128 varint of minimal length. In a path-summary record it stands behind the
path-kind byte ([FMT-506](#fmt-506--the-flag-of-a-repeated-member-name)) and in front of the level; in a name-count record it is the whole body. A count of 1 to
127 therefore takes one byte.

A reader MUST refuse a count that is not in its smallest form, that does not end within its record or
that would be above 2^63 − 1 (FMT-207). An increment that would pass 2^63 − 1 MUST fail with an
`ArithmeticException` and MUST leave the count as it was. No operation may store a count that is
smaller than the number of occurrences because a narrower number was used on the way, which includes
counts that are gathered first and added in one step.

Both counts MUST be the same whichever way the nodes were written. A bulk import MUST store, for any number of
different names, the counts that the same document has when its nodes are inserted one by one. A count that is
too low removes the name and the path while a node still uses them.

**Acceptance criteria.** Write by hand the images of both records for 1, 127, 128, 16,383, 16,384,
2^31 − 1, 2^31 and 2^63 − 1; require that the writer emits them and that they read back. Require the
refusals above. In a store set the count of a path and of a name to 2^31 − 1, add one record through
the public interface, commit and open the store again: both counts read 2^31, the path summary opens,
and removing the record brings both back. Compare random sequences of increments, batches and
decrements with exact integers.

### FMT-503 — The entry of a removed name

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Names.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/Names.java):`probe`, `removeName`, `releaseUnusedEntries`, `importKeptNames`
- **Verified by:** [RemovedNameSlotPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RemovedNameSlotPropertyTest.java) (random insertions and removals against a plain map); [RemovedNameStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RemovedNameStoreConformanceTest.java); [CopiedNameKeysPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/CopiedNameKeysPropertyTest.java) (the names of a history copy); [CopiedNamesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/CopiedNamesConformanceTest.java) (copies by export and import and from an open source)
- **Evidence class:** code+test
- **Gap/note:** Written on 2026-12-25 for finding S6 of the [format audit](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze). The audit proposed to keep the entry of every removed name. That would let a dictionary grow with the names it once had, so an entry is kept only while something stands behind it. The rule for a history copy was added on 2026-12-30 ([write-up](../docs/postmortems/path-summary-name-key-reuse.md)): a copy that left out the first of two names with one hash left out its kept entry too, so the second name was not found by name and got a second key at its next insertion.

A name dictionary gives each name a key. The key of a name is its Java string hash when that key is
free, otherwise the first free key behind it, or the key that the name already has on the way there.
Behind 2^31 − 1 and behind −2 comes 0; −1 means "no name" and is never a key. Every record that
carries the name stores its key, so a key never moves.

A name-count record (FMT-502) with the count 0 belongs to a *kept* entry: no record of the revision
carries the name, but the key is taken. When the last occurrence of a name is removed:

1. its entry MUST be kept, with the count 0, while the next key has an entry, because a name behind it
   may have been placed there by a walk over this key;
2. otherwise its two records MUST be removed, and so MUST the kept entries directly in front of it, one
   after the other.

A kept entry MUST NOT be given to another name, except that a revert restores the dictionary of its
target revision with everything else. The next occurrence of its own name counts it up from
0 again. A name therefore has at most one key in a revision and keeps it for as long as a record
carries it, and a reader finds it by the walk alone. A dictionary whose names are all in use has no
kept entry.

A copy of a history, by an import (FMT-703) or from an open source (TXN-406), MUST have the same
entries with the same keys and counts in every revision. The copied nodes do not determine the kept
ones, so the copy takes those from its source.

**Acceptance criteria.** Compare random insertions and removals of names whose hashes are equal or
neighbours, also around 2^31 − 1, −2, −1 and 0, with a plain map: one key for each name in use, exact
counts, no key with two names, and a kept entry only in front of another entry; load the dictionary
again on the way. In a store with "Aa" and "BB", which have the same hash, remove every "Aa", insert
"BB" again, and require one key for "BB" in each revision, with and without a new process between them.
Copy random histories of insertions, renames and removals of such names, from the first and from a later
revision: each name of each copied revision has one key, the one it has in the source, a lookup by name
finds it, its count is exact, and a name inserted into the copy afterwards gets the key it has there.

### FMT-504 — The names of a path class

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeFactoryImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeFactoryImpl.java):`createPathNode`; [Names.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/Names.java):`reserveName`; [PathSummaryReader.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryReader.java):`nameOf`
- **Verified by:** [PathClassNamesTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/PathClassNamesTest.java) (the keys, and what each index and filter answers); [RenamedPathClassTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RenamedPathClassTest.java) (a rename, and a node with the old name after it, in XML and JSON); [CollidingNamesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/CollidingNamesPropertyTest.java) and [CollidingFieldNamesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/CollidingFieldNamesPropertyTest.java) (random histories of XML and JSON against a plain tree); [StoredHistoryPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java):`collidingNamesAreWholeAfterACrashAtAnyWrite`; [DamagedXmlNamesTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/DamagedXmlNamesTest.java) (one changed bit in each byte of every page that holds names)
- **Evidence class:** code+test (local execution)
- **Gap/note:** A path class in no namespace stored the hash of the empty text, 0, as the key of its namespace, which can be the key of a namespace; and the keys of its names were computed before any of them had an entry, so that two new names with one hash got one key; and a rename released the old name before its path class had changed, in XML and in JSON, so that a node that got the old name again joined the renamed class ([post-mortem](../docs/postmortems/path-class-names.md)).

A path-summary record (record kind 16) stores three keys for its name: namespace, prefix and local
name. The namespace key belongs to the dictionary of namespaces, the other two to the dictionary of
the kind of its path.

1. A part that the name does not have MUST be stored as −1, the key of "no name" (FMT-503): no
   namespace, no prefix, and in a JSON resource always the first two. No other number means "none",
   because each other number can be the key of a name.
2. A part that the name has MUST be stored as the key that this name has in the dictionary of the same
   revision. Two different parts in one dictionary therefore never have the same key, also when both
   are new, have the same hash and enter the dictionary with this path class.
3. The path class is no occurrence of the name: it does not change a count (FMT-502).
4. A rename MUST give the path classes their new names before it releases the old ones. A node that gets
   the old name later has a class of its own, also when the new name has the same hash.

A reader that builds the names of a path class from the record MUST get the names that the nodes of
the path have, in every revision that holds the path class. An entry stays as long as a node carries
its name, and a path class exists only as long as it has a node, so the keys stay valid.

**Acceptance criteria.** Choose element names, attribute names, prefixes, namespaces, namespace
declarations and field names with equal and with neighbouring hashes, also around 2^31 − 1, −2, −1 and
0. In random histories with insertions, renames, removals, moves, commits, reverts and new processes,
compare with a plain tree in every revision and for every versioning type: the path classes and their
counts, the answers of a path filter by name, and the answers of the PATH, CAS and NAME indexes.

### FMT-505 — The type name of an XML resource

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeFactoryImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeFactoryImpl.java):constructor; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`enterFirstName`
- **Verified by:** [XmlTypeNameEntryTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/XmlTypeNameEntryTest.java) (counts and written pages of each commit, over reverts, truncations and old revisions); [StoredHistoryPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java) (a crash at every write of such a history, of random ones, and of the creation of the resource); [DamagedXmlNamesTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/DamagedXmlNamesTest.java) (one changed bit in each byte of every page that holds names)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Until 2026-12-31 every write transaction counted the name once more in all four dictionaries, and so did every commit that went on with the same transaction. The counts said nothing, and each XML commit wrote the name page, a page of each dictionary and the pages above them, also when no name had changed.

Every node of an XML resource has the type `xs:untyped`. Each of its four name dictionaries (elements,
namespaces, attributes, processing instructions) holds this name as one occurrence that belongs to the
resource and to no node:

1. Revision 0, which the creation of the resource writes, MUST enter it, as the first entry of each
   dictionary and with the count 1.
2. No commit may count it again for the resource, also not after a rollback, a revert or a truncation to
   any revision, revision 0 included. A namespace with the text `xs:untyped` is a name like
   any other, and its nodes are counted beside the one occurrence.
3. A commit that changes no name MUST NOT write a name page or a page of a dictionary.

The entry is there before any node, so its key is the hash of the name in each revision. It cannot be
removed, because the occurrence of the resource is never taken away.

What a commit writes that changes one text, in a document of 2,000 elements with 5 and with 2,000
different names, pages and bytes per commit (mean of seven commits):

| Versioning | 5 names, before | 5 names, after | 2,000 names, before | 2,000 names, after |
| --- | --- | --- | --- | --- |
| FULL | 9 pages, 3,004 bytes | 4 pages, 1,556 bytes | 10 pages, 14,590 bytes | 4 pages, 5,507 bytes |
| DIFFERENTIAL | 9 pages, 2,133 bytes | 4 pages, 811 bytes | 10 pages, 8,335 bytes | 4 pages, 1,945 bytes |
| INCREMENTAL | 9 pages, 2,675 bytes | 4 pages, 1,129 bytes | 10 pages, 10,981 bytes | 4 pages, 3,388 bytes |
| SLIDING_SNAPSHOT | 9 pages, 2,211 bytes | 4 pages, 826 bytes | 10 pages, 8,408 bytes | 4 pages, 1,959 bytes |

The four pages are the leaf with the text, the indirect page above it, the page of the path summary and
the revision root. The five or six that are gone are the name page, a page of each of the four
dictionaries and, with 2,000 names, the indirect page above one of them.

Bytes of whole stores, before and after this rule and FMT-504 together: a load of 2,000 elements, seven commits that change one text, and four commits that insert one element with a new name. *Ordinary* has
five element names; *colliding* has up to 64 names with few different hashes, with prefixes and a namespace whose hash is 0.

| Store | Versioning | Load | One text changed | One new name | Data of the store |
| --- | --- | --- | --- | --- | --- |
| Ordinary | FULL | 17,053 → 16,802 | 5,668 → 4,184 | 9,761 → 9,014 | 111,251 → 97,283 |
| Ordinary | DIFFERENTIAL | 17,001 → 16,755 | 2,908 → 1,559 | 6,124 → 5,425 | 77,355 → 64,555 |
| Ordinary | INCREMENTAL | 17,001 → 16,755 | 3,648 → 2,101 | 6,433 → 5,581 | 83,827 → 68,987 |
| Ordinary | SLIDING_SNAPSHOT | 17,001 → 16,755 | 2,960 → 1,574 | 4,410 → 3,657 | 70,883 → 57,611 |
| Colliding | FULL | 26,818 → 26,185 | 10,185 → 7,739 | 20,143 → 18,902 | 194,260 → 171,116 |
| Colliding | DIFFERENTIAL | 26,757 → 26,136 | 4,406 → 2,568 | 11,384 → 10,440 | 118,643 → 100,995 |
| Colliding | INCREMENTAL | 26,757 → 26,136 | 6,005 → 3,619 | 13,692 → 12,269 | 139,060 → 115,691 |
| Colliding | SLIDING_SNAPSHOT | 26,757 → 26,136 | 4,340 → 2,582 | 7,108 → 6,238 | 101,035 → 84,323 |

**Acceptance criteria.** For every versioning type, write a history with several transactions, commits
without a new name, a rollback, a revert to an older revision and to revision 0, and a truncation to
both. In each revision, also after a new process, require the count 1 in each dictionary, and that the
file holds no name page for a commit that changed no name. Stop such a history at every write and every
force of its commits, and require that the store opens with one of the two revisions around the crash,
whole, and can go on.

### FMT-506 — The flag of a repeated member name

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`PATH`; [PathNode.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathNode.java):`isNameRepeated`, `setNameRepeated`
- **Verified by:** [RepeatedNameFlagConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/RepeatedNameFlagConformanceTest.java); [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java) (the member `json-values`)
- **Evidence class:** code+test
- **Gap/note:** Decided by the maintainer on 2027-01-01 as proposal B of [REPEATED_NAMES.md](../docs/REPEATED_NAMES.md). The flag lies in a bit that was always 0, so the image of every path class without a repeated name is the one it was.

JSON permits an object with a name twice, and a store keeps both members. In a path-summary record
(record kind 16) the byte in front of the reference count (FMT-502) holds two facts about the path class:

| Bits | Content |
|---|---|
| 0 to 6 | the id of the kind of the path node, 1 to 127 |
| 7 | the *repeated-name flag* |

The flag 1 says: an object of this revision may have two members of this path class. The flag 0 says: no
object of this revision has. It follows that the flag MUST be 1 in each revision in which an object has a
name twice, in the path class of that name, whatever the kinds of the two values are. It MAY be 1 without
such an object ([TXN-915](TXN-transactions-durability.md#txn-915--who-sets-the-flag-of-a-repeated-name)).

Only the path class of an object member (kind 52) can have the flag. A reader MUST refuse a record whose
flag is 1 with any other kind, and a kind no record has. The flag is no part of the kind: a reader that
compares, counts or prints the kind of a path MUST NOT see it.

**Acceptance criteria.** Write by hand the images of a path class with and without the flag; require that the
writer emits them, that they read back with the same kind and count, and that they differ in that one bit.
Require the refusal for each other kind. Import `[{"a":1,"a":2},{"b":1}]` and `[{"a":1},{"a":2,"b":1}]`, which have
the same counts; only the first has the flag, only on `/[]/a`, also after the store was opened again. In the corpus
one member holds the flag.

## Temporal aggregate slots (FMT-601 to FMT-605)

A temporal aggregate index stores its groups as slots of a HOT tree (`IndexType` id 12). The slots
are derived data: they live in the hidden `<source>$derived` resource and can be rebuilt from the
source (TXN-612). The first byte of a slot key selects the slot's kind: 0 header, 1 group head, 3
part chunk, 4 revision mapping. FMT-601 to FMT-603 fix the bytes of the kinds that grow with the
data. The header slot keeps its form, `[format:i32 BE = 6][next part id:i64 BE][unsupported rows:i64 BE]`,
and so does the revision mapping ([DISK_FORMAT.md](../docs/DISK_FORMAT.md#2-pages)).

The maintainer accepted the layout choices of FMT-601 to FMT-605 on 2026-12-25; they are listed in
[TEMPORAL_AGGREGATE_BYTES.md](../docs/TEMPORAL_AGGREGATE_BYTES.md#decided-choices). They can be changed
until the 1.0 format is frozen, and they hold on one condition: no measurable slowdown against the
eight-byte form, for reads and for commits. Timing is still to come;
[Work compared with main](../docs/TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main) lists every
operation that does more work than before.

These notations are used below.

- `bits(v)` is the smallest `w` with `v < 2^w`, taking `v` as unsigned. `bits(0)` is 0.
- `uv` is an unsigned LEB128 number of minimal length, at most ten bytes.
- `sv` is a signed 64-bit number, zigzag encoded and written as `uv`.
- `un` is an unsigned 64-bit number in the fewest bytes that hold it, least significant byte first: no
  byte for 0, at most eight. Its length is stored apart from it. `sn` is a signed 64-bit number, zigzag
  encoded and written as `un`.
- A *packed field* of `w` bits holds the low `w` bits of an unsigned number. Bit `k` of a packed
  region is bit `k mod 8`, counted from the least significant, of its byte `k / 8`. Fields follow
  each other without gaps, and a field may cross bytes.
- A *column* `(w, base)` stores the value `v` as the packed field `v - base` of `w` bits. The
  subtraction and the addition that undoes it are modulo 2^64, or modulo 2^128 for a sum. A column of
  width 0 stores no bit: every value equals `base`.

### FMT-601 — Aggregate parts in narrow columns

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TemporalAggregateParts.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateParts.java); [HeapBits.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/HeapBits.java):`decodeAt`, `countThrough`, `Appender`
- **Verified by:** [TemporalAggregatePartFormatConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartFormatConformanceTest.java):`treePartBytesArePinned`, `candidatePartBytesArePinned`, `aPartWithoutContentHasOnlyItsHeader`, `everyWidthReadsBackInEveryColumn`, `sumsOfEveryWidthUpTo128BitsAreExact`, `everyNumberOfATreePartReadsBackAtEveryLength`, `theBaseOfCandidateValuesReadsBackAtEveryLength`, `theCountsOfATreePartReadBackAtEveryLength`, `partsOfSixteenLanesHaveTheBytesAndAnswersOfThePlainModel`; [TemporalAggregatePartPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartPropertyTest.java):`partsHaveTheBytesAndAnswersOfThePlainModel`.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The three fixtures were computed by hand from this text. The plain model of the other tests ([TemporalAggregatePartImage.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartImage.java)) was written from this text and shares no code with the encoder. The frozen corpus (FMT-208) has two resources with a temporal aggregate, `json-temporal-aggregate` and `json-sparse-aggregate`.

A part MUST be the bytes `[kind:u8][height:u8][lanes:u8]`, then the *octets* of its kind, then the
*lengths* of its *numbers*, then the numbers, then one packed region that starts at the next byte.
Unused bits of the last byte MUST be zero.

`kind` is 1 for a *tree* part and 2 for a *candidate* part. `height` is the height of the coordinate
domain and `lanes` the number of declared lanes. Lanes keep their declared order everywhere. A *sum
lane* is a lane declared with `sum`, an *extrema lane* one declared with `min` or `max`.

Which octets and which numbers a part has follows from its kind and from the declared lanes alone,
never from its content. Every octet and every length therefore lies at a fixed distance from the start
of the part, and a reader that takes one field reads neither the fields before it nor a table of
positions.

- An octet is one byte: a width in bits, or a count.
- The lengths are one half byte for each number, in the order of the numbers: the low half of a byte
  first, then its high half. A length is the number of bytes of its number, 0 to 8. If the count of
  numbers is odd, the last high half MUST be zero.
- The numbers follow each other without gaps, each as `un` or `sn` in the bytes its length gives. The
  last byte of a number MUST NOT be zero, so every number has one form.

| Kind | Octets, in this order |
|---|---|
| 1 | `shift`, coordinate width, record count width; for each lane its missing values width and, for a sum lane, its sum width; if a lane is an extrema lane: identity width, and for each extrema lane its vector size width, value width and excess count width |
| 2 | `shift`, coordinate width, record count width; for each lane its missing values width and, for a sum lane, its sum width; for each extrema lane its `candidates`, 0 to 64, and its candidate value width |

| Kind | Numbers, in this order; `sn` where marked, `un` otherwise |
|---|---|
| 1 | `endpoints`; if a lane is an extrema lane: `nodes`, `vector bits`; coordinate base `>> shift`; record count base (`sn`); for each lane its missing values base (`sn`) and, for a sum lane, `base low` (`sn`) and `base high - (base low >> 63)` (`sn`); if a lane is an extrema lane: identity base, and for each extrema lane its value base (`sn`) and excess count base (`sn`) |
| 2 | `endpoints`; coordinate base `>> shift`; record count base (`sn`); for each lane as in kind 1; for each extrema lane its candidate value base (`sn`) |

A column without rows has the width 0 and the base 0: every column of a part without endpoints, the
node and vector columns of a tree part without nodes, the values of a lane without candidates. With
one lane that has a sum and extrema, a tree part starts with 3 + 9 + 6 bytes before its numbers, and
a part of 16 such lanes with 130.

The packed region holds these tables, in this order. Every table is a sequence of rows, and every row
holds its fields next to each other, so one row lies in one place.

| Table | Rows | Fields of a row |
|---|---|---|
| endpoints | `endpoints` | the coordinate, shifted right by `shift` |
| sums | `endpoints` | record count; for each lane its missing values and, for a sum lane, the low `min(w, 64)` and then the high `w - min(w, 64)` bits of its sum |
| nodes | `nodes` | identity; left child + 1 and right child + 1, each `bits(nodes)` wide, 0 for none; for each extrema lane the start of its vector, `bits(vector bits)` wide, and its size |
| vectors (kind 1) | the entries of every distinct vector | value; excess count |
| candidates (kind 2) | for each extrema lane its `candidates` | from rank and to rank, each `bits(endpoints - 1)` wide; value; one sign bit, 1 for a removal |

The meaning of the values is this.

- Endpoints are strictly ascending coordinates. The sums row of an endpoint holds the totals over all
  changes at or before it. An endpoint whose totals equal those before it MUST be absent, unless it is
  an end of a candidate. *Missing values* are the record count minus the number of records that have
  a value in the lane.
- Node rows are ordered by ascending identity, so row 0 is the root. A node of identity `i` at depth
  `d = bits(i) - 1` covers the coordinates `[(i - 2^d) << (height - d), (i - 2^d + 1) << (height - d))`.
- The start of a vector is a bit offset from the start of the vector table; it is 0 for size 0.
  Equal vectors of one lane MUST share their entries, and distinct vectors lie in the order of their
  first use, by node and then by lane. Entries ascend strictly by value. The *excess
  count* of entry `k`, counted from 0, is the sum of the frequencies of entries 0 to `k`, minus `k + 1`.
- A candidate's interval runs from the endpoint at its from rank to the endpoint at its to rank. A
  candidate part MUST store an endpoint for both ends of every candidate, also where the totals do not
  change. Candidates ascend by value, then by from rank, by to rank and by sign bit.

`shift` MUST be the largest shift that loses no bit of any endpoint, and 0 if the only endpoint is 0.
Every base MUST be the smallest value of its column, in signed order, and every width the smallest that
holds every difference. Equal content therefore has equal bytes. A reader relies on none of these
three rules: it MUST decode every width in range exactly.

The octets and lengths stand side by side so that a reader checks them a word of eight bytes at a
time and finds a number by adding lengths. FMT-604 says what it refuses, and FMT-605 what it leaves
unread.

**Acceptance criteria.** Pin the bytes of one part of each kind and of a part without content, written
by hand. For every width from 0 to 64, and for sums from 0 to 128, a part that needs this width returns
every value exactly. For every number of both kinds and every length from 0 to 8 bytes, a part whose
number is the smallest or the largest of that length returns every value exactly.

### FMT-602 — Aggregate group heads in narrow columns

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TemporalAggregateStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateStorage.java):`GroupHead`
- **Verified by:** [TemporalAggregateHeadFormatConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateHeadFormatConformanceTest.java):`headBytesArePinned`, `headsRoundTripWithTheBytesOfThePlainModel`, `aTierFollowsTheWeightInStepsOfSixteen`, `damagedHeadsAreRefused`, `aHeadWhoseBaseOrWidthIsNotTheSmallestIsRefused`, `everyChangedByteOfAHeadIsRefusedOrIsTheHeadOfWhatItSays`, `aHeadInTheEightByteFormIsRefused`; [TemporalAggregateMaintenanceWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/TemporalAggregateMaintenanceWorkBudgetTest.java):`tierCascadesBoundTotalWorkAcrossPublicationsAndBarriers` (the tiers that follow the weight).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decoding a head of few parts and encoding any head take more instructions than the eight-byte form; the counts and how often they occur are in [Work compared with main](../docs/TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main). Timing is still to come.

The value of a group-head slot MUST be
`[parts:u8][rows:uv][checkpoint weight:uv][delta weight:uv][base:uv][width:u8]`, then one packed region
with a row for each part: the part id as the column `(width, base)`, then its tier in 3 bits. Unused
bits of the last byte MUST be zero, and the value MUST end there.

The first part is the checkpoint, and its tier is the checkpoint tier, 1 to 6. `parts` is 1 to 91.
`base` MUST be the smallest part id and `width` the smallest that holds every difference. The limits of
the tier directory do not change: the tier of every later part is below the checkpoint tier, and fewer
than 16 later parts share a tier.

The *weight* of a part counts the 64-bit numbers of its content, whatever their widths: 4 for the
header; for each endpoint 2, 1 for each lane and 2 more for each sum lane; for each node of a tree part
2, and 2 for each extrema lane; 2 for each entry of a distinct vector; in a candidate part 2 for each
extrema lane and 4 for each candidate. This is the size of the part in the replaced eight-byte form,
divided by 8. The checkpoint weight is that of the first part and the delta weight the sum over the
later ones. The tier of a new part MUST follow its weight `W`: `min(5, floor(log2(ceil(W / 256)) / 4))`
or the tier above the one that was merged into it, whichever is higher, and one more for a checkpoint. It MUST
NOT follow the stored bytes: narrower columns would then merge checkpoints after fewer changes and
read and write more numbers for the same history.

A reader MUST refuse a head whose length differs from the length its fields give, whose unused bits are
not zero, or whose fields break one of these limits. That includes a base that is not the smallest
part id and a width that is not the smallest: a head has one form, so the bytes of a head that is
read are the bytes that writing it gives.

**Acceptance criteria.** Pin the bytes of a head with one part and of one with several. Every head
round-trips against a plain model. Every truncation and every extension of a head is refused. Every
changed byte of a head is refused, or the head that is read encodes to the same bytes.

### FMT-603 — Aggregate slot keys

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TemporalAggregateStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateStorage.java):`partKey`; [ChangeLogGroupKey.java](../bundles/sirix-core/src/main/java/io/sirix/index/changelog/ChangeLogGroupKey.java)
- **Verified by:** [TemporalAggregateKeyFormatConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateKeyFormatConformanceTest.java):`partKeyBytesArePinned`, `partKeysSortByPartAndThenByChunk`, `integerItemsArePinnedAtEveryLength`, `integerItemsSortByValue`, `everyItemKindIsPinnedAndReadsBack`, `stringItemsKeepTheirLengthOrderAndTheSizeLimit`, `itemsAfterAStringOfAnyScriptReadBack`, `aGroupKeyStartsWithItsPrefix`, `columnsOutsideTheSchemaAreRefused`, `damagedAndReplacedItemsAreRefused`; [ChangeLogSlabTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogSlabTest.java):`typedGroupKeysRetainCanonicalBytesAndEnforceInlineSize`, `typedGroupKeysPreserveSignedNumbersAndUtf8AtTheSizeBoundary`; [TemporalAggregateGroupColumnsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateGroupColumnsTest.java):`everyColumnTypeHasItsItemInTheStoredKey`, `aGroupValueOfAnotherTypeIsNotServable`; [TemporalAggregateGroupTypesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TemporalAggregateGroupTypesTest.java):`groupsOfEveryTypeReturnTheirValues`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Writing a key with numbers takes more instructions than the eight-byte form; the counts are in [Work compared with main](../docs/TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main). Timing is still to come.

`ou(v)` is the *ordered unsigned* form `[n:u8]` followed by the `n` significant bytes of `v`, most
significant first; `n` is 0 for `v = 0`. Its unsigned byte order is the order of the numbers.

The key of a part chunk MUST be `[3]`, `ou(part id)`, `ou(chunk number)`.

The key of a group MUST be `[1]` followed by one item for each grouping column in declared order:

| Item | Bytes |
|---|---|
| missing value | `00` |
| boolean | `04` for false, `05` for true |
| integer `v >= 0` | `40 + n`, then the `n` significant bytes of `v`, most significant first; `40` for 0 |
| integer `v < 0` | `40 - n`, then the low `n` bytes of `v`, most significant first, with the smallest `n >= 1` for which `-(256^n) <= v` |
| string of `m` UTF-8 bytes | `80 + n`, then the `n` significant bytes of `m`, most significant first, then the `m` bytes |

The codes are hexadecimal. Every other item code is unassigned, and the codes 1, 2 and 3 of the
replaced form stay unassigned. Within one column integers sort by value, and strings by length and then
by bytes. The change log stores the same group keys in its group operands, so both structures MUST use
this one encoding.

A reader MUST refuse an unassigned code, an item that is not in its shortest form, an item that ends
outside the key, and bytes after the last item. A group whose key would exceed 2,048 bytes is not
servable, as before.

**Acceptance criteria.** Pin the keys of the smallest and largest value of every length. For any two
integers the order of the keys is the order of the values. Every key in the replaced form is refused.

### FMT-604 — Aggregate part chunks, limits and refusals

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TemporalAggregateParts.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateParts.java); [TemporalAggregateStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateStorage.java); [TemporalAggregateIndexes.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateIndexes.java):`header`
- **Verified by:** [TemporalAggregatePartFormatConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartFormatConformanceTest.java):`chunkCountsAndOverlapFollowTheRule`, `fieldsAroundChunkBoundariesReadOneChunkEach`, `fieldsInTheLastBytesOfThePartReadBack`, `aPartLongerThanTheLargestArrayIsRefused`, `aValueOutsideTheRangeOfAColumnWidensIt`, `countsBeyond64BitsFailInsteadOfWrapping`, `headersThatDoNotFitTheDeclarationAreRefused`, `everyTruncationAndExtensionIsRefused`, `aMissingOrShortLaterChunkIsRefused`, `countsOutsideTheirLimitsAreRefused`, `octetsAboveTheirLimitsAreRefused`, `everyChangedBitOfThePreludeAndTheLengthsIsRefused`, `lengthsOutsideTheirFormAreRefused`, `noChangedByteBeforeThePackedRegionFailsInAnotherWayThanARefusal`, `candidatesOutsideTheirLimitsAreRefused`, `damagedTreeNodesAreRefused`, `damagedVectorsAreRefused`, `endpointsOutOfOrderOrOutsideTheDomainAreRefusedByAFold`, `anEndpointInTheLastEightBytesOfAPartIsReadInItsLastChunk`, `aFoldAddsTheDifferenceOfTwoPrefixesAndNotOneAfterTheOther`, `aShiftThatTakesAnEndpointOutOfTheDomainIsRefused`, `aChangedByteBeforeThePackedRegionMeansTheSameToEveryReader`, `combinedTotalsBelowZeroAreRefused`; [TemporalAggregateStorageStrategyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateStorageStrategyTest.java):`everyRevisionKeepsItsAnswers`; [HOTStraddlingLastChildTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStraddlingLastChildTest.java):`aLeafThatIsFullByItsLimitDoesNotTakeAKeyInPlace`, [HOTLargeValuePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLargeValuePropertyTest.java) (the limit in every place that asks for room), [HOTLeafLimitConsolidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLeafLimitConsolidationTest.java):`consolidationRespectsLeafBytesAcrossPublications`.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The reader's length limit is pinned with the first chunk of such a part. No test builds a part of more than 2^31 - 1 bytes; the writer's refusal is checked by reading the code.

**Chunks.** A part of `L` bytes MUST be stored in `max(1, ceil((L - 8) / 2040))` chunks. Chunk `i`
holds the bytes from `2040 * i` up to `2040 * i + 2048` or the end of the part. Neighbouring chunks
therefore repeat 8 bytes, and every packed field that starts in the first 2,040 bytes of a chunk also
ends in it. A read of one field MUST read one chunk only. A field that starts in the last 8 bytes of a
part lies in its last chunk, and a reader MUST NOT ask for a chunk behind that one. The octets, the lengths and the numbers
always lie in chunk 0: with 16 lanes they take at most 818 bytes.

**Size of a leaf.** If a slot would give its leaf of the aggregate tree an ordinary size (FMT-211) of
more than 10,320 bytes, the insert MUST split the leaf first, unless the leaf has one slot only. A half
that the new slot joins may be larger by that slot. A value that replaces one at least as long splits
no leaf. Whatever else the writer decides from the room of a leaf MUST count with this limit, not with
the size of a page. Leaf consolidation MUST decline a pair whose merged ordinary size, calculated with the
common prefix of the combined keys, exceeds the limit, and both leaves stay. The limit is five times a full chunk with 16 bytes for its key and lengths. It is a rule of
the writer and no part of the stored form: a reader MUST accept a leaf of any size up to the size of
a page, no reader and no decoder knows the number (one test of the writer reads its constant), and a
later writer MAY split at another size without a new format version.

The limit weighs three costs. A query of all groups reads each leaf once, so a smaller limit costs page reads. A commit stores the slots of its leaves again that are about to leave the
versioning window, so what the publication of one changed record stores grows with the leaf it ends
in. And the smaller the leaves, the more of them and the more nodes above them a publication reads:
with a limit of two chunks (4,128 bytes) the two trees of a store of 1,500 records held 19,127 and
19,968 leaves of 1.7 and 1.2 slots after 10,000 publications, under roots of height 10 and 13, where
the eight-byte form held 3,815 and 1,258 leaves under roots of height 9 and 8. Counted for one
publication of one changed record after 200, 800, 2,000 and 10,000 publications, against the
eight-byte form without a limit (instructions of the publishing thread, mean of 100 publications;
read calls; growth of the store for one commit and its publication between 2,000 and 10,000):

| Limit | Instructions | Read calls | Store growth |
|---|---|---|---:|
| eight-byte form, no limit | 4.51, 3.16, 2.91, 2.69 million | 61.7, 78.5, 80.4, 81.4 | 116,457 |
| 2 chunks | −14.1 %, −5.6 %, +5.0 %, +3.6 % | +3.1 %, −10.3 %, +3.2 %, −0.5 % | 88,146 |
| 4 chunks | −4.8 %, −8.3 %, −9.7 %, −2.5 % | +4.1 %, −17.3 %, −13.3 %, −1.6 % | 89,194 |
| **5 chunks** | −12.8 %, −1.6 %, −10.9 %, −15.0 % | −4.5 %, −17.6 %, −17.7 %, −13.5 % | 89,194 |
| 6 chunks | −2.5 %, −1.9 %, −6.4 %, −13.8 % | +1.6 %, −20.1 %, −15.5 %, −9.5 % | 90,243 |
| 8 chunks | +3.8 %, −13.0 %, −4.1 %, −10.5 % | −0.2 %, −24.1 %, −18.5 %, −12.0 % | 90,243 |
| 16 chunks | +15.0 %, +33.1 %, +13.9 %, +22.5 % | −5.8 %, −22.8 %, −20.6 %, −16.2 % | 95,486 |
| no limit | +23.2 %, +30.7 %, +19.5 %, +37.0 % | −14.6 %, −30.7 %, −27.6 %, −21.7 % | 99,680 |

Five chunks is the smallest limit at which the instructions are at or below those of the eight-byte
form at all four marks and the read calls at the first. A second count of the eight-byte form gave
4.33, 3.12, 2.93 and 2.73 million instructions, so a difference of up to 4 % between two limits says
nothing.

**Overflow of a narrow column.** No value is ever cut, rounded or saturated. A writer computes base and
width from the values it stores, and takes the width they need: up to 64 bits for a number and up to
128 bits for a sum. If a later change needs more bits, the part that holds it has a wider column; a
stored part never changes. The arithmetic on record counts and on frequencies stays checked in 64
bits: a count that would exceed it fails the maintenance transaction with `ArithmeticException` and
nothing of that transaction is published. A fold MUST add the difference of two neighbouring rows of
a part, and MUST NOT add one row and take the other away afterwards: the differences fit wherever the
folded counts do, the rows in between need not. A sum is exact in 128 bits. A part whose packed region would
need more than 2^31 - 1 bytes is refused by the writer in the same way.

**Refusals.** A reader MUST throw `IllegalStateException`, and MUST NOT return an answer, when it meets

- a header slot whose format is not 6;
- a part whose kind is not 1 or 2, or whose height or lane count is not that of the declaration;
- a part that ends before its numbers do, a length above 8, or an unused half byte of the lengths
  that is not zero;
- an octet above its limit: 62 for `shift`, 63 for the widths of coordinates and identities, 31 for
  vector sizes, 128 for sums, and 64 for every other width and for the candidates of a lane;
- a number it reads whose last byte is zero, or a base of coordinates or identities of 2^63 or more;
- a base of the coordinates above `2^height >> shift`, the last coordinate of the domain as it is
  stored. A shift above the height therefore leaves the base 0 alone;
- an endpoint count or a node count above 2^31 - 1, or more vector bits than 2^31 - 1 bytes hold;
- a candidate part with fewer than two endpoints;
- a chunk that is missing, or whose length differs from the one the header gives;
- a child outside the node table, a node that lies outside the domain, or a descent of more than
  `height + 1` nodes;
- a vector that ends outside the vector table, or has more than one entry in a table that stores no
  bit per entry; candidates whose values do not ascend, and a candidate whose
  from rank is not below its to rank or whose to rank is not below `endpoints`;
- while a part is folded, endpoints that do not ascend strictly or lie outside the domain. An
  endpoint is compared with the domain as it is stored, before the shift: shifted, a coordinate
  beyond the domain loses its upper bits and lies inside it again;
- a combined record count, presence or frequency below zero.

A reader checks the kind, the height, the lane count, every octet, every length and the length of the
part before it reads anything else, whatever it was asked. It checks a number when it reads it: a fold
reads every number, a point read those of FMT-605. Damage that keeps every one of these rules is not
detected here. The page checksum (FMT-202) covers it.
A refusal poisons only the maintenance of this derived resource, and a query then answers from the
source (TXN-612). Rebuilding the derived resource replaces the damaged part.

**Acceptance criteria.** Parts of 2,048, 2,049, 4,088 and 4,089 bytes have 1, 2, 2 and 3 chunks. Every
field that starts at each of the last bits before a chunk boundary reads back. For each refusal, one
damaged image is refused. Every changed bit of the kind, the height, the lane count and the lengths of
a part of each kind is refused, and no changed byte before the packed region gives anything but an
answer or this refusal. Where such a byte is not refused, the totals read from the chunk, the answer
through an open part and the checkpoint that a fold makes of the damaged part are the same at every
coordinate tried. A part of exactly 2,048 bytes and one of 4,088 whose last endpoint starts in the last
8 bytes are read. Two parts whose rows pass the limit of a count between them, and whose sum does not,
are folded. A value one above the range of a column widens it and reads back. After a
history whose parts take many times the limit of a leaf, under every versioning strategy, no leaf with
several slots takes more than 10,320 bytes and the largest takes more than half of that. For
consolidation under each versioning strategy, a pair at the limit merges, pairs above it (including those whose
prefixes shrink on merging) stay separate, and repeated publications preserve that shape and every stored slot.

### FMT-605 — Answers and read work of the aggregate structure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TemporalAggregateParts.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateParts.java):`PointReader`; [TemporalAggregateIndexes.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/TemporalAggregateIndexes.java)
- **Verified by:** [TemporalAggregatePartPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartPropertyTest.java):`partsHaveTheBytesAndAnswersOfThePlainModel`; [TemporalAggregatePartFormatConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePartFormatConformanceTest.java):`aDeltaIsEmptyOnlyIfItsChangesCancelInEveryLane`, `aTailCountsAValueInItsOwnLane`, `tailIntervalsOutsideTheDomainAreRefused`, `aFoldLooksUpAChunkOncePerRowAndVector`, `anAnswerForSomeLanesIsThePartOfTheWholeAnswer`, `aPointReadReadsNoNumberItWasNotAskedFor`, `aLentChunkThatChangedHandsIsReadAgain`; [TemporalAggregatePackingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregatePackingTest.java):`aLentChunkGivesTheWordsOctetsAndNumbersOfItsBytes`, `aFieldOfALentChunkIsTheFieldOfItsBytes`, `theFieldsOfALentChunkAreCountedAsInItsBytes`; [TemporalAggregateStorageStrategyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateStorageStrategyTest.java):`everyRevisionKeepsItsAnswers`; [TemporalAggregatePointWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/TemporalAggregatePointWorkBudgetTest.java):`smallGroupsOverWholeDays`, `largeGroupsOverTimesOfDay`; [TemporalAggregateLentReadAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateLentReadAllocationTest.java):`totalsOfALentChunkAreReadInPlace`, `aPartWithoutContentIsReadInPlace`; [TemporalAggregateSingleFunctionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TemporalAggregateSingleFunctionTest.java):`oneFunctionOfOneField`; [TemporalAggregateLentChunkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/TemporalAggregateLentChunkTest.java); [TemporalAggregateGroupScanWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/TemporalAggregateGroupScanWorkBudgetTest.java):`aColdReadOfAllGroupsFetchesItsLeavesTogether`; [TemporalAggregateGroupWindowWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/TemporalAggregateGroupWindowWorkBudgetTest.java); [PagesReadTogetherConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/PagesReadTogetherConformanceTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The limits of the work budget are the counts of format 5 for the same histories. Timings are not evidence of this requirement; a paired measurement on a quiet machine is still to come. [Work compared with main](../docs/TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main) lists what is known to cost more.

The stored form MUST NOT change an answer. For every group and every coordinate, the record count, the
presence, the 128-bit sum, the minimum and the maximum MUST equal those of the live records, whatever
the split into checkpoint and deltas, after inserts, updates and deletes, under every versioning
strategy, after a revert and after a cold reopen.

A point read MUST decode in place: it MUST NOT unpack a column or a table before it reads it. It MUST
read only what its answer needs. A caller names the lanes whose present values, whose sums and whose
extrema it asks for; a sum and extrema need the present values of their lane. Of every part the read
takes the endpoint count, the base of the coordinates and, in a tree part with an extrema lane, the
node count and the vector bits. It reads the base of the record counts and the bases of what was asked
only if an endpoint lies at or before its coordinate. It reads nodes, vectors and candidates only for
lanes whose extrema were asked, and candidates only if an endpoint lies at or before its coordinate.
It MUST NOT read a base, a sum, a vector or a candidate that was not asked. The record count is always
answered; what was not asked is answered as no present value, the sum 0 and no extrema. Over the
histories of the acceptance criteria, point reads MUST NOT read more chunks than they did in the
eight-byte form (format 5), and MUST NOT allocate more bytes. A fold MUST NOT look up a chunk for every
field: at most twice for each endpoint, once and once more for each extrema lane for each node, and twice
for each chunk. The rules for lag, admission and refusal (TXN-612) do not depend on the form.

**Chunks read where they are stored.** A store can lend the first chunk of a part: the bytes where its
leaf holds them, which another writer of the page cache can replace while they are read. A point read
that asks for no extrema MUST take the totals of a part of one chunk from lent bytes if the store
lends: it MUST NOT copy the chunk and MUST NOT allocate for it. After the read it MUST ask the store
whether the lent bytes were the stored ones. Before the store has confirmed them, the read MUST NOT add
their row to the answer and MUST NOT refuse the part: bytes of other content can break any rule of
FMT-604. If they were not the stored ones, it MUST read the chunk again, at most 16 times in all, and
then fail with an error that says that the leaf did not stabilize. Lent bytes are read with the
checks of FMT-604 and give the answer of the same bytes in an array. A part of several chunks and a
read that asks for extrema take a copy of each chunk, as before; a first chunk of 2,048 bytes belongs
to a part of several chunks and is not read where it is stored.

**Leaves read together.** A read of all groups takes the first chunk of every part of each group that
has records. As soon as one of these reads had to fetch a page from the file, the read MUST fetch the
pages for the groups that follow together: for up to 1,024 groups at a time, and no further group once
they have 4,096 parts, it goes down the tree with all keys level by level and asks the file once for the
missing pages of a level, in the order in which they lie there, and once for the older fragments of
these pages. Pages at most 64 KiB apart then come with one read. It MUST NOT fetch a page that none of
these parts lies under, and MUST NOT go down the tree a second time for a group while no page is
missing. The leaves of the group heads come with their siblings: two at first, then twice as many each
time, up to 16, so that no more leaves are fetched behind the last head than were needed before it.
Fetching together is work done ahead and no answer: a page that cannot be read this way is left to the
read that needs it, which refuses it as before.

**Acceptance criteria.** Compare every answer with a plain list of records over random histories. Count
chunk reads and allocated bytes of point reads over the same parts in both forms. Count the reads of a
cold read of all groups under every versioning strategy, with parts that several commits wrote: they
stay far below the number of leaves, the answers are those of a read of one leaf at a time, a second
read of all groups fetches nothing and asks for nothing together, and a failure of the common read
changes no answer.

## Exported form of a history (FMT-701 to FMT-705)

### FMT-701 — Exported form of a history

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HistoryExport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryExport.java); [ExportLines.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/ExportLines.java); [ImportLines.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/ImportLines.java)
- **Verified by:** [ExportedFormConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/ExportedFormConformanceTest.java) (a reader written from this section alone, with a JSON parser and SHA-256 and nothing of SirixDB, rebuilds every revision); [DamagedExportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/DamagedExportConformanceTest.java) (a cut at every line and a changed byte in every line are refused with their place).
- **Evidence class:** code+test (local execution)
- **Gap/note:** The form is defined for JSON resources. XML resources are not covered: their records need lines of their own (attributes, namespaces, processing instructions, qualified names), which a later form version adds.

An export is one stream of *lines*: UTF-8 text, each line one JSON object (RFC 8259) without
insignificant white space, ended by one line feed. It holds one or more resources, one after the
other. The first member of an object names the kind of the line. No line depends on a later one,
so the stream can be written and read once from front to back.

| Line | Members after the first, in this order | Meaning |
|---|---|---|
| `{"sirixExport":1,…}` | `databaseType` (`"JSON"`) | first line; the number is the form version |
| `{"resource":"<name>",…}` | `settings` (object, FMT-704), `revisions` (number of the newest one) | begins a resource; the lines up to the next `resource` or `end` line belong to it |
| `{"revision":<r>,…}` | `committed`, `author`, `message`, `reverted`, `maxNodeKey`, `maxPathKey` | begins revision *r*; the lines up to the next `revision`, `resource` or `end` line describe it |
| `{"indexes":[…]}` | none | every index definition of this revision, by type and id, each as the XML text of its `index` element; written only when they differ from the revision before |
| `{"path":<key>,…}`, `{"removedPath":<key>}` | below | an added or changed, or a removed, class of the path summary |
| `{"node":<key>,…}`, `{"removed":<key>}` | below | the node as it is in this revision, added or changed; or a node that is not part of it any more |
| `{"history":<key>,…}`, `{"removedHistory":<key>}` | `keep`, `add` | the stored node history of a resource that keeps one: the first `keep` revisions of the entry before, followed by the revisions in `add`; they ascend strictly, because a revision is listed once however often its commit wrote the node (VER-207) |
| `{"keptName":<key>,…}`, `{"releasedName":<key>}` | `name` | the dictionary entry of a removed name that stays taken (FMT-503) since this revision, by its name key; or an entry that was kept in the revision before and is not any more |
| `{"check":<n>,…}` | `sha256` | the *n* lines before this one are complete |
| `{"end":<n>,…}` | `sha256` | last line; the *n* lines before it are the whole export |

**Revisions.** The revisions of a resource MUST follow each other from 0 to `revisions` without a
gap. `committed` is the effective commit timestamp (VER-201) as an ISO 8601 instant in UTC with all
its microseconds. `author` is an object with `name` and `id` (a UUID) and is absent when the commit
recorded no user. `message` is absent when the commit recorded none; an empty message is `""`.
`reverted` is present, and `true`, exactly when the commit published a revert (FMT-209).
`maxNodeKey` is the highest node key allocated so far, by a revert left as it was. `maxPathKey` is the
same for the classes of the path summary and is present exactly when the resource keeps one.

**Content.** Revision 0 is the empty resource that its creation committed. It has no content lines.
Revision 1 lists every node. Every later revision lists the *changes* against the revision directly
before it: a `node` line holds the complete node, never a part of it, and a node without a line is
unchanged. Applying the lines of revisions 1 to *r* to an empty map from key to node therefore gives
exactly the document of revision *r*. Within a revision the lines MUST come in the order of the
table: `indexes`, then the path lines, then the node lines, then the history lines, then the lines of
kept names. In each of the four groups the lines, those that add and those that remove, come by ascending key, and a key MUST
NOT occur twice. One walk over the changed record pages gives this order, so nothing is sorted.

**Text.** In a string, `"` and `\` are written as `\"` and `\\`, a control character as `\u00` with two
lowercase digits, and every other character as itself. A string that is no Unicode text cannot be
exported.

**Nodes.** Keys are the node keys of the resource. The members come in the order of this table. A
member that has the value given here as *absent* MUST be left out.

| Member | Value | Absent means |
|---|---|---|
| `kind` | `document`, `object`, `array`, `string`, `number`, `boolean`, `null` | never absent |
| `name` | field name; the node is the field and its value in one | not a field of an object |
| `nameKey` | key of the name in the dictionary; exactly with `name` | no name |
| `parent`, `left`, `right`, `first`, `last` | node keys of the parent, the siblings, the first and the last child | there is none |
| `children`, `descendants` | stored counts | 0, or not stored (FMT-704) |
| `path` | key of the node's class in the path summary; 0 for a node that belongs to none, and for every node of a resource without a path summary | none |
| `previous`, `modified` | revision stamps of the node (VER-206) | none |
| `hash` | node hash, 16 lowercase hexadecimal digits | 0, or not stored |
| `dewey` | DeweyID, divisions joined by `.` | not stored |
| `value` | for `string` a string, for `boolean` a boolean, for `number` a JSON number | not one of these kinds |
| `type` | for `number`: `int`, `long`, `float`, `double`, `integer` (any size) or `decimal` (any size and scale) | not a number |

A resource holds no `float` or `double` that JSON has no number for (TXN-921), so the form has no text
for one and an import MUST refuse it. The digits of a number are exact: reading them as the named type gives the stored
value, and for `decimal` also its scale.

**Paths.** A `path` line has `kind`, `name`, `nameKey`, `parent`, `left`, `right`, `first`, `last`,
`children`, `descendants`, `level`, `references`, `nameRepeated`, `previous` and `modified`, in this order and with the
rules above; `level` and `references` are absent when they are 0. `nameRepeated` is present, and `true`, exactly when the
class has the flag of a repeated name ([FMT-506](#fmt-506--the-flag-of-a-repeated-member-name)); only a `field` can have it. `kind` is `document` for class 0, the
root of the summary, `field` for the class of a field, and `array` for the class of an array.

**Kept names.** A name key can stay taken although no node carries its name, and which ones do depends
on the edits inside the commits, not on the content of the revisions (FMT-503). Without these lines a
reader could not tell where the walk for a name goes on, and a copy would give the next node with the
name another key than the source. Most histories have no such line.

**Checks.** `sha256` is the SHA-256 digest, in lowercase hexadecimal, of every byte of the stream
before the line that holds it. A `check` line MUST end every revision, and at most 4096 other lines
may lie between two check lines. `head -n <n> | sha256sum` therefore verifies an export up to its
line *n* without SirixDB.

**Damage.** A reader MUST refuse a stream whose last line is not an `end` line ended by a line feed,
that holds bytes after it, whose digest or line count at any `check` or `end` line differs, that
holds a line, member, value or order this section does not allow, or whose form version it does not
know. The refusal MUST name the place: the line, or the first and last line between the last
matching check and the failing one, their byte offsets, and the resource and revision they belong
to. The digest protects against damage, not against a person who rewrites content and digest.

The form names no page, page key, page offset, fragment or codec of the stored format. A change of
the disk format MUST NOT change the form version, and a change of this section that a reader of
version 1 cannot read MUST raise it.

**Why this form.** Counted for *R* revisions of a document of *N* nodes with *C* changed nodes per
commit: a full copy per revision writes and reads *R·N* nodes; a full first revision with changed
nodes writes *N + R·C* and is written from the difference of two page tries, which skips every
subtree both share. A log of the operations would be smaller for moves and renames, but SirixDB does
not store the operations, and replaying them could not promise the same node keys, revision stamps
and DeweyIDs. A history per node needs the whole history sorted by node, which no stream in commit
order can do with bounded memory. Values, not pages, are written, because page images would tie the
file to one disk format; that is what a backup is (TXN-613). PostgreSQL (`pg_dump`), SQLite
(`.dump`) and MongoDB (`mongodump`) export the newest state only, so they give no model for a
history; Dolt and Datomic replay commits or transactions in order, as this form does.

### FMT-702 — Export

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HistoryExport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryExport.java)
- **Verified by:** [HistoryTransferPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryTransferPropertyTest.java); [HistoryExportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryExportConformanceTest.java) (refusals, unchanged source, export beside a writer, readers released); [HistoryTransferWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HistoryTransferWorkBudgetTest.java) (nodes read per revision, records held in memory).
- **Evidence class:** code+test (local execution)
- **Gap/note:** The REST API has no export. An export of a resource with a vector index is refused, because its embeddings are supplied by the caller and cannot be derived from the document.

An export MUST write one resource, or every resource of a database in the order of their names, in
the form of FMT-701. It covers every revision committed when the export of that resource begins; a
commit that follows is not part of it and MUST NOT disturb it. The same history MUST always give the
same bytes. The source MUST stay unchanged.

An export MUST hold a bounded number of nodes in memory, whatever the size of the document, of a
commit or of the history. For revisions after the first it MUST read only the nodes of record pages
that differ between the two revisions.

An export MUST refuse, before the first byte of the resource and naming the resource:

- a resource with a revision that was pruned, naming the oldest revision readable after it: a history
  that is not complete is never exported as one;
- an XML resource, and a resource with a `VECTOR` index in any revision, whether or not its index
  definitions name it;
- a resource that is stored encrypted, unless the caller states that a plaintext export is wanted;
  the export holds no key and no ciphertext.

Internal resources that hold the temporal aggregates of another one are not exported (TXN-613). They
are built again from it. An export of a database with an in-memory resource includes it.

### FMT-703 — Import

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HistoryImport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryImport.java); [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`importRevision`
- **Verified by:** [HistoryTransferPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryTransferPropertyTest.java) (random histories against the source and a plain model; the export of the import has the bytes of the export); [HistoryImportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryImportConformanceTest.java); [HistoryTransferQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/HistoryTransferQueryTest.java) (queries of every revision, with and without indexes); [DamagedExportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/DamagedExportConformanceTest.java) (nothing is left after a refusal); [HistoryTransferWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HistoryTransferWorkBudgetTest.java).
- **Evidence class:** code+test (local execution)
- **Gap/note:** The adjustment of a tied or regressing source timestamp (FMT-402) is not implemented: the original value would need a new persisted field. No 1.0 store has such timestamps (VER-204), so an export never holds them; the import refuses a stream that does. The nodes that one revision after the first load changes are held in memory while that revision is imported.

An import MUST read a stream of FMT-701 and write its resources into a new database or into an
existing one. It MUST create every resource itself and MUST refuse a name that exists. When a stream
holds exactly one resource, the caller MAY give it another name.

An import commits the revisions in order, one commit for each, with the revision number, the commit
timestamp, the author and the message of the source, also for revision 0 and also when the resource
does not allow callers to supply commit timestamps. Whoever runs the import is recorded nowhere in
the history. It MUST refuse a revision whose timestamp is not later than that of the revision before
it, naming the revision.

After an import, every read, query, comparison and history question MUST have the same answer in the
copy as in the source, in every revision, and an export of the copy MUST have the same bytes as the
export of the source under the same name. The copy MUST accept further commits, and they MUST
allocate the node keys that the source would allocate.

An import is complete or it leaves nothing. When it fails for any reason, a resource it created MUST
be removed, a database it created MUST be removed, and resources that existed before MUST be
unchanged. It MUST NOT report success before the `end` line was verified. A process that ends during an
import can leave the first revisions of a resource behind; it is a valid resource with fewer
revisions than the export states, and MUST be removed before the import is repeated.

The first revision that loads content into the empty document MUST be imported with a bounded number
of nodes in memory, whatever its size. Every other revision MAY hold the nodes it changes. The links,
kinds, counts and DeweyIDs of the imported nodes MUST be checked against each other before a revision
is committed, and so MUST the links of the classes of the path summary. Every name of a revision MUST
be found at its key by the walk of FMT-503, and a kept name MUST be one that FMT-503 keeps. A stream whose nodes or
classes form no tree is refused. A node keeps its kind for as long as it has its key, and a line that
states another kind for one MUST be refused.

### FMT-704 — What an import carries, rebuilds and leaves out

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ExportedSettings.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/ExportedSettings.java); [HistoryImport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryImport.java)
- **Verified by:** [HistoryTransferPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryTransferPropertyTest.java); [HistoryImportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/HistoryImportConformanceTest.java); [TransferredIndexesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/TransferredIndexesConformanceTest.java); [TransferredStatisticsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/TransferredStatisticsConformanceTest.java); [HistoryTransferQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/HistoryTransferQueryTest.java) (the temporal aggregate of the copy serves).
- **Evidence class:** code+test (local execution)
- **Gap/note:** Changing a setting during an import, which CONF-110 names for `descendantCounts`, is not implemented.

**Carried**, because a caller can see them and no computation from the content gives them back: node
keys and the highest allocated one, the links and stored counts, DeweyIDs, revision stamps, the
stored node history, name keys and the names that keep theirs without a node (FMT-503), the classes of
the path summary with their keys and the flag of a repeated name (FMT-506), which stays when the second member
is gone, whether a commit published a revert, and the definitions of the secondary indexes with their ids in the revision that
created, changed or dropped them.

Node hashes are carried too. They depend on the content and on the hash function, which the settings
name; an import MUST refuse a hash function it does not implement. Computing them again would read
every ancestor of every change and could only confirm what the digest already protects.

**Rebuilt**, because the content determines them and their stored form belongs to the disk format:
the secondary indexes of every kind but `VECTOR`, in the revision whose definitions first name them,
and their maintenance in every later one; the temporal aggregates; and the statistics of the path
summary. A statistic answers exactly or not at all, so a query gives the same result over rebuilt
ones. A revision that changes no value of a class MUST leave the statistics of the class as exact as
they were. An index id that a revert set free and a later revision used again is built from an empty tree;
for a temporal aggregate, whose ids are never used twice, the import refuses such a history. What a
definition says about values that its index leaves out is carried: an index that the source calls
incomplete is incomplete in the copy, too, and one that the source calls complete is built complete.

**Settings.** `settings` holds the members of CONF-102 under their names, except these:
`binaryEncoding`, `persistenter`, `resourceID`, `aggregateKernel` and `checksum` describe the store
and not the data; `resourceUuid` and `incarnationId` are the identity of one installation, and the
import gives the copy its own, so that no token or cache entry of the source is valid for it.
`byteHandlers` is the list of the handler names `lz4`, `deflate` and `encryption` without their keys.
An import of a resource with `encryption` creates a new key. An unknown,
missing or repeated member MUST be refused. The content of an `extensions` object is not exported,
because no reader of the settings retains it (CONF-102). Of the database settings (CONF-103) only
`databaseType` is part of the stream. `ID` and `databaseId` belong to one installation, and
`maxSegmentAllocationSize` bounds its memory: a database that the import creates gets its own, and an
existing one keeps them.

**Left out:** the update-diff files, which are a cache (FMT-218); a comparison computes its answer
without them. Page layout, page salts and checksums are those of the importing store.

### FMT-705 — Export and import on the command line

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Export.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/Export.kt); [Import.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/Import.kt)
- **Verified by:** [ExportImportTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/ExportImportTest.kt).
- **Evidence class:** code+test (local execution)
- **Gap/note:** None.

`sirix-cli -l <database> export <file> [-r <resource>] [--allow-plaintext]` MUST write the export of
the database, or of one resource, to a new file. It MUST refuse a file that exists. When the export
fails, the file MUST NOT be left behind. It reports success only when the file has been forced to the
device. `sirix-cli -l <database> import <file> [-r <name>]` MUST
import the file. It creates the database when the location does not exist and otherwise adds the
resources to it; `-r` gives the only resource of the file another name. Both MUST print each
resource with its newest revision, MUST leave neither the database nor the file open, and MUST end
with an error and its place when the import refuses the file.

## Wire tables (FMT-102, FMT-104, FMT-106, FMT-209)

| Superblock offset | Width | Meaning |
|---|---|---|
| 0 | 8 | ASCII `SIRIXDB!` |
| 8 | 4 | layout version 0 |
| 12 | 1 | role 0 data / 1 revisions |
| 13 | 3 | zero spare bytes |
| 16 | 4 | endian check 0x01020304 |
| 20 | 4 | data slot size 4096 / revision stride 32 |
| 24 | 8 | PRIMARY offset 4096 for data / 0 for revisions |
| 32 | 8 | content start 12288 for data / 4096 for revisions |
| 40 | 16 | resource UUID, most-significant then least-significant 64-bit words |
| 56 | 8 | XXH3-64 of bytes [0,56) |

The last-revert revision (FMT-209) is one page-extension entry on the revision root page.
Its tag is kind-local and optional: bit 0x40 set, required bit 0x80 clear.

| Field | Width | Meaning |
|---|---|---|
| tag | 1 | 0x41, kind-local optional revision-root entry |
| length | stop-bit | 4 |
| payload[0..4) | 4 | last-revert revision, little-endian u32 |

| Feature word | Bit | Name | Meaning |
|---|---|---|---|
| readOnlyCompat | 0 (0x00000001) | conditional-write metadata | the store carries the FMT-209 last-revert entry; an engine that does not maintain it may read but MUST NOT write |

The revision ring occupies the last 768 bytes of each beacon slot. Its entry layout is
revision u32, reserved-zero u32, root offset i64, timestamp i64, revision-record checksum i64,
root hash i64, then tail-entry checksum i64. IOStorage's `tailLogEntryChecksum` and numeric constants
are the current encoder evidence; the ring is bounded to 16 recent records.

## Deferred release implementation

- FMT-102/401/402: the single-format baseline, the removal of the zero UUID/stride exceptions and history-preserving export/import are decided. The removal, the scoped refusal checks above and the export and import of JSON resources (FMT-701 to FMT-705) are implemented here; complete envelope discovery before destructive repair remains task `sirix-repair-format-gate`. Remaining export/import implementation and evidence gaps are owned by [FMT-402](#fmt-402--history-preserving-export-and-import).
- FMT-302: the numeric bound and indirect-level height convention are decided. Enforcing the key-derived bound and rejecting undefined discriminative positions remain implementation/test gaps, not open product choices.
- FMT-305: the cross-kind/layout-boundary conformance sweep remains planned; see the [requirement and current evidence](#fmt-305--hot-routable-key-bound). Widening the bound later would need the leading-bit field read as unsigned (8192 bytes) or a per-node base for `MULTI_MASK` extraction positions (65536 bytes), so it is a format decision rather than a later addition.
- FMT-306: exact stored heights and outer-spine continuity are decided and implemented in the writer and in commit-time normalization. The shared invariant validator checks exact stored heights. Refusing an inexact height on decode and the broader planned conformance case remain implementation/test gaps, not open product choices.
- FMT-208: the inventory, the generator, the checks and the freeze command are implemented ([FMT-405](#fmt-405--inventory-of-the-frozen-corpus) to [FMT-408](#fmt-408--the-freeze-and-the-frozen-files)). The [inventory](FMT-corpus-inventory.md#forms-that-block-the-freeze) owns the remaining blockers; the maintainer freezes the corpus when they are resolved and the format is final.
- FMT-209: implementation evidence and remaining gaps are owned by [the requirement](#fmt-209--conditional-write-resource-metadata). Review its [tag and feature-bit assignments](#wire-tables-fmt-102-fmt-104-fmt-106-fmt-209) before the format freeze; TXN-311 cannot be retrofitted compatibly afterwards.
- Node hash defaults are owned by [CONF-104](CONF-configuration.md#conf-104--current-creation-defaults).
- FMT-224 to FMT-226, FMT-403, FMT-404: the reservations, the compatibility rules after 1.0 and the single-form rule are decided and implemented here. What remains is owned by the requirements: running a released 1.0 reader against stores a later head writes ([FMT-403](#fmt-403--compatibility-after-10)), the frozen corpus (FMT-208), and the lenient readers that [FMT-404](#fmt-404--one-form-of-every-persisted-structure) lists as not changed.
- FMT-501: the record layout, its encoders, its decoders and its golden vectors are implemented (descendant-count step 2). The corpus has a member for each of its three cases: `json-counts-without-hashes`, `json-counts-with-hashes` and `json-without-counts`. The path-summary record follows the same gate, and these members exercise it.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| FMT-101 | [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) **Planned:** FormatFileSetConformance: inspect a JSON and XML resource after creation, commit, cold reopen and backup restore. | partial |
| FMT-102 | See [FMT-102 evidence and remaining gaps](#fmt-102--superblock-bytes). | See requirement |
| FMT-103 | [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`uberPageBytesArePinned` **Planned:** BeaconSelectionConformance: valid older PRIMARY plus newer SECONDARY, torn each slot, both invalid, and first-commit cases on both persistent backends. | designed |
| FMT-104 | [RevisionRootPageHashValidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRootPageHashValidationTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java) **Planned:** RevisionRecordGoldenTest: independent exact byte vector including tombstone, one-microsecond distinctions, corruption of each identity word and recovery round trips. | designed |
| FMT-105 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java) | partial |
| FMT-106 | [TwoCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/TwoCrashRecoveryTest.java); [LazyRevisionRecordRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/LazyRevisionRecordRecoveryTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java) | partial |
| FMT-107 | [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`uberPageBytesArePinned`; [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [LazyRevisionRecordRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/LazyRevisionRecordRecoveryTest.java) **Planned:** BeaconFrameConformance: independent length/payload/hash byte vectors and boundary lengths adjacent to the tail-log region. | partial |
| FMT-108 | [PreallocatedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/PreallocatedCommitTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java) | designed |
| FMT-201 | [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`pageKindIdsArePinned`; [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`nodeKindIdsArePinned`; [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`indexTypeIdsArePinned`; [BinaryEncodingVersionStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/BinaryEncodingVersionStrictTest.java); [StrictReferenceFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StrictReferenceFormatTest.java) | partial |
| FMT-202 | [NativePageChecksumTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/NativePageChecksumTest.java); [NativePageChecksumCompatibilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/NativePageChecksumCompatibilityTest.java); [RevisionRootPageHashValidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRootPageHashValidationTest.java); [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java) **Planned:** FrameCorruptionConformance: negative/oversized/truncated lengths, bit flips, compressed and uncompressed images; compare FILE_CHANNEL and MEMORY_MAPPED failures. | partial |
| FMT-203 | [PageExtensionsWriterTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageExtensionsWriterTest.java); [PageKindTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/PageKindTest.java):`optionalExtensionsPreserveSaltAndRecordsWhileRequiredEntriesRefuse` **Planned:** ExtensionReadConformance: all truncation positions, repeated/decreasing tags, oversized/overflowing lengths, required versus optional tags and rewritten bytes. | partial |
| FMT-204 | [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java):`everyUnknownBitFollowsTheAccessMatrix`; [InterruptedFirstCommitRecoveryStoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryStoreFeaturesTest.java) | partial |
| FMT-205 | [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java) | partial |
| FMT-206 | [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`deterministicRecordPageSaltIsPinned`; [RecordPageSaltSourceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageSaltSourceTest.java); [RecordPageSaltAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageSaltAllocationTest.java) | partial |
| FMT-207 | [StrictReferenceFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StrictReferenceFormatTest.java) **Planned:** StrictReaderFuzzTest: fixed-seed byte mutations, all prefix truncations and differential heap/segment decoders; no unbounded allocation from counts. | partial |
| FMT-208 | See [FMT-208 evidence and remaining gaps](#fmt-208--composite-formats-and-codecs). | partial |
| FMT-209 | See [FMT-209 evidence and remaining gaps](#fmt-209--conditional-write-resource-metadata). | partial |
| FMT-210 | See [FMT-210 evidence and remaining gaps](#fmt-210--hot-leaf-envelope). | partial |
| FMT-211 | See [FMT-211 evidence and remaining gaps](#fmt-211--hot-leaf-framing). | partial |
| FMT-216 | See [FMT-216 evidence and remaining gaps](#fmt-216--projection-overflow-envelope-and-codecs). | partial |
| FMT-217 | See [FMT-217 evidence and remaining gaps](#fmt-217--hot-and-projection-writer-conformance). | partial |
| FMT-218 | See [FMT-218 evidence and remaining gaps](#fmt-218--update-diff-sidecar-identity). | partial |
| FMT-219 | See [FMT-219 evidence and remaining gaps](#fmt-219--number-type-tags). | partial |
| FMT-220 | See [FMT-220 evidence and remaining gaps](#fmt-220--reserved-zstandard-codec-id). | partial |
| FMT-221 | See [FMT-221 evidence and remaining gaps](#fmt-221--reserved-indirect-page-reference-form-flag). | partial |
| FMT-222 | See [FMT-222 evidence and remaining gaps](#fmt-222--reserved-store-feature-bit-for-access-group-encryption). | partial |
| FMT-223 | See [FMT-223 evidence and remaining gaps](#fmt-223--reserved-page-extension-tags-for-key-generation-access-group-and-per-record-key-ids). | partial |
| FMT-224 | See [FMT-224 evidence and remaining gaps](#fmt-224--retired-identifiers). | partial |
| FMT-225 | See [FMT-225 evidence and remaining gaps](#fmt-225--identifiers-feature-bits-and-extension-tags-reserved-for-erasure-retention-and-ledger-hashes). | partial |
| FMT-226 | See [FMT-226 evidence and remaining gaps](#fmt-226--reserved-header-fields). | partial |
| FMT-228 | See [FMT-228 evidence and remaining gaps](#fmt-228--compact-reference-block). | partial |
| FMT-229 | See [FMT-229 evidence and remaining gaps](#fmt-229--strict-decoding-of-the-reference-block). | partial |
| FMT-230 | See [FMT-230 evidence and remaining gaps](#fmt-230--size-of-a-stored-reference-block). | partial |
| FMT-231 | See [FMT-231 evidence and remaining gaps](#fmt-231--owner-link-form-of-an-indirect-page). | open |
| FMT-232 | See [FMT-232 evidence and remaining gaps](#fmt-232--read-cost-of-owner-links). | open |
| FMT-233 | See [FMT-233 evidence and remaining gaps](#fmt-233--hot-leaf-sections). | partial |
| FMT-234 | See [FMT-234 evidence and remaining gaps](#fmt-234--hot-leaf-key-section). | partial |
| FMT-235 | See [FMT-235 evidence and remaining gaps](#fmt-235--hot-leaf-value-sections). | partial |
| FMT-236 | See [FMT-236 evidence and remaining gaps](#fmt-236--hot-leaves-are-read-as-stored). | partial |
| FMT-237 | See [FMT-237 evidence and remaining gaps](#fmt-237--change-log-slab-columns). | partial |
| FMT-238 | See [FMT-238 evidence and remaining gaps](#fmt-238--change-log-flag-blocks). | partial |
| FMT-239 | [ChangeLogLeafLaneTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogLeafLaneTest.java) | partial |
| FMT-240 | See [FMT-240 evidence and remaining gaps](#fmt-240--integer-lane-of-a-projection-column-body). | partial |
| FMT-241 | See [FMT-241 evidence and remaining gaps](#fmt-241--node-history-page). | partial |
| FMT-242 | See [FMT-242 evidence and remaining gaps](#fmt-242--refusal-of-a-damaged-node-history-page). | partial |
| FMT-243 | See [FMT-243 evidence and remaining gaps](#fmt-243--node-history-is-read-in-place). | partial |
| FMT-244 | See [FMT-244 evidence and remaining gaps](#fmt-244--joined-lists-of-a-node-history-page). | partial |
| FMT-245 | [RecordPageHeadConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageHeadConformanceTest.java) | partial |
| FMT-246 | [MetadataPageLengthsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/MetadataPageLengthsConformanceTest.java) | partial |
| FMT-247 | [LastRevisionNumberConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/LastRevisionNumberConformanceTest.java) | partial |
| FMT-248 | [UnreadablePageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/UnreadablePageConformanceTest.java) | partial |
| FMT-249 | [PageChecksumConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/PageChecksumConformanceTest.java); [CompactReferenceBlockTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockTest.java); [CompactReferenceBlockStrictTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/CompactReferenceBlockStrictTest.java); [NodeHistoryPageConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/NodeHistoryPageConformanceTest.java); [OverflowSlotSidecarWireTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/OverflowSlotSidecarWireTest.java) | partial |
| FMT-250 | See [FMT-250 evidence and remaining gaps](#fmt-250--numbers-and-lanes-of-a-record-page). | partial |
| FMT-251 | See [FMT-251 evidence and remaining gaps](#fmt-251--parts-of-a-record-page). | partial |
| FMT-252 | See [FMT-252 evidence and remaining gaps](#fmt-252--the-body-of-a-record-page-and-its-frames). | partial |
| FMT-253 | See [FMT-253 evidence and remaining gaps](#fmt-253--slot-directory-templates-and-heap). | partial |
| FMT-254 | See [FMT-254 evidence and remaining gaps](#fmt-254--column-of-node-keys). | partial |
| FMT-255 | See [FMT-255 evidence and remaining gaps](#fmt-255--column-of-path-numbers). | partial |
| FMT-256 | See [FMT-256 evidence and remaining gaps](#fmt-256--values-and-names-that-stand-in-a-region). | partial |
| FMT-257 | See [FMT-257 evidence and remaining gaps](#fmt-257--the-region-table-and-region-kinds-a-reader-does-not-know). | partial |
| FMT-258 | See [FMT-258 evidence and remaining gaps](#fmt-258--regions-of-numbers-and-of-their-bounds). | partial |
| FMT-259 | See [FMT-259 evidence and remaining gaps](#fmt-259--region-of-texts). | partial |
| FMT-292 | See [FMT-292 evidence and remaining gaps](#fmt-292--regions-of-name-keys-and-of-booleans). | partial |
| FMT-293 | See [FMT-293 evidence and remaining gaps](#fmt-293--regions-that-repeat-the-records). | partial |
| FMT-294 | See [FMT-294 evidence and remaining gaps](#fmt-294--records-outside-of-their-page). | partial |
| FMT-295 | See [FMT-295 evidence and remaining gaps](#fmt-295--fields-of-the-records-with-a-field-table). | partial |
| FMT-296 | See [FMT-296 evidence and remaining gaps](#fmt-296--raw-form-of-document-records). | partial |
| FMT-297 | See [FMT-297 evidence and remaining gaps](#fmt-297--records-of-the-engines-own-structures). | partial |
| FMT-298 | See [FMT-298 evidence and remaining gaps](#fmt-298--byte-handlers-order-deflate-and-lz4). | partial |
| FMT-299 | See [FMT-299 evidence and remaining gaps](#fmt-299--the-encrypted-stream). | partial |
| FMT-300 | See [FMT-300 evidence and remaining gaps](#fmt-300--assigned-numbers). | partial |
| FMT-290 | See [FMT-290 evidence and remaining gaps](#fmt-290--long-posting-lists). | partial |
| FMT-291 | See [FMT-291 evidence and remaining gaps](#fmt-291--keys-of-the-live-names). | partial |
| FMT-260 | See [FMT-260 evidence and remaining gaps](#fmt-260--row-page). | partial |
| FMT-261 | See [FMT-261 evidence and remaining gaps](#fmt-261--rows-and-shapes). | partial |
| FMT-262 | See [FMT-262 evidence and remaining gaps](#fmt-262--body-of-a-row-page). | partial |
| FMT-263 | See [FMT-263 evidence and remaining gaps](#fmt-263--value-classes). | partial |
| FMT-264 | See [FMT-264 evidence and remaining gaps](#fmt-264--words-of-rows-and-values). | partial |
| FMT-265 | See [FMT-265 evidence and remaining gaps](#fmt-265--choice-of-the-form-and-limits). | partial |
| FMT-266 | See [FMT-266 evidence and remaining gaps](#fmt-266--shape-table). | partial |
| FMT-267 | See [FMT-267 evidence and remaining gaps](#fmt-267--life-of-the-shape-table). | partial |
| FMT-268 | See [FMT-268 evidence and remaining gaps](#fmt-268--refusal-of-a-damaged-row-page-or-shape-table). | partial |
| FMT-269 | See [FMT-269 evidence and remaining gaps](#fmt-269--room-left-in-the-row-form). | partial |
| FMT-270 | See [FMT-270 evidence and remaining gaps](#fmt-270--recovery-export-and-page-tools-with-shapes). | partial |
| FMT-271 | See [FMT-271 evidence and remaining gaps](#fmt-271--cost-of-the-row-form-where-it-is-not-used). | partial |
| FMT-272 | See [FMT-272 evidence and remaining gaps](#fmt-272--row-pages-are-read-in-place). | partial |
| FMT-273 | See [FMT-273 evidence and remaining gaps](#fmt-273--no-record-is-lost-by-the-row-form). | partial |
| FMT-274 | See [FMT-274 evidence and remaining gaps](#fmt-274--value-page). | partial |
| FMT-275 | See [FMT-275 evidence and remaining gaps](#fmt-275--life-of-the-value-page). | partial |
| FMT-276 | See [FMT-276 evidence and remaining gaps](#fmt-276--recovery-export-page-tools-and-erasure-with-a-value-page). | partial |
| FMT-277 | See [FMT-277 evidence and remaining gaps](#fmt-277--cost-of-the-value-page). | partial |
| FMT-278 | See [FMT-278 evidence and remaining gaps](#fmt-278--packed-text-columns). | partial |
| FMT-279 | See [FMT-279 evidence and remaining gaps](#fmt-279--scans-read-rows). | partial |
| FMT-280 | See [FMT-280 evidence and remaining gaps](#fmt-280--what-a-change-costs). | partial |
| FMT-301 | [HOTInvariantValidator.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidator.java); [HOTInvariantValidatorChecksTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidatorChecksTest.java); [HOTHeightOptimalTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTHeightOptimalTest.java) **Planned:** HOTFanoutConformance: inject one-child nodes at every production constructor/decoder/publish boundary; delete down to one child, cold reopen, then scan and point lookup. | designed |
| FMT-302 | [HOTInvariantValidatorChecksTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidatorChecksTest.java); [HOTHeightOptimalTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTHeightOptimalTest.java); [HOTStructuralPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStructuralPropertyTest.java) **Planned:** HOTHeightBoundConformance: independent encoded-key discriminative-position oracle; empty/leaf-only/one-indirect conventions; ascending, descending, shuffled, long common-prefix and variable-length/prefix keys; valid boundaries and malformed repeated/decreasing/undefined/out-of-range leading positions; assert h <= D and D <= 8*L after mutation and cold reopen, across node types; compare lookup/scan with an ordered-map oracle. | designed |
| FMT-303 | [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java):`indexTypeIdsArePinned` | partial |
| FMT-304 | See [HOT mutation leaf lifetime](#fmt-304--hot-mutation-leaf-lifetime) for verification and remaining gaps. | partial |
| FMT-305 | [Current evidence and planned conformance](#fmt-305--hot-routable-key-bound) | partial |
| FMT-306 | [HOTSubInsertSpineTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSubInsertSpineTest.java); [HOTOuterHeightMaintenanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTOuterHeightMaintenanceTest.java); [HOTConstructedShapeIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTConstructedShapeIntegrationTest.java); [HOTStoredHeightSpineTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredHeightSpineTest.java); [HOTLookupShapeWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HOTLookupShapeWorkBudgetTest.java); injected off-by-one height rejected by the invariant validator in `aWrongStoredHeightMisroutesNothingAndIsStillRejected`. **Planned:** HOTStoredHeightConformance: exact stored heights and ancestor continuity after every subtree-replacing mutation shape, growing and shrinking, on every versioning strategy, live and after cold reopen. | partial |
| FMT-307 | [GlobalValueDictionaryHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHistoryTest.java); [GlobalValueDictionaryHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHistoryPropertyTest.java); [GlobalValueDictionaryHeldIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHeldIndexTest.java); [GlobalValueDictionaryTailCowTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryTailCowTest.java) | partial |
| FMT-308 | [GlobalValueDictionaryWriteWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/GlobalValueDictionaryWriteWorkBudgetTest.java); [GlobalValueDictionaryHeldIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryHeldIndexTest.java); [GlobalValueDictionaryProbeFrontTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryProbeFrontTest.java); [ProjectionStreamingGlobalDictionaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionStreamingGlobalDictionaryTest.java); [GlobalValueDictionaryWriterBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/GlobalValueDictionaryWriterBudgetTest.java) | partial |
| FMT-309 | [HOTLargeValueInsertTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLargeValueInsertTest.java); [HOTLargeValuePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTLargeValuePropertyTest.java); [HOTStraddlingLastChildTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStraddlingLastChildTest.java); [HOTUpperHalfTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUpperHalfTest.java); [HOTNodeCutPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTNodeCutPropertyTest.java); [HOTSmallValueInsertTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSmallValueInsertTest.java); [HOTSubInsertAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTSubInsertAllocationTest.java); [HOTStoredNodeSpliceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredNodeSpliceTest.java); [HOTKeyInFrontOfUpperHalfTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTKeyInFrontOfUpperHalfTest.java) | partial |
| FMT-310 | See [Order labels of projection rows](#fmt-310--order-labels-of-projection-rows) for verification and remaining gaps. | partial |
| FMT-311 | See [What a HOT insert checks before its pages enter the transaction log](#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log) for verification and remaining gaps. | partial |
| FMT-312 | See [FMT-312](#fmt-312--column-flags-row-keys-and-labels-of-an-xml-projection). | partial |
| FMT-401 | [FormatVersionBaselineTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/FormatVersionBaselineTest.java); [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java); [StorageTypeTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/StorageTypeTest.java); [InterruptedFirstCommitProofTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/InterruptedFirstCommitProofTest.java); [GoldenFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenFormatTest.java); [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java) **Planned:** FormatBaselineConformance: mandatory later-reader compatibility with the frozen 1.0 corpus. | partial |
| FMT-402 | Evidence and planned conformance: [FMT-402](#fmt-402--history-preserving-export-and-import). | partial |
| FMT-403 | See [FMT-403 evidence and remaining gaps](#fmt-403--compatibility-after-10). | partial |
| FMT-404 | See [FMT-404 evidence and remaining gaps](#fmt-404--one-form-of-every-persisted-structure). | partial |
| FMT-405 | See [FMT-405 evidence and remaining gaps](#fmt-405--inventory-of-the-frozen-corpus). | partial |
| FMT-406 | See [FMT-406 evidence and remaining gaps](#fmt-406--reproducible-corpus-generator). | partial |
| FMT-407 | See [FMT-407 evidence and remaining gaps](#fmt-407--answers-of-the-frozen-corpus). | partial |
| FMT-408 | See [FMT-408 evidence and remaining gaps](#fmt-408--the-freeze-and-the-frozen-files). | partial |
| FMT-501 | See [FMT-501 verification](#fmt-501--descendant-count-field-of-container-records). | partial |
| FMT-502 | See [FMT-502 verification](#fmt-502--reference-counts-of-paths-and-names). | partial |
| FMT-503 | [RemovedNameSlotPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RemovedNameSlotPropertyTest.java); [RemovedNameStoreConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/RemovedNameStoreConformanceTest.java); [CopiedNameKeysPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/CopiedNameKeysPropertyTest.java) | partial |
| FMT-504 | See [FMT-504 verification](#fmt-504--the-names-of-a-path-class). | partial |
| FMT-505 | See [FMT-505 verification](#fmt-505--the-type-name-of-an-xml-resource). | partial |
| FMT-506 | [RepeatedNameFlagConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/RepeatedNameFlagConformanceTest.java); [FrozenStoreCorpusConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/corpus/FrozenStoreCorpusConformanceTest.java) | partial |
| FMT-601 | See [FMT-601 verification](#fmt-601--aggregate-parts-in-narrow-columns). | partial |
| FMT-602 | See [FMT-602 verification](#fmt-602--aggregate-group-heads-in-narrow-columns). | partial |
| FMT-603 | See [FMT-603 verification](#fmt-603--aggregate-slot-keys). | partial |
| FMT-604 | See [FMT-604 verification](#fmt-604--aggregate-part-chunks-limits-and-refusals). | partial |
| FMT-605 | See [FMT-605 verification](#fmt-605--answers-and-read-work-of-the-aggregate-structure). | partial |
| FMT-701 | See [FMT-701 verification](#fmt-701--exported-form-of-a-history). | partial |
| FMT-702 | See [FMT-702 verification](#fmt-702--export). | partial |
| FMT-703 | See [FMT-703 verification](#fmt-703--import). | partial |
| FMT-704 | See [FMT-704 verification](#fmt-704--what-an-import-carries-rebuilds-and-leaves-out). | partial |
| FMT-705 | See [FMT-705 verification](#fmt-705--export-and-import-on-the-command-line). | partial |
