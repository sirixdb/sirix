# SirixDB On-Disk Format (V0)

Status: **V0 record contract.** We are at
`BinaryEncodingVersion.V0` (pages) and superblock `LAYOUT_VERSION = 0` (files). The
V0 checklist decisions are recorded in §5's decisions log, and the byte-level contract
is pinned by golden tests
(`io.sirix.format.GoldenFormatTest`, `io.sirix.format.GoldenCompositePageTest`): an accidental
change to any pinned structure fails CI. Intentional layout changes update the golden constants
and this contract. SirixDB has no released consumers: unreleased layouts evolve in place using
the original V0 value, without a migration reader. The single-format baseline and the
export/import path are owned by
[FMT-401–402](../spec/FMT-disk-format.md#fmt-401--10-format-baseline);
that chapter records the remaining release implementation gaps. This guide describes current V0
bytes. Format-version mechanisms include `BinaryEncodingVersion` (page bodies/records), the page-envelope
flags byte (additive page features), `LAYOUT_VERSION` (file layout), or a sub-structure version
byte (PIXM/PIXD/PIXS/PIX1, per-record versions). The golden pins make changes to pinned structures
deliberate (see §2, "PathStats trailer").

The current V0 layout omits the eight-byte hash and its offset-table entry from fused JSON primitive leaves
(`OBJECT_NAMED_BOOLEAN`, `OBJECT_NAMED_NUMBER`, `OBJECT_NAMED_STRING`, `OBJECT_NAMED_NULL`).
Their hashes are computed on demand from the existing node identity, links, name, and typed
payload inputs, as for every other record that cannot have children; which kinds keep a stored
hash is stated under §2, "Node records". The page version byte remains 0; this unreleased layout
changes in place without a migration reader.
File superblocks and independently versioned projection structures retain their versions.

## 1. Files

A resource directory contains:

| File | Purpose |
|---|---|
| `data/sirix.data` | Append-only page store + dual uber-page beacons |
| `data/sirix.revisions` | Fixed-slot revision index: 32-byte records (`IOStorage.revisionsFileOffset`) |
| resource settings JSON | Format settings; schema owned by [CONF-102](../spec/CONF-configuration.md#persisted-resource-schema-conf-102) |

Both binary files open with the 64-byte superblock (magic, layout version, endianness check,
file role, geometry, resource UUID, XXH3 checksum — see below); the *rest* of the format
identity — compression pipeline, hash-function id, binary encoding version — lives in the JSON,
whose settings contract is described below. It is
cross-linked to the binary files by the **resource UUID**: the JSON persists it, both
superblocks embed it, and opening a data file with a different resource's settings (wrong-backup
restore) fails fast. A stored zero UUID is refused outright; the cross-check itself is skipped only
on recovery paths that run before the settings identity is known. The enforced compatibility
checks before repair and recovery, incomplete-tail recovery rule and remaining discovery gap
are owned by [FMT-401](../spec/FMT-disk-format.md#fmt-401--10-format-baseline).

The resource settings file (`ressetting.obj`) requires the fields through `storeChildCount` in
writer order. Tail fields are dispatched by name and may be reordered without shifting the
interpretation of subsequent fields; required members and omitted-field defaults are owned by
[CONF-102](../spec/CONF-configuration.md#persisted-resource-schema-conf-102).
Unknown fields are refused with a message naming the field, including unknown members of
`revisioning` and `validTimeConfig`.
The sole skip namespace is a top-level `"extensions"` **object**: its entire contents, including
nested values, are ignored. A non-object value is refused. Do not put settings required to
interpret or safely rewrite a resource there; skipped contents are not retained on rewrite.
See `ResourceSettingsExtensionsTest` for independent settings mutations.

The required `incarnationId` tail member follows the
[CONF-102 schema](../spec/CONF-configuration.md#persisted-resource-schema-conf-102).
Its generation, lifecycle and settings-rewrite invariants are owned by
[FMT-209](../spec/FMT-disk-format.md#fmt-209--conditional-write-resource-metadata);
its publication on truncate and restore is a durable settings replace (TXN-616).

### sirix.data (FILE_CHANNEL, the default)

```
0      : SUPERBLOCK (64 B, see io.sirix.io.Superblock) — magic "SIRIXDB!", layout version (0),
         file role, endianness check, geometry, XXH3 checksum
64     : reserved (sparse zeros) up to 4096
4096   : PRIMARY uber beacon slot  [u32 len][UberPage payload][u64 XXH3 of payload][zero pad]
         ... last 768 B of the slot: REVISION-RECORD TAIL LOG (see below)
8192   : SECONDARY uber beacon slot (identical copy — a SEPARATE filesystem block, so
         block-granular torn writes can no longer kill both)
12288  : DATA_REGION_START — page records, append-only: [u32 len][payload], 8-byte aligned
```

Page keys (`PageReference.getKey()`) are absolute byte offsets of the record's length prefix.
The header region stays a sparse hole until the first commit writes it (`IOStorage.exists()`
checks size > 0 to distinguish fresh resources). Beacon recovery validates
`[len][payload][XXH3]` bounds and checksum before decoding the root. The crash-window contract
below defines beacon selection. Ordinary storage open validates the superblock
(magic/version/endianness/role/checksum) and fails fast with an
actionable message on any mismatch. The three spare bytes at offsets 13–15 must be zero;
nonzero values are refused even when the checksum is valid. Their future use requires a
`LAYOUT_VERSION` decision, not an optional extension block. `SuperblockSpareBytesTest` pins
this refusal.

**Commit protocol** (see
[`FileChannelWriter.writeUberPageReference`](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java)):
flush the buffered page tail → write missing superblocks → stage the revision-record tail log
in both beacon slots → force the data file (write-ahead barrier) → write SECONDARY then
PRIMARY beacon images → make the beacons durable before acknowledging the commit.

The required directory-entry publication is owned by
[TXN-616](../spec/TXN-transactions-durability.md#txn-616--directory-entry-durability);
the file-content forces described here do not replace those barriers.

The defaults are `sirix.commit.preallocated=true`, `sirix.commit.bufferedBeacons=true`
and `sirix.commit.lazyRevisionRecord=true`. With preallocation and buffered beacons,
the beacon images are ordinary buffered writes followed by **one `force(false)`** on the
data channel. A steady-state commit therefore has **two data-file barriers**: the write-ahead
barrier and the beacon barrier. Commit acknowledgement follows the latter, not the primary
buffered write's return. Allocation growth upgrades the write-ahead barrier to `force(true)`;
bootstrap, revision-record ring eviction, a reused record slot (see the reused-slot invariant
below) and fallback paths may need additional forces.

With `-Dsirix.commit.bufferedBeacons=false` (or preallocation disabled), the writer uses
the ordered O_DSYNC beacon channel: SECONDARY is durable before PRIMARY is issued, and
PRIMARY's write-return acknowledges publication. In this profile there is no separate
commit-end beacon force. The grow-file profile uses `force(true)` for its write-ahead
barrier. These profiles share the durability requirement: a valid published beacon must
reference an already durable page tail. They depend on the filesystem and device honoring
the force/write-through contract. The [power-loss simulation](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java)
models lost, reordered and torn unforced writes; the opt-in
[`CrashRecoveryInjectionTest`](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java)
checks process death, which retains the OS page cache and is not equivalent to power loss.

**Revision-record tail log** (`-Dsirix.commit.lazyRevisionRecord`, default on, requires
`-Dsirix.commit.preallocated`). The older synchronous-record profile used an additional durability step: the
revisions channel was opened O_SYNC and the commit additionally issued `force(true)` on it, so the
new revision's 32-byte slot record was durable before any beacon advertised it. That force is
gone. The revisions channel is opened BUFFERED and the record instead rides a 16-entry ring in the
trailing 768 bytes of BOTH beacon slot images:

```
slot + 4096-768 + 48*(revision mod 16) :
    [u32 revision][u32 reserved=0][32-byte revision record][u64 XXH3 of the 40-byte prefix]
```

Because the ring lives inside the beacon image, a committed revision's record is durable exactly
when its beacon is — the ordering guarantee the old per-record force provided, without
a separate revisions-file force on every steady-state commit. The invariants that make this safe:

- **Eviction guard.** Before a revision's entry would overwrite the ring slot of an older
  revision, the writer forces the revisions file and advances a per-resource durability watermark
  (`RevisionRecordDurability`), so no record ever leaves the ring without being durable in the
  revisions file first. Losing the entire ring therefore costs no committed revision.
- **Salvage on read, not second opinion.** `FileChannelReader.getRevisionFileData` consults the
  ring ONLY when the file record is missing or fails its checksum; an intact record is never
  second-guessed. The [tombstone safeguards below](#sirixrevisions) further restrict salvage and
  healing. A salvaged record is written back into the revisions file (self-heal) only when the
  [store feature policy](#uberpage-store-feature-words) permits writes and the
  [format compatibility gate](../spec/FMT-disk-format.md#fmt-401--10-format-baseline)
  authorizes the repair; read-only opens serve the recovered value without healing.
  A record that is neither intact in the file nor recoverable
  from an entry that passes its own XXH3 is a hard error naming the exhausted salvage source, never a
  silently-served garbage offset.
- **Writer handoff.** Writers are per-transaction, so the ring image and the write frontiers are
  handed writer-to-writer through `RevisionRecordDurability` rather than re-derived from disk on
  every commit; truncation and rollback drop the whole entry, so a stale snapshot can never
  survive a timeline change.
- **Reused slot.** Salvage only fills gaps, so a surviving record of an interrupted attempt at the
  same revision number would outvote the ring copy of the attempt that was acknowledged. Before
  staging a record the writer reads its 32-byte slot; if that slot already holds a checksum-valid
  record, the commit forces the revisions file ahead of the write-ahead barrier, so the
  replacement cannot be the only write a crash loses
  ([FMT-106](../spec/FMT-disk-format.md#fmt-106--revision-record-tail-log)).

Covered by `LazyRevisionRecordRecoveryTest` (staging, salvage + heal, out-of-window failure,
post-eviction durability, torn-entry rejection) and `TwoCrashRecoveryTest` (a crashed attempt's
record replayed into the next attempt).

**Crash-window contract:** recovery prefers PRIMARY and falls back to SECONDARY after
corruption. Compatibility refusal follows the [store feature policy](#uberpage-store-feature-words).
A commit that did not return may be absent or may be visible if its beacon
reached stable storage; an acknowledged commit must survive under the durability contract.
With buffered beacons, issuing SECONDARY first does not guarantee it becomes durable first:
the final force covers both. With ordered O_DSYNC beacons, SECONDARY is already durable when
PRIMARY is issued. Neither profile permits a visible beacon to reference an unforced tail.

Before shortening either file, the first recovery in an open database instance rewrites
both beacon slots to the accepted revision, forcing each copy separately and preserving
the validated source until the other copy is durable. Even matching slots can hold bytes
only in the operating system's cache after a failed force. The recovery contract is
[TXN-705, clause 5](../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry).
Repair also prevents a stale-forward secondary from resurrecting a discarded revision; see
[`CrashRecoveryTest.staleForwardSecondaryBeacon_isRepairedOnRecovery`](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java).
A recovery without a marker truncates nothing, so on the preallocated profile a writer that
derives its frontier from the beacons rather than from a predecessor's handoff repairs the slots
the same way before its first commit: buffered beacons rewrite both copies under one force, and a
frontier held by a single copy would otherwise recede when that copy tears
([TXN-604](../spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier)).
Explicit rollback has a different ordering: after the
[format preflight](../spec/FMT-disk-format.md#fmt-401--10-format-baseline),
`NodeStorageEngineWriter.truncateTo` publishes the target uber page, retaining the committed
store feature words, through the durable dual-beacon protocol, then truncates the discarded tail.
A crash leaves either the original or target revision,
not a beacon pointing past truncated files. See
[`ExplicitRollbackCrashSimulationTest`](../bundles/sirix-core/src/test/java/io/sirix/crash/ExplicitRollbackCrashSimulationTest.java)
and [`NodeStorageEngineWriter.truncateTo`](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java).

### sirix.revisions

```
0      : SUPERBLOCK (64 B, role = revisions; slot-size field = 32, the record stride —
         persisted geometry, validated at open against this build's record size)
64     : reserved (sparse zeros) up to 4096
4096 + 32*revision : [u64 rootOffsetOrPrunedSentinel][i64 timestamp]
                     [u64 recordChecksum][u64 pageHashOrPrunedTag]      (little-endian)
```

The timestamp unit, precision and conversion rules are defined by
[VER-201](../spec/VER-versioning-bitemporal.md#ver-201--timestamp-precision-and-persistence).

This file is **load-bearing**: the UberPage carries no revision-root offsets, so every
RevisionRootPage lookup goes through a slot here — which is why every record now carries a
checksum (verified on read; mismatch is a hard error, not a garbage offset, unless a checksum-valid
copy of the record is still in the beacon tail log; see the salvage and healing rules above).
The write-only uber-page copies an earlier draft of the layout kept at offsets
0/512 are gone.

The 4th field (formerly `reserved`, zero) now stores the **XXH3-64 of the RevisionRootPage's
compressed on-disk payload** — the same hash the writer puts on every other page's parent
PageReference. It closes the one gap where a page was reached without a parent reference: the
`readRevisionRootPage` path now verifies the body against this hash before deserializing (gated on
`verifyChecksumsOnRead`). The **record checksum always covers 24 bytes** (offset + timestamp +
hash-or-tag). Zero hashes and old 16-byte-checksum records are not supported. An all-zero real
payload hash is remapped to a nonzero sentinel before storage.

Retention preserves a dense original revision timeline. A pruned revision's slot stores
`[Long.MIN_VALUE][retained effective timestamp][recordChecksum][0x5052554E45440001]`. The last word is a
record-type tag, not a root hash. Both the sentinel/tag pair and the checksum must match; invalid
offsets, tags, checksums, zero holes, and partial slots are corruption. A live offset with this
hash remains a live record. `IOStorage.decodeRevisionRecord` is the shared decoding boundary;
`IOStorage.writePrunedRevisionRecord(ByteBuffer, long)` writes tombstones into reusable storage.

The in-memory `RevisionIndex` retains every original number and timestamp, with the sentinel in
its offsets array. Metadata and root-read contracts are documented by
[`Reader`](../bundles/sirix-core/src/main/java/io/sirix/io/Reader.java); timestamp selection and
transaction-open behavior by
[`ResourceSession`](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java), and
revert/truncate targets by [`NodeTrx`](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java).
Bootstrap and latest revisions must remain live. A valid tombstone bypasses tail-log recovery;
a damaged recognizable tombstone cannot be healed from an obsolete live entry. Compactors must
publish fresh beacons without obsolete tail-log entries and clear caches/reload the index after swap.


### Endianness

Page and record scalar IO is **little-endian pinned** (checklist item 1 — done). Raw payloads
with deliberately big-endian fields use the explicit encodings listed below; neither depends on
host byte order:

- Superblock, beacon XXH3 trailers, revision records, beacon/page-record length prefixes:
  pinned LE (`ByteOrder.LITTLE_ENDIAN` buffers / `MMFileReader.LAYOUT_INT`).
- `BytesOut`/`BytesIn` payload primitives, the KVLP header+bitmap block, PAX regions,
  flyweight field access, and the FFILz4 frame header: pinned LE via `io.sirix.node.LE`
  layouts (`ByteArrayBytesIn` already decoded LE byte-shifts).
- Deliberate big-endian defined byte sequences: `compactDir` uses explicit byte composition on
  stream reads and a byte-swapped LE-short access on `MemorySegment`; in-blob column length
  prefixes use explicit shifts. HOT discriminative keys use BE loads for lexicographic
  `compareUnsigned`. Temporal aggregate headers, revision mappings and summary scalars, and
  change-log keys and headers also use explicit big-endian encoding.
  These are defined wire byte sequences, not host-order dependent.
- The checksum behind the payload of a root copy (XXH3-64, eight bytes) is big-endian
  ([FMT-107](../spec/FMT-disk-format.md#fmt-107--beacon-frame-bytes)).
- The superblock's endianness check remains as a fail-fast guard for headers written by
  pre-pin dev builds on BE hosts (none exist in practice).
- The legacy big-endian FILE backend is removed; `StorageType.FILE` fails fast.

## 2. Pages

**Record-page salt:** header offsets 24–31 (formerly reserved) hold an opaque little-endian
64-bit salt. The ordinary record-page writer draws it on first encoding and retains it in the header
across subsequent writes, copies and reloads; a reset page starts with a new salt. Disposable
snapshot encoding emits the salt directly into the output without changing the source header,
so a refused encoding leaves the logical frame intact. Re-encoding an unsalted disposable source
may therefore draw a different salt. Readers ignore these bytes, and parent checksums cover them
through the existing page-byte checksum. No page size, version or flag changes.
`ResourceConfiguration.Builder.saltRecordPages(false)` writes zeros for
reproducible fixtures. The persisted `saltRecordPages` setting defaults to true, including when
absent from older settings. Existing unsalted pages receive salt when next encoded from their
logical frame; cached wire bytes are replayed unchanged.
A per-writer-thread AES-256-CTR cryptographic keystream fills a reusable 2 KiB buffer
(256 salts), preserving the cipher counter across refills. Its independent 256-bit key and
128-bit initial counter come from the non-blocking OS CSPRNG (`NativePRNGNonBlocking` on
Unix, `Windows-PRNG` on Windows); unavailable crypto fails closed. Neighboring salts do not
expose the generator state as invertible non-cryptographic PRNG outputs would. After lazy
per-thread initialization, drawing a salt uses reused storage with no per-page allocation or shared
lock, and no per-record work.
Zero is the initialization marker, so a zero draw is mapped to one. The 64-bit salt and XXH3
provide no cryptographic commitment; the future eraser must destroy the salt with the erased data.

Every page starts with `[pageKind u8][binaryVersion u8][flags u8]`.
Page-kind codecs validate the version; only V0 (byte 0) is currently supported.
Bits 0–6 of `flags` are required, kind-specific
layout selectors: a bit outside that kind's allowed mask is refused. Bit 7 (`0x80`,
`PageExtensions.FLAG_EXTENSION_BLOCK`) has the same meaning for **every** kind, including
indirect pages. When set, it inserts this block immediately after the flags and before the
unchanged body:

```
[blockLength varint][tag u8][length varint][payload] ... [body]
```

`blockLength` counts all entry bytes, excluding its own length prefix. Lengths use unsigned
stop-bit encoding (seven low data bits per byte, high bit means continue). Tags are unsigned,
strictly ascending and unique. Tag bit 7 (`0x80`) marks a required entry; bit 6 (`0x40`)
selects kind-local rather than shared meaning. Entries must be independent of other entries
and pages so skipping is safe. Assigned entries are specified in
[UberPage store feature words](#uberpage-store-feature-words) and the
[FMT-209 last-revert wire table](../spec/FMT-disk-format.md#wire-tables-fmt-102-fmt-104-fmt-106-fmt-209).
Readers skip unknown optional entries by length and refuse unknown required entries. Truncated or overflowing
lengths, lengths outside the block/page boundary, duplicate tags and descending tags are
refused. Readers accept blocks larger than the writer limit when they fit the page.

For page kinds other than UberPage, writers use
`PageExtensions.builder().add(tag, payload).build()` with only tags they understand,
then `PageKind.writeVersionAndFlags(sink, bodyFlags, extensions)` after writing the kind byte.
The API controls bit 7, copies payloads, and limits the total encoded entries to 255 bytes.
`PageExtensions.EMPTY` emits no block or length prefix. Rewriting a parsed page discards unknown
optional entries; a byte-for-byte copy of an image retains them. Data that must survive an
older writer's rewrite cannot be optional and needs a write-compatibility fence before use.
The head position makes the block visible to bounded record-page prefix reads as well as full
page reads; extension-free pages retain their previous bytes and envelope fast path.

Kind-specific flag assignments are defined by the constants and the
`readVersionAndFlagsAllowing` call sites in
[`PageKind`](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java).
A build predating the block refuses bit 7; current readers skip unknown optional entries.
Unknown kind-specific flags and required entries still refuse loudly. The stable kind-id
registry is defined by `PageKind` and pinned by `GoldenFormatTest.pageKindIdsArePinned`;
the retired ids 7 and 14 and the reserved id 20 are rejected (see the tables below).

**Reserved values.** These values are reserved for a later release, so that it can add them without
a second format generation. A 1.0 writer never emits them and a 1.0 reader refuses them, naming
the reservation. All are constants of
[`FormatReservations`](../bundles/sirix-core/src/main/java/io/sirix/page/FormatReservations.java),
pinned by `GoldenFormatTest.reservedFormatIdsArePinned`.

| Value | Where | Reserved for | Requirement |
|---|---|---|---|
| codec ID `5` | every page-local codec ID field: the monolith, inline and chunked record-page bodies, region payloads, overflow payloads | Zstandard | [FMT-220](../spec/FMT-disk-format.md#fmt-220--reserved-zstandard-codec-id) |
| flag `0x01` | indirect pages (kind 4) | a reference form other than the 1.0 form, such as references that are read from an older image of the page | [FMT-221](../spec/FMT-disk-format.md#fmt-221--reserved-indirect-page-reference-form-flag) |
| `incompat` bit 0 (`0x00000001`) | the store feature words of the uber page | access-group encryption: the store holds group-encrypted content | [FMT-222](../spec/FMT-disk-format.md#fmt-222--reserved-store-feature-bit-for-access-group-encryption) |
| extension tag `0x81` | the page-extension block of every page kind | the key generation a page is encrypted under | [FMT-223](../spec/FMT-disk-format.md#fmt-223--reserved-page-extension-tags-for-key-generation-access-group-and-per-record-key-ids) |
| extension tag `0x82` | the page-extension block of every page kind | the access group a page belongs to | FMT-223 |
| extension tag `0x83` | the page-extension block of every page kind | a marker that the page carries key IDs per record | FMT-223 |

A reservation is not support: 1.0 has no Zstandard codec, one indirect-page reference form, and
no access groups, key generations or wrapped keys. Its only encryption is the byte-pipeline handler
with one keyset for the resource.

**Values reserved for erasure, retention and ledger hashes**
([FMT-225](../spec/FMT-disk-format.md#fmt-225--identifiers-feature-bits-and-extension-tags-reserved-for-erasure-retention-and-ledger-hashes)).
None of these features exists in 1.0. The values are constants of `FormatReservations`, pinned by
`GoldenFormatTest.retiredAndReservedIdentifiersArePinned`; a 1.0 writer never emits them.

| Value | Where | Reserved for | A 1.0 reader |
|---|---|---|---|
| page kind `20` | the page-kind byte of a page image | a redirect page, standing in for a rewritten one | refuses the page |
| page kind `22` | the page-kind byte of a page image | the row form of a document page ([FMT-260](../spec/FMT-disk-format.md#fmt-260--row-page)); the encoder and the decoder exist, the page reader does not | refuses the page |
| value classes `14`, `15` and `16` | the value class of a shape ([FMT-269](../spec/FMT-disk-format.md#fmt-269--room-left-in-the-row-form)) | times with microseconds, times with a zone offset, a class stated for each value | refuses the shape-table page |
| flag `0x04` | the envelope of a row page (FMT-269) | a compressed body, with its codec, length and dictionary number | refuses the page |
| bits 0 and 1 of a text descriptor | the columns of a row page (FMT-269) | texts coded with a symbol table, decimal numbers with a common scale | refuses the page |
| record kind `46` | the kind of a record | the tombstone left where a record was erased | refuses the record |
| record kind `47` | the kind of a record | a protected value, kept under a key that can be destroyed | refuses the record |
| index type `14` | the index-type byte of a record page | the erasure log | refuses the page |
| reference slot `13` | the reference bitmap of a revision root page | the root of the erasure log | refuses the page |
| hash form `2` | the hash-form byte of a page reference ([§3](#3-integrity)) | a 32-byte digest | refuses the page |
| `incompat` bit 1 (`0x00000002`) | the store feature words | redactions | refuses every access |
| `incompat` bit 2 (`0x00000004`) | the store feature words | protected values | refuses every access |
| `incompat` bit 3 (`0x00000008`) | the store feature words | ledger hashes | refuses every access |
| `incompat` bit 4 (`0x00000010`) | the store feature words | redirect pages | refuses every access |
| `readOnlyCompat` bit 1 (`0x00000002`) | the store feature words | blinded node hashes | reads; refuses writes and tools |
| `compat` bit 0 (`0x00000001`) | the store feature words | a retention horizon | reads and writes; refuses tools |
| `compat` bit 1 (`0x00000002`) | the store feature words | page digests | reads and writes; refuses tools |
| extension tag `0x84` | the page-extension block of every page kind | the redaction record of a page | refuses the page |
| extension tag `0x04` | the page-extension block of every page kind | the digest of a page | skips the entry |

**Retired identifiers**
([FMT-224](../spec/FMT-disk-format.md#fmt-224--retired-identifiers)). No 1.0 structure uses them
and no release may assign them: page kinds `7` and `14`, record kinds `17`, `18`, `19`, `26` and
`55`, index type `2` and reference slot `1` of a revision root page. They are refused as permanently
unassigned, and the engine fails at start-up if a page kind, record kind or index type is declared with
a retired or reserved id.
`GoldenFormatTest.noAssignedIdentifierUsesARetiredOrReservedValue` fails when one is reused.

**Where a later release puts a new structure**
([FMT-227](../spec/FMT-disk-format.md#fmt-227--where-a-later-release-puts-a-new-structure)). The dictionaries
of the name page are closed: 0 for JSON, 0 to 3 for XML, and every number behind them belongs to a
NAME index of a user. Another dictionary of values gets a number below the
[value page](../spec/FMT-disk-format.md#fmt-274--value-page), where a 1.0 engine refuses it by name. Any other
new structure of the engine gets a reference slot of its own in the revision root page (16 or higher), an
index type or page kind of its own and an `incompat` bit. A 1.0 reader, writer,
recovery or page tool refuses a slot that it does not know and changes no byte.

**Reserved header fields**
([FMT-226](../spec/FMT-disk-format.md#fmt-226--reserved-header-fields)). They hold zero and are
not extension points: the three superblock spare bytes at offsets 13 to 15
(`Superblock.SPARE_BYTES_OFFSET`), refused when nonzero, and the 32-bit word at offset 4 of a
revision-record tail-log entry (`IOStorage.REVISION_RECORD_TAIL_LOG_RESERVED_WORD_OFFSET`), which
makes the entry invalid when nonzero. Bits 24 to 31 of each store feature word belong to extensions
outside the open-source core (`StoreFeatures.EXTENSION_FEATURE_BITS`).
`GoldenFormatTest.reservedHeaderFieldsArePinned` pins the positions.

Metadata readers require whole-image consumption after the body: Name, Value, Uber, Indirect,
RevisionRoot, PathSummary, CAS, Path, DeweyID, Vector, ProjectionIndex, ValidTimeIndex,
TemporalAggregateIndex, ChangeLogIndex and HOTIndirect pages refuse trailing bytes. This is
not a blanket rule for opaque overflow payloads or bounded record reads. HOT leaves also
require whole-image consumption under [FMT-211](../spec/FMT-disk-format.md#fmt-211--hot-leaf-framing).
`PageEnvelopeContractTest` pins the skip/refuse, boundary and rewrite rules;
`LegacyEnvelopeImagesTest` uses immutable base-writer images for every active page kind.

### HOT leaves (kind 12, V0)

The normative kind-12 envelope, framing, trailer bounds and golden images are owned by
[FMT-210 and FMT-211](../spec/FMT-disk-format.md#fmt-210--hot-leaf-envelope), the key and value
sections by [FMT-233 to FMT-235](../spec/FMT-disk-format.md#fmt-233--hot-leaf-sections), and how a
loaded leaf is kept by [FMT-236](../spec/FMT-disk-format.md#fmt-236--hot-leaves-are-read-as-stored).
[HOT leaf sections](HOT_LEAF_SECTIONS.md) explains them. Earlier drafts are in
[RETIRED.md](../spec/RETIRED.md).
Writer selection is owned by
[FMT-217](../spec/FMT-disk-format.md#fmt-217--hot-and-projection-writer-conformance).
The resource byte-handler pipeline still wraps the whole page; kind 12 has no
kind-local compressor.

### Projection overflow payloads (kind 9, V0)

The normative kind-9 projection flags, codec registry, token grammar, frame bounds
and golden images are owned by
[FMT-216](../spec/FMT-disk-format.md#fmt-216--projection-overflow-envelope-and-codecs).
Projection compression selection is owned by
[FMT-217](../spec/FMT-disk-format.md#fmt-217--hot-and-projection-writer-conformance).

**Format evolution mechanism:** unreleased node-record/page-body layouts currently evolve in
place under V0. The hook for a future released-format version decision is `BinaryEncodingVersion`:
every node/page (de)serializer receives the
`ResourceConfiguration`, which carries the resource's persisted `binaryEncoding`, and the
per-page version byte fails fast on unknown values. Node kinds that need to evolve
independently of the global version carry a per-record version byte (the VECTOR_NODE /
VECTOR_INDEX_METADATA pattern); sub-structures with their own magic carry their own version
byte (PIXD/PIXS/PIX1, PIXM). Enum-typed bytes on disk are always explicit stable ids with
fail-fast lookups, never ordinals.

- **UberPage**: [store feature words and revision count](#uberpage-store-feature-words).
- **RevisionRootPage**: delegate refs + revision, maxNodeKeys, commit timestamp/message, user,
  plus the optional last-revert envelope entry defined by the
  [FMT-209 wire table](../spec/FMT-disk-format.md#wire-tables-fmt-102-fmt-104-fmt-106-fmt-209).
  `LastRevertRevisionEntryTest` pins its bytes.
  The delegate's reference count and offsets are defined by
  [`RevisionRootPage`](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java).
  Its bitmap delegate refuses slots beyond that known reference count;
  no feature enabling extra slots is assigned. `StrictReferenceFormatTest` pins the boundary.
  The aggregate and change-log references extend the unreleased V0 layout in place; earlier
  databases must be recreated rather than opened through a compatibility reader.
- **CASPage / PathPage / ProjectionIndexPage / ValidTimeIndexPage / TemporalAggregateIndexPage / ChangeLogIndexPage**: reference-container delegate
  followed by one sparse HOT allocator map `[i32 count][count × (i32 indexId, i64 maxHotPageKey)]`.
  Entries are emitted in ascending `indexId` order. These secondary-index containers have one
  representation only: their references root HOT trees; no keyed-trie node-key or indirect-level
  counters are persisted. This unreleased layout deliberately replaces the earlier three-map V0
  draft in place; there are no persisted databases requiring a compatibility branch.
- **Temporal aggregate HOT slots** (`IndexType` id 12, container `PageKind` id 18): revision-root
  reference offset 11. Prefix 0 holds format 6 (i32), the part-id allocator and the
  unsupported-row count (both i64), all big-endian. Prefix 1 maps typed grouping values to a group
  head, and prefix 3 maps a part id and a chunk number to at most 2,048 bytes of a part.
  [FMT-601 to FMT-605](../spec/FMT-disk-format.md#temporal-aggregate-slots-fmt-601-to-fmt-605) own
  the bytes of parts, heads and keys. In short: a part stores each number as the difference to the
  smallest one of its column, in just enough bits, 0 to 64 for a number and 0 to 128 for a sum. A tree
  part holds sorted endpoint prefix counts and sums, a compressed canonical time-cover tree and
  deduplicated value-frequency prefixes for declared extrema; a small delta holds at most 64
  candidates per extrema lane instead of the tree. Neighbouring chunks repeat eight bytes, so that
  reading one field never needs two chunks. The first part of a head is the checkpoint; each lower
  tier holds fewer than sixteen deltas. There are at most six delta tiers and 91 parts, within one
  inline slot. Prefix 4 in physical aggregate tree zero maps a source revision
  `(prefix u8=4, source revision i32)` to `(source revision i32, derived revision i32, projection id i32,
  mapping format i32=1, source timestamp i64, source identity high i64, source identity low i64)`.
  Source revision -1 stores the latest maintained source revision as i32. These mappings and the
  aggregate pages commit atomically in the hidden `<source>$derived` resource. A projection id of -1
  identifies a revision with no aggregate declarations and is never admitted by the aggregate route.
  Coordinates use day-aligned millisecond radix. See
  [TEMPORAL_AGGREGATE_INDEX.md](TEMPORAL_AGGREGATE_INDEX.md) for declaration, maintenance and admission semantics.
- **Projection change log** (`IndexType` id 13, container `PageKind` id 19): revision-root
  reference offset 12, one HOT tree per source projection id. The prefix-0 header holds big-endian
  `(format i32=5, first revision i32, column count i32, exceptional row count i64)`.
  Prefix 1 `(block u56, part u16)` holds the flag blocks: the kind and flags of every record that is
  not an object or has a cell the projection cannot reproduce, one block per 1,024 record keys.
  Prefix 2 `(revision i32, chunk i32)` holds change slabs in chunks of at most 2,048 bytes; chunk
  -1 is the 24-byte `(total byte length i32, chunk count i32, identity high i64, identity low i64)` extent.
  Its random 128-bit publication identity prevents a derived mapping from matching a truncated and
  replaced revision, even when the replacement uses the same revision number and timestamp.
  Prefix 5 in physical change-log tree zero uses `(5, -1 i32)` for the next aggregate id (i32),
  and `(5, aggregate id i32)` with value `1 u8` for each reserved declaration;
  this keeps declarations from allocating aggregate pages in the source. All roots are revision owned.
  The bytes of a slab and of a flag block, their limits and what a reader refuses are specified in
  [FMT-237](../spec/FMT-disk-format.md#fmt-237--change-log-slab-columns) and
  [FMT-238](../spec/FMT-disk-format.md#fmt-238--change-log-flag-blocks). In short: a slab begins with
  the `SCLG` magic and format 5, then the entries as columns. Record kinds, flags and changed cells
  form a dictionary of shapes; each projection column is one bit-packed lane relative to its smallest value;
  a cell that a change left alone is stored once. Kinds 1..7 are long, string, boolean, double
  transform bits, string set, timestamp, date. A present timestamp cell retains its epoch-second
  value when the unrepresentable flag is set; that flag can describe lexical reconstruction rather
  than an unusable epoch.
  The log records projected cells, including unsupported flags, rather than duplicating arbitrary
  document subtrees. `base revision` records the represented revision after a revert, rather than
  assuming the immediately preceding published revision. Repeated maintenance barriers replace
  the current slab with the coalesced first-old/final-new cells. No-op revisions have empty slabs.
  Slabs are written only while a declared aggregate consumes the projection; the first-revision
  header does not imply gap-free coverage. Redeclaration rebuilds the flag blocks, retaining
  earlier slabs and historical roots.
  `ChangeLogSlabTest` and `ChangeLogFlagBlockTest` pin format 5 with golden byte fixtures. The group
  keys of the operands below use the encoding of FMT-603. Earlier formats are rejected; this unreleased
  layout has no backward-compatibility reader.
  Compact temporal operands use prefix 7 `(revision i32, aggregate id i32)` for a 60-byte header:
  `TAS1` magic, revision, represented base, aggregate id, group count, block count, chunk count,
  total serialized bytes including the header (all i32), signed unsupported-row delta (i64),
  unservable/overflow flag (i32, 0 or 1), and the raw slab's 128-bit publication identity.
  Prefix 6 keys are `(revision i32, aggregate id i32, identity 16 bytes, block upper-fence group,
  chunk u16)`. The identity isolates replacements within the same revision. A block begins with
  total block bytes (i32) and group count (u16), then sorted records `(group-key length u16,
  operand length u16, group bytes, operand bytes)`. Blocks fit one 2,048-byte slot; a single large
  group can use exactly two consecutive slots, chunks 0 and 1. Operand length zero is an explicit
  decline marker. Each block's key carries its last group as an upper fence.
  Operands contain unsigned-varint endpoint and multiplicity counts, followed by endpoint-coordinate
  deltas and zig-zag-varint signed row/presence counts and low/high signed-128 sum halves for SUM
  lanes. Frequency entries are `(lane, from, length)` unsigned varints and `(value, multiplicity)`
  zig-zag varints. Empty net operands are omitted, but every declared revision retains a coverage header.

  The derived resource's CHANGE_LOG tree zero also holds maintainer-only binary summary folds.
  Keys are `(8 u8, aggregate id i32, range end i32, level u8, chunk i32)`; level `k` covers
  `[end - 2^k + 1, end]`, with `end` divisible by `2^k`. Chunk `-1` is a 24-byte header:
  payload length i32 (`-1` means unavailable), group count i32, source-end publication identity
  (16 bytes). Payload slots are at most 2,048 bytes. Their concatenation contains sorted groups
  `(key length i32, operand length i32, key bytes, operand bytes)`. Operands use the same signed
  endpoint/frequency codec as source summaries, with no single-source-operand size restriction.
  Key `{10}` records the fold frontier `(source revision i32, identity projection i32, identity
  16 bytes)`. Publication, historical range retention and identity validation follow
  [the temporal aggregate contract](TEMPORAL_AGGREGATE_INDEX.md).

- **KeyValueLeafPage** (the data page; its bytes are FMT-250 to FMT-259 and FMT-292 to FMT-297 of [FMT](../spec/FMT-disk-format.md#fmt-250--numbers-and-lanes-of-a-record-page)): 1024 implicit-keyed slots
  (`nodeKey = recordPageKey << 10 | slot`), 160-byte header+slot-bitmap, then a
  compact directory with one big-endian `u16` per populated slot: 10 high bits encode the
  inline length (0..1023 — the field's full reach, which is also `MAX_RECORD_SIZE`; zero is legal
  only for the raw-slot kind), and 6 low bits encode the
  persisted slotted kind (`0` raw sentinel or a supported flyweight kind). Unsupported/retired
  kind ids are corruption, and no length is representable above the cap. Raw slots preserve the
  complete record bytes, including a full-byte kind id above 63: no compact-directory escape id
  is needed. Transport does not assign a decoder to an unknown record kind; interpreting it as a
  node still refuses with its id (`PageEnvelopeContractTest`). The directory is followed by a
  smallest-of-three body codec (`ZeroRunByteCodec` 0 / `ByteRunCodec` 2 / `SirixLZ77Codec` 3 —
  an LZ4-block-format clone, little-endian) over either the offset-table-template dedup layout
  (≤255 templates/page, 1-byte slot ids, hash/value/nameKey elision bitmaps, predictor-coded
  parentKey column, pathNodeKey dictionary) or the inline fallback; then PAX regions
  (`RegionTable`, one slot per stable kind id: 0 Number = frame-of-reference + bit-packing +
  per-tag zone maps, 1 String, 2 Struct, 3 DeweyID, 4 ObjectKeyNameKey, 5 Boolean, 6 Hash,
  7 StructPointers, 8 StringDictSketch = Bloom filter over the string dictionary (omitted on a
  page whose string region suppressed a tag, since the filter's negative is exact and page-wide),
  1 String's completeness is PER TAG: a tag holding a value too large to stay inline leaves the
  region entirely and is named in the header's suppressed-tag list, which is present only when
  `parentDictSize` carries its sign bit,
  9 NumberZoneMap = the number column's per-tag min/max hoisted out so a range predicate can
  prune the page without decompressing it, 10 RecordOrdinal = the slot → record linkage a
  predicate spanning two fields needs, 11 Double = the double-typed column the long-only number
  region cannot hold, each tag encoded PLAIN, ALP, ALP-RD or exact-decimal — see
  `page/pax/DoubleRegion` for that region's wire format and what each encoding means for a
  comparison), overflow pointers (one hash-form byte, one key-width byte, then the frame number and the checksum of each), optional FSST symbol table.
- **Shape-table page** (page kind 23, revision-root slot 14;
  [FMT-266](../spec/FMT-disk-format.md#fmt-266--shape-table)): a segment of the shapes that the row
  form of document pages names by number, and the references of the older segments. Only a resource
  with row pages has one.
- **Row page** (page kind 22; [FMT-260](../spec/FMT-disk-format.md#fmt-260--row-page)): a document page of a
  JSON resource whose records are stored as rows with a common shape. The writer takes this form for a page when it
  is no larger ([FMT-265](../spec/FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits)).
- **Value page** (page kind 24, reference slot 15 of the revision root, `IndexType` 15;
  [FMT-274](../spec/FMT-disk-format.md#fmt-274--value-page)): the roots of the dictionaries of values, by
  the same numbers in JSON and XML: 0 the FSST symbol tables, 1 the whole text values of projections. A
  resource that uses neither has no such page and no reference. [Value page](VALUE_PAGE.md) has the reasons
  and the counts.
- **Node-history page** (page kind 21;
  [FMT-241](../spec/FMT-disk-format.md#fmt-241--node-history-page)): the leaf page of the
  record-to-revisions index (index type 3). It stores runs of neighbouring nodes with the same
  revision list: the first slot of each run in one byte with a run count per 256 slots, a bit-packed
  code per run, and every distinct list of the page once. Lists of up to 10 revisions are packed as
  first revision, end and gaps; longer ones are packed histories, blocks of 32 gaps with a width of
  their own and the few wider gaps apart, or one period of gaps that repeat, as in a record of kind
  35. Long lists of nodes that change together can share a common list, and each then has only its
  first revision and what differs
  ([FMT-244](../spec/FMT-disk-format.md#fmt-244--joined-lists-of-a-node-history-page)). A code of
  its own says "removed". The lanes stay encoded in memory. A KeyValueLeafPage never
  carries index type 3.
- **String-region tag forms (two optional lanes, both OFF by default).** A tag's dictionary is
  normally text plus a length lane whose width is a two-bit code (1/2/4 bytes). The spare code 3 —
  unreachable before, since only three widths exist — now selects a lane instead of a width, and the
  plain-tag bit says which: code 3 alone is the TRIE lane (the dictionary holds global ids into a
  resource-wide dictionary, and the tag stores no value bytes; armed by
  `-Dsirix.projection.trieLane=true` at load), and code 3 WITH the plain bit is the TEMPORAL lane
  (`-Dsirix.page.temporalLane=true`; a tag whose whole dictionary is `"YYYY-MM-DD"` or
  `"YYYY-MM-DD HH:MM:SS"` is stored as frame-of-reference-packed day/second counts via
  `page/pax/TemporalTextCodec`, which refuses anything it could not render back byte-identically).
  Decoding either lane is unconditional, so a page written with one stays readable after the switch
  is turned off. Compatibility is one-directional exactly as for the flags byte: a build predating a
  lane meets an unknown width code and throws, rather than reading an id or timestamp lane as
  lengths. `StringRegion.temporalLaneEnabled()` documents the one read path — a region REBUILT from
  the slotted page — that re-encodes under the current setting rather than the writer's.
- **Node records**: structural keys as zigzag varint deltas against the own node key
  (`DeltaVarIntCodec`), varint revisions and typed number payloads (Double/Float fixed,
  Int/Long zigzag varint). Kinds with a stored hash use a fixed 8-byte rolling hash (elided
  page-wide when all zero): containers, document roots and the XML namespace record. The following
  leaf records carry no hash field at all: a JSON scalar, fused or not, and an XML text,
  comment, processing instruction or attribute; its hash is derived from its present fields
  ([TXN-909](../spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers) clause 3),
  and the fused leaves' V0 change is the note above.
  Per-kind field counts and indices are defined by
  [`NodeFieldLayout`](../bundles/sirix-core/src/main/java/io/sirix/page/NodeFieldLayout.java).
- **Descendant count** ([FMT-501](../spec/FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records)):
  on a resource whose settings say `descendantCounts: true`, every container record (JSON `OBJECT`,
  `ARRAY`, `OBJECT_NAMED_OBJECT`, `OBJECT_NAMED_ARRAY`, `JSON_DOCUMENT`; XML `ELEMENT`,
  `XML_DOCUMENT`) and every path-summary record (`PATH`) carries one count field: the number of
  records below it, as an unsigned LEB128 varint of minimal length (seven value bits per byte, low
  group first; the largest count, 2^63 - 1, takes nine bytes). With `descendantCounts: false` the field takes
  zero bytes, and a leaf record never has one. The setting alone decides; the hash kind does not.
  In the slotted-heap images of `OBJECT`, `ARRAY`, `OBJECT_NAMED_OBJECT` and `OBJECT_NAMED_ARRAY`
  the count is the last field and ends where the record ends: on a page the slot directory gives
  that end, and a record held outside the page heap carries its own length. In the images of
  `JSON_DOCUMENT`, `XML_DOCUMENT` and `ELEMENT` other fields follow the count, and the count ends
  where the next field starts, which the record's field offset table gives. A
  processing-instruction record stores no descendant count; it keeps its child-count field.
- **Number type tags** ([FMT-219](../spec/FMT-disk-format.md#fmt-219--number-type-tags)): every
  number payload starts with one tag byte, and one table numbers the types for every encoding: the
  record codec (`NodeKind.serializeNumber`), the slotted-heap images of `NUMBER_VALUE` and
  `OBJECT_NAMED_NUMBER`, and every page-level reader. The constants live in
  [`NumberTypeTag`](../bundles/sirix-core/src/main/java/io/sirix/node/NumberTypeTag.java). The table
  is frozen at 1.0; no value is renumbered or reused.

  | Tag | Number type |
  | --- | --- |
  | 0 | `Double` |
  | 1 | `Float` |
  | 2 | `Integer` |
  | 3 | `Long` |
  | 4 | `BigInteger` |
  | 5 | `BigDecimal` |
  | 0x7F | not a number type: an `OBJECT_NAMED_NUMBER` heap image whose number lives in the same-key overflow page |

  Any other tag is refused with an error that names it. The body after the tag is the same bytes
  in every encoding: Double and Float as their raw little-endian IEEE 754 bits, Integer and Long as
  zigzag varints, BigInteger as an unsigned varint length followed by `toByteArray()`, and BigDecimal
  as the BigInteger body of its unscaled value followed by its zigzag varint scale. For example,
  `19.99` is `05 02 07 cf 04`.
- **PathStats trailer** (`NodeKind.PATH`, present iff the resource has `withPathStatistics`):
  `[i64 count][i64 nullCount][i64 sum][i64 sumHi][i64 min][i64 max]`
  `[minBytes][maxBytes][hll][u8 minDirty][u8 maxDirty][f64 sumFraction][u8 sumDirty]`
  `[u8 doubleTyped][u8 countDirty][pageKeys?]`, where each optional block is a length-prefixed
  payload with `-1` meaning absent. Every writer emits the page-key length, so a record that ends
  before it is refused as truncated
  ([FMT-404](../spec/FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure)).
  `sumHi` is the high half of a 128-bit integral accumulator, so what is persisted depends on the
  observed VALUES and not on how many flushes or chunks the load took.
  **No per-record version discriminator, by decision.** This record is versioned by neither a
  leading marker nor `BinaryEncodingVersion`: while SirixDB has no released consumers the layout is
  changed IN PLACE — as it was when `sumHi` was inserted after `sum` — rather than accreting version
  machinery and migration branches that nothing would ever exercise. The consequence is stated
  plainly: a resource is readable only by builds sharing this layout, in either direction, with no
  diagnostic. The golden byte pin in `GoldenFormatTest.pathStatsRecordBytesArePinned` is what keeps
  a layout change deliberate. Add a discriminator when there is a released version to stay
  compatible with, not before.

The **lightweight-compression direction is already the design**: per-section/columnar encodings
inside the page (templates, FOR+bit-packing, dictionaries, elision bitmaps, FSST) rather than a
generic byte-stream compressor. Empirical support (movies-style 22 MB corpus): the outer LZ4
pipeline (`-Dsirix.compression=lz4`) shrinks the store only 25 MB → 21 MB (−16%) while costing
~7% read latency — the structural redundancy is already captured by the inner encodings. The
remaining size lives in string *values*: per-block string dictionaries / wider FSST adoption is
the highest-value future encoding (Umbra "Data Blocks" model), and it slots into the existing
PAX-region + `structuralFlags` extension points without a format break.

### CAS and VALIDTIME posting chunks

A logical posting list is split into chunks of 65,536 node keys. A base slot uses
`logicalPrefix || chunkIndex_BE4`; its ordinary `NodeReferences` payload holds the low 16 bits.
The chunk index is unsigned, preserving node keys throughout `[0, 2^48)`.
The leaf stores the
postings as [FMT-235](../spec/FMT-disk-format.md#fmt-235--hot-leaf-value-sections) says.

CAS prefixes have a fixed 10-byte header (sign-flipped path class, type id), followed by the
atomic value's existing order-preserving encoding with `00` escaped as `00 FF`, then `00 00`.
The value is capped at **236 escaped bytes**, ending before an escape that cannot fit in full.
This leaves room for the header, terminator, four-byte chunk index and four-byte delta suffix
within a 256-byte stored key. Over-long values
share a key and require a document-value re-check. Decimal exact suffixes reserve room for a
fully escaped eight-byte double prefix and their own terminator; their bound is
`CASKeySerializer.MAX_DECIMAL_SUFFIX_BYTES`. Capped suffixes also share a key. Candidate
re-checking is specified in [HOT index specification §4.4.3](HOT_INDEX_SPECIFICATION.md#443-index-level-ranges).
Framing keeps logical keys prefix-free without changing the atomic ordering or the direct path-class read.
VALIDTIME prefixes remain fixed at 17 bytes.

A chunk of more than 64 node keys is a long list, packed gaps or a bitmap, as
[FMT-290](../spec/FMT-disk-format.md#fmt-290--long-posting-lists) says.

For chunks below index `0x80000000`, a base payload of at least 256 bytes activates append-only changes. Where
bytes decide, a long list counts two for each key and 59 more, whatever it takes, so this is a long list of 99 keys or more, or a
plain posting of 32 or more. A reader takes deltas behind any base. Each delta is `baseKey || suffix_BE4`, where
`suffix = 0x80000000 | (sequence << 1) | removal`. Its payload contains exactly one low-16 posting
bit. It sorts after its base and before the next chunk. The 16th effective change folds the prior 15
deltas plus that operation in memory, replaces the base once, and tombstones the old delta
slots. Subsequent changes reuse sequence slots. Duplicate additions and absent removals write
nothing. Higher chunk indices retain direct updates; they cannot be confused with suffixes because
readers identify the logical key boundary, not the high bit of a chunk index.

A folded payload of at least 256 bytes lives in an `OverflowPage`, where a long list counts as above. This is a choice of the writer: a reader takes a payload in either place. The leaf slot stores the
21-byte marker `[FD][referenceKey_BE8][payloadLength_BE4][payloadHash_BE8]`; the payload length must be
in `[1, 65535]`. The payload hash uses the same XXH3-64 function as projection side-page descriptors.
The side-map key is a 47-bit FNV-1a hash of the composite key, mixed with `hash ^= hash >>> 29`,
shifted left 16 bits with sub-id 1.
A same-leaf hash collision leaves a newly folded payload inline. Frontier rebuilds that bring
colliding owners together rename a marker to a free side-map key before attaching its payload.
Readers resolve the side page through their revision and validate its length against the marker.
When `verifyChecksumsOnRead` is enabled, every reader and writer verifies the payload hash before
decoding, including after a cold reopen.
Splits and frontier rebuilds route references by the actual composite owner key; consolidation
skips leaves carrying side pages. A fold that becomes cold or empty removes the old side reference.

Every revision reads its own base and live deltas in sequence order. Folds replace immutable side
pages and do not alter historical postings. This is the only CAS key encoding and posting layout;
there are no old-format readers, migrations, or compatibility switches.

### UberPage store feature words

The UberPage is the per-resource entry point. Its codec is
[`UberPageFormat`](../bundles/sirix-core/src/main/java/io/sirix/page/UberPageFormat.java).
With all three feature words zero, its complete encoding remains the original seven bytes:

```
[kind=0x03][version=0][flags=0][i32 revisionCount]
```

With any active bit, the encoding is:

```
[kind=0x03][version=0][flags=0x80]
[blockLength varint=14]
[tag=0xC1 FEATURES][payloadLength varint=12]
[u32 incompat][u32 readOnlyCompat][u32 compat]
[i32 revisionCount]
```

The words and revision count are little-endian. Lengths use unsigned base-128 varints.
The block length covers its entries, excluding its own length and the revision count.
Entries have strictly increasing tags; duplicate/descending tags, truncated/overflowing lengths,
payloads outside the block and a FEATURES payload other than 12 bytes are rejected.
Unknown tags with bit `0x80` set are required and refused; other unknown tags are skipped
within the block bounds. The FEATURES tag belongs to UberPage; the extension-block flag is shared
by every page kind.
The beacon checksum covers the entire UberPage payload; it has no separate internal checksum.
`StoreFeaturesTest` pins both encodings independently, including unchanged zero-feature bytes.

[`StoreFeatures`](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java)
defines the access policy for unknown bits:

| Word | Ordinary read | Any write | Maintenance tool |
|---|---|---|---|
| `incompat` | Refuse open | Refuse open | Refuse |
| `readOnlyCompat` | Permit read-only access | Refuse, including revert, truncate and index creation | Refuse |
| `compat` | Ignore | Ignore | Refuse |

Supported feature assignments and their publication rules are owned by
[FMT-205](../spec/FMT-disk-format.md#fmt-205--uber-feature-encoding).
Feature-word refusal raises
`UnsupportedStoreFeatureException`, naming the word and hexadecimal mask and requesting an upgrade.
Unknown UberPage versions raise its `UnsupportedFormatVersionException` subtype with the plain
"unsupported format version" diagnostic and the value found; unknown flags and required entries
raise `UnsupportedStoreFeatureException`.
Store-feature refusal from either selected beacon propagates immediately, preserving the
store's feature requirements. Format-version protection follows
[FMT-401](../spec/FMT-disk-format.md#fmt-401--10-format-baseline).
An unknown read-only-compatible bit also forbids implicit file creation, record healing and
orphan-spill cleanup. Reads still require intact or recoverable revision metadata; a missing
revisions file cannot be created to make such an open succeed.

Healthy physical resource opens retain one committed UberPage snapshot through compatibility
checks, metadata/index preload and session creation. No per-page feature check is added;
reusing a resource session adds no beacon probe. Opening a database handle does not scan resources.
Tool opens check all three words before initialization; backup and restore also preflight every
persisted resource directory, including hidden derived siblings, before opening parents or
creating a target. Later explicit revision-index refresh reads the current beacon.
The open-work and preservation regressions are in `InterruptedFirstCommitRecoveryStoreFeaturesTest`.

For 1.x, bits 0–23 in each word belong to the open-source core and bits 24–31 to extensions
(`StoreFeatures.CORE_FEATURE_BITS`, `StoreFeatures.EXTENSION_FEATURE_BITS`). The bits that are
reserved are listed under [Reserved values](#2-pages); what a later release may change, and which
word a change needs, is in [§6](#6-compatibility-after-10).
Features must be staged on the transaction's private UberPage before first use and published
in the same commit that first writes them, through the existing atomic beacon protocol (§1).
Activation only grows: cloning and explicit `truncateTo` retain the committed words even when
rolling back before first use; recovery copies retain them too. Empty-bootstrap repair requires
empty words in every nonzero valid beacon. Ordinary commits leave pages beyond an unpublished
commit frontier unreachable. Future page-level required flags/entries remain local truth:
using one without its corresponding store `incompat` bit is corruption.

## 3. Integrity

A page that holds child references stores them as one **reference block**
([FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block); a candidate for issue 1395
and not decided, see [the comparison](COMPACT_REFERENCE_BLOCK.md)). The block is the base (the
largest head key of the page, in frames of eight bytes), one hash-form byte, and one entry per
child in slot order: the distance of its head key to the base, eight bytes of checksum if it
carries one, and its older fragments as distances to the entry before them. The checksums of the older
fragments stand in the newest one. It is the form of the
four-reference, bitmap and full containers (`SerializationType.DATA`) and of the children of a HOT
indirect page; [`ReferenceBlock`](../bundles/sirix-core/src/main/java/io/sirix/page/ReferenceBlock.java)
is its only writer and reader.

The hash form is stated once per block: 0 means that no child carries a hash, 3 means an
eight-byte XXH3-64 hash in canonical big-endian order behind every child whose hash bit is set, for
its newest fragment alone. Form 1 also had the hash of every older fragment; it is gone.
Every other value is refused before a child is read. Form 2 is reserved for a future 32-byte
digest (`FormatReservations.RESERVED_HASH_FORM_DIGEST_256`) and is **not supported**; its refusal
names the reservation. A reader accepts only the image a writer emits for the references it decodes
([FMT-229](../spec/FMT-disk-format.md#fmt-229--strict-decoding-of-the-reference-block));
`CompactReferenceBlockStrictTest` and `StrictReferenceFormatTest` check the refusals.

- Ordinary parent `PageReference`s store the page's XXH3-64 of the compressed payload, verified on
  read when `verifyChecksumsOnRead` (default true). So do the references to HOT children. The references to the
  overflow pages of a record page or a node-history page store a CRC32C in four bytes, hash form 4
  ([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)).
- A page that is stored as a fragment has the checksums of its older fragments behind its envelope: flag `0x40` of
  page kinds 1, 12 and 21, one byte with their number, eight bytes for each, newest first
  ([design](FRAGMENT_CHECKSUMS.md)). The side-map
  references of a HOT leaf persist offsets; what they name is covered by hashes beside them
  ([HOT index specification §3.6](HOT_INDEX_SPECIFICATION.md#36-hot-format-and-integrity)).
- The roots are covered too: both files' superblocks carry an XXH3 checksum, both uber beacon
  slots carry an XXH3 trailer, and revision records and readable RevisionRootPages follow the
  integrity contract in [§1, sirix.revisions](#sirixrevisions).
- **Still not covered**: record/page length prefixes. Length bounds are validated,
  but the prefix bytes themselves are not checksummed.
- Optional per-node subtree hashes are a change-detection aid, separate from page integrity.
  Their configuration and privacy consequences are owned by
  [erasure preparation](ERASURE_PREPARATION.md).
- These non-cryptographic checksums detect covered accidental corruption, not malicious
  rewriting. Subtree hashes and dual beacons do not make this a cryptographic tamper-evident log.
  Keep independent backups and appropriate access controls. The executable coverage includes
  [`ChecksumVerificationTest`](../bundles/sirix-core/src/test/java/io/sirix/io/ChecksumVerificationTest.java)
  and `PageChecksumConformanceTest`, but does not extend checksum coverage to the length prefixes.

## 4. Storage backends

`FILE_CHANNEL` (default) and `MEMORY_MAPPED` share one on-disk format — MEMORY_MAPPED writes
through the same `FileChannelWriter` (superblock + UUID stamping included) and both backends
run the same superblock validation (magic/version/endianness/role/geometry/UUID) at open. This
is proven end-to-end by `io.sirix.io.StorageBackendInteropTest`: a resource written by either
backend reads back byte-identically AND accepts further commits under the other, and a
swapped-in foreign data file fails the resource-UUID cross-check under both. FILE_CHANNEL can
salvage lost revision records from the beacon tail log; MEMORY_MAPPED does not salvage them.
`IN_MEMORY` (RAMStorage) persists nothing and is exercised by `StorageTest` alongside the file-backed
backends. The legacy `FILE` backend is removed (`StorageType.FILE` throws with a pointer to
FILE_CHANNEL — it wrote an incompatible layout under the same version); `IO_URING`/`S3`
resolve enterprise providers via SPI and fail fast with actionable errors when absent (also
covered by the interop test).

## 5. PRE-FREEZE CHECKLIST (ranked; decide before first user data)

Already part of V0 (the unreleased layout changes in place; no migration version exists): templateCount 256-wrap capped at 255; deterministic
revisions-file slots + truncation; ordered dual-copy beacon writes + write-ahead barriers
(data **and** revisions); **superblocks in both files** (magic/version/endianness/role/CRC,
validated at storage open); **beacon slots one filesystem block apart with XXH3 trailers**
(recovery validates checksums, not "deserialization didn't throw"); **checksummed 32-byte
revision records** (little-endian) plus their **checksummed 16-entry tail log in both beacon
slots** (see the [salvage and healing rules](#1-files));
**legacy FILE backend removed** (`StorageType.FILE` fails
fast — it wrote an incompatible layout under the same version); u8 fragment-count guards;
PATH_SUMMARY writes its delegate byte via the shared helper; PageReference hashes use the
[hash-form encoding](#3-integrity) instead of `[i32 len][8 B]`; the `+8`
first-offset quirk and the 256-byte RevisionRootPage alignment are gone (8-byte alignment for
all data pages, data starts exactly at `DATA_REGION_START`).

Done since the audit (see `docs/BINARY_ENCODING_FUTURE_PROOFING_AUDIT.md` for the full list):
**full little-endian pin** (was item 1 — all scalar IO via `io.sirix.node.LE`); **page-envelope
evolution** (see the [flag and extension-block contract](#2-pages));
**revisions record stride persisted in the superblock** and validated at open; **stable id
bytes replace every enum-ordinal on disk** (including HOT node/layout types); **fail-fast unknown
node-kind/page-flags/version errors**; **pure-Java LZ4 block
decoder** (`JavaLz4BlockDecoder` — LZ4-bodied pages and FFILz4-pipeline resources are readable
without `liblz4`; writes fall back to stored-uncompressed frames); **hash-function identity
persisted + validated** (`ressetting.obj` `hashFunction` = "XX3"); **config field validation
throws in production** (was `assert`); **projection substructures carry version bytes**; **DeweyID framing
and record offset-table guards throw instead of truncating**; **long child/descendant counts**;
**golden byte-pinning tests** (`io.sirix.format.GoldenFormatTest` — superblocks, page
envelope, node record, varints, long posting lists, id registries).

Closed in the final hardening pass — every former checklist item is either implemented or
explicitly decided; **nothing remains open**:

- **Resource UUID** — implemented. Generated per resource, persisted in `ressetting.obj`
  (`resourceUuid`), embedded in both superblocks (bytes [40, 56), checksum-covered), validated
  at storage open in both backends; a stored zero UUID is refused, and the cross-check is skipped
  only where the settings identity is not yet known (`SuperblockResourceUuidTest`).
- **fsync-order/write-loss validation** — covered. `PowerLossSimulationTest` (opt-in
  `-Dsirix.crash.run=true`) records every channel write and `force()` barrier of real commits,
  then materializes post-power-loss states where unforced writes are lost, applied, or torn in
  any combination/order — exactly the model a missing fsync barrier fails — with a
  seeded-corruption self-test proving the oracle is sharp. Release evidence is required by
  the [durability release checklist](VERIFICATION.md#durability-release-checklist).
- **Writer-reopen / truncate-recovery coverage** — covered. Both the SIGKILL gate
  (`CrashRecoveryInjectionTest`) and the power-loss gate verify the crashed resource ACCEPTS A
  WRITER again: `beginNodeTrx` runs the `.commit`-marker truncate-recovery path, the recovery
  commit succeeds, and every pre-crash revision stays intact.
- **Golden fixtures for composite pages** — implemented.
  `io.sirix.format.GoldenCompositePageTest` byte-pins a populated KeyValueLeafPage (records,
  compact directory, structural encoders, codec bake-off) and a populated HOTLeafPage.
  Byte-pinned record-page fixtures require the deterministic salt mode described in §2.
- **KVLP header redundancy** — DECIDED: retained. The header's pageKey/revision/indexType
  duplication and heapEnd/heapUsed fields stay on disk. `PageKind.serializeKeyValueLeafPage` emits
  the header with persisted heapEnd normalized to heapUsed, matching the compact payload
  rather than the runtime heap's allocation history. The redundancy makes pages self-describing
  for recovery/forensics plus cross-checkable against the parent reference. Cost: 21 bytes per
  ~64 KiB page.
- **Block-aligned page records** — DECIDED: V0 commits to pread/mmap with byte-granular
  8-byte-aligned `[u32 len][payload]` records. O_DIRECT/fixed-frame buffer management is not a
  V0 target; adopting it later is a file-layout change and therefore a superblock
  `LAYOUT_VERSION` bump (the version machinery for exactly this is in place), not a latent
  incompatibility.
- **Per-block string dictionaries / wider FSST** — reclassified: this is a compression
  *performance* roadmap item, not a format gap. It slots into the existing PAX-region +
  structuralFlags + envelope-flags extension points without a format break, so nothing about
  V0's future-proofness depends on it. Tracked in `ROADMAP.md`.


## 6. Compatibility after 1.0

The rules are owned by
[FMT-403](../spec/FMT-disk-format.md#fmt-403--compatibility-after-10); this section is the guide to
them. *1.0 reader* and *1.0 writer* mean the engine of any 1.0.x release, and a *later release* is
any release after 1.0 that keeps format version 1.0. Stores written before 1.0 are not part of
this: no release reads them ([FMT-401](../spec/FMT-disk-format.md#fmt-401--10-format-baseline)).

**What a 1.0 reader accepts.**

| Store | A 1.0 reader and writer |
|---|---|
| written by 1.0 | read every revision, verify checksums as configured, accept further commits, leave the bytes of earlier revisions unchanged |
| written by a later release, no feature bit the 1.0 engine does not know | accept it exactly as a 1.0 store. An optional page-extension entry it does not know is skipped, and so is the settings `extensions` object. A page it rewrites loses the skipped entries. |
| written by a later release, an unknown `compat` bit | read and write as above; maintenance tools (backup, restore) refuse |
| written by a later release, an unknown `readOnlyCompat` bit | read every revision; refuse every write, including revert, truncate and index creation, and do no healing or cleanup; tools refuse |

**What a 1.0 reader refuses.** A store with an unknown `incompat` bit is refused when its resource
is opened, before any page is read and without changing a byte. Wherever it reads them, a 1.0
reader also refuses: a format version other than 1.0's; a page kind, record kind or index type it
does not know, the retired and reserved ones included; a page flag outside the mask of its page
kind; a required page-extension entry it does not know; a hash form other than 0 and 3 in a reference block, and other than 0 and 4 for overflow pages; a codec ID
it does not decode; a settings member it does not know outside `extensions`; bytes behind the body
of a page kind that is read whole; a nonzero reserved header field; and a version or encoding of a
persisted structure that no 1.0 writer emits
([FMT-404](../spec/FMT-disk-format.md#fmt-404--one-form-of-every-persisted-structure)). A refusal
for a feature bit names the word and the bits and asks for an upgrade; for a reserved value it also
says what the value is reserved for. There is no downgrade path: the engine never offers to remove
a feature from a store.

**Which change needs which feature-word class.** A later release classifies a change by what a
1.0 engine would do with it:

| The change | Needs |
|---|---|
| data a 1.0 reader skips and a 1.0 writer may drop on rewrite: an optional page-extension entry, a member of the settings `extensions` object | no bit |
| data that readers and writers can ignore but a maintenance tool has to preserve or check | a `compat` bit |
| data a 1.0 reader reads past correctly but a 1.0 writer would drop, leave stale or contradict | a `readOnlyCompat` bit |
| anything a 1.0 reader refuses or would misread: a new page kind, record kind, index type, hash form, codec ID, page flag, required page-extension entry, settings member outside `extensions`, or a new version or encoding of a persisted structure | an `incompat` bit |
| the superblock, the beacon and tail-log geometry, the revision-record layout, the page frame prefix, a reserved header field | a new layout version, which a 1.0 reader refuses as an unsupported format version |

A later release sets a bit in the commit that first writes the feature and never clears it, and it
writes nothing a 1.0 reader refuses before the store uses that feature. A store that uses no
feature beyond 1.0 therefore stays readable and writable by a 1.0 engine after a later release has
written to it. A reserved or retired value is never given another meaning.

**The rules as fixtures.** `io.sirix.format.FormatCompatibilityFixtureTest` runs each row on a
store that is checked in as bytes (`src/test/resources/format/compat-1-0-store.zip`): the store
unchanged; the store with beacons that carry an unknown optional entry and settings with an
`extensions` object; and the store with one unknown bit in each feature word in turn. The beacons
are written by hand from the layouts in §1 and under
[UberPage store feature words](#uberpage-store-feature-words).

**The frozen corpus.** What a later release has to be able to read is recorded as stores, not only as
rules: the [inventory](../spec/FMT-corpus-inventory.md) names a store for every form of the 1.0
format, and [Frozen format corpus](VERIFICATION.md#frozen-format-corpus) says how they are written,
checked and frozen.


## JSON revision-diff sidecars

`update-operations/diffFromRev<old>toRev<new>.json` is a rebuildable cache written after the
authoritative storage commit. Version 1 sidecars add four top-level fields:

```text
"incarnation-id": <16 lowercase hexadecimal characters>
"sirix-diff-format": 1
"operation-count": <number of entries in "diffs">
"operations-sha256": <64 lowercase hexadecimal characters>
```

The incarnation identity, truncate/restore lifecycle, retained-pair restamping, REST enriched-cache
format and response boundaries, and concurrent publication contract are owned by
[FMT-218](../spec/FMT-disk-format.md#fmt-218--update-diff-sidecar-identity).

An ordinary subtree insertion is represented by its inserted root; descendants are carried by
that fragment. When ingestion skips the input root, each inserted sibling subtree has its own
root entry, exactly once. No entry for the skipped root is emitted. The emission lifecycle and
bulk revision baseline are documented in [JSON_UPDATE_DIFFS.md](JSON_UPDATE_DIFFS.md#which-resources-pay-the-cost).

Insert anchors name the parent or left sibling in the new revision; serialization does not
rebase them. These presentation operations are not the resource-replication protocol.

The digest covers a canonical typed representation of the complete `diffs` array, including
object-field order, names, values, and numeric lexical forms; it is computed incrementally from the
Gson tree without creating another whole-file string or byte array. The writer first creates a
unique sibling temp file and then publishes it by same-directory atomic move where supported.

The core reader performs one strict JSON read and validates resource/revision/incarnation identity, Unicode
scalar values, format version, count, digest, and the required schema of every operation before
hydrating fragment data. Missing or invalid sidecars are cache misses: `jn:diff` computes the
revision diff, while `getUpdateOperations()` uses the historically named
`BasicJsonDiff.generateDiffForReplay` to expose edits inside retained fragments. Multi-revision
resource copy uses the separate identity protocol described below. Public
`BasicJsonDiff.generateDiff` keeps hash-based equal-subtree skips and compact
inserted-subtree traversal. Files without these version-1 integrity fields are not accepted by
this build.

A sidecar is a log of what the commit did, not the difference of its two revisions: it may name a
node inside another inserted or deleted node, a move that was undone or a value that was set back.
`getUpdateOperations()` answers the log. The flat diffs serve its net effect, which they derive from
the two revisions when they read the file
([JAPI-306](../spec/JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)).

`jn:diff` uses a sidecar only for adjacent revisions with stored Dewey IDs. The REST `/diff`
endpoint can use an adjacent-revision sidecar without Dewey IDs for an unfiltered request;
sidecar filtering requires Dewey IDs. Other revision pairs use the computed diff.

## JSON identity replay

`JsonResourceCopy.Builder.copyAllRevisionsUpToMostRecent()` imports committed target state through
the internal version-1 `JsonReplayManifest` / `JsonIdentityDelta` protocol. This is a typed
in-process contract, not a persisted JSON or binary sidecar format. A manifest identifies the
source resource UUID and path, exact base/target revisions, destination revision mapping,
allocation frontiers and hash/Dewey configuration. Its unordered PUT/DELETE set carries final
logical records keyed by persistent node identity, including final links and revision metadata.

The first epoch enumerates the complete source snapshot. Subsequent epochs compare authoritative
document-record pages and resolve their full logical records under the resource's versioning
mode. Only identical immutable persisted page/fragment references permit skipping a region;
presentation hashes and diff sidecars are never identity proofs. Sparse frontiers do not cause
a scan of every numeric key, and an unchanged epoch does not reconstruct the whole document.

The transaction-local importer requires a clean document epoch and rejects incompatible epochs or
configurations before staging. It stages identities and payloads before installing their final
links, then validates graph closure, compatible parents, reciprocal ordered links, acyclicity,
enabled counts and allocation bounds. It maintains logical names, path summaries and the destination's
configured indexes, then publishes one complete revision. Threshold/time commits cannot expose
staging records.
Failure before publication rolls back the current epoch; previously completed copied revisions
remain available.
Import memory includes the detached delta, epoch/validation state and staged page buffers, and
scales with the imported epoch, or with the document size for the initial snapshot. Compound
import suppresses intermediate rotation and does not request an async flush, so staged page
buffers remain retained until commit even under `KEEP_OPEN_ASYNC_FLUSH`.
The intent log does not enforce a resident-page bound for identity import.
Work budgets constrain counted traversal and maintenance work; they do not establish a fixed
memory bound, constant total heap, a streaming manifest or a latency guarantee.

History copy requires a fresh destination document and matching hash, Dewey, child-count,
path-summary/statistics and node-history configuration. It preserves node keys, allocation
frontiers and stored Dewey IDs. A source history suffix beginning at revision S maps S to
destination revision one; predecessor revisions outside that suffix are unavailable. Ordinary
subtree snapshot copies continue to allocate destination keys normally. Imported epochs omit
presentation sidecars, so public diff consumers use their ordinary cache-miss path.

## Projection indexes (segment ⇔ slot layout)

Authoritative design + corner-case catalog: `docs/PROJECTION_INDEX_STORAGE_REDESIGN.md`
(§2.3a for this layout). Wire structs (all little-endian).

**Every segment is its own HOT slot** — the mapping is 1:1. A slot key is
composite, so one row group's descriptor and segments are key-adjacent and a full
read is one range scan rather than a descent per segment:

```
RevisionRootPage → ProjectionIndexPage (PageKind 16) → per-definition HOT sub-tree
  HOT slot key   = PathKeySerializer(slotKey)   (sign-flipped 8-byte BE)
    slotKey = (rowGroupId << 16) | slotKind,  rowGroupId ≥ 1
      slotKind 0                   = the row group's zone-map descriptor
      slotKind columnSegmentId + 1 = that segment's bytes
    slot 0            = metadata (rowGroupId 0 is reserved for it)
    slotKey ≥ 2^42    = fence chunks (above every row-group slot: rowGroupId < 2^24
                        and the shift is 16, so leaf slots stop at 2^40)
  HOT slot value =
    slot 0:    PIXB blob marker  { int "PIXB"; u8 ver=0; int byteLen; u64 xxh3 } [+ inline payload]
               byteLen high bit (0x8000_0000) = INLINE: payload rides the slot value right after
               the 17-byte marker (used when payload ≤ 512 B); else REFERENCED via an OverflowPage.
               payload = PIXM metadata { int "PIXM"; u8 ver=0; u8 flags; int rowGroupCount;
                                         int buildRevision; rootPath; columns[];
                                         setSummaryCapabilityColumns[]; dictionaryAnchors[] }
                                         (a few hundred B → inline; no metadata page on open).
                                         flags: bit0 = STALE; bits1-3 = the StaleReason ordinal
                                         (WIRE VALUES — append only, never renumber; an ordinal
                                         this build does not know reads as UNSPECIFIED and the
                                         entry stays stale). The reason bits are additive: they
                                         were always zero before, so a tombstone written without
                                         them parses identically and ver stays 0.
                                         ver=0 (row-group-major slots) and ver=1 (column-major
                                         slots, see Compatibility) are the only supported
                                         versions: any other value parses to null → "no
                                         metadata" → fail-closed decline.
    slotKind 0: PIXD descriptor, a PIXB blob whose payload is
                                { int "PIXD"; u8 ver; int rowCount; u16 columnCount;
                                  i64 firstRecordKey; i64 lastRecordKey;
                                  u8 kinds[columnCount]; u16 segCount;
                                  segCount × { u16 columnSegmentId; int byteLen;
                                               u64 xxh3; u8 colFlags; i64 min; i64 max } }
               ZONE MAP ONLY — no trailing inline region: a segment's bytes live in the
               segment's own slot, never also here. The encoder emits only this form and
               every storage/read boundary rejects a byteLen inline marker or trailing
               payload; there is no normalization or compatibility reader. ver=0 describes
               persisted column segments. ver=1 describes the merged base plus open row tail;
               the segments remain the base until a fold. These are two states of the same
               format, with identical descriptor layout. Other versions are rejected.
               zero-length value = tombstone; rowCount==0 descriptor = live empty row group
    slotKey 2^46+2^45+(rowGroupId<<16): PIXB blob with tail header payload
               { int "PIXH"; u8 ver=1; int baseDescriptorLen; u8 baseDescriptor[];
                 int tailBlobCount; int tailRowCount }.
               The base descriptor is untailed and describes the persisted segment slots.
    slotKey 2^46+2^45+(rowGroupId<<16)+seq: referenced PIXB blob with PIXT rows,
               { int "PIXT"; u8 ver=1; int rowCount; u16 columnCount; u8 kinds[];
                 rowCount × { i64 recordKey; u8 orderFlags; u16 orderLabelLen;
                              u8 orderLabel[]; columnCount × { u8 flags; value } } }.
               orderFlags bit0 = order exception; column flags bits0-3 = present,
               unrepresentable, non-integral, non-double-source. Other bits are rejected.
               value = i64 lane value (including resolved STRING_GLOBAL ids), u8 boolean,
               int UTF-8 byteLen + bytes for STRING_DICT, or int elementCount followed by
               int UTF-8 byteLen + bytes per STRING_SET element. seq starts at 1.
               Only row-group-major slots carry tails. Append eligibility, reader resolution
               and atomic folding are specified in PROJECTION_INDEX_INCREMENTAL_MAINTENANCE.md §9.
    slotKind ≥ 1: BARE segment slot — { u8 kind } [+ raw segment bytes]
               kind 0 = INLINE (bytes follow, used when ≤ 512 B; an integer body counts with
               its plain form's length, FMT-240 placement); kind 1 = REFERENCED
               (bytes in one OverflowPage off the side map). The CONTAINER carries no magic,
               no version and no hash — a segment's integrity is its descriptor entry's
               byteLen + xxh3, re-checked at assembly, so a second on-disk hash would be pure
               redundancy. (The bytes themselves are still the self-describing PIXS payload
               below; what is absent is the PIXB marker the descriptor slot carries.)
    slotKey 2^42+chunkId: PIXB blob, payload = one fence chunk for at most 32 physical leaves.
                  Each 244-byte entry is { i64 first; i64 last; i32 docNext; i32 docPrev;
                  i32 ownerBase; i32 numericSkip[25]; i64 baseUpper; i32 freeNext;
                  4 bytes unused; i32 documentBackSkip[25] }.
                  Chunks are writer-side routing/document-order units and carry forward independently,
                  so a local update rewrites only touched chunks of 7,808 bytes.
    slotKey 2^42+2^20: PIXB blob, payload = the 132-byte PIFO order header
                  { magic; u8 ver=1 + padding; i32 baseCount; i32 physicalCount; i32 liveCount;
                    i32 freeHead; i32 documentHead; i32 documentTail;
                    i32 documentSkipTails[25] }.
    slotKey 16+column: PIXB blob, payload = the 21-byte PBMF Bloom manifest
                  { u32 magic=0x464D4250; u8 ver=1; i32 liveRowGroupCount;
                    i32 physicalRowGroupCount; i32 chunkLeaves=256; i32 chunkCount }.
                  Version 1 is the only accepted manifest version; chunkCount is
                  ceil(physicalRowGroupCount / 256), including any open chunk.
    slotKey 2^43+(column<<16)+chunk: PIXB blob, payload = one sealed 256-row-group Bloom block
                  { u32 magic=0x50424C4D; u8 ver=0; i32 leafCount=256;
                    i32 offsets[257]; concatenated STRING_BLOOM segments }.
                  Offsets are relative to the concatenated payload; an empty slice supplies no evidence.
    slotKey 2^44+2^43+(column<<24)+rowGroupId: PIXB blob, payload = one open row group's raw
                  PIXS STRING_BLOOM segment (including its segment header, not a block wrapper).
    slotKey 2^44+column: PIXB blob, payload = one bounded set-summary column; an empty payload body
                  is an explicit capability and can be revived by incremental maintenance.
  HOT leaf side map (serialized behind envelope flag 0x01, complete map per fragment):
    (ownerSlotKey << 16 | subId) → page file offset (bare u64)
    subId is always 0 here — a referenced blob or segment slot owns exactly one page, since
    the slot IS the segment. |ownerSlotKey| < 2^47 is enforced by the composite encoder.
  OverflowPage (PageKind 9): offset identity, no fragments, whole-page last-writer-wins;
    integrity = descriptor/marker byteLen + xxh3 (its only checksum).
    Envelope, codec framing and projection writer selection: see "Projection overflow
    payloads (kind 9, V0)" above and its normative FMT-216/FMT-217 references.
    `-Dsirix.page.overflow.compress=false` disables the write-time codec bake-off;
    projection payloads retain their typed marker. Readers still accept compressed pages.
    (Reused for referenced segments AND referenced blobs; the bespoke ProjectionSegmentPage was retired.)

Segment ids: 0 = KEYS, 4c+1 = BODY(c), 4c+2 = DICT(c), 4c+3 = SET_COUNTS(c),
  4c+4 = STRING_BLOOM(c). DICT_HASHES(c), emitted only for STRING_DICT columns, lives in the
  disjoint trailing region `DICT_HASH_SEGMENT_BASE+c`, where
  `DICT_HASH_SEGMENT_BASE = 4*MAX_COLUMNS+8`; keeping it outside the four-id stride preserves every
  existing V0 segment id. The descriptor's column limit is derived from the 16-bit segment-id
  space across both regions. It was 84 while
  segmentId shared an 8-bit sub-id field with the leaf index; a segment owning its own slot
  freed that space.
Segment wire: { int "PIXS"; u8 ver=0; u8 segKind } +
  KEYS:  i64 first; i64 last; [rows>0] u8 mode(0=delta-FOR asc,1=abs-FOR); i64 base; u8 width; packed
  BODY:  u8 colFlags (bit0 unrepresentable; bit1 non-integral / not-value-exact for doubles;
                     bit2 kind-specific source provenance);
         [rows>0] i64 min; i64 max; presence marker (0 all-present / 1 all-missing / 2 words);
         NUMERIC (long): integer lane, FMT-240: i64 base; u8 selector; plain, divisor or dictionary
         NUMERIC (double-transform): i64 base; u8 width; packed, or width 65 and the ALP form
         BOOLEAN: words verbatim   STRING: u8 idWidth; packed dict-ids
  DICT:  u8 mode (0 raw / 1 FSST / 2 raw+set-row-counts / 3 FSST+set-row-counts);
         raw modes 0/2 = { int dictSize; int lens[dictSize]; concatenated UTF-8 };
         FSST modes 1/3 = { int tableLen; table; int dictSize;
                            per entry int len + stream };
         row-count modes 2/3 append { u8 countWidth; packed unsigned rowCount[dictSize] }
  SET_COUNTS: u16 valueCount; valueCount × { u16 utf8Len; byte value[utf8Len]; u16 rowCount }
  STRING_BLOOM: int bitCount; u64 words[bitCount/64]
  DICT_HASHES: int dictSize; u64 fnv1a64[dictSize] in dictionary-id order
```

Bloom blocks and tails are indexed by physical row-group id. For a manifest's physical count P,
there are floor(P / 256) sealed blocks; its open chunk has P mod 256 per-row-group tails and no
block. At an exact boundary there are no open tails. The manifest is published after its blobs;
revision-bound readers derive the split from that manifest. A missing, malformed or unsupported
manifest disables manifest-backed pruning for its column. An unusable sealed block keeps its
span eligible, and an unusable tail keeps its one row group eligible. Entirely empty blocks and
tails need not occupy slots. See [Bloom maintenance](SEGMENT_PROJECTION_INDEXES.md#64-bloom-chunks)
for folding and recovery ownership.

The BODY provenance flag `0x04`, also mirrored in the descriptor and PIX1 presence tail, means
`PURE_DOUBLE_SOURCE` for NUMERIC_DOUBLE and `PURE_UTC_TIMESTAMP` for TIMESTAMP; other kinds reject
it. Timestamp provenance proves every present cell is a canonical Z-suffixed source in years
0001–9999. Missing provenance, duplicate fields and structured cells fail closed. Such timestamps
retain `UNREPRESENTABLE` for lexical consumers, which must preserve the original spelling; consumers
checking UTC provenance may use the epoch lane independently of that lexical flag.

Double columns (kind 3) store the sortable-bits transform (negatives flip low 63 bits) —
order-isomorphic to signed longs, so zone maps / predicates / FOR packing are kind-agnostic;
literals are transformed at plan time, aggregates decode per matching row.

There is no projection-format reader bridge or migration path. Explicit index creation/recreation
may install a fresh CoW sub-tree when the target has no describable current layout; ordinary
maintenance never resets the tree and instead fails the owning transaction on inconsistent units.

A PIXM whose version byte is anything other than a supported value (0 or 1) parses to null —
same PIXB/PIXM magic, so the version is the only discriminator — which every caller treats as
"no metadata" and declines; maintenance fails the owning write until the index is explicitly
re-created. That is what the byte is for: rejecting a format rather than misreading it. Earlier
revisions keep serving their own sub-tree.

Global string dictionaries use `ValueDictionaryHeaderNode` layout version 0. The stable metadata
anchor names a CoW header containing an entry count, generation, and forward/reverse radix roots.
The forward root first addresses the high 24 bits of FNV-1a. Its terminal bucket holds at most 128
`(FNV-1a,id)` pairs; a full terminal expands once into an eight-level independent 64-bit digest
radix. Equal secondary digests prepend immutable buckets of at most 128 pairs, and every candidate
is confirmed against its stored UTF-8 bytes. The reverse root addresses fixed 256-id blocks whose
entries are immutable `ValueDictionaryEntryNode` keys. Ordinary maintenance CoWs only the radix
paths and reverse block touched by new values, while IDs, metadata anchors, and historical roots
remain stable. Probe telemetry counts radix, bucket, reverse-block, and value-entry reads actually
performed.

### Encoded sorted views

A `projectionSort` definition adds a revisioned sorted view. Its current format is implemented by
`ProjectionSortedLeaf`, `ProjectionSortedDataBlock`, `ProjectionSortedDirectory`,
`ProjectionSortedDirectoryNode`, `ProjectionSortedLeafBounds` and `ProjectionSortedGroupSma`.

| Structure | Logical slot |
|---|---|
| Data chunk | `2^46 + leafId` |
| Directory header / nodes | `2^46 + 2^32` / header slot + node id |
| Group summary | `2^46 + 2^33 + leafId` |
| Bounds record | `2^46 + 3·2^32 + ((leafId − 1) >> 4)` |
| Group-extrema header / nodes | `2^46 + 5·2^32` / header slot + node id |
| Indirect directory separator | `2^46 + 6·2^32 + separatorId` |

Encoded sorted-view chunks target 6144 bytes with an 8192-byte cap and at most 256 rows,
independent of the 512-byte inline payload limit. Ordinary data chunks, summaries and directory
nodes above that inline limit are stored as referenced side pages (generic `OverflowPage` blobs);
payloads at or below it remain inline. An individual oversized tuple can exceed the packing cap,
up to the leaf codec's 64 KiB limit, and remains a single generic referenced blob. The former
whole-leaf overflow layout is no longer written or supported as a separate sorted-view layout.

`PSL1` has two current encoding schemes; encoders choose the smaller eligible representation.
Integers and numeric deltas are little-endian, while key/dictionary bytes keep their ordered encoding.
Both schemes validate dimensions and strict row order on open and support direct row access and
binary search without block decompression.

**Prefix rows (scheme 1)** also encode directory and summary entries:

| Offset | Width | Field |
|---|---|---|
| 0 | i32 | magic `0x314C5350` (`PSL1`) |
| 4 | u8 | scheme 1 |
| 5 | u16 | rows (1..256) |
| 7 | u16 | prefixBytes |
| 9 | prefixBytes | common key prefix |
| 9+p | i32 × (rows+1) | absolute entry offsets; first starts the entry area, last equals blob length |
| … | per entry | `u16 suffixLen, u16 payloadLen, suffix, payload` |

Every offset and entry length is validated against the exact encoded slice.

**Dictionary/delta columns (scheme 2)** require keys ending in a present long and record id, with
zero to four covering payload words:

```text
PSL1:i32, scheme=2:u8, rows:u16, dictionarySize:u16,
payloadWords:u8, valueWidth:u8, recordWidth:u8,
valueMin:i64, valueMax:i64, recordMin:u64;
(width:u8, min:u64)[payloadWords];
dictionaryOffsets:u16[dictionarySize+1], dictionaryBytes;
dictionaryIds:u8[rows] only when dictionarySize > 1;
valueDeltas[rows], recordDeltas[rows], payloadWordDeltas[payloadWords][rows]
```

Each delta column uses its declared byte width (0..8); width zero denotes a constant column.
The leading key fields form the ordered dictionary; its entries must be unique, strictly ordered
and not prefix-overlapping. Opening checks dictionary offsets/IDs, exact encoded length, row order
and the header's exact value extrema.

**Directory header version 6** is the only supported version; its size is `39 + fieldCount` bytes:

| Offset | Width | Field |
|---|---|---|
| 0 | i32 | magic `0x31445350` (`PSD1`) |
| 4 | u8 | version 6 |
| 5 | u8 | height (0..32) |
| 6 | i32 | rootId (0 = empty) |
| 10 | i32 | nodeCount (node-id high-water mark) |
| 14 | i32 | dataLeafCount |
| 18 | i32 | maxLeafId |
| 22 | i64 | unencodableRows |
| 30 | i64 | exact missing aggregate rows; −1 for a non-aggregate layout |
| 38 | u8 | key-layout field count (1..255) |
| 39 | n | key-layout field shapes |

Parsing checks `rootId == 0 ⇔ dataLeafCount == 0 ⇔ height == 0`, nonnegative dimensions/counts,
`rootId ≤ nodeCount`, `maxLeafId ≥ dataLeafCount`, a valid key layout and a missing-value count
consistent with that layout. Direct nodes store each child's first key and an i32 child id. When
two full fences cannot fit within the encoded-node cap, an indirect node stores one or two bounded
entries with an `(i32 childId, i32 separatorId)` payload; its ordered fences are read from the
separator slots. Nodes and separators follow the same inline/reference residence rule as data.

**Bounds version 2** is the only supported version. Each inline 272-byte record covers 16 chunk ids:
`PSB1:i32` (`0x31425350`), `version=2:u8`, `log2Chunks=4:u8`, two zero bytes, a u64 flags word,
then sixteen `(i64 min, i64 max)` pairs. Flags 0–15 mark valid extrema; flags 16–31 prove that the
corresponding chunk contains one group. Other bits must be zero, and a proof requires valid bounds.
A proven chunk supplies its group key from the directory fence and its extrema from bounds.
Replacing/removing a summary clears its proof and invalidates the group-extrema tree before
publication; ordinary maintenance republishes proofs after writing consistent data and summaries.

**Group-extrema tree** metadata uses a 24-byte header: `magic:i32` (`0x414D5347`), `root:i32`,
`height:i32`, `highWater:i32`, `groups:i64`. Root/height/groups are zero together for an empty tree;
height is in 0..32, groups is nonnegative and root is within the nonnegative high-water mark.
Nodes are bounded to the inline payload limit: leaf entries hold an encoded group key and `(i64 min, i64 max)`; interior
entries hold a first-group fence and an i32 child id.
Eligibility and edit maintenance are described in
[Projection read performance](PROJECTION_READ_PERFORMANCE.md#sorted-views).

### Compatibility

There is one format, and no store older than it. These structures of a projection are optional or have two
forms in 1.0:

- **Flag-summary chunks** (`ProjectionFlagSummaryChunks`): per-leaf liveness and BODY-flag evidence
  for projections of at most eight columns, 32 leaves per chunk at `2^45 + chunkId`, with a header
  at `2^45 + 2^20`.
- **Numeric-proof chunks** (`ProjectionNumericProofs`): optional evidence binding an integral BODY's
  extrema and full presence to its content hash, 64 row groups per chunk at
  `2^46 + 2^34 + column·2^18 + chunk`, with a header at `2^46 + 2^34 + 2^32 − 1`.
- **Value-summary capabilities for dictionary string columns**: PIXM `setSummaryCapabilityColumns[]`
  may name `STRING_DICT` columns, not only `STRING_SET` columns. Their bounded summaries use the
  existing `2^44 + column` slots.
- **Version-1 set-summary chunks**: a summary with a missing-value entry is written with version
  byte 1; a u16 length of `0xFFFF` marks that entry and no value bytes follow. Summaries without one
  are still written as version 0.
- **`projectionSort` element** of the projection `IndexDef`: the ordered sort-column list, one
  `keyColumn column="N"` child per key column. Column numbers index the declared projection fields.
- **Encoded sorted views**: the slots, encoding schemes, directory/bounds versions and optional
  group-extrema metadata are specified [above](#encoded-sorted-views).
- **Column-major slot layout** (PIXM version 1), created only by a fresh bulk build with
  `-Dsirix.projection.columnMajorSlots=true`: descriptor and segment slots move to
  `2^41 | slotKind << 25 | rowGroupId`.

Both versions of the metadata and of the set-summary chunks are written and read by 1.0; missing flag-summary and numeric-proof slots fall back to the descriptor and BODY
paths, and a definition without `projectionSort` has no sorted view. A sorted view has directory
version 6, whose indirect separators are in family `6·2^32` above the `2^46` base, outside of the
numeric-proof family. Every other version of the directory or of the bounds is refused: queries decline the
index and maintenance fails the owning transaction with a format error that asks for a rebuild.
There is no conversion and no second reader.
