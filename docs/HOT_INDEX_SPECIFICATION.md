# HOT Index Specification

Status: **specification based on the code on `main` after PR
[#1214](https://github.com/sirixdb/sirix/pull/1214)** (merged 2026-09-19), with subsequent branch-split
candidate handling reflected in §4.5.4 case 4, and current posting-delta and referenced-chunk
behavior reflected in §§2.2–2.5, 4.2, 4.4–4.6 and 6.2, and height maintenance and dirty commit
normalization specified in §2.6. First written 2026-09-17
against commit `739e46288` and revised 2026-09-20 against the merged tree, by reading the code only;
that original survey did not run code. Later regression and measurement evidence is identified
where used.

PR #1214 is a projection-index and read-path change; it touches HOT in three places, each noted where
it belongs: a range cursor's `close()` now ends its reader's walk and so releases a guarded leaf
(§4.9.4), the batched `Reader.read(PageReference[])` contract now releases the pages a failed batch
already decoded (§4.1.1), and `Writer#supportsUncommittedWrites()` splits the pre-commit page-write
capability from reclaimability, which is what lets a projection bulk load spill its pinned HOT trie
pages on memory-mapped storage
([SEGMENT_PROJECTION_INDEXES.md §8.6](SEGMENT_PROJECTION_INDEXES.md)).

This document is for an engineer who has to understand, verify or reimplement SirixDB's Height
Optimized Trie (HOT) indexes. Normative sections (formats, invariants, algorithms, defaults) cite
the code as `alias/File.java#member`. Descriptive sections say what the older design documents
establish and which of them are stale. Where the code and a comment or document disagree, the
code is taken as the truth and the disagreement is listed in §8.

The companion document [SEGMENT_PROJECTION_INDEXES.md](SEGMENT_PROJECTION_INDEXES.md) specifies
the projection indexes, which store their pages in a HOT tree, and the I/O layer both share.

## Contents

0. [Conventions](#0-conventions)
1. [Purpose and scope](#1-purpose-and-scope)
2. [Key model](#2-key-model)
3. [Node and page formats](#3-node-and-page-formats)
4. [Algorithms](#4-algorithms)
5. [Correctness arguments and their status](#5-correctness-arguments-and-their-status)
6. [Configuration and diagnostics](#6-configuration-and-diagnostics)
7. [Known limits and open questions](#7-known-limits-and-open-questions)
8. [Existing documents: coverage and staleness](#8-existing-documents-coverage-and-staleness)

---

## 0. Conventions

### 0.1 Path aliases

All paths are relative to the repository root. Code is cited by symbol, not by line number:
`path/File.java#member` names a method, field, constant or nested type of that file (a bare
`#member` continues the previous file), and a quoted phrase after it points at one spot inside a
long member. Resolve a citation by searching the file for the symbol. A parenthesised signature
disambiguates an overload, `#first` through `#last` names a run of adjacent members, a phrase such
as "class Javadoc" or "the static initializer" names a region instead of a member, and a
`.md#anchor` names a section heading slug in that document rather than a symbol.

| Alias | Path |
|---|---|
| `hot/` | `bundles/sirix-core/src/main/java/io/sirix/index/hot/` |
| `page/` | `bundles/sirix-core/src/main/java/io/sirix/page/` |
| `trx/` | `bundles/sirix-core/src/main/java/io/sirix/access/trx/page/` |
| `cache/` | `bundles/sirix-core/src/main/java/io/sirix/cache/` |
| `io/` | `bundles/sirix-core/src/main/java/io/sirix/io/` |
| `idx/` | `bundles/sirix-core/src/main/java/io/sirix/index/` |
| `set/` | `bundles/sirix-core/src/main/java/io/sirix/settings/` |
| `proj/` | `bundles/sirix-core/src/main/java/io/sirix/index/projection/` |
| `test/` | `bundles/sirix-core/src/test/java/io/sirix/` |

Short class names used without an alias: `AbstractHOTIndexWriter` = `hot/AbstractHOTIndexWriter.java`,
`HOTIncrementalInsert` = `hot/HOTIncrementalInsert.java`, `HOTBulkBuilder` = `hot/HOTBulkBuilder.java`,
`HOTTrieReader` = `hot/reader/HOTTrieReader.java`, `HOTRangeCursor` = `hot/reader/HOTRangeCursor.java`,
`HOTLeafPage` = `hot/page/HOTLeafPage.java`, `HOTIndirectPage` = `hot/page/HOTIndirectPage.java`,
`PageKind` = `page/PageKind.java`, `VersioningType` = `set/VersioningType.java`,
`NodeStorageEngineReader` = `trx/NodeStorageEngineReader.java`,
`NodeStorageEngineWriter` = `trx/NodeStorageEngineWriter.java`.

### 0.2 Bits, bytes and order

- **Key order** is unsigned lexicographic byte order: `Arrays.compareUnsigned`, so a strict prefix
  sorts before any extension of it (`hot/HOTKeySerializer.java#compare`).
- **Absolute bit index** = `byteIndex * 8 + bitInByte`, where bit 0 is the most significant bit of
  byte 0 (`hot/DiscriminativeBitComputer.java#computeDifferingBit`, `#isBitSet`, `#getByteIndex`, `#getBitPositionInByte`). "MSB-first" below means
  "smaller absolute index first".
- **Key words** used for partial-key extraction are loaded **big-endian**: key byte `p` lands in
  long bits 56-63 (`hot/page/HOTIndirectPage.java#getKeyWordAt`, `#computeMultiMaskPartialKeySIMD`, `hot/page/HOTLeafPage.java#loadWordBE`). See §8.3.
- **On-disk integers** of page bodies are little-endian; see the
  [endianness contract](DISK_FORMAT.md#endianness). "varlong" is the stop-bit encoding: 7 data bits per byte,
  least significant group first, `0x80` = continuation (`bundles/sirix-core/src/main/java/io/sirix/node/MemorySegmentBytesOut.java#writeStopBit`).
- **Key vs. entry vs. slot.** A *key* is the byte string stored in a leaf. An *entry* is one key and
  its value inside a `HOTLeafPage`. *Slot* is used by the projection storage for the logical unit it
  stores under one key.

### 0.3 Normative language

"Must" and "invariant" describe properties the code enforces or relies on, with the enforcing line
cited. "Asserted" means a comment or Javadoc claims the property but no check or test was found.

---

## 1. Purpose and scope

### 1.1 What HOT is used for

HOT is the only ordered secondary-index structure of `sirix-core`. No red-black tree
classes remain in `src/main`; `NodeReferences` and `CASValue` still live in the legacy package name
`io.sirix.index.redblacktree.keyvalue` (the import of `NodeReferences` in `hot/AbstractHOTIndexWriter.java`), and `IndexDef` has no
backend selector.

| Index type | Writer | Reader | Logical key | Value | Wiring |
|---|---|---|---|---|---|
| PATH | `HOTLongIndexWriter` (PATH only, `hot/HOTLongIndexWriter.java#HOTLongIndexWriter` ("only supports PATH indexes")) | `HOTLongIndexReader` | path class reference (PCR), `long` | posting list of node keys | `idx/path/PathIndexListenerFactory.java#create`, `idx/path/PathIndexBuilderFactory.java#create` |
| CAS (content-and-structure, "value index") | `HOTIndexWriter<CASValue>` + `CASKeySerializer` | `HOTIndexReader<CASValue>` | (PCR, typed atomic value) | posting list | `idx/cas/CASIndexListenerFactory.java#create`, `idx/cas/CASIndexBuilderFactory.java#create` |
| NAME | `HOTIndexWriter<QNm>` + `NameKeySerializer` | `HOTIndexReader<QNm>` | [expanded name](../README.md#indexes) | posting list | `idx/name/NameIndexListenerFactory.java#create`, `idx/name/NameIndexBuilderFactory.java#create` |
| VALIDTIME | `HOTIndexWriter<ValidTimeKey>` + `ValidTimeKeySerializer` | `HOTIndexReader<ValidTimeKey>` | RI-tree endpoints and companion evidence (§2.3.4) | posting list | `idx/interval/ValidTimeIntervalIndexFactory.java`, `idx/interval/HotOrderedStore.java` |
| PROJECTION | `ProjectionIndexHOTStorage extends AbstractHOTIndexWriter<Long>` (`proj/ProjectionIndexHOTStorage.java`) | same class, via `HOTTrieReader` | 8-byte slot key | opaque bytes, last writer wins, zero length = tombstone | `proj/ProjectionIndexBuilder.java#buildAndPersist` ("beginBulkSlotAccumulation") |
| TEMPORAL_AGGREGATE | `TemporalAggregateStorage` | `TemporalAggregateStorage.Reader` | group head or part-chunk key | opaque bytes | [Temporal aggregate reference](TEMPORAL_AGGREGATE_INDEX.md) |
| CHANGE_LOG | `ChangeLogStorage` | same class | source-row provenance or revision-slab key | opaque bytes | [Change-log layout](DISK_FORMAT.md#2-pages) |

**DeweyIDs are not stored in HOT.** `DeweyIDPage` builds a keyed trie
(`page/DeweyIDPage.java#createIndexTree`, `PageUtils.createKeyedTrie(..., IndexType.DEWEYID_TO_RECORDID, ...)`),
and no DeweyID `HOTKeySerializer` exists in `src/main`. `docs/DEWEYID_HOT_INDEX_FORMAL_PROOF.md`
describes a proposal (§5.1). HOT writer allocation and root dispatch accept the types in the table;
unsupported types throw. `IndexType.hasOpaqueValues()` owns the distinction between raw-slot
replacement and posting-list merge semantics.

### 1.2 Where a HOT tree lives in the storage engine

SirixDB stores every revision as a copy-on-write tree of pages reachable from a
`RevisionRootPage`. A HOT tree is one more subtree of that page tree.

```
RevisionRootPage (one per revision)
 ├─ NamePage                ─┐
 ├─ CASPage                  │  "index container pages": a reference delegate with up to
 ├─ PathPage                 │  INP_REFERENCE_COUNT (1024) slots, one slot per index number,
 ├─ ProjectionIndexPage      │  plus the per-index HOT page-key high-water mark
 ├─ ValidTimeIndexPage       │
 ├─ TemporalAggregateIndexPage
 └─ ChangeLogIndexPage       ─┘
                 │ slot[indexNumber]  (PageReference: disk offset key + fragment list)
                 ▼
            HOT root  ── HOTIndirectPage (height h) ── ... ── HOTIndirectPage (height 1)
                                                                   │ up to 32 children
                                                                   ▼
                                                              HOTLeafPage (≤ 512 entries)
                                                                   │ PageReference of a leaf
                                                                   ▼
                                                       newest image + older fragments (§3.5)
```

- The [disk-format reference](DISK_FORMAT.md#2-pages) owns the container wire layout and points to
  the revision-root offset definitions. DeweyIDPage roots the separate keyed trie mentioned above.
- Each occupied secondary HOT container slot roots one HOT tree.
  VALIDTIME uses two physical slots per catalog index (§2.3.4).
  The container also persists, per physical tree id, the largest HOT page key it has
  issued (`Int2LongMap maxHotPageKeys`, `page/CASPage.java#maxHotPageKeys`); deserialization requires
  strictly increasing index ids `< 1024` and non-negative maxima.
- A new tree is a single empty `HOTLeafPage` with page key `ROOT_PAGE_KEY = 0` placed in the
  transaction intent log (`page/PageUtils.java#createHOTTree`). The root becomes an indirect page on the
  first split (§4.5.3).
- **Two key spaces.** A HOT page header carries a *logical page key* issued by the per-index
  allocator (`hot/AbstractHOTIndexWriter.java#createPageKeyAllocator`; rationale `#plantLeafInEmptySlot`, comment "The page key comes from the allocator"). The `PageReference`
  that points at the page carries the *disk key*, a byte offset into `sirix.data`
  (`docs/DISK_FORMAT.md#sirixdata-file_channel-the-default`). They are unrelated numbers.
- **Page references and fragments.** A `PageReference` holds the disk key of the newest physical
  image of a page and, for versioned pages, an ordered list of older fragment keys
  `(revision, key)` (`page/PageFragmentKeyImpl.java`). §3.5 specifies how a HOT leaf is rebuilt
  from them.
- **Versioning types.** The resource's `VersioningType` (FULL, DIFFERENTIAL, INCREMENTAL,
  SLIDING_SNAPSHOT; default SLIDING_SNAPSHOT with `maxNumberOfRevisionsToRestore = 3`,
  `bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java#VERSIONING`, `#VERSIONS_TO_RESTORE`) applies
  to HOT leaves exactly as to record pages. HOT indirect pages are never versioned: every revision
  that changes one writes a complete copy.
- **Writers** stage every page they change in the `TransactionIntentLog` (TIL) as a
  `PageContainer(complete, modified)` pair; commit serializes the modified pages bottom-up and gives
  them new disk keys (§4.9.2).
- **Caches.** Leaves (combined images) and leaf fragments live in two global `ShardedPageCache`s;
  indirect pages are retained only by being attached ("swizzled") to their parent's
  `PageReference` (§4.1). Point-lookup answers are memoized in the JVM-global `HOTLookupCache`
  (§4.2.3).

### 1.3 How this HOT differs from Binna's HOT

The design follows Binna et al., "HOT: A Height Optimized Trie Index for Main-Memory Database
Systems" (SIGMOD 2018), and ports `HOTSingleThreaded.hpp` routines (for example the PEXT descent of
`hot/reader/HOTTrieReader.java#navigateToLeaf`; the bit walk of the paper's `lower_bound` is not
ported, §4.3.2). The differences that matter for reimplementation:

- **Multi-entry, page-sized leaves.** A Binna leaf holds one tuple identifier. A SirixDB leaf holds
  up to 512 sorted entries in a 64 KiB frame (`hot/page/HOTLeafPage.java#MAX_ENTRIES`, `#DEFAULT_SIZE`), so every search
  ends with an in-leaf search, and the leaf-split bit is computed over many keys.
  `docs/HOT_PAPER_IMPOSSIBILITY.md` is the long argument about what this costs.
- **No sibling pointers.** Range scans keep a parent stack; sibling pointers would force a
  copy-on-write cascade over all siblings (`hot/reader/HOTRangeCursor.java` class Javadoc).
- **Chunked posting lists.** A logical posting list is split across keys `logicalKey ‖ chunkIdx`
  (§2.2), so one hot key never produces a value larger than a leaf.
- **Versioned leaves.** A leaf's state for a revision is the combination of fragments (§3.5).
- **Partial keys at most 32 bits wide** (§2.6.3).
- **Fail-closed structural validation instead of repair** (§4.8).

---

## 2. Key model

### 2.1 Serializer contracts

`HOTKeySerializer<K>` (object keys) and `HOTLongKeySerializer` (primitive long keys) are the two
serializer interfaces.

| Member | Contract | Cite |
|---|---|---|
| Order preservation (object keys) | "Byte comparison determines stored-key order" (per-kind guarantees are in §2.4) | `hot/HOTKeySerializer.java` class Javadoc ("Order Preservation") |
| Order preservation (long keys) | signed long order must equal unsigned byte order ("typically requires XORing the sign bit") | `hot/HOTLongKeySerializer.java` class Javadoc ("Order Preservation") |
| `serialize(K, byte[], int)` | writes at an offset, returns the length; throws `IllegalArgumentException` for null or an empty serialization | `hot/HOTKeySerializer.java#serialize` |
| `maxSerializedLength(K)` | an upper bound computed *before* serializing; "Deliberately not defaulted" | `hot/HOTKeySerializer.java#maxSerializedLength` |
| `compare` default | `Arrays.compareUnsigned` | `hot/HOTKeySerializer.java#compare` |
| `SERIALIZED_SIZE` / `CHUNKED_SERIALIZED_SIZE` (long keys) | 8 / 12 | `hot/HOTLongKeySerializer.java#SERIALIZED_SIZE`, `#CHUNKED_SERIALIZED_SIZE` |

The object-key contract is violated on purpose in the cases listed in §2.4; readers that depend on
exact order compensate for them.

### 2.2 Composite keys and posting payloads

Every posting-list index (PATH, CAS, NAME, VALIDTIME) stores a logical posting list as a sequence of
**chunks**:

```
base key     = serialize(logicalKey) ‖ chunkIdx          (chunkIdx: u32 big-endian, 4 bytes)
chunkIdx     = (int) (nodeKey >>> 16)
chunk value  = the set { nodeKey & 0xFFFF } of the chunk's node keys
nodeKey      = ((chunkIdx & 0xFFFFFFFF) << 16) | bit16
```

- `CHUNK_IDX_BYTES = 4` (`hot/HOTKeySerializer.java#CHUNK_IDX_BYTES`); composition at
  `hot/HOTKeySerializer.java#serializeWithChunkIdx`, `hot/HOTLongKeySerializer.java#serializeWithChunkIdx`; chunk derivation at
  `hot/HOTIndexWriter.java#addNodeKeyToChunk` and `hot/HOTLongIndexWriter.java#addNodeKeyToChunk`; reconstruction at
  `hot/NodeReferencesSerializer.java#mergeChunkOrDelta`.
- **Node-key range invariant:** `0 ≤ nodeKey ≤ 2^48 − 1` (`hot/AbstractHOTIndexWriter.java#MAX_NODE_KEY`,
  `hot/AbstractHOTIndexWriter.java#checkNodeKeyRange`).
- **Chunk payload domain invariant:** every value in a chunk is in `[0, 65535]` and a payload is never
  empty ("Silently masking a wider value would alias it to an unrelated posting",
  `hot/NodeReferencesSerializer.java#requireChunkBit16`).
- A logical key's chunks occupy the contiguous key range `[k ‖ 00000000, k ‖ FFFFFFFF]`
  (`hot/HOTIndexWriter.java#reassembleChunksForPrefix`).
- The authoritative CAS/VALIDTIME base and delta key layout, referenced marker, and compatibility
  policy are in [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks). Readers use the
  serializer's `logicalKeyLength` to distinguish a base from its delta slots. NAME logical keys may
  still extend one another, so NAME readers compare the logical prefix with its chunk trailer removed.

Inline payload encodings are owned by
[`NodeReferencesSerializer`](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeReferencesSerializer.java)
and its validation methods; the form of a chunk of more than 64 postings by
[`PackedGaps`](../bundles/sirix-core/src/main/java/io/sirix/index/hot/PackedGaps.java). Referenced bases must be resolved before decoding; a marker is not an inline list.
A reader accumulates base postings in a sorted `long[]` up to `COMPACT_LIMIT = 512`, spilling on
capacity or a non-ascending base append. Chronological deltas use bounded sorted insertion and
removal, so out-of-order delta additions alone need not allocate a bitmap
([`NodeReferencesSerializer.ChunkAccumulator`](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NodeReferencesSerializer.java)).

**Projection slot keys** are 8-byte sign-flipped big-endian longs without a chunk suffix
(`hot/HOTBulkSlotLoader.java#spliceInto`, `proj/ProjectionIndexHOTStorage.java#slotKeyBytes`), so projection
keys are fixed-width and prefix-free. Their values are specified in the projection document.

### 2.3 Key layouts

#### 2.3.1 PATH (`hot/PathKeySerializer.java`)

| Offset | Width | Field |
|---|---|---|
| 0 | 8 | `pathNodeKey ^ 0x8000_0000_0000_0000`, big-endian (`hot/PathKeySerializer.java#SIGN_FLIP`, `#serialize`) |

Fixed width. "serialize(-1) < serialize(0) < serialize(1)" (`hot/PathKeySerializer.java` class Javadoc). `deserialize` rejects any
length other than 8 (`hot/PathKeySerializer.java#deserialize`). The same serializer encodes projection slot keys and projection side-map
owner keys (`hot/AbstractHOTIndexWriter.java#rehomeSplitLeafSideReferences`, `#resolveCapturedReferenceOwner`; `hot/HOTIncrementalInsert.java#routeSegmentRefs`).

#### 2.3.2 NAME (`hot/NameKeySerializer.java`)

Complete namespace-free name (including every JSON field): the local name as raw UTF-8, no
terminator or overhead. The prefix is never stored; [NAME matching semantics](../README.md#indexes)
apply to both lookups and scans.

Namespaced name (with either an empty or non-empty prefix):

| Offset | Width | Field |
|---|---|---|
| 0 | 1 | sentinel `0xFF` |
| 1 | N | namespace URI, UTF-8; escape each NUL as `0x00,0xFF` |
| 1+N | 2 | URI terminator `0x00,0x00` |
| 3+N | M | local name, UTF-8 |

- `0xFF` never occurs in valid UTF-8, so namespace-free keys sort before namespaced keys.
- Complete namespaced keys order by URI bytes then local-name bytes; the URI terminator sorts before
  extensions of the URI. Escaping makes component boundaries unambiguous.
- Deserialization reconstructs the URI and local name with an empty prefix.
- The empty local name, which JSON allows, is the single byte `0xFE`, and U+0000 in a local name is
  `0xFD` ([FMT-305](../spec/FMT-disk-format.md#fmt-305--hot-routable-key-bound)). Neither byte occurs in
  UTF-8, so names with U+0000 sort behind all others with the same beginning.
- ASCII components write directly into the reusable destination; namespace-free names still
  discriminate at byte 0.
- [FMT-305](../spec/FMT-disk-format.md#fmt-305--hot-routable-key-bound) bounds the stored key to
  4096 bytes including its four-byte chunk index and four-byte posting-delta suffix allowance.
  Complete expanded names of at most 4088 encoded bytes keep the encoding above unchanged. Longer
  names reserve one byte for a trailing `0xFF` truncation marker and store character-aligned URI
  and local-name prefixes in the remaining budget. A namespace reserves the actual encoded width
  of the first local character, so that component never becomes empty. The trailing marker cannot
  end a complete UTF-8 name and is removed before decoding the shortened components. Marked keys
  are candidate buckets; exact and filtered NAME reads re-check their postings against the node's
  dictionary name. Complete keys incur no such record reads. Stored-byte order governs the buckets;
  a shortened bucket does not represent an exact name-order range. Re-check matching compares
  resolved URI and local-name strings directly, ignoring prefixes, with include/exclude lookups
  prepared once per read. Each complete component uses its existing ASCII check/copy or one UTF-8
  encoding. ASCII length or the produced UTF-8 byte-array length determines its stored size; those
  same bytes are written without a separate size traversal. Only a truncated name needs
  component prefix-budget scans; its namespace can survive whole when the local name exceeds the
  remaining budget. Exact HOT NAME lookup captures the trailing marker before its chunk
  walk and passes that decision to the re-check; it never recounts the requested name. The chunk
  cache retains candidate postings, so different names sharing one key are each re-checked against
  their own requested components.
- This replaces the old prefix/local codec. Existing NAME index data must be rebuilt; there is no
  old-format reader.

The NAME read surface has two layers:

| Entry point | Posting contract |
|---|---|
| `HOTIndexReader.get`, `HOTIndexWriter.get` | Exact expanded-name lookup. Both capture the serialized marker before candidate chunk assembly and call `NameIndexRecheck.exactPostings`; complete keys pass through without dictionary reads. |
| `NameIndex.openIndex`, one include and no excludes | Uses the exact reader point lookup. |
| `NameIndex.openIndex`, multiple includes or excludes | Walks stored buckets, tests the raw marker and uses the shared component-matching loop for marked candidates. Filter lookup preparation is once per read. |
| `NameIndex.openIndex`, no filter | Includes every posting from every bucket; a shared bucket needs no name decision. |
| `HOTIndexReader.iterator`, both `range` overloads, `iteratorFrom`, `iteratorTo` | Deliberately return stored-key **candidate buckets**, with `RawKeyBytes` metadata. Bounds and exclusivity apply to serialized buckets, not full expanded-name order. A NAME consumer selecting original names must apply the residual; `NameIndex.openIndex` does. The direct NAME cursor tests check bucket order, while production CAS/VALIDTIME callers use their own serializers. |
| `ChunkAggregatingIterator`, `pointLookup` and its cache, writer `reassembleChunksForPrefix`, raw `HOTTrieReader` cursors, protected mutation reads | Candidate-only assembly/physical access. Keeping shared candidates is necessary for later exact requests for different names and for mutation membership. |

`HOTIndexWriter` has no public range or iteration read; its `index` return value is the supplied
mutation input, not a lookup. Primitive long readers/writers have PATH keys, not expanded names.
Interval/temporal adapters (`ValidTimeIntervalIndexFactory`, `HotOrderedStore`) use
`ValidTimeKeySerializer`; projection/derived storage uses numeric or dedicated tuple codecs.
Repository NAME serialization originates only in the NAME builder/listener factories and the NAME
read facade, so these entry points cover its public posting reads without adding name residuals to
unrelated index kinds. No separate NAME prefix-read API exists; the bounded cursor family above is
the serialized-prefix surface.

The shared NAME matching loop copies the local-name key, URI key and node kind before the first
dictionary lookup. Dictionary reconstruction can perform record reads and release the candidate's
page guard, so no page-backed candidate field is accessed after that boundary.

#### 2.3.3 CAS (`hot/CASKeySerializer.java`)

The stored framing is owned by [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks);
allocate serialization buffers using `maxSerializedLength`, not the former unescaped key size.
The table below describes the **atomic codecs before framing**. Type ids are stable and do not
depend on `Type.ordinal()` (`CASKeySerializer`'s `getTypeId` and policy table).

| Id | Type | Value bytes | Encoding |
|---|---|---|---|
| 0 | OTHER (e.g. `xs:duration`, `xs:anyURI`, untyped atomic) | bounded prefix | string encoding; stored cap owned by [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) |
| 1 | STRING | bounded prefix | UTF-8 (a multi-byte sequence may be split); stored cap owned by [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) |
| 2 | BOOLEAN | 1 | `0x00` / `0x01`; lexical `"true"` or `"1"` is true (`#encodeAtomicOrderPreserving` ("case TYPE_BOOLEAN"), `#booleanValueOf`) |
| 3 | DOUBLE | 8 | IEEE order-preserving transform (below) |
| 4 | FLOAT | 8 | narrowed to `float`, then encoded as a double (`#encodeAtomicOrderPreserving` ("case TYPE_FLOAT"), `#encodeNumericOrderPreserving` ("roundToFloat")) |
| 5 | INTEGER and subtypes | 8 | saturating conversion to `long`, `^ SIGN_FLIP`, big-endian (`#encodeAtomicOrderPreserving` ("case TYPE_INTEGER"), `#encodeIntegerOrderPreserving`, `#saturatingLong`) |
| 6 | burned | — | intentionally unused (`#BURNED_TYPE_ID`) |
| 7 | DECIMAL | 8 + bounded suffix + 1 | double prefix, normalized exact suffix, sign-dependent terminator; suffix budget owned by [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) |
| 8, 9, 10 | DATETIME, DATE, TIME | 10 | `InstantKeyCodec`: year `^0x8000` (u16 BE), month, day, hours, minutes, micros (u32 BE), after UTC canonicalization; untimezoned = UTC (`idx/InstantKeyCodec.java` class Javadoc, `#BYTES`, `#encode`) |

Double encoding (`hot/CASKeySerializer.java#encodeNumericOrderPreserving`): non-numeric atomics are parsed with `Double.parseDouble` (failure →
0.0); `-0.0` becomes `+0.0`; NaN becomes `0xFFFF_FFFF_FFFF_FFFF`, above `+∞`; otherwise
`bits ^ 0x8000…` for `d ≥ 0` and `bits ^ 0xFFFF…` for `d < 0`, written big-endian.

Atomic decimal codec: the 8-byte double prefix, then `stripTrailingZeros().toPlainString()` as ASCII
(bitwise complemented for negative values), then a terminator `0x00` (positive) or `0xFF`
(negative). The complemented alphabet `0xC6..0xD2` never contains `0x00` or `0xFF`, so the atomic
suffix needs no internal escaping before CAS framing (`#encodeDecimalOrderPreserving`, comment "No escaping is needed"). The suffix is omitted for NaN, infinities and unparseable input
(`#encodeDecimalOrderPreserving`, comment "NaN, an infinity"). `1.50` and `1.5` share a key (`#normalizedDecimalString`).

A per-type policy table, checked at class initialization, records whether a type is lexical,
numeric and byte-ordered (`#POLICY`; a type without a policy fails with
`ExceptionInInitializerError`, the static initializer of `CASKeySerializer`):

| Type ids | Flags |
|---|---|
| OTHER | LEXICAL (not byte-ordered) |
| STRING | LEXICAL, BYTE_ORDERED |
| BOOLEAN; DATETIME, DATE, TIME | BYTE_ORDERED |
| DOUBLE, FLOAT, INTEGER, DECIMAL | NUMERIC, BYTE_ORDERED |

Stored-format replacement policy is owned by
[On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks).

#### 2.3.4 VALIDTIME (`idx/interval/ValidTimeKeySerializer.java`)

| Offset | Width | Field |
|---|---|---|
| 0 | 1 | store discriminator from `ValidTimeKey`, raw byte |
| 1 | 8 | `forkNode ^ SIGN_FLIP`, big-endian |
| 9 | 8 | `endpoint ^ SIGN_FLIP`, big-endian |

`KEY_BYTES = 17` (`idx/interval/ValidTimeKeySerializer.java#KEY_BYTES`). The RI-tree's lower and upper stores share the HOT root at the catalog
index id. A companion HOT root holds verification, immediate-parent membership, and conservative
array-order evidence. `ValidTimeIntervalIndexFactory.metadataIndex` pairs the roots using
`Constants.INP_REFERENCE_COUNT - 1 - indexNumber` and restricts catalog ids to the lower half of
that reference space. Each physical root has its own page-key allocator in `ValidTimeIndexPage`;
both commit through the same transaction intent log.

`ValidTimeKey` owns the store discriminator values and the evidence-key coordinates; all stores
use this serializer. Query admission and exact fallback semantics are in
[Valid-time key slices](VALID_TIME_KEY_SLICES.md).

### 2.4 Order preservation: the invariant and its exceptions

Byte order equals key order within each serializer, except:

| Case | Why | Where compensated |
|---|---|---|
| Capped CAS lexical values | the stored prefix can collide with longer values, including when the next zero escape cannot fit | `CASKeySerializer.truncates` selects the document-value residual described in §4.4.3 |
| Capped CAS decimal suffixes | distinct normalized decimals can share the stored suffix | `CASKeySerializer.truncates` selects residual equality comparisons; `hasCappedDecimalSuffix` detects capped candidates requiring original document values (§4.4.3) |
| CAS string bounds containing unpaired surrogates | UTF-8 encoding would replace the original literal | open that side of the scan and compare the original bounds as residuals; see §4.4.3 |
| CAS decimals that map to the same double | "WITHIN one double … the suffix decides, and that is not value order" (`CASKeySerializer.encodeDecimalOrderPreserving`) | all ordered decimal bounds expand outside their equal-double buckets through `CASIndex.residualScanBound`, followed by exact original numeric comparisons (§4.4.3); uncapped single-PCR equality keeps its exact seek |
| CAS integers outside `long` | saturate to `Long.MIN_VALUE`/`MAX_VALUE` (`hot/CASKeySerializer.java#saturatingLong`, `#encodeIntegerOrderPreserving`) | `narrowsNumeric` |
| CAS floats | narrowed through `float` (`hot/CASKeySerializer.java#encodeNumericOrderPreserving`) | `narrowsNumeric` returns true when `(double)(float)d != d` |
| CAS keys of different type ids | the type id is not part of `CASValue.compareTo` (`idx/redblacktree/keyvalue/CASValue.java#compareTo`) | range scans only use a byte range when `isByteOrderPreserving(type)` (`idx/cas/CASIndex.java#openHOTIndexWithRangeFilter`, `#openHOTIndexWithFilter`) |
| Bounded NAME keys | stored buckets need not preserve original-name order or identity | the NAME candidate-bucket contract in §2.3.2 |
| NAME Unicode strings containing supplementary code points | UTF-8 byte order can differ from the UTF-16 order used by `QNm.cmp` | the NAME facade uses EQUAL or filtered full scans; direct cursors follow §2.3.2 |
| VALIDTIME store byte | raw byte vs. `Byte.compare` agree only for 0..127; all discriminators in `ValidTimeKey` are in that range | none needed |

CAS keys are designed "INJECTIVE first and order-preserving second" (`hot/CASKeySerializer.java#TYPE_OTHER`, comment above it).

### 2.5 Discriminative bits

**Definition.** The discriminative bit (DB) of two different keys is the smallest absolute bit index
at which they differ (`hot/DiscriminativeBitComputer.java` class Javadoc, `#computeDifferingBit`). The most significant
discriminative bit (MSDB) of a sorted key set is the DB of its first and last key; for sorted keys it
equals the minimum DB over adjacent pairs.

`computeDifferingBit(a, b)` (`hot/DiscriminativeBitComputer.java#computeDifferingBit(byte[], byte[])`):

1. both empty → −1; exactly one empty → 0;
2. compare 8-byte big-endian words; on the first unequal word return
   `i*8 + numberOfLeadingZeros(left ^ right)`;
3. compare the remaining bytes; return `i*8 + numberOfLeadingZeros(diff) − 24`;
4. equal common prefix, different lengths → `minLen * 8`;
5. identical → −1.

It is scalar (no Vector API) and its early exits contradict the Javadoc's "Branchless" (`hot/DiscriminativeBitComputer.java` class Javadoc, "Performance" paragraph).
Variants for `MemorySegment` pairs and same-segment ranges have the same semantics (`#computeDifferingBit(MemorySegment, MemorySegment)`, `#computeDifferingBit(MemorySegment, long, int, long, int)`, `#computeDifferingBit(MemorySegment, byte[])`).

`isBitSet(key, abs)` treats bytes past the end of the key as zero (`#isBitSet`), and so does
`computeDiscriminativeMask` (`#computeDiscriminativeMask`), which ORs the XORs of adjacent sorted keys over an 8-byte
window.

**Prefix edge case.** For `K` and `K ‖ 0x00…`, step 4 returns `len(K)*8`, but
`isBitSet` reports that bit as 0 for both keys, so the returned bit does not separate them and the split
of a leaf fails. A NAME key holds no zero byte in its name (§2.3.2), so the first zero of the chunk
index separates a name from every longer one (§7.2 names the bound). CAS/VALIDTIME logical framing and
delta suffixes exclude this zero-continuation pair; see the authoritative layout in
[On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) and `CASKeyPrefixPropertyTest` /
`PostingDeltaKeyCollisionTest`.

### 2.6 Partial keys and routing

#### 2.6.1 Mask layouts

A `HOTIndirectPage` routes on a set `D` of discriminative bits. It extracts them from the search key
into a *dense partial key*:

| Layout (id) | Stored fields | Extraction |
|---|---|---|
| `SINGLE_MASK` (0) | `initialBytePos` (int in memory, u16 on disk) and a 64-bit `bitMask` over the 8-byte big-endian window starting there | `Long.compress(getKeyWordAt(key, initialBytePos, keyLen), bitMask)` in bit order (`hot/page/HOTIndirectPage.java#computeDensePartialKey`) |
| `MULTI_MASK` (1) | `extractionPositions[]` (key byte indices, u8 each) and `extractionMasks[]` (one u64 per 8 extraction bytes) | gather the extraction bytes into big-endian chunk words, compress each with its mask, concatenate MSB-first (SIMD `vpshufb` if the span is ≤ 32 bytes and the processor has 256-bit vectors, otherwise scalar) (`hot/page/HOTIndirectPage.java#computeMultiMaskPartialKey`, `#computeMultiMaskPartialKeySIMD`, `#computeMultiMaskPartialKeyScalar`) |

- Enum ids are explicit stable bytes, not ordinals (`hot/page/HOTIndirectPage.java#NodeType` and `#LayoutType`, each with `getID` and
  `fromID`).
- Because the window is big-endian and `Long.compress` keeps bit order, the smallest absolute bit
  lands in the highest result bit. Dense partial keys therefore compare like the keys on the bits
  of `D`.
- `mostSignificantBitIndex = initialBytePos*8 + (63 − highestSetBit(mask))`, stored as a `short`
  (`hot/page/HOTIndirectPage.java#computeMostSignificantBitIndex`, `#mostSignificantBitIndex`). A `short` overflows for bit indices above 32767
  (key byte 4095); FMT-305 bounds stored keys, including NAME keys and their suffixes, to 4096
  bytes so that every leading position fits.
- Bytes past the end of the search key read as 0 (`hot/page/HOTIndirectPage.java#getKeyWordAt`, `#computeMultiMaskPartialKeySIMD`).

#### 2.6.2 Sparse partial keys and search

Each child `i` stores a *sparse partial key* `sparse[i]`: only the bits of the BiNodes on the path
from the node's root to child `i` are set, all other bits of `D` are 0
(`hot/SparsePartialKeys.java` class Javadoc). The search (`hot/page/HOTIndirectPage.java#findChildByPartialKey`):

1. `SINGLE_MASK` and `initialBytePos ≥ keyLen` → child 0.
2. `dense = extract(key)`. Each word contributes its selected bits in order. One or two
   contiguous runs use shifts and masks. More fragmented masks use `Long.compress` once per
   word to bound the work independently of the run count. The diagnostic work budget counts
   these general compressions, including a control with alternating bits.
3. `matchMask = SparsePartialKeys.search(dense)`: bit `i` is set iff `(dense & sparse[i]) == sparse[i]`.
   The storage arrays always have 32 elements so whole vector blocks can be loaded; byte
   keys with at most eight live entries use the allocation-free machine-word lanes in
   `ByteLaneSearch.subset`. On a processor with 256-bit vectors, byte-key nodes with more entries use
   one `ByteVector.SPECIES_256` compare, short keys up to two, int keys up to four
   (`hot/SparsePartialKeys.java#MAX_ENTRIES`, `#BYTE_SPECIES`, `#SHORT_SPECIES`, `#INT_SPECIES`, `#search`, `#searchBytes`, `#searchShorts`, `#searchInts`). With
   narrower vectors (AArch64 NEON) the search compares byte keys eight at a time in a machine word and
   wider keys one by one without branches (`hot/NarrowSubsetSearch.java#search`). The choice is one
   constant per process taken from the width the processor prefers (`utils/NativeVectors.java#WIDTH_256`), and every form returns
   the same mask ([CONV-310](../spec/CONV-conventions.md#conv-310--kernels-with-a-pinned-vector-width)).
4. `matchMask == 0` → `NOT_FOUND` (−1), which callers treat as structural corruption.
5. Prefer a match whose partial key equals `dense`; otherwise take the highest set bit of `matchMask`.

With two children, the route evaluates steps 3–5 directly. An exact left child wins first,
then a right subset, then a left subset, otherwise the result is −1.

Taking the highest subset match is Binna's rule; preferring equality is a SirixDB addition that the
code now explains (`hot/page/HOTIndirectPage.java#findChildByPartialKey`, comment "Equality-preferred with subset fallback").

#### 2.6.3 Partial-key width and fanout

- Width by `|D|`: ≤ 8 bits → 1 byte, ≤ 16 → 2 bytes, otherwise 4 bytes
  (`hot/page/HOTIndirectPage.java#determinePartialKeyWidthFromBitCount`). The invariant is `|D| ≤ 32`:
  `HOTIndirectPage.computeDensePartialKey` returns an `int`. Compatible-child preparation refuses
  unions above 32 bits, and `HOTIndirectPage.createFoldedNode` checks that bound again
  before allocating a replacement.
- Node types: `SPAN_NODE` (id 0) and `MULTI_NODE` (id 1), in both `SINGLE_MASK` and `MULTI_MASK`
  layouts. Span and multi nodes share the canonical PEXT route; their distinction is fanout, not
  lookup format. The legal fanout domain and its enforcement are specified in §2.8.
- There is no BiNode page type. `createBiNode` builds a 2-child `SINGLE_MASK` `SPAN_NODE` with partial
  keys {0, 1} and mask bit `1L << (63 − bitInWindow)` (`hot/page/HOTIndirectPage.java#createBiNode`).
- Structural height H is the maximum number of indirect pages on a root-to-leaf path:
  a leaf has H=0 and an indirect page has H=1+max(child H). Every stored `height`
  MUST equal this structural height, including after a subtree-local insertion, commit,
  and cold reopen; the field is u8 on disk. A direct successful descent visits at most
  H+1 logical pages. Under discriminative-bit progress, H is at most 8L for maximum
  serialized stored-key length L (including chunk suffixes). Leaf packing and inner shape
  may depend on insertion order; minimum height, minimum average lookup cost, and equality
  to Binna's canonical partition are not guaranteed.

A subtree-local structural insert MUST propagate exact height changes through the original
ancestor spine before returning, including for in-transaction readers. It may retain a local
root until commit. Commit MUST normalize compatible compound children along the dirty HOT
spine, before serializing it; only pages already owned by the transaction log may be replaced
or folded. Clean subtrees are opaque boundaries: their root height may be read, but they MUST
NOT be recursively normalized or rewritten. Folding is reference-only and MUST NOT unpack,
repack or reserialize leaf entries. Incompatible masks/fanout retain the existing structure.
Normalizing a dirty subtree must not change its routing function or its leaf references.
Ancestors receive exact height changes using bounded child resolution. Existing full-key routing,
sibling ordering, copy-on-write revision isolation and page-guard ownership MUST hold.
Exactness is required at successful mutation boundaries and in committed snapshots, starting
from a revision with valid metadata. This dirty-only operation does not backfill already-invalid
heights in older clean subtrees or historical revisions.
A boundary-child collision MUST NOT publish a new local root at or above the containing
child's leading discriminator. Unless a direct leaf can certainly accept the mutation
without splitting, use the existing outer structural-frontier fallback before publication.
Commit normalization may remove redundant valid levels; it cannot defer routing invariants.
An incremental fold that assumes one compound level MUST decline before publication when
the union of its discriminative bits needs multiple routing levels. This applies at every
level of a full-parent capacity cascade; the complete structural frontier handles that
geometry instead. A leaf overflow below a full root MUST preserve exact heights immediately,
including when the overflow's parent also has no free child slot.

Assembly shape audit (all production `assembleIndirect` calls and their primitive callers):

| Consumer | Shape contract |
|---|---|
| `HOTBulkBuilder.BulkContext.buildIndirect`, `assembleGroup`, `assembleOverLevels` | Consume actual child/root heights; recursive assembly may return a nest. The counting allocator counts every level. |
| `HOTIncrementalInsert.compressHalf`, `mergeBiNodeAtExistingDiscBit`, `addChildAtCombination` | Retain or reduce a valid source mask. A subset of a nameable mask stays nameable, so assembly remains flat. Split primitives derive the BiNode height from the actual halves. |
| `compressRangeWithEntry`, `addEntryWithInsertInfo` | Branch insertion's `routeCanNameBranchBit` checks the source mask plus the new bit, including the boundary child and ancestors. Compressed halves use subsets of that checked union. |
| `addEntry`, `foldIntoHalf`, `integrate` | `canIntegrateBiNodeCleanly` checks the mask-plus-bit union at each cascade level before a leaf overflow, branch split or strand discharge publishes. A subset used by a split half is also nameable. Root/intermediate materialization has one bit and cannot need a level split. |
| `AbstractHOTIndexWriter.tryTwoLeafMigration` | Reuses the existing mask and child order, computes actual child heights, and propagates the replacement height up the spine. |
| `assembleFrontierBlock`, `joinOrderedParts` | Accept nested output, consume its actual height, and follow routes to original part references rather than assuming direct child slots. |
| `replaceSingleChildAndReencode`, `propagateStructuralSpliceAfterPublication` | Reuse nameable ancestor masks and compute heights from the actual replacement children; no new discriminative bit is introduced. |
| `HOTIncrementalInsert.prepareCompatibleChild` / commit folding | Refuse an unnameable union before materialization; do not call multi-level assembly. |

For a compatible compound-child fold, composed sparse partials MUST remain strictly ordered
and unique; acceptance MUST preserve the original two-stage router for every key, including
absent keys. Reject a fold whose combined sparse requirements alias or reorder slots.
The merged mask MUST fit the existing wire layout: a SingleMask may start beyond byte 255,
but MultiMask extraction positions are u8 distances from the first byte, so a union whose last and
first byte positions differ by more than 255 MUST be refused.
A refused fold preflight MUST NOT publish that fold. Commit normalization MUST reject
unresolved/non-HOT children, stale transaction ownership, cycles and dirty recursion beyond
the writer's 64-level spine limit. Any normalization failure MUST make the transaction
rollback-only because earlier dirty descendants may already have been normalized.

Commit normalization MUST have a constant-time no-work guard before transaction-log lookup,
workspace initialization/reset, child resolution or child iteration. A height-one block has
no compound child to fold. A previously normalized or deserialized block with no later
structural mutation also needs no normalization, including after a value-only CoW update.
A transient per-page pending hint records structural opportunity; it is not serialized.
Fresh compound blocks start pending; structural publication marks the already-owned outer
spine, including subtree-local handoffs and periodic leaf consolidation even if their height
is unchanged. Consolidation can free fanout for a later dirty-child fold, so its outer
ancestors MUST remain eligible for normalization and resulting height repair. Copy-on-write
preserves a pending hint without changing the source. Successful normalization clears it;
a later structural change re-arms it. Existing writer/decoder invariants remain responsible
for input validity on skipped blocks. Defensive normalization checks apply to visited blocks.
Blocks skipped by the no-work guard MUST NOT set up per-page traversal state.
Repeated normalization of unchanged output must not rescan it. A completed child remains
eligible for absorption by a changed parent; the hint skips descending into the child, not
parent-child composition. Fold traversal must not repeatedly reconsider earlier slots when
fanout/mask growth cannot make them eligible. Stored heights and all routing/history
invariants above remain mandatory. An error after publication still poisons the transaction.

Commit normalization is a per-page hot path. Its bounded traversal and fold scratch MUST
be resource-session-owned, initialized lazily, and reused across storage-writer replacement,
commit, rollback and later transactions in that session. It MUST NOT be held by a global
ThreadLocal. Only the exclusive writer uses it, after pending writes have completed; each
normalization releases all page references in a finally block and resets its active counts.
Closing the session releases the workspace. No transaction may observe a prior transaction's
scratch state. Steady-state workspace allocation MUST be zero; a clean-root no-op and an
already-resident dirty traversal that accepts no fold MUST allocate zero bytes.
Refused folds MUST allocate zero bytes, including when masks have not been cached.
A no-fold traversal MUST NOT load clean child pages solely to reconfirm unchanged valid
height metadata. Resolve clean boundaries only after accepting a fold or when a descendant
fold changed the parent's possible height maximum. A missing non-durable child reference
still fails closed before publication.
An accepted fold may create one replacement page and its exact-sized owned routing arrays
and search state; temporary union/partial/reference arrays, capturing key suppliers and
boxed mask assembly are forbidden. The pinned publication allowance is one PageContainer (32 bytes) plus the existing cache
retirement path (at most 152 bytes) per published replacement, only when a replacement is
published. Thus the bound is the exact owned graph bytes per successful fold plus 184 bytes
per publication, with zero additional workspace or no-fold allocation. These byte counts
assume the allocation test's 64-bit JVM with compressed references and 8-byte alignment;
no unrelated allocation is charged to this allowance.
Normalization MUST NOT increase the number of reachable pages written at commit.
Allocation tests pin the owned graph sizes and publication bound independently, compare
folds with direct construction of their required output, and retain a positive allocating control; both SingleMask and MultiMask layouts are covered.

Regression acceptance: ascending and descending 2,048/4,096 sequential 16-byte keys retain
four/eight 512-entry leaves and reach H=1 after commit; live height may be greater, but stored
metadata MUST already equal the live structure. Every key routes to its actual leaf before
and after commit. Descending skewed
50,000-key seeds 5 and 6 exercise deeper ancestors and fanout overflow; their regression bound
is H<=3 after commit (live H=9), with the attainable H=2 remaining a known gap under issue #1457;
it needs repartitioning across block boundaries, because the only remaining height-3 edge joins a
fanout-32 parent to a fanout-32 child and a direct fold would need 63 children against the limit of 32.
[FMT-306](../spec/FMT-disk-format.md#fmt-306--hot-stored-height-and-spine-continuity) owns the
stored-height and spine-continuity contract these bounds depend on, including lifecycle coverage;
the invariant validator checks heights as [I13](HOT_INVARIANTS_CATALOG.md#i13--stored-height-exact).
These workload bounds do not establish global minimality.
Bulk SMHP construction and rebuilding from leaf minima are separate follow-ups; minima alone
are insufficient to establish routing equivalence for multi-entry leaves.

### 2.7 The split criterion as implemented

Binna's height-optimal insertion keeps the trie a binary Patricia trie over the keys, grouped into
nodes of at most 32 children so that height is minimal. SirixDB uses related structural
primitives in three places, without promising that minimality for multi-entry leaves.
**`HeightOptimalSplitter`, `NodeUpgradeManager` and `SiblingMerger` are not
among them**: they have no production callers (only each other, tests, and a Javadoc mention in
`bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/JsonCostModel.java#HOT_EFFECTIVE_FANOUT`).
`HeightOptimalSplitter.splitLeafPage` splits at the midpoint and every branch of
`splitLeafPageOptimal` returns that BiNode (`hot/HeightOptimalSplitter.java#splitLeafPage`, `#splitLeafPageOptimal`, `#createSpanNodeSplit`,
`#findOptimalSplitPoint`); `SiblingMerger` concatenates partial
keys of differently masked nodes without re-extraction (`hot/SiblingMerger.java#mergeSiblings` ("Collect all children from both nodes")). Treat these
three classes as dead code; do not reimplement from them.

The production criterion:

1. **Leaf split = MSDB split.** A full leaf with the new key is split on the MSDB of the union: keys
   with that bit 0 go left, 1 go right, and the parent gains one BiNode on that bit
   (`hot/HOTIncrementalInsert.java#splitLeafPage` (split bit: "Split bit = the union's key-set MSDB"); in-place variant
   `hot/page/HOTLeafPage.java#splitToWithInsert`). "Splitting on the MSDB rather than at the midpoint is what
   makes this safe to repeat: the parent BiNode routes on one bit" (`hot/page/HOTLeafPage.java#splitToWithInsert`).
   If a half does not fit one leaf it is built by `HOTBulkBuilder` (`hot/HOTIncrementalInsert.java#buildHalf`).
   Such a half is a subtree, so the BiNode is taller than 1, and so can the node be it is folded into.
   A union of two keys always splits: each key then has a page of its own.
2. **Integration = Binna's insertion cases** (§4.5.3): the new BiNode is added to the parent if the
   parent is not full and the bit is new, merged at an existing bit if it is already in `D`, placed
   as an intermediate node if the parent is higher, or the parent is split on its own MSB and the
   BiNode integrated one level up; at the root this adds a level.
3. **Bulk construction** builds the binary Patricia trie R(S) of the sorted keys and cuts it into
   nodes of ≤ 32 children and leaves of ≤ 512 entries and ≤ 64 KiB (§4.7).

A tree built by bulk construction is not guaranteed to have the shape incremental insertion would
produce (`docs/HOT_BULK_BUILD.md#1-shape-canonicity--bulk-output-is-canonical-the-incremental-trie-is-not`); both must satisfy the invariants of §2.8.

### 2.8 Structural invariants

The invariant names come from `docs/HOT_INVARIANTS_CATALOG.md`; the checks that enforce them in
production are `HOTMalformedSubtreeDetector.firstViolation` and
the writer's local guard `AbstractHOTIndexWriter.nodeStructurallyMalformed`.

| Id | Invariant (for every indirect page N) | Enforced by |
|---|---|---|
| I10 | 2 ≤ numChildren ≤ 32; one-child indirect pages are illegal | factories; page reader; detector; writer guard |
| I3 | partial keys of N's children are pairwise distinct | detector `firstPartialViolation`; writer guard |
| I4 | the unsigned-smallest partial key is 0 | detector `firstPartialViolation`; writer guard |
| I7 | partial keys are strictly ascending (unsigned) in child order | detector `firstPartialViolation`; writer guard |
| I8 | children are ordered by ascending first key of their subtrees | detector `firstRangeViolation`; writer guard |
| I11 | every indirect child's MSB index is greater than N's | detector `firstTrieViolation`; writer guard |
| I12 | key ranges of consecutive children are disjoint; hence leaf visit order is lexicographic | detector `firstRangeViolation`; writer guard; relied on by `hot/reader/HOTRangeCursor.java#advanceToValid` ("I12 invariant") |
| I5 | leaf constancy: every key K in child i's subtree satisfies `(p_i & ~dense(K)) == 0` for its partial key `p_i`, tombstones included | detector `firstConstancyViolation` and `findI5FailingKey` (not in the writer's local guard) |
| leaf order | entries of a leaf are sorted by unsigned key order and unique | `hot/page/HOTLeafPage.java#insertAtSuffix`, `#insertAtSuffixRange`, `#insertAtSuffixSegmentRange`; `put` rejects an existing key (`#put`) |
| leaf bounds | ≤ 512 entries; suffix and value ≤ 65535 bytes | `hot/page/HOTLeafPage.java#MAX_ENTRIES`, `#MAX_KEY_VALUE_LENGTH`, `#requireStorableLengths`, `#insertAtSuffix` |
| height | ≤ 64 levels | `hot/reader/HOTTrieReader.java#MAX_TREE_HEIGHT`, `#pushPath`; `hot/AbstractHOTIndexWriter.java#MAX_PATH_DEPTH`, `#walkToLeaf` ("HOT tree depth exceeds MAX_PATH_DEPTH") |

One-child indirect pages are illegal in every layout and representation. SpanNodes have 2–16
children and MultiNodes have 2–32 children; BiNodes have exactly two. A single subtree is represented
by its child directly, without a unary indirect wrapper. Factories enforce the type-specific ranges
with `IllegalArgumentException`; persisted counts outside I10's global range raise
`IllegalStateException` before layout or child decoding. Structural detection and writer
publication/preflight guards enforce the same I10 rule as `HOTInvariantValidator`.

**What the writer guard reads** ([FMT-311](../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log)).
`nodeStructurallyMalformed` judges I10, I3, I4 and I7 on the node, and I8, I11 and I12 for the children
the transaction changed: one it made, or one the transaction log holds. Each of them is compared with
the child in front and the child behind, of which exactly the leaf at that edge is read. Two stored
children side by side are not read; the insert which put them there judged them, and the insert at
hand proves that it kept them (§4.8). With `hot.validate.structural.exhaustive` the guard reads and
judges every child, as it did before.

---

## 3. Node and page formats

`docs/DISK_FORMAT.md` specifies the file layout, the page envelope, the page kind ids and the index
container pages and links to the normative leaf format. This section explains HOT representations
and their implementation.

### 3.1 Common framing

- The [page-envelope contract](DISK_FORMAT.md#2-pages) owns framing, the supported binary
  version, and rejection of unsupported versions and flags.
- Kind ids: `HOT_LEAF_PAGE = 12`, `HOT_INDIRECT_PAGE = 13`; 14 is permanently reserved
  (`page/PageKind.java#HOT_LEAF_PAGE`, `#HOT_INDIRECT_PAGE`; `docs/DISK_FORMAT.md#2-pages`).
- The serialized page then passes through the resource's byte-handler pipeline (compression,
  optional encryption) as a whole (`io/filechannel/FileChannelWriter.java#bufferSerializedPage` ("pipeline.compress(byteBufferBytes.getDestination())")).
  The [leaf format contract](DISK_FORMAT.md#hot-leaves-kind-12-v0) defines the
  directory width and the packed body modes selected by the envelope. The byte-handler reader passes a
  `DecompressionResult` that a leaf may adopt without copying (§3.2.3).

### 3.2 HOTLeafPage

#### 3.2.1 Constants

| Constant | Value | Meaning | Cite |
|---|---|---|---|
| `DEFAULT_SIZE` | 65 536 | off-heap frame of a mutable leaf | `hot/page/HOTLeafPage.java#DEFAULT_SIZE` |
| `MAX_ENTRIES` | 512 | entry limit | `#MAX_ENTRIES` |
| `PEXT_MAX_ENTRIES` | 32 | in-leaf routing on decoded leaves with 16..32 entries | `#PEXT_MAX_ENTRIES`, `#buildPextIndex` |
| `MAX_KEY_VALUE_LENGTH` | 0xFFFF | suffix and value length limit (u16 fields) | `#MAX_KEY_VALUE_LENGTH`, `#requireStorableLengths` |
| `FLAG_OVERFLOW_PAGE_REFS` | 0x01 | envelope flag: side-reference map present | `#FLAG_OVERFLOW_PAGE_REFS` |
| min free space before split | 128 bytes | `needsSplit()` is true below 128 free bytes or at 512 entries | `#needsSplit` |
| side-map key | validated by `HOTLeafPage.overflowPageRefKey` | projection owner slot or posting owner token, plus sub-id; posting layout in [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) | `HOTLeafPage.overflowPageRefKey` |

#### 3.2.2 In-memory layout

```
ordinary leaf slotMemory (native storage; decoded-read ownership is specified below)
+--------------------------------------------------------------------------------+
| entry | entry | dead bytes | entry | ... | entry |            free              |
+--------------------------------------------------------------------------------+
0                                                  usedSlotMemorySize        capacity
entry = [u16 suffixLen LE][suffix bytes][u16 valueLen LE][value bytes]
key(i) = commonPrefix ‖ suffix(i)

slotOffsets[0..entryCount)  ascending KEY order; heap positions are NOT monotone
dirtyBitmap[8 longs]         bit i = entry i changed since this page was copied
```

- Ordinary leaf fields: `recordPageKey`, `revision`, `indexType` (final); `slotMemory`,
  `char[] slotOffsets` (512 entries for ordinary leaves), `entryCount`, `usedSlotMemorySize` (`hot/page/HOTLeafPage.java#recordPageKey` through `#usedSlotMemorySize`).
  A stored leaf has a `HOTLeafBody` instead of slots and offsets (§3.2.3).
  Compact images follow the [projection slot-read contract](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).
- Entries are appended at `usedSlotMemorySize`; order is carried only by `slotOffsets`, which an
  insert shifts with `System.arraycopy` (`#insertAtSuffix`).
- **Prefix compression**: the first insert sets `commonPrefix` to the whole key (`#handlePrefixForInsert`); a key
  with a shorter common prefix rewrites every entry (`handlePrefixForInsert`;
  `rebuildForShorterPrefix`); after a split or truncation the prefix grows back to
  LCP(first, last) (`recomputePrefix`).
- **A prefix shrink consumes space and can be refused.** Shortening the prefix by `e` bytes grows
  every resident entry by `e`, so the rebuilt image is `liveBytes + entryCount × e`; with a few dozen
  large values a handful of reclaimed bytes per entry exceeds the frame although the pending entry is
  tiny. A key that shortens the prefix is necessarily absent (a resident key carries the whole
  prefix), so its entry size is known. The rebuild therefore runs only if
  `rebuilt residents + pending entry ≤ capacity`, the rebuilt image also fits the staging scratch
  (both buffers are 64 KiB, so this second bound bites only for a frame a caller sized past
  `DEFAULT_SIZE`, which is then refused like any other overflow and never grown into),
  `entryCount < 512` and every rebuilt suffix is `≤ 0xFFFF`; otherwise the insert returns its "does
  not fit" result with the leaf unchanged (`#rebuildForShorterPrefix`) and the caller takes its ordinary leaf-full
  path: a split (`mergeIntoLeaf`, `hot/AbstractHOTIndexWriter.java#splitLeafAndDischargeOverflow`), a skipped
  consolidation merge (`hot/HOTIncrementalInsert.java#consolidateNodeLeaves`) or a multi-page half (`#buildHalf`;
  `hot/HOTBulkBuilder.java#tryBuildLeaf`). Only live bytes count, because the rebuild repacks the heap.
  Bytes and offsets are staged in thread-local scratch and published after every entry was validated
  and copied, so no failure leaves relocated offsets over un-relocated bytes
  (`hot/page/HOTLeafPage.java#rebuildForShorterPrefix`). Consequently an entry that is refused never leaves a shortened
  prefix behind.
- **Updates**: a smaller or equal value is overwritten in place; a larger one is appended and the
  offset repointed; dead bytes are reclaimed only by `compact()` when an append does not fit
  (`#updateValue`, `#updateValueRange`, `#compact`).
- **Ordinary in-leaf search** compares the common prefix first. Decoded, non-compact leaves
  with 16..32 entries can index their discriminative bits within an eight-byte suffix window.
  Smaller and larger leaves, writable copies and leaves whose key set has changed use binary
  search directly. When stored partials are unique, a decoded indexed hit needs only its
  candidate check, with no suffix loads for binary search. A raw candidate of the same length
  costs at most one load per complete eight-byte word and one per residual byte, excluding
  the length header. The work diagnostic counts these separately from binary search.
  In raw binary search on keys longer than eight bytes, a complete leading probe suffix
  word is loaded once per lookup and reused across the search steps.
  An available index uses 256-bit SIMD equality
  when the runtime's preferred vector width is at least 256 bits, or scalar equality on narrower
  runtimes. Candidates are verified against the full suffix, with binary search over suffixes as
  the fallback; the result is the index or
  `−(insertionPoint + 1)` (`#findEntry`, `#buildPextIndex`, `#pextSearch`, `#simdEqualitySearchBytes`, `#binarySearchSuffix`).
- **In-leaf search of a stored leaf**: after the same common-prefix check, a leaf in bit columns packs
  the probe once and compares it with the packed codes; a leaf in suffix bytes is searched like
  ordinary slots, the PEXT index included. No key is decoded for either
  ([FMT-234](../spec/FMT-disk-format.md#fmt-234--hot-leaf-key-section)).
- **Side-reference map**: `PageReference`s to overflow pages owned by entries (used by projection
  segments and referenced CAS/VALIDTIME posting chunks), with a lifecycle ACTIVE → RETIRED → RELEASING → RELEASED
  (`#SIDE_REFERENCES_ACTIVE`, `#SideReferenceMap`, `#retireAndReleaseSideReferences`).
- **Versioning state**: `completePageRef` (the source image a copy was made from, `#completePageRef`) and
  `completeDump` (this page holds every entry of its key range, `#completeDump`).
- **β-constancy metadata** `ancestorOwnedBits[]`/`ancestorOwnedValues[]`: sorted absolute bit
  positions that ancestors route on and the constant value every key in this leaf has there
  (`#ancestorOwnedBits`); propagated on copy and split and checked by `mergeWithNodeRefsStrict`.
- **Tombstones**: posting indexes store `[0xFE]`; opaque-slot indexes store a zero-length value
  (`#TOMBSTONE_VALUE`, `#OPAQUE_TOMBSTONE_VALUE`). `delete`/`deleteAt` never remove a key; they overwrite its value with the
  tombstone so a newer fragment shadows older ones (`#delete`, `#deleteAt`).

#### 3.2.3 Serialized layout (`PageKind.HOT_LEAF_PAGE`)

The authoritative wire layout and validation rules are
[FMT-210 and FMT-211](../spec/FMT-disk-format.md#fmt-210--hot-leaf-envelope) for the frame and
[FMT-233 to FMT-235](../spec/FMT-disk-format.md#fmt-233--hot-leaf-sections) for the key and value
sections; writer selection is
[FMT-217](../spec/FMT-disk-format.md#fmt-217--hot-and-projection-writer-conformance).
`PageKind.serializeHOTLeaf` and `PageKind.deserializeHOTLeaf` implement that contract.

- Encoding reads the ordinary slots of the source leaf; its offsets,
  dirty state and native ownership remain unchanged (`PageKind.HOT_LEAF_PAGE.serializePage`).
- **Sparse vs. full image**: `sparse = versioningType != FULL && completePageRef != null && getDirtyEntryCount() > 0`
  (`PageKind.serializeHOTLeaf`). A sparse image holds only the entries changed since the page was
  copied from its previous image. A copy without such an entry takes the full-image path; the
  assertion and production fallback for an unchanged copy are specified in
  [TXN-313](../spec/TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change).
  Fresh pages from splits and structural rewrites are full images
  with `completeDump = true` (`hot/AbstractHOTIndexWriter.java#registerFreshPage` ("freshLeaf.setCompleteDump(true)"); `hot/page/HOTLeafPage.java#copyAsFreshPage`).
- A loaded leaf keeps the stored image: a `HOTLeafBody` describes the sections and reads single
  entries from them ([FMT-236](../spec/FMT-disk-format.md#fmt-236--hot-leaves-are-read-as-stored)).
  Compact decoding follows the
  [projection slot-read contract](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).
- Decoding may take over the ownership of a `DecompressionResult` without copying. Parsing uses
  its bounded `segment()`; the page records `backingBuffer()` for stamp binding and retains the
  releaser for the whole allocation. Without that handoff, decoding allocates a frame of the size of
  the sections and copies them as one block. Mutable copies restore ordinary slots with independently
  owned values (§3.4).
- There is no checksum in the body; see §3.6 for what is and is not hashed.

### 3.3 HOTIndirectPage

#### 3.3.1 In-memory fields

`pageKey`, `revision`, `nodeType` (final); exact structural `height` (writer-owned mutation only),
transient `normalizationPending`, `layoutType`, `numChildren`, the mask fields of
§2.6.1, `mostSignificantBitIndex`, `int[] partialKeys`, `SparsePartialKeys`, `PageReference[]
childReferences` (`hot/page/HOTIndirectPage.java#pageKey` through `#childReferences`). The transient
`childFirstKeyCache` stores subtree extrema; its layout and lifetime follow §4.3.2
(`hot/page/HOTIndirectPage.java#childFirstKeyCache`, `#setChildReference`).

#### 3.3.2 Serialized layout (`PageKind.HOT_INDIRECT_PAGE`)

Writer `page/PageKind.java#HOT_INDIRECT_PAGE` (`serializePage`); reader `#HOT_INDIRECT_PAGE` (`deserializePage`).
Body fields below follow the shared envelope and any extension block.

| # | Width | Field |
|---|---|---|
| 1 | u8 | kind = 13 |
| 2 | u8 | binaryVersion (see the [page-envelope contract](DISK_FORMAT.md#2-pages)) |
| 3 | u8 | flags (see the [page-envelope contract](DISK_FORMAT.md#2-pages)) |
| 4 | varlong | pageKey (logical) |
| 5 | i32 LE | revision |
| 6 | u8 | height |
| 7 | u8 | nodeType id |
| 8 | u8 | layoutType id |
| 9 | i32 LE | numChildren |
| 10a | SINGLE_MASK: u16 LE `initialBytePos`, u64 LE `bitMask`, i16 LE `mostSignificantBitIndex` | the i16 is written but **ignored** on read; the factory recomputes it (`#HOT_INDIRECT_PAGE`: `serializePage` "SingleMask: write initialBytePos + bitMask"; `deserializePage` "SingleMask: read initialBytePos + bitMask" and the `createSpanNode` / `createMultiNode` calls) |
| 10b | MULTI_MASK: i16 LE `mostSignificantBitIndex`, u16 LE `numExtractionBytes`, `numExtractionBytes` × u8 distances from key byte `mostSignificantBitIndex >>> 3` (the first is 0, each larger than the one before), ⌈n/8⌉ × u64 LE masks | (`#HOT_INDIRECT_PAGE`: `serializePage` "MultiMask: write extraction positions and masks"; `deserializePage` "MultiMask: read extraction positions and masks") |
| 11 | numChildren × {u8 \| u16 LE \| i32 LE} | partial keys, width per §2.6.3 (`hot/page/HOTIndirectPage.java#writePartialKeys`; `page/PageKind.java#HOT_INDIRECT_PAGE` ("Read partial keys")) |
| 12 | reference block | the child references with their fragment chains, as one [reference block](../spec/FMT-disk-format.md#fmt-228--compact-reference-block) of `numChildren` children with the checksum of every child; those of older fragments stand in the pages that follow them; a null child is written as a reference without a key (one byte) (`page/ReferenceBlock.java`; `page/PageKind.java#HOT_INDIRECT_PAGE`) |

- The children use the same reference block as every other page with child references
  (`page/SerializationType.java#DATA`), checksums included ([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)).
- Child-count validation and its error cases follow §2.8.

#### 3.3.3 Copy-on-write helpers

The copy constructor deep-copies masks and partial keys and creates a new `PageReference` per child
that keeps the child's disk key and fragments (`hot/page/HOTIndirectPage.java#HOTIndirectPage(long, int, HOTIndirectPage)`);
`copyWithNewPageKey`, `withUpdatedChild` and `copyWithUpdatedChild` are the other forms
(`#copyWithNewPageKey`, `#withUpdatedChild`, `#copyWithUpdatedChild`). `commit` recurses only into children whose log key is set, i.e. children
staged in the intent log (`#commit`).

### 3.4 Leaf copies

| Method | Page key | Revision | `completePageRef` | `completeDump` | Dirty bits | Cite |
|---|---|---|---|---|---|---|
| `copy()` | same | same | `this` | unchanged | cleared | `hot/page/HOTLeafPage.java#copy`, `#copyInternal` |
| `copyForRevision(rev)` | same | `rev` (≥ source) | `this` | false | cleared | `#copyForRevision` |
| `copyAsFreshPage(key, rev)` | new | new | null | **true** | cleared | `#copyAsFreshPage` |

`copyForRead()` preserves the page key, revision and completeness boundary without a CoW
dependency. It and the writable copies above allocate a 64 KiB frame: ordinary sources copy
`[0, usedSlotMemorySize)` including dead bytes, while a stored leaf is decoded into independent
ordinary slots. Cache charges follow
the [retained-allocation rule](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).
All copies deep-copy side references except those whose page write is still pending, which remain
shared (`HOTLeafPage.copyInternal`).

### 3.5 Versioned leaf chains

#### 3.5.1 What a leaf reference holds

For a HOT leaf, `reference.getKey()` is the disk key of the newest physical image and
`getPageFragments()` lists older images newest-first; reconstructing a leaf reads the window of
`1 + fragments.size()` images (`trx/NodeStorageEngineReader.java#loadHOTPageFragments`, `#loadHOTLeafPageWithVersioning`). On disk a
fragment is its revision and its key, each in the form of
[FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block); its checksum stands in the newest
image ([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum))
(`page/ReferenceBlock.java#readFragments`). Each chain image's header
revision must equal its fragment key's revision, otherwise `SirixIOException`
(`trx/NodeStorageEngineReader.java#loadChainFragmentsGuarded` ("HOT fragment revision mismatch")).

#### 3.5.2 Reading: `combineHOTLeafPages`

- FULL: only the newest image is read and used (`trx/NodeStorageEngineReader.java#loadHOTLeafPageWithVersioning`;
  `set/VersioningType.java#combineHOTLeafPages`).
- DIFFERENTIAL, INCREMENTAL, SLIDING_SNAPSHOT use one merge (`set/VersioningType.java#combineHOTLeafPages`,
  `#mergeHOTFragmentsByKey`):
  1. one image → return it;
  2. newest image has `completeDump` → return it;
  3. `result = newest.copy()`, clear `completePageRef` and dirty bits;
  4. for each older image, newest to oldest: insert every key **absent** from `result`, tombstones
     included (first value seen wins; opaque-slot indexes via `fillProjectionEntry`, CAS/VALIDTIME via
     `fillPostingEntry`, others via `mergeWithNodeRefsAt`). Every path keeps the insertion point of
     the one search per entry; the fill paths also copy stored bytes directly, including tombstones and
     chunk markers; failure to fit throws;
  5. **stop after an image with `completeDump`**: "A complete dump is a replacement snapshot, not
     another delta … entries moved to the right-hand leaf are absent from this page but still exist
     in older fragments for its former range. Continuing past this boundary would … make them visible
     again" (`#mergeHOTFragmentsByKey`);
  6. recompute the common prefix.

Because a key is inserted only when absent, no posting sets are OR-merged across images: the newest
image of a key wins (`#mergeHOTFragmentsByKey`, "Newer fragment owns this key").

```
reference ──► image r7 (sparse: k2', k9 tombstone)
fragments ──► image r6 (sparse: k5')
          ──► image r4 (completeDump: k1 k2 k5 k9)      ◄── stop here
          ──► image r2 (older, never read for this leaf)

combined(r7) = { k1, k2', k5', k9 = tombstone }
```

#### 3.5.3 Writing: `combineHOTLeafPagesForModification`

Called by `AbstractHOTIndexWriter.copyLeafForModification`
(`hot/AbstractHOTIndexWriter.java#copyLeafForModification`), and only for a leaf which the operation
changes (§4.9.2): the chain of a leaf that a descent merely ends at does not move. Implementation:
`set/VersioningType.java#combineHOTLeafPagesForModification`.

1. Load the window before the bump when a sliding-snapshot rotation or a differential chain needs it
   (`#combineHOTLeafPagesForModification`, "final boolean slidingRotation").
2. `bumpHOTPageFragmentChain(reference, priorRevision, currentRevision, revsToRestore, …)`
   (`#combineHOTLeafPagesForModification`, "final boolean forceFullEmit = bumpHOTPageFragmentChain"; `#bumpHOTPageFragmentChain`):

   | Versioning | Chain after the bump | Forces a full image |
   |---|---|---|
   | FULL | no chain | never |
   | never persisted (key < 0) | unchanged | — |
   | DIFFERENTIAL | cleared on a full dump; if empty, `[prior image]` (the anchor); otherwise the anchor is kept | iff `revsToRestore ≤ 1` or `currentRevision − chain[0].revision ≥ revsToRestore` |
   | SLIDING_SNAPSHOT | `[prior] + existing`, truncated to `max(0, min(revsToRestore − 1, 255))` — a reference names at most 255 older fragments ([VER-307](../spec/VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises)) | never |
   | INCREMENTAL | `[prior] + existing`, capped; cleared when `existing.size() + 1 > cap` | when the chain is cleared |

3. `modified = source.copyForRevision(currentRevision)` (`#combineHOTLeafPagesForModification`, "modifiedLeaf = hotLeaf.copyForRevision(currentRevision)").
4. Mark entries dirty so the sparse image is sufficient for later reads (`#combineHOTLeafPagesForModification`, "if (this == FULL || forceFullEmit)"):
   - FULL or forced → all entries;
   - SLIDING_SNAPSHOT rotation → `carryForwardAgingHOTEntries`: entries of the image about to leave
     the window that are not tombstones and absent from every newer image in the window; the
     *current combined* value is re-emitted, so a delete is not resurrected (`#carryForwardAgingHOTEntries`);
   - DIFFERENTIAL delta → `carryForwardDifferentialDelta`: every key of the prior cumulative delta,
     tombstones included (`#carryForwardDifferentialDelta`).
5. On failure the original fragment list is restored and the copy retired; window images are released
   in `finally` (`#combineHOTLeafPagesForModification`, "releaseHOTLeafFragments(windowFragments, hotLeaf)").

The serialized result is sparse unless FULL, no `completePageRef`, or no dirty entry (§3.2.3). What
each versioning type stores for a changed leaf is specified in
[TXN-313](../spec/TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change).

### 3.6 HOT format and integrity

Additional HOT details owned by this specification, beyond the scope of `docs/DISK_FORMAT.md`:

1. The indirect-page body layout (§3.3.2); the leaf wire contract is owned by
   [FMT-210, FMT-211 and FMT-233 to FMT-235](../spec/FMT-disk-format.md#fmt-210--hot-leaf-envelope).
2. The side-map's in-memory representation and ownership (§3.2.2); its wire framing is owned by
   [FMT-211](../spec/FMT-disk-format.md#fmt-211--hot-leaf-framing).
3. Sparse leaf images, the `completeDump` bit and HOT fragment chains (§3.5).
4. The logical page key in HOT headers vs. the disk key in references (§1.2).
5. `NamePage` also serializes the HOT allocator map (`page/PageKind.java#NAMEPAGE` (`maxHotPageKeys` in `deserializePage` and `serializePage`)); the document
   lists the CAS, Path, Projection, ValidTime, TemporalAggregate and ChangeLog index pages but not `NamePage` (`docs/DISK_FORMAT.md#2-pages`).
6. **Checksums.** The references to indirect children and leaves carry the XXH3-64 of the stored page, and
   a leaf image carries those of its older images behind envelope flag `0x40` ([FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)), which a
   reader verifies before it decodes the page. A side-map reference persists an offset only.
   Referenced posting payloads carry a content hash in their leaf marker, with verification owned by
   [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks). Projection side-page descriptor
   hashes are specified in [Segment projection indexes](SEGMENT_PROJECTION_INDEXES.md).

---

## 4. Algorithms

### 4.1 Loading a page

`HOTTrieReader.loadPage(ref)` (`hot/reader/HOTTrieReader.java#loadPage`):

1. In guarded mode take the guarded route (§4.9.4).
2. If `ref.getPage()` is set and not closed, use it (the swizzle).
3. If `ref.getKey() < 0 && ref.getLogKey() < 0`, the child does not exist → null.
4. Otherwise `storageEngineReader.loadHOTPage(ref)` and swizzle the result onto `ref`.
5. An indirect page is returned as is ("eviction only de-swizzles it, never closes it", `#loadPage`).
6. For a leaf, snapshot the stamp binding and stamp (§4.9.3); if either is odd, drop the swizzle,
   switch to guarded mode and load guarded.
7. Record the current leaf and set its second-chance hint for eviction.

`NodeStorageEngineReader.loadHOTPage(ref, retainLeafGuard)` (`trx/NodeStorageEngineReader.java#loadHOTPage(PageReference, boolean)`):

1. **Intent log** (write transactions): the container's modified page, else its complete page.
2. **Swizzled page**: a live leaf (guarded if requested) or an indirect page.
3. Non-existent reference → null.
4. **Global HOT leaf cache**, keyed by a canonical `PageReference(key, databaseId, resourceId)`:
   `getAndGuard`, swizzle onto the caller's reference, release the guard unless the caller keeps it
   (`#handoffCachedHOTLeaf`).
5. **Raw head or disk**: read-only transactions on non-shared backends first try a guarded raw head
   and take `copyForRead()`, preserving its completeness boundary without a CoW dependency on the
   cached source. Otherwise use `pageReader.read(reference, resourceConfig)`. An indirect page is
   swizzled and returned without any cache. A leaf goes through `loadHOTLeafPageWithVersioning`:
   FULL adopts the image; otherwise the chain is loaded (§4.1.1) and combined (§3.5.2);
   the result is
   adopted into the leaf cache with `getOrLoadAndGuard`; a losing duplicate is retired
   (`#loadHOTLeafPageWithVersioning`, `#adoptCompleteHOTLeaf`).
6. An unreadable page fails with a `SirixIOException` that names it, never with null
   ([FMT-248](../spec/FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read)). A child reference that
   leads to no page of the trie is `IllegalStateException("HOT structural corruption: ...")`
   (`hot/reader/HOTTrieReader.java#structuralCorruption`, `#compareFirstKeyOfChild`).

HOT cache sizing, residency and requested-slot admission are owned by
[Projection read performance](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).

#### 4.1.1 Fragment-chain batching

`loadChainFragmentsGuarded` (`trx/NodeStorageEngineReader.java#loadChainFragmentsGuarded`) reads a chain in two
passes: a guarded probe of the fragment cache for every key, then **one**
`Reader.readHOTLeafFragments(PageReference[], ResourceConfiguration)` for all misses, hinted to the
backend before the first read. Element 0 is the caller-owned newest image, possibly a private copy
of a cached raw head; the chain loader does not adopt it into the fragment cache. A backend that
answers the batch form with null gets scalar reads (`trx/NodeStorageEngineReader.java#readDurableBatch`). This is tier B
of the batched-reads change measured in
[SEGMENT_PROJECTION_INDEXES.md §8.3 and §9.4](SEGMENT_PROJECTION_INDEXES.md).

Failure handling is explicit, because a partially completed batch would otherwise strand off-heap
frames or leave guards nobody releases:

- **In the reader.** `Reader.read(PageReference[], …)` releases the pages it already decoded for that
  call before the failure propagates, subject to the ownership contract in
  [`Reader.returnsSharedPages()`](../bundles/sirix-core/src/main/java/io/sirix/io/Reader.java).
  `FileChannelReader` and `MMFileReader` do the same in their coalesced overrides
  (`io/filechannel/FileChannelReader.java#read(PageReference[], ResourceConfiguration)`; `io/memorymapped/MMFileReader.java#read(PageReference[], ResourceConfiguration)`).
- **In the chain loader.** A `loadChainFragmentsGuarded` that throws part way releases exactly the
  guards this call acquired (elements ≥ 1): "a permanently guarded entry can never be evicted,
  pinning its off-heap slot for the JVM's lifetime"
  (`trx/NodeStorageEngineReader.java#loadHOTPageFragments` ("guarded entry can never be evicted")).

Both were added by PR #1214.

### 4.2 Point lookup

Projection blob point reads use `HOTTrieReader.readProjectionEntry`; their detached results,
read intents and fragment ownership follow
[Projection read performance](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).
The ordinary leaf lookup below remains the path for posting indexes and complete-leaf traversal.

#### 4.2.1 Trie level: descent

`navigateToLeafUnchecked(rootRef, key, keyLen)` (`hot/reader/HOTTrieReader.java#navigateToLeafUnchecked`):

```
depth = 0; ref = rootRef
loop:
  page = loadPage(ref)                              null → corruption
  if page is HOTLeafPage: return page
  i = page.findChildIndex(key, keyLen)              §2.6.2; −1 → corruption
  child = page.getChildReference(i)                 null → corruption
  [non-advisory backend only] prefetch child i+1    (§4.4.2)
  pushPath(ref, page, i)                            depth > 64 → "HOT tree exceeds maximum height"
  ref = child
```

`get(rootRef, key)` wraps this in the optimistic retry loop: descend, `leaf.findEntry(key)`, take the
value slice, validate the leaf stamp; on failure re-descend, at most `MAX_STAMP_RETRIES = 64` times,
then `IllegalStateException(... "sustained allocator thrashing")`
(`hot/reader/HOTTrieReader.java#MAX_STAMP_RETRIES`, `#get`, `#stampRetriesExhausted`). A `RuntimeException` thrown while the stamp
still validates is rethrown as corruption, not retried (`hot/reader/HOTTrieReader.java#get`, the `catch (RuntimeException e)` branch). The returned slice views
unpinned memory: the caller must validate again after reading it or copy it (`hot/reader/HOTTrieReader.java#get`, its javadoc).

**Complexity**: O(h) page loads with h ≤ 64 (typically 3-5 levels per the comment on `hot/reader/HOTTrieReader.java#loadPage`);
per indirect node bounded bit extraction and subset search over at most 32 children. An ordinary
leaf takes a binary search over at most 512 entries or a routing-index probe (§3.2.2) with binary
search on a miss. At most 64 retries.

#### 4.2.2 Index level: chunk walk

`HOTIndexReader.get(key, mode)` and `HOTLongIndexReader.get(long, mode)` accept only
`SearchMode.EQUAL`; any other mode throws `IllegalArgumentException("… use the range cursors")`
because the lookup-cache key does not include the mode (`hot/AbstractHOTIndexReader.java#requireEqualMode`).

`pointLookup(keyBuf, keyLen)` (`hot/AbstractHOTIndexReader.java#pointLookup`):

1. Probe `HOTLookupCache` with a borrowed key; a hit returns a fresh copy, `long[0]` means absent
   (`#pointLookup`).
2. On a miss copy the key and **capture the cache generation before the walk** (`#pointLookup`, "cache.generation()").
3. `collectChunksViaLowerBoundWalk`: seek the first chunk of the logical prefix, then accumulate
   bases and apply CAS/VALIDTIME deltas in stored order. Referenced bases are resolved through the
   revision's side-page reader before decoding. Validate once per leaf; advance to the next leaf;
   on a torn read restart the whole walk (≤ 64 attempts). Slot layouts are owned by §2.2's references.
4. `memoize`: store `ABSENT` for a null result; skip lists longer than 256 node keys; refuse (with a
   warning) a non-ascending array; `cache.put(key, nodeKeys, generation)` (`#memoize`).

The index root reference is resolved from the revision root's container page and memoized only for
readers without an intent log (`#getRootReference`, `#resolveRootReference`). Committed container-page reuse follows the
[revision-scoped index-metadata contract](formal-verification.md#revision-scoped-index-metadata).

#### 4.2.3 `HOTLookupCache`

| Aspect | Specification | Cite |
|---|---|---|
| Scope | one per `BufferManagerImpl`; the JVM-global buffer manager makes it JVM-global | `cache/BufferManagerImpl.java#hotLookupCache`; `bundles/sirix-core/src/main/java/io/sirix/access/Databases.java#GLOBAL_BUFFER_MANAGER` |
| Key | `databaseId, resourceId, revisionNumber, indexType, indexNumber, key bytes`, precomputed hash (multiply mix `0x9E3779B97F4A7C15`) | `hot/cache/HOTLookupKey.java` (the fields), `#computeHash`, `#MIX` |
| Value | ascending `long[]` node keys; `long[0]` = absent | `hot/cache/HOTLookupCache.java` (class comment "Why the value is a long[] and not a NodeReferences") |
| Structure | set-associative, 8 ways, power-of-two sets, `sets = min(highestOneBit(maxEntries/8), MAX_SLOTS/8)`, `MAX_SLOTS = 1 << 24` | `hot/cache/HOTLookupCache.java#WAYS`, `#table`, `#setMask`, `#MAX_SLOTS`, `#HOTLookupCache(int)` |
| Default capacity | `recordPageBudget / 32 / 2400` entries clamped to [1024, 65536]; 65536 if no budget | `cache/BufferManagerImpl.java#HOT_LOOKUP_WORST_CASE_ENTRY_BYTES`, `#HOT_LOOKUP_BUDGET_DIVISOR`, `#MIN_HOT_LOOKUP_CACHE_ENTRIES`, `#defaultHotLookupCacheEntries` |
| Entry limit | lists of more than `MAX_CACHED_NODE_KEYS = 256` are not cached | `hot/cache/HOTLookupCache.java#MAX_CACHED_NODE_KEYS`, `#put` |
| Eviction | a free way, else a per-set rotating victim counter (deliberately racy) | `hot/cache/HOTLookupCache.java#victims`, `#put` |
| Staleness | none by construction: the revision is part of the key and committed content is immutable | `hot/cache/HOTLookupCache.java` (class comment "Why there is no invalidation protocol") |
| Invalidation | `invalidateResource`/`invalidateDatabase` (O(capacity) scans) after `truncateTo`, rollback and recovery, which reuse revision numbers | `hot/cache/HOTLookupCache.java#invalidateResource`, `#invalidateDatabase`, `#invalidateMatching`; callers `bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java#truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`; `trx/NodeStorageEngineWriter.java#truncateStorageToUnderCommitLock`, `#invalidateCachesForAbortedUncommittedWrites` |
| Admission race | a sweep bumps a volatile generation *before* scanning; `put` checks the generation, stores, `fullFence()`, checks again and CAS-removes its own entry if it changed ("this is Dekker") | `hot/cache/HOTLookupCache.java#generation`, `#put`, `#invalidateMatching` |
| Bypassed when | the reader has an intent log; no buffer manager; cache disabled (`maxEntries = 0` or `EmptyBufferManager`); `databaseId == 0` (collision guard for the global table); any range or scan API | `hot/AbstractHOTIndexReader.java#AbstractHOTIndexReader` (constructor) |

The implementation replaced Caffeine after a measurement recorded in the class comment (miss 622 ns
uncached vs. 1207 ns with Caffeine, hit 121 ns; `hot/cache/HOTLookupCache.java`, class comment "Why a set-associative array and not a general-purpose cache").

### 4.3 Lower and upper bound

#### 4.3.1 Contract

Let `K` be the keys stored below `root` and `S = searchKey[0..searchKeyLen)` any byte string: present
or absent, of any length including zero, shorter or longer than every stored key.

| Id | Requirement |
|---|---|
| LB1 | `lowerBound(root, S)` positions at `min { k ∈ K : k ≥ S }` in key order (§0.2), and reports exhaustion when no stored key is `≥ S` |
| LB2 | `upperBound(root, S)` positions at `min { k ∈ K : k > S }`, and reports exhaustion when no stored key is `> S` |
| LB3 | The result depends on `S` alone: buffer bytes at or past `searchKeyLen` never take part in routing, comparison or the branch decision |
| LB4 | A search key that no bit separates from a stored key (one of the two is the other followed only by `0x00` bytes) is still ordered by length (§0.2), and the seek reports a bound or exhaustion instead of failing |
| LB5 | The returned leaf is positioned on the reader's path stack, so `advanceToNextLeaf()` continues in key order and `range(root, from, to)` returns exactly the stored keys in `[from, to]`, ascending, each once |
| LB6 | A seek allocates nothing per leaf entry it inspects, beyond the one result object it returns. Sibling first keys (memoized on a read-only snapshot, compared in place after a leftmost descent on a writer) are resolved only on the side of the routed leaf that decides the result, never for the routed leaf itself, and not at all for an exact hit or a position strictly inside the leaf. A snapshot may also memoize a maximum on a required descent. A warm seek must skip a known spent immediate predecessor when the probe sorts below the routed leaf, and a known spent final sibling when it sorts above. Use strict unsigned comparison over the logical probe length. Writers bypass both caches |
| LB7 | LB1 to LB5 hold on every tree the writers can publish. The seek decides by key order alone (I8, I12) and never infers the position of a subtree's other keys from its first key and a bit position: with multi-entry leaves a subtree can hold keys on both sides of the bit at which the search key differs from the routed leaf (§4.3.2) |

Preconditions: the tree satisfies I8 and I12 of §2.8, so children ascend by first key and their key
ranges are disjoint. The walk needs no further assumptions about the bit a node discriminates
on or how a stored key continues another. Two keys that differ at a bit can share a leaf while a
sibling is told apart from that leaf by a less significant bit, or by a sparse partial key whose zero
column claims nothing (§4.5.1). Exact lookups of the NAME case of §7.2 item 1 stay outside this
contract.
Error case: a route or a sibling first-key resolution that reaches no page or no child is structural
corruption and throws; it is never reported as exhaustion or answered from the routed leaf. An empty
root leaf is the empty tree, on which every seek reports exhaustion. An empty leaf on a routed or
probed child path is structural corruption, and the message names that leaf's page key and revision
so the refused page can be found; a leaf whose emptiness fails stamp validation is a torn read and
the seek retries instead.

`HOTTrieReaderBoundContractTest`, `HOTTrieReaderBoundPropertyTest`,
`HOTTrieReaderCasRangeRegressionTest`, `HOTVersionedBoundPropertyTest` and
`HOTTrieReaderStraddlingLeafBoundTest` derive from these requirements (§5.2).

#### 4.3.2 Algorithm

`lowerOrUpperBound` (`hot/reader/HOTTrieReader.java`) routes like Binna §4.2 and then decides by key
order. The bit walk of the paper's `lower_bound` assumes single-entry leaves and is not used:

| Phase | Action |
|---|---|
| 1 | PEXT descent recording path and child index per level |
| 2 | `findEntry` in the leaf, validate. Exact hit: lower bound returns it; upper bound advances by one |
| 2b | insertion point strictly inside the leaf (`0 < insertionPoint < entryCount`) → return (leaf, insertionPoint); does not exist in Binna's single-entry leaves |
| 2c | otherwise `S` sorts below every entry of the routed leaf (`insertionPoint == 0`) or above every entry (`insertionPoint == entryCount`). A root leaf answers (leaf, 0) or exhaustion. Below a root node the leaf alone decides neither end |
| 3 below (`boundBelowRoutedLeaf`) | from the routed leaf's level upwards: find the last child left of the path's child whose first key is `≤ S` (probe the left neighbour, then child 0, then binary search). None in a node: go up one level. None at the root: the bound is the first stored key. Found: phase 4 on that child, whose successor starts above `S` |
| 3 above (`boundAfterPathPosition`) | the subtree at the top of the path lies below `S`. No right sibling: pop the level. Right neighbour starts above `S`: its first entry is the bound, and the step hints the cursor's sibling window when `S` has no bit differing from the routed leaf's minimum, or when some popped level's most significant discriminative bit index is at most that differing bit's (§4.4.2; advisory only). Otherwise phase 4 on the last right sibling whose first key is `≤ S` (binary search) |
| 4 (`boundInFloorSubtree`) | descend along the last child whose first key is `≤ S` (probe the last child, else binary search), pushing the path. In the leaf: exact hit as in phase 2; insertion point inside → (leaf, insertionPoint); `S` above the leaf → the first entry of the next leaf when a later subtree is known to start above `S`, else phase 3 above from the subtree the descent started in, carrying that walk's differing bit unchanged so the resumed ascent hints as an unbroken one would (§4.4.2; advisory only). The descent never hints |

**Why an end position needs the walk.** PEXT routing reads only the discriminative bits of the nodes
on the path (§2.6), so an absent key is routed by bits that need not decide its position. Take
one-byte keys, a BiNode on bit 6 over the leaves `{18, 19}` and `{1a, 1b}`: the search key `12`
has bit 6 set and is routed to `{1a, 1b}`, where its insertion point is 0, yet `18` and `19` are
`≥ 12` too. Returning (leaf, 0) from the routed leaf, as phase 2b did for every
`insertionPoint < entryCount` until [#1427](https://github.com/sirixdb/sirix/issues/1427), drops
`18` and `19` from every scan that starts at `12`
([postmortem](postmortems/2026-11-hot-lower-bound-below-leaf.md)). The mirrored case, a key routed
into a leaf it sorts entirely above, is the `insertionPoint == entryCount` arm.

**Why the walk compares keys and not bits.** The first repair of #1427 took the bit at which `S`
differs from the routed leaf's first key and treated the siblings whose first key agrees with it
above that bit as one subtree whose first entry is the bound. That is sound only while every key of a
sibling lies on the same side of that bit as the sibling's first key. Multi-entry leaves do not keep
that. Two-byte keys, 36 puts: one node over four leaves, the third holds `6139` and `76c4`, the
fourth `787f`. `6139` and `76c4` differ at bit 3, yet the node tells the two leaves apart by a less
significant bit, because `76c4` and `787f` agree through bit 3. `lowerBound(6800)` is routed to the
leaf of `787f` and differs from `787f` at bit 3; the previous leaf's first key `6139` differs from
`787f` at bit 3 too, so that leaf was excluded and `787f` returned, past the stored key `76c4`
([postmortem](postmortems/2026-12-hot-bound-straddling-leaf.md)). The same happens at a bit the node
does discriminate on when the leaf's sparse partial key has a zero in that column, the shape §4.5.1
describes. Key order has no such exception: I12 holds for every tree the writer publishes and is what
the structural validator checks.

`retryingBound` repeats up to 64 times while the internal `RETRY` sentinel is returned.
For fanout up to 32, phase 3 below compares at most two minima per discarded level and seven at
the deciding level. Phase 3 above and each level of phase 4 compare at most six minima each.
Phase 3 above can resume at a higher ancestor after exhausting a last child. A minimum costs one
memo hit or one leftmost descent. Within one node the search excludes already compared
children from the binary search, including on a writer with no memo.

**Reusing a subtree maximum.** A read-only snapshot may skip a child whose cached maximum is
strictly below the logical probe. This proves that every key of the child precedes both bounds.
Equality still takes the ordinary ordered walk because the maximum itself can answer LB1. A writer
bypasses both extrema, even when it shares a committed parent with another reader.

* Below the routed leaf, if the immediate left sibling ends before the probe, the answer is the
  validated routed leaf's slot zero. No page or stack change intervenes. This shortcut applies at
  the leaf's own level only. The first entry of a higher sibling could be in an earlier leaf.
* Above the routed leaf, if the final right sibling ends before the probe, I8 and I12 place every
  other child before the probe too. Pop the level with the same read-ahead rule.
* During a floor descent, a spent child has the same continuation whether the evidence is its cached
  maximum or a validated leaf search. With a known higher sibling advance once without read-ahead.
  Otherwise resume the ascent from the original floor child.

A maximum is learned only when an already required floor search finds the probe past a leaf's last
entry. Copy that entry in the same stamp-checked read batch. A failed validation discards the copy
and retries. The leaf maximum is also its parent's maximum exactly when it is the last child.
Continue this argument up the descent, stopping after recording the first child with a right sibling
or the child where the descent began. Share the immutable key along this chain. The memo has one
slot per extremum per child, is discarded on the same updates as the minimum, costs no additional
page reads and never enters the stored format. Each shortcut costs at most one comparison against a
cached maximum. No maximum is resolved by a separate traversal.

### 4.4 Range scan

#### 4.4.1 Cursor

`HOTTrieReader.range(root, fromKey, toKey)` creates a `HOTRangeCursor`; both bounds are inclusive
(`hot/reader/HOTTrieReader.java#range`; `hot/reader/HOTRangeCursor.java#HOTRangeCursor` (constructor), `#classifyAgainstBounds`).

- **Seek**: `fromKey == null` → leftmost leaf, index 0; otherwise `lowerBound`; a null leaf means
  exhausted (`hot/reader/HOTRangeCursor.java#descendToFirstEntry`).
- **Step** (`hot/reader/HOTRangeCursor.java#advanceToValid`): classify one batch of reads, validate the stamp, then apply
  the verdict:
  - `ADVANCE_LEAF` at the end of the leaf;
  - at index 0 a whole-leaf test against entry 0 and the last entry → `EXIT_SCAN` (entry 0 past
    `toKey`) or `SKIP_LEAF`;
  - per entry `classifyAgainstBounds` → `EXIT_SCAN`, `SKIP_ENTRY` or `EMIT`.
- **Torn read**: `recoverTorn` reloads the same `PageReference` and keeps the position, which is
  valid because content per reference is immutable (`hot/reader/HOTRangeCursor.java#recoverTorn`; `hot/reader/HOTTrieReader.java#recoverTorn`,
  `#refreshCurrentLeaf`).
- **End**: the parent stack is exhausted, or the first key past `toKey` (sound because of I12).
- **APIs**: `Iterator.next()` copies key and value (length clamped to `slotCapacity()`) and validates;
  the positioned API (`advance()`, `currentKeySlice`, `currentValueSlice`, `validateLeaf()`)
  leaves validation to the caller (`hot/reader/HOTRangeCursor.java#next`, `#advance`, `#validateLeaf`, `#currentKeySlice`, `#currentValueSlice`). `currentValueSlice` follows
  `HOTLeafPage.getValueSlice`'s ordinary-representation contract, which allocates when expanding a
  frame-of-reference posting; encoded posting consumers use the leaf's `valueRef` accessors.

**Leaf to leaf** (`hot/reader/HOTTrieReader.java#advanceToNextLeaf`): from the deepest stack entry
upwards, take the next child of the parent, hint the sibling window (a bound seek stepping out of a
subtree it checked suppresses that hint, §4.4.2), descend to its leftmost leaf (pushing each level);
pop levels whose children are exhausted; an empty stack ends the scan. Amortized O(1) stack work per
leaf plus the popped levels.

#### 4.4.2 Sibling windows and the per-level watermark

- `PREFETCH_WINDOW = Integer.getInteger("sirix.hot.prefetch.window", 16)` (`hot/reader/HOTTrieReader.java#PREFETCH_WINDOW`).
- `prefetchSiblingWindow(parent, startIdx, numChildren, depth)` (`hot/reader/HOTTrieReader.java#prefetchSiblingWindow`):
  `from = max(startIdx, pathPrefetchedUntil[depth])`, `end = min(startIdx + WINDOW, numChildren)`;
  nothing if `from ≥ end`; otherwise set the watermark to `end` and hint every child in `[from, end)`
  that is not swizzled and has a disk key.
- The watermark is reset to 0 whenever that stack slot is pushed (`#pushPath`), so **each sibling is
  hinted at most once per visit of its parent**. After the first window, each leaf advance hints one
  new sibling; the inline comment "one batch per window of leaves" (`#advanceToNextLeaf`) is looser than the code.
- **Advisory route** (the backend advertises `preferredPrefetchBatch() > 0`, `spanPrefetchCapable`,
  `hot/reader/HOTTrieReader.java#spanPrefetchCapable`): the window is collected into `spanScratch` and handed to
  `storageEngineReader.prefetchPageSpans`, which forwards to `Reader.prefetch` only for readers
  without an intent log (`trx/NodeStorageEngineReader.java#prefetchPageSpans`). `FileChannelReader` implements
  it as `posix_fadvise(WILLNEED)` and `MMFileReader` as `madvise(WILLNEED)`; the contract is a pure
  I/O hint that must not change what any read returns (`io/Reader.java#prefetch`, `#preferredPrefetchBatch`).
- **Virtual-thread route** (non-advisory backends): a semaphore-gated virtual thread loads and
  swizzles the sibling. Its default permit count `sirix.hot.prefetch.parallelism = 0` disables it
  after measured regressions and `NativeThreadSet` contention
  (`hot/reader/HOTTrieReader.java#PREFETCH_PARALLELISM_DEFAULT`, `#PREFETCH_LIMIT`, `#prefetchPage`).
- **Point descents do not hint** on the advisory route: "a point descent has no evidence that the sibling
  is needed next" (`hot/reader/HOTTrieReader.java#navigateToLeafUnchecked`).
- **A bound seek's step out of a checked subtree does not hint** either, for the same reason: when
  §4.3.1's end-position walk finds every key of the subtree it descended into below `searchKey`, and
  a later subtree on the path is known to start above `searchKey`, it steps to that first entry with
  the window suppressed (`hot/reader/HOTTrieReader.java#firstEntryOfNextLeaf`,
  `#advanceToNextLeaf(boolean)`). The seek
  returns there; a cursor that walks on hints its window from the first advance it really takes, as
  it did before the §4.3.1 repair. Bounded by `HOTBoundSeekReadAheadWorkBudgetTest`, which counts the
  advisory batches the reader hands the backend: none per warm seek, against one with the window
  scheduled, while the first advance a scan really takes still hands over exactly one, naming the
  siblings past the leaf that step delivers; and in bytes by `HOTBoundSeekAllocationBudgetTest`,
  which is why the two run as one pair — a batch counter cannot see an object allocated without any
  hint, and a byte count cannot say which path allocated it. Every other hint stands — the leftmost
  descent's, and the cursor's own advances.
- **A bound seek that continues a walk the probe was already on does hint**, because that step is the
  one a cursor takes next rather than a re-position. The case is an absent `searchKey` sorting above
  every entry of its routed leaf whose end position is the immediate successor in key order
  (`#boundAfterPathPosition` taking the right neighbour of a node it has not popped). It hands over
  the siblings past the child it steps into — the window `advanceToNextLeaf` schedules for the same
  step — in exactly two cases, and hints nothing otherwise:
  - the routed leaf's minimum equals `searchKey` under zero padding, so `searchKey` has no differing
    bit at all and routes exactly as that minimum does. This holds **even when no level is popped**:
    in a flat trie the pre-§4.3.1 reader took `firstEntryOfNextLeaf` for this probe, window and all;
  - **any** level popped on the way out — exhausted, every child spent — discriminates on a most
    significant bit index `≤` the first bit at which `searchKey` differs from that minimum, so the
    probe's place was decided inside that level's subtree rather than by the ancestors' bits alone.
    The pre-§4.3.1 reader climbed while its mismatch bit was strictly more significant, so one
    qualifying popped level is enough; the node whose next child is taken is not popped and is not
    consulted (`hot/reader/HOTTrieReader.java#firstDifferingBit`, `#boundAfterPathPosition`).

  **One seek is one walk and keeps one differing bit.** When the walk's next subtree in key order
  starts at or below `searchKey` it descends into it (phase 4); if every key of that subtree sorts
  below `searchKey` as well, and that subtree is the last child of its node, the walk resumes the
  ascent from the level it left, with the same differing bit it started with. The resumed ascent
  decides by the two cases above exactly as an unbroken one would — the level it resumes at is spent
  too, and discriminates no less significantly than anything it descended through, so a level that
  qualified below it qualifies there. The descent itself hints nothing, and nothing about it is
  re-derived: a walk that crosses a spent sibling subtree on its way to the successor hands over the
  same window as one that reaches the successor directly
  (`hot/reader/HOTTrieReader.java#boundInFloorSubtree`).

  Advisory only: these bits never select a position. The bound is by key order in every case
  (§4.3.1), including the below-leaf walk, the upper bound's step past an exact match, the leftmost
  descent and every scan step, none of which this rule changes. A below-leaf walk has no such bit at
  all — its key sorts below its routed leaf rather than above it — and its phase 4 always has a
  known successor, so it never reaches a resumed ascent and never hints. Bounded by
  `HOTBoundSeekReadAheadWorkBudgetTest`'s hand-built tries, whose last two children are durable and
  unresident: a flat root over the two most significant bits (the zero-padded probe, with and
  without a stale serialization tail past its logical length, against a probe that differs inside
  the minimum's own length), and a three-level right spine whose first differing bit falls between
  the two exhausted levels it climbs out of, so only the upper one qualifies — probed both where the
  ascent runs straight up and where it first steps through the spent sibling leaf beside the routed
  one, and against that same crossing one level shallower, where the only popped level discriminates
  more significantly than the differing bit and the walk hands over nothing. Every shape of the rule
  at once is bounded by the same suite's family of right spines: one per six-bit mask (64 in all,
  from the flat root to a six-level spine), each probed with the buffer `{k, 00, 42}` for every
  `k ≤ 0x44` at all three logical lengths and on both bounds. A `TreeSet` answers all 26,496 probes;
  the 14,016 answered by the successor are held to the window a model of this rule — the route from
  the mask's bits, the probe against the routed minimum under zero padding, and the rule applied to
  the spine levels the ascent pops — derives from the fixture's own bit choices, together with the
  advance that follows each one, so that exactly one of the seek and that advance hands over a batch.
  Measured on 2026-12-25: of those 14,016, the reader before the resumed ascent carried the walk's
  differing bit dropped 2,100 windows across 42 of the 64 shapes, with no bound answer affected.
- `prefetchLeafPaths(root, keys, keyLen, count)` (`hot/reader/HOTTrieReader.java#prefetchLeafPaths`): for `count ≥ 2` keys on an advisory
  backend, descend all keys level-synchronously; at each level hint all not-yet-resident children of
  the whole frontier in batches of 128, then load them and route each key one level down. Loads use
  the ordinary `loadPage`, so the per-key descents that follow find their path resident. Any
  `RuntimeException` is swallowed (advisory). Used by `ProjectionIndexHOTStorage.readBlobBatch`
  (`proj/ProjectionIndexHOTStorage.java#readBlobBatch`).

#### 4.4.3 Index-level ranges

`ChunkAggregatingIterator` (`hot/AbstractHOTIndexReader.java#ChunkAggregatingIterator`) turns chunk slots back into
logical entries. `slotWithinBounds` rejects every slot of an excluded logical group, including its
deltas; NAME keys also need a logical comparison because they may extend one another. Each group
uses the serializer's logical boundary, accumulates resolved bases and applies live deltas. On a
torn read the group restarts at its composite key (≤ 64 attempts); groups with no live postings are
skipped; emitted entries deserialize their key lazily. Slot layouts are owned by §2.2's references.

How callers map search modes: CAS uses `get` for encodable, uncapped single-PCR EQUAL probes,
including decimals; capped probes and lexical probes containing unpaired surrogates use the residual
path below. Single-PCR ordered modes and ranges can use
`iteratorFrom`/`iteratorTo`/`range` when `isByteOrderPreserving(type)`. All ordered decimal
comparisons and decimal range filters use the candidate expansion and exact numeric residual below;
capped lexical bounds use inclusive candidate bounds. Ordered queries over several PCRs or types
without byte ordering use a filtered full scan (`idx/cas/CASIndex.java`,
`openHOTIndexWithFilter` and `openHOTIndexWithRangeFilter`); PATH and NAME use
`get` for a single PCR or name and a filtered full scan otherwise
(`idx/path/PathIndex.java#openIndex`; `idx/name/NameIndex.java#openIndex`). PATH and CAS first return an empty
iterator without opening HOT when supplied paths resolve to no PCRs; see the
[path-filter contract](../README.md#indexes). HOT posting lists span every
revision's node keys while the path summary describes the query revision, so CAS checks for stale
PCRs (`idx/cas/CASIndex.java#resolvesToADifferentPathClass`).

`CASIndex.openRangeWithResidual` handles capped lexical values (including OTHER types), capped or
multi-PCR decimal equality, and all ordered decimal comparisons and range filters, with one or
several requested path classes. Encodable capped lexical bounds stay on an eligible byte-ordered cursor,
relaxed to inclusive so values sharing the bound's stored key are retained. A lexical bound
containing an unpaired surrogate opens that side without serializing replacement bytes; an
encodable opposite bound can still constrain the cursor.

For decimal bounds on this residual path, `residualScanBound` moves the lower cursor bound to
`Math.nextDown` of its double value and the upper cursor bound to `Math.nextUp`. If the outward
double is infinite, that cursor side is unbounded. The expanded candidate bounds are inclusive,
retaining the entire equal-double bucket even when the exact suffix is uncapped. A single-PCR
query can use these bounds on the cursor; several PCRs require a full scan.

Path-class filtering and both original bounds, with their original inclusivity, remain in force
for every residual comparison. Decimal comparisons use the original numeric bounds. Comparisons
use the index's declared type and, for `xs:string`, the
[string ordering contract](SEGMENT_PROJECTION_INDEXES.md#41-three-representations).

`exactRangeMatches` reads original document values for capped candidates. A capped decimal
candidate is detected from its stored suffix length, not its decoded normalized value: decoding
can shorten a truncated suffix ending in zeros and hide the information loss. An unpaired-surrogate
bound requires document values for every candidate;
otherwise uncapped candidates can be compared from their decoded keys. Read-only transactions use
a separate record reader; a writer-backed view uses `getTransactionView()` and preserves the caller's
pinned record-page guard with `preserveRecordPageGuard()`. Uncapped, byte-ordered single-PCR bounds
for nondecimal types keep their existing bounded scan path. Uncapped single-PCR decimal equality
keeps its exact seek; ordered decimal queries always apply the exact original numeric bounds after
candidate expansion. This boundary serves `IndexExpr`, the vectorized executor and
the public JSON/XML CAS scan functions. `CASCappedLexicalViewTest` and `CASCappedDecimalViewTest` cover
uncommitted, historical, and cold-reopened comparisons across all four versioning types.

### 4.5 Incremental insert

#### 4.5.1 Driver

Before the ordinary mutation driver, `HOTIndexWriter` checks a hot CAS/VALIDTIME chunk's membership
against its base and bounded live deltas. `ChunkView` retains decoded membership for up to 256 hot
chunks under the transaction intent log's generation and per-index writer-ownership epoch. A cache
hit avoids rereading the base and deltas; a miss reads the base under its leaf guard, with no second
descent when every delta is on that leaf, and a stamp-validated batch walk otherwise. Successful
delta writes update the cached membership. An addition above its high-water mark is provably new;
other additions and removals check membership. A fold removes that view; posting replacements,
structural publications, writer switches, and generation changes invalidate the index's views.
Reaching the cache bound clears the retained views. Reuse lasts only between invalidations and
folds. An effective update appends a slot or folds in memory and replaces the base once. Failed
delta writes or folds mark the transaction rollback-only.
The thresholds and stored layout are owned by
[On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks).

`doMutation` (`hot/AbstractHOTIndexWriter.java#doMutation`):

1. check that the transaction is writable and the arguments are valid; REMOVE branches off (§4.6);
2. `descendToLeaf(root, key)`: descent over the pages as they are, recording the spine in arrays of
   `MAX_PATH_DEPTH = 64`. Nothing of the route enters the intent log here; the steps below hand over
   the pages they change (§4.9.2);
3. `dispatchInsert` (`#dispatchInsert`):
   1. `analyzeDescentInto` (`hot/HOTIncrementalInsert.java#analyzeDescentInto`): search the leaf
      (`HOTLeafPage#findEntry`, the only search an insert into this leaf makes); if the
      key exists or the leaf is empty, β = −1; otherwise β = max of the DB against the two neighbours
      at the insertion point; d* = the deepest spine node whose MSB < β;
   2. **merge or branch**: `merge = β < 0 || pathDepth == 0 || β > leastSignificantDiscBit(deepest spine node)`
      (`hot/AbstractHOTIndexWriter.java#dispatchInsert`, "final boolean merge"). **A merge still has to keep spine order.** The bound
      looks at the deepest spine node only, and a sibling leaf that holds keys on both sides of bits
      the block discriminates on for *other* children (a shape the Direction-1 sub-inserts of §4.5.4
      build on purpose) can own a range the routed leaf's new extreme would reach into: the key
      routes to one child by the block's bits and sorts inside another child's range. Merged in
      place, the two ranges interleave (I12) and the next structural insert through the block finds
      no well-formed frontier candidate at any level. So `mergeKeepsSpineOrder` asks, before the
      merge, the question every branch placement asks (`keyKeepsSpineOrder`, §4.5.4): a key the leaf
      already holds or that lies inside the leaf's range moves no extreme and costs two comparisons
      against the leaf's end entries; a key beyond one end walks the spine
      (`extremeKeepsSpineOrder`) and, where it would cross a neighbour, is placed by the
      complete-frontier splice at its lexicographic position instead, counted by
      `MERGE_SPINE_ORDER_DELEGATED`. Both questions are asked of the writer's serialization buffer
      over `[0, keyLen)`, and the walk compares each neighbour's facing extreme on the leaf that
      holds it (`compareSubtreeExtreme` and its validated optimistic read, §4.9.2) rather than
      materializing that key, so the guard materializes no key arrays for an ordinary merge; only a
      declined merge materializes the exact key the frontier needs. Leaf-update allocation remains
      dependent on prefix and value handling (§3.2.2). The seeded structural property test
      (`HOTStructuralPropertyTest`) built the shape on a projection store with 770 ordinary writes;
      `HOTOrderingGuardTest` pins it with three leaves and one node;
   3. structural changes are validated after publication (§4.8);
4. after `CONSOLIDATION_INTERVAL = 4096` inserts, attempt consolidation when the insert published a
   structural splice or the TIL owns its routed leaf; otherwise defer the attempt without resetting
   the counter. A test may shorten the cadence through the package-private
   `setConsolidationIntervalForTesting`. Consolidate the direct parent of the route: merge
   adjacent leaf pairs under a BiNode up to `CONSOLIDATION_TARGET = 384` entries, never leaves with
   side references (`hot/AbstractHOTIndexWriter.java#CONSOLIDATION_INTERVAL`, `#CONSOLIDATION_TARGET`, `#doMutation`, `#consolidateLeafParent`;
   `hot/HOTIncrementalInsert.java#consolidateNodeLeaves`).

#### 4.5.2 Merge path

`mergeIntoLeaf` (`hot/AbstractHOTIndexWriter.java#mergeIntoLeaf`):

1. A referenced CAS/VALIDTIME base is resolved and merged through `mergeIntoReferencedChunk`,
   retaining its marker and replacing its immutable side payload. Other postings use
   `leaf.mergeWithNodeRefsAt(position, …)`; opaque-slot indexes use `putOrReplaceAt`. The position is
   the one `analyzeDescentInto` (§4.5.1) found; the leaf is not searched again. If the entry fits,
   done — no structural change, no validation. On a leaf the intent log does not own,
   `mergeIntoStoredLeaf` first decides on the stored page whether the entry changes it
   (`postingUnion`, `valueEquals`); if not, the operation ends without a copy. The packed single-bit
   fast path decides without writing a merged value; the copy writes it at the same position,
   because it has the entries of the stored leaf. The fallback computes a replacement once, and
   the copy takes that result. The copy enters the log only once it holds the entry.
2. The leaf repacks itself (`compact()`) before it refuses an entry, so a refusal is final. A copy
   that cannot take the entry is dropped and the reference's fragment chain put back.
   Replacing a value repacks the leaf without the old value, in one pass, so old and new need not
   fit the page together (`hot/page/HOTLeafPage.java#updateValue`, `#compactAndReplaceValueRange`).
3. A value which does not fit a page of its own → `SirixIOException("single value exceeds page
   capacity")` ([FMT-309](../spec/FMT-disk-format.md#fmt-309--a-hot-index-takes-every-value-a-leaf-page-can-hold)).
   A leaf with one entry splits when `K` is a second key.
4. `splitLeafPage(leaf ∪ {K})` (§2.7; the source leaf is not mutated; side references move to the half
   that owns them). When `K` alone parts from a stored leaf, that leaf keeps its page beside a new
   leaf for `K` (`splitOffNewKey`).
5. **β already a discriminative bit of the parent** (`handleOffPathOverflow`): replace the leaf slot
   by the left half and add the right half at `partial | βbit`. A full parent goes through
   `splitIndirectWithSlotReplaceAndInsertion` and integrates the split one level up
   (`handleOffPathOverflowFullN`), but only once the cascade pre-check of step 7 has passed for it,
   before the handler builds anything. Only where that fold is placement-safe (§4.5.3): on a
   partial-key collision or a sibling between the two partials it declines before building anything
   and leaves the halves to step 6.
6. Otherwise — a parent taller than the BiNode, any β ∉ D(parent), or a fold step 5 declined →
   `integrate(spine, BiNode, depth)`; register the fresh subtree; retire the replaced leaf. Where
   `integrate` would fold into the parent's block rather than nest the halves under a node of their
   own (`integrateWouldFoldIntoParent`: the parent is not taller than the BiNode), the cascade is
   pre-checked first with `canIntegrateBiNodeCleanly` (§4.5.3) and a decline joins step 7. The first
   level of that walk is the parent itself, so a fold step 5 declined is refused there again, by the
   same predicate and before `integrate` can reach it; the handler takes no routing decision of its
   own. Fold and nesting alike first need a β which the parent admits (`leafSplitKeepsTrieCondition`,
   §4.5.3 "Trie condition of a leaf split"); a decline joins step 7.
7. A split bit the parent does not admit, or a cascade the pre-check refuses — at the parent, or at
   any full level above it, from either entry
   → the two halves are retired and the overflow is discharged through the complete-frontier splice
   at the parent's own depth (`spliceOverflowThroughFrontier`), counted at the entry that refused it
   by `MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM` or `MERGE_OVERFLOW_ROUTED_FROM_FULL_PARENT`. The
   frontier splits the parent's subtree immediately before `K` and gives `K` a fresh one-entry leaf,
   which relieves the overflow without folding anything into the parent's block. A byte overflow on a
   key the leaf already holds passes that leaf the value `splitLeafPage` computed — the posting
   union, or for an opaque slot the new bytes — and the split drops the stale entry from the boundary
   leaf (§4.5.4 case 9).

   **Side references follow their owners, including a dropped projection entry.**
   `rehomeSplitLeafSideReferences` routes projection references by stored slot key and posting
   references by their marker. A reference whose owner is the projection entry the split just
   dropped is handed back (`StructuralKeySplit.droppedOwnerSideReferences`, carried unchanged
   through the indirect levels of the split), and `trySpliceCompleteFrontier` attaches it to the
   one-entry leaf it builds for `K`, counted by `FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES`.
   A reference whose owner is in neither half and is not the dropped entry still fails closed
   before publication; `spliceOverflowThroughFrontier` marks the transaction rollback-only, so a
   side page is never silently orphaned.

   A projection blob reaches the carry when its referenced payload is replaced by an inline one:
   `putBlobPayload` rewrites the owner marker with the inline value first and releases the side
   page afterwards, so at the moment the larger value overflows the leaf the dropped entry still
   owns the page. The owner's next step, `removeSegmentPage`, then finds the reference on `K`'s
   leaf and releases it. Before the carry, the split threw and the load stopped with nothing wrong
   written. `HOTFrontierSideReferenceCarryTest` constructs this route and fails without the carry.

   CAS and VALIDTIME leaves also carry referenced posting pages. Referenced posting merges update
   the marker in place, and a fold that replaces it with an inline value removes its old side
   reference before any reinsertion. `ReferencedPostingTest` covers boundary ownership,
   missing-owner refusal, and collision renaming during frontier reattachment.

#### 4.5.3 `integrate`: propagating a BiNode

`hot/HOTIncrementalInsert.java#integrate`:

| Situation | Action |
|---|---|
| depth 0 | materialize the BiNode as a 2-child root: **the tree grows one level** |
| `parent.height > biNode.height` | materialize a 2-child intermediate node in the old slot; parent untouched |
| parent has < 32 children, β ∉ D | `addEntry`: add β to D and re-encode partial keys (rejects β ∈ D, `hot/HOTIncrementalInsert.java#addEntry`) |
| parent has < 32 children, β ∈ D | `hot/HOTIncrementalInsert.java#mergeBiNodeAtExistingDiscBit` |
| parent full, β ∈ D | `splitIndirectWithSlotReplaceAndInsertion` |
| parent full, β ∉ D | check the trie condition (throws otherwise, `hot/HOTIncrementalInsert.java#integrate`, "trie condition violated"; for a leaf split the writer asks first, see below); `splitIndirect` on the parent's MSB (halves recompressed; a 1:31 lone child is pulled up bare, `hot/HOTIncrementalInsert.java#splitIndirect`); fold into the half; recurse one level up |

After its one publication `integrateAt` compares the height of the new page with that of the page it
replaces and carries a difference up the route
(`hot/AbstractHOTIndexWriter.java#refreshHeightsAboveTouched`, FMT-306). The heights differ only when
a half of the split leaf is a subtree.

**Trie condition of a leaf split.** Binna's `integrateBiNodeIntoTree` asserts that the split bit β is
less significant than the parent's MSB. The published leaves hold one key, so β is the first bit at which that
key and `K` differ, and the insert depth was chosen below every node whose MSB comes later. A leaf
page holds up to 512 keys and splits at the MSDB of all of them. That bit can be *more* significant
than the parent's MSB: a Direction-1 sub-insert puts a key into a leaf whose column at β is zero or
does not exist, and a zero column claims nothing. The leaf then *straddles* β, every invariant
accepts it, and the question comes up only when it overflows. `leafSplitKeepsTrieCondition`
(`hot/AbstractHOTIndexWriter.java`) answers it before anything is published, for the merge path and
the strand discharge:

- β less significant than the parent's MSB: allowed. This is the case of the published algorithm. The
  bit then follows the MSB of the node above too, so for a parent that takes β in, that node alone is
  asked.
- β more significant, and the parent has only leaves, has room, and is the root or stands below a node
  whose MSB is more significant than β: allowed. The parent takes β in as its new MSB (`addEntry`), if
  the halves keep the order of the children (`canIntegrateBiNodeCleanly`)
  (`HOTStoredNodeSpliceTest`, `CUTS_THE_LAST_LEAF_OF_THE_NODE_BELOW`).
- β more significant otherwise: declined. A full parent would split at its old MSB, and below a taller
  parent the halves would get a node of their own whose bit comes before the parent's. The node above
  is asked because the new MSB has to follow its bit too
  (`HOTStoredNodeSpliceTest.aSplitAtABitAboveBothStoredNodesCutsThem`).
- β equal: no valid trie has it. A key with a one at the parent's MSB matches the first child on its
  one-side, so no child on its zero-side holds one (I6).

The branch path needs no such question: its β is a mismatch bit and its insert depth follows from it,
as in the published algorithm. A decline hands the overflow to the complete-frontier splice, which
splits the smallest complete frontier around `K` and copies one leaf.

A sub-insert has a route which starts below a node and does not show it. The node is therefore asked
before the sub-insert starts (`subInsertKeepsTrieCondition`, §4.5.4).

*Reachability.* Ordinary inserts with values of 8 to 32 KB, where a leaf overflows with four keys, reach
the nested case in 17 to 19 puts and the sub-insert below a node in 12 (`HOTLargeValueInsertTest`). The
straddling leaf starts as the *first* child of its node: `K` with a 0 at β sorts before every key with
a 1 at β, so a sub-insert that keeps the order puts it there. A later insert can put a new first child
in front of it, so it can also stand in the middle; 11 puts of 32,000 bytes build that:
`33c7 39c1 3bc7 39c3 39c5 33d7 3b47 3185 3981 3945 3145` leaves `{3185, 33c7}`, which spans bit 6, as
the second child of a node on bits 8 and 11. The fold into a full parent throws only for a *last*
child, because `freshBitLandsBesideSlot` declines the others. Ordinary operations build that too: the
complete-frontier splice cuts a node at any child, and a cut right behind the straddling leaf makes it
the last one. Later inserts put children in front of it until the node is full.
`HOTStraddlingLastChildTest` has a sequence of 72 puts, deletes and commits which ends with a node of
32 children below the root, on bits 16 to 21, whose last child `{169987, 169fc7}` spans bit 13. The
last put has an empty value. It needs six values of 65,532 bytes at the start, which the writer
refused before; with values it took, a search did not reach the shape.

**The partial of the β = 1 half.** A split at β keeps the slot's partial for the β = 0 half. The β = 1
half gets the slot's bits above β, a one at β and zeros below it (`HOTIncrementalInsert.upperHalfPartial`,
and `addEntry` for a β the node takes in). In a published HOT the slot has no one-bit below β: the keys
of a subtree agree in every bit above its own BiNode. A leaf page can span a bit more significant than
the branch which parts it from its neighbour in front. Example: `{7c8a04}` has the partial 1111000 on bits
1, 3–7 and 9, and `{7ceada, 7dcb82, 7ddac0, 7fcac6}` has 1111001, although its keys differ at bit 6. The
split at bit 6 puts the BiNode of bit 6 above the BiNode of bit 9, which stays with the lower half. `{7fcac6}`
is 1111100. With `partial | βbit` it kept the one of bit 9, a branch it no longer has. No key of the index
is misrouted by that, but a later one is: `7eee9a` parts from `7fcac6` at bit 7, gets the partial 1111100,
matches 1111101 as well, and the insert was refused.

**A key in front of the β = 1 half.** Without the one-bits below β the half no longer differs from the
children in front which share the slot's bits above β. A key there with a one at β matches the half, which
comes later, and is looked up in it (I6). The keys of a subtree agree above β in a published HOT, so all of
them have a zero there. A leaf page in front can hold keys which differ at a bit above β. Example: a node
has {2200, 2a00} at bit 6 behind {0800, 2000}. The split at bit 4 gives {2a00} the partial 10 on bits 4 and
6, and 0800 has a one at bit 4 and a zero at bit 6. `keysInFrontHaveZeroAt` (`hot/AbstractHOTIndexWriter.java`)
asks for this before every fold, for β ∈ D and β ∉ D and at each level of the cascade: the first and the last
key in front have to agree down to β and have a zero there. It reads no key when the slot has no one-bit
below β. A decline goes to the complete-frontier splice, which gives the split leaf a node of its own
(`HOTKeyInFrontOfUpperHalfTest`). Error case: an empty leaf below a node is structural corruption (§4.3.1). It
has no key to ask, so nothing is folded beside it, and an insert which needs its first key is refused.

**A one-bit names a branch.** In general a child's partial has a one at a bit only if a child in front of
it, equal to it in all more significant columns, has a zero there. I4 is the case of the first child. The
cut of the complete-frontier splice (`dropCutAwayBranches`) keeps the rule in the same way (§4.5.4 case 9).

**Placement of a β ∈ D fold.** The two halves are one key
range, so the position of the β = 1 half has to be the slot's immediate neighbour. It is not when a sibling's partial
lies strictly between the slot's and `partial | βbit` — a sibling told apart from the slot by a bit *less* significant than β,
for which β is an off-path zero column that says nothing about its keys. The β = 1 half would land
past that sibling, whose keys all sort above the slot's range: the children are no longer ordered by
first key (I8), and the sibling's keys that carry β now subset-match the inserted partial at a higher
slot and are routed away from their leaf. With no partial in between, no existing key's match
changes: the children in front with the slot's bits above β hold no key with a one at β (see above), a key
of any other child in front with a one at β and these bits would match the first child which has them, and a
later slot still wins by index. `canMergeBiNodeAtExistingDiscBit`
(`hot/HOTIncrementalInsert.java#canMergeBiNodeAtExistingDiscBit`) therefore reports three un-mergeable corners — the
straddle orientation, the C2 collision, and this placement (`hot/HOTIncrementalInsert.java#landsBesideSlot`, counted
by `EXISTING_BIT_FOLD_NOT_ADJACENT`) — and both fold primitives throw `IllegalArgumentException` on
the last two if called regardless. The merge path asks the predicate before it folds (§4.5.2 step 5);
the branch path asks it through `canIntegrateBiNodeCleanly`
(`hot/AbstractHOTIndexWriter.java#canIntegrateBiNodeCleanly`), whose `false` hands the insert to the complete-frontier
splice (§4.5.4 case 9).

**Placement of a β ∉ D fold.** `addEntry` puts the β = 1 half, with zeros below β, right after the slot and gives every
other child a zero in the new column, so the half sorts before the next sibling only if that sibling
already parts from the slot at a column more significant than β's. A leaf whose keys span β next to
a sibling the block tells apart from it only by a bit *below* β — the straddle a Direction-1
sub-insert leaves behind, seen from the sibling's side — breaks that: the β = 1 half's partial lands
past the sibling's (I7), and the sibling's zero in the new column claims β = 0 against its keys.
`freshBitLandsBesideSlot` (`hot/HOTIncrementalInsert.java`, counted by `FRESH_BIT_FOLD_NOT_ADJACENT`)
is asked by `canIntegrateBiNodeCleanly` at every level whose β is fresh — the leaf's parent for the
strand discharge and the merge-path overflow, and each full level above for the cascade, where β is
the split node's MSB — and a `false` hands the insert to the complete-frontier splice, which
re-encodes the block canonically. The seeded structural property test built the shape on a CAS index
in 221 ordinary writes, through the strand discharge; `HOTOrderingGuardTest` pins it with a full
leaf of 512 keys spanning bit 20 beside a one-key leaf told apart by bit 29.

**Splitting a full node.** `compressHalf` keeps for each half only the bits that still vary within
it, so a half's MSB can be far less significant than the node's. The node's children satisfied I11
against the node; against the half they need not — where two siblings are told apart by a bit *less*
significant than one of them branches on internally, a shape the writer's own handlers build and every
invariant accepts until the split changes who the parent is. If published, such a half routes and
scans correctly, but the structural guards reject it, so the next insert routed through it fails.
Only the half `K` joins lies on `K`'s route; the post-publication path guard cannot see the other
half, which needs scope validation within its budget. `splitKeepsTrieCondition`
(`hot/AbstractHOTIndexWriter.java`, from
`HOTIncrementalInsert.mostSignificantLiveBit`) asks the question before a split is built: the
full-node decomposition of §4.5.4 case 2 (`branchFullNodeAtExistingBit`) declines on it (counted by
`FULL_NODE_SPLIT_BREAKS_TRIE_CONDITION`), and so does `canIntegrateBiNodeCleanly` for every full
level the cascade above `d*` would split. Both hand the insert to the complete-frontier splice, which
never splits the node. The other branch-path decomposition of a full node, `branchSplitFullNode`,
checks the constructed halves before publication; its candidate handling is specified in §4.5.4
case 4. At both sites, `splitHalvesKeepKeyApart` separately proves `K` on its own side of the
boundary between the halves (§4.5.4 cases 2 and 4).
`HOTOrderingGuardTest.fullNodeWithStraddlingChildDeclinesSplitBeforePublication` pins the
full-node refusal independently of the correction stream, whose committed geometry changes
under §2.6 normalization.

**The measurement is taken before the insert, and one arm re-splits after it.** The
`splitKeepsTrieCondition` pre-checks read the node's children as they are when the handler starts.
Case 2's C2 arm then changes them: on a combination collision `foldIntoSplitHalf` (the fold step of
`branchFullNodeAtExistingBit`) hands off to `directionOneIntoSplitHalf`, which runs a full
sub-insert of `K` into the affected child (`subInsertAt`) and only afterwards re-splits the *same*
node (`splitIndirect(originalNode)`) and integrates that refreshed BiNode. **That re-split is not
re-checked.** The half's partials are untouched, so its live MSB is the same bit; what can change is
the affected child `C`. `K` reaches `C` through the half's mask, so `K` matches `C`'s partial in the
half-MSB column — but `C`'s own keys may still vary on that bit, because it is off-path for `C`,
which is the straddle premise this whole section exists for. When `msdb(K, some key of C)` is the
half's own MSB, the sub-insert's `integrate` gives `C` a fresh BiNode root on exactly that bit, and
the refreshed half is published above a child whose MSB is no longer strictly less significant than
its own: I11 broken.

Re-taking the measurement there is not a matter of adding a call, which is why the remedy had to go
in front of the sub-insert rather than after the re-split: by the time the node's children are
current again (`ensureNodeChildrenLoaded`) the sub-insert has published and `K` lives inside the
child subtree, so declining to the complete frontier at that point would place `K` twice.

What it did before the guard: `K` is inside the refreshed child, so the violation sat on `K`'s own
route and `validatePublishedStructuralPath` raised `IllegalStateException("HOT published structural …
is malformed")` immediately after publication. The transaction was marked rollback-only, the load
stopped, and nothing wrong was committed — a fail-closed ending, not a silent wrong answer.

**The arm now declines before the sub-insert**, so the stale measurement can no longer let such a
half out: `subInsertKeepsHalfTrieCondition` refuses when `K` and the affected child's extremes span a
bit at or above the half's MSB, unless the child is a leaf certain to store `K` in place, and the
generic leaf pair or the complete frontier places `K` instead, counted by
`DIRECTION_ONE_SPLIT_ABOVE_HALF`. §4.5.4 specifies the predicate and the one exception.
`HOTOrderingGuardTest` pins both overflows that reach the decline, by count and by bytes, and each
publishes a malformed path without it.

Evidence, for exactly what it covers: the decline is exercised only from an assembled state.
`HOTValidTimeCorrectionStreamTest` does not establish reachability of this shape; historical
handler counts predate commit normalization. A bounded pre-normalization search with the
property generator — 36 seeded heavy streams of 8,000 work units each over PATH, CAS and NAME, plus
longer 25,000-unit ones — produced no put stream that reaches it either, so **reachability from an
ordinary stream remains unproven**: it is a shape derived from the code, refused because the decline
is cheap and the complete frontier places the key correctly either way. The window the next paragraph describes — a β ∈ D cascade whose split bit is
the node's *own* MSB — is a different shape, and that one is still unguarded.

The predicate reads the node's existing children, and a β ∈ D cascade splits a node the insertion has
already widened. Where β is *below* the node's MSB the two are the same question: the inserted child
joins the half its own slot is in, where it can only add the β column, and it branches below β by
construction. Where β *is* the node's MSB they are not: the slot stays on the 0-side while the
straddle partial joins the 1-side, whose constant columns it can make vary again — the half's own MSB
moves up, possibly past the inserted child's, which is only known to lie below β. Nothing in the
node's children decides that, and `canIntegrateBiNodeCleanly` does not decline the level: no test
reaches the shape (a counter placed on such a decline stayed at zero over the sirix-core index suites
and the 100,000-record stream), so a decline could not be shown to fire and was not shipped. If the
cascade ever builds such a half, it lies on `K`'s route when `K`'s leaf half joins it, and
`validatePublishedStructuralPath` refuses it at publication — fail-closed, the same ending §4.5.6
records for the Direction-1 window before its guard; when `K`'s half stays on the slot's side, the far half is off `K`'s route and
is seen only when the published scope fits the validation budget (§4.8).
`HOTSplitHalfTrieConditionTest` pins the primitive fact a future guard rests on. The
`IllegalArgumentException` both fold primitives raise (§4.5.3) remains the last line, not the
mechanism: no branch path reaches them uninvited.

**The merge path's capacity cascade is pre-checked at both entries.** `mergeIntoLeaf`'s integrate arm
and `handleOffPathOverflow` before it hands a full parent to `handleOffPathOverflowFullN` both ask
`canIntegrateBiNodeCleanly` before anything is allocated, and route a decline through the complete
frontier (§4.5.2 step 7), counted by `MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM` and
`MERGE_OVERFLOW_ROUTED_FROM_FULL_PARENT`. A fold the off-path handler declined for placement at L's
own parent is one of them: the integrate arm's walk asks the same placement predicate of that parent
as its first level, so the handler reports the decline and takes no routing decision of its own. The
two shapes the cascade used to reach unchecked are therefore refused before publication:

1. A full ancestor whose mask does *not* hold the cascaded split bit would take `splitIndirect` +
   `foldIntoHalf` — the same full-node decomposition the two branch arms refuse — and could publish an
   I11-breaking half off `K`'s route. The walk asks `splitKeepsTrieCondition` at every full level it
   would split, so the insert takes the frontier instead.
2. An ancestor whose mask *does* hold the cascaded split bit, where that bit's straddle partial is
   taken (C2) or would not land beside the slot, would reach `mergeBiNodeAtExistingDiscBit` or
   `splitIndirectWithSlotReplaceAndInsertion` and be refused with `IllegalArgumentException` in
   mid-cascade. The walk asks `canMergeBiNodeAtExistingDiscBit` at every such level, so that throw
   is now unreachable from the merge path.

The arm is asked only where `integrate` would fold rather than nest — the leaf has a parent and
`parent.height <= biNode.height()` (`integrateWouldFoldIntoParent`). A taller parent takes
`integrate`'s intermediate-node arm, which gives the halves a node of their own, touches no block
and cascades nowhere; routing that case away would replace a correct nesting with a frontier splice
for nothing. The one question such a nesting has to pass is whether the parent admits the bit (the
trie condition of a leaf split, above).

At the full-parent entry one call answers for the whole handler. Its first level is N itself — N is
full, so the walk decides the trie condition for both halves of the split the handler is about to
build with `splitIndirectWithSlotReplaceAndInsertion`, and the levels above N are the cascade its
integrate would run. Measuring N without `comboPartial` is conservative for a half's *existing*
children: one more partial can only make columns live, which can only move the half's own MSB to a
more significant bit, which only relaxes what those children must satisfy. It is not for a half that
is a lone child before the insertion and a pair after it, nor for the inserted child itself — and
both arise exactly when β is N's own MSB, the shape left unguarded above.

Exactness, as defence in depth. Every failure of the merge path's split arm — before, inside or
after `integrate`, at either entry to the integration — is marked rollback-only, published or not,
as it always was: K's document node is already written while its index entry is not, and a
transaction that commits from there holds a document with no posting. The routing added above takes
no exception to that. A split the handler could not construct, an overflow handed to the
complete-frontier splice and a fault while the halves are retired all end at the same marking.

A failure inside `integrate`, before it re-points its single spine reference, is covered by that same
marking as **defence in depth for a case believed unreachable, not a case known to occur**. The two
pre-checks above are what make it unreachable, and no test exercises it because none can be
constructed while they hold. Nothing here was observed; it is the cost of not having to re-derive the
argument the next time this path is touched.

Evidence, stated for exactly what it covers. `HOTValidTimeCorrectionStreamTest` replays the
100,000-record valid-time correction stream — 25 publications, 1,080,574 index-writer operations
(821,610 registrations and 258,964 retractions) — and never starts a merge-path capacity cascade at
all, so it exercises neither entry. Both are covered by constructed scenarios instead:
`HOTDeclinedOverflowFrontierRouteTest` drives the integrate arm and the full-parent handler through
the public writer, each scenario pinning the counter of the entry it claims, and each fails without
its own pre-check with the `IllegalArgumentException` of shape 2 and passes with it. The trie-condition
(I11) reason at a full level of the merge cascade is exercised by
`HOTFrontierSideReferenceCarryTest`: its assembled projection trie has a full parent under a full
grandparent whose recompressed upper half would branch on the child's own MSB. The merge overflow
reaches that refusal through the public writer, pins `MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM`, and
then checks the dropped owner's reference on `K`'s fresh leaf (§4.5.2 step 7). This is constructed
state coverage, not evidence of an ordinary put stream reaching the shape.

Each `integrate` publishes with exactly one `setPage` (`hot/HOTIncrementalInsert.java#integrate`, its three `setPage` sites). Node
"upgrades" from span to multi node are implicit: the layout is chosen from the discriminative-bit
span when a node is assembled (`hot/HOTBulkBuilder.java#assembleRoutableIndirect`).

#### 4.5.4 Branch path

`branchAboveLeaf` → `tryBranchIncremental` (`hot/AbstractHOTIndexWriter.java#tryBranchIncremental`) handles β at
or above a spine node (d*).

**Spine order is proved before any case runs.** Every case places `K` inside the subtree the
sparse-partial descent chose — as a new child of d*, under a BiNode in d*'s slot, or deeper — and
each one proves only the node *it* rebuilds well-formed (`nodeStructurallyMalformed`). The ancestors
see that subtree solely through its extremes, and subset routing does not imply lexicographic
position: a zero column of a sparse partial claims nothing, so a sibling's key range can lie between
the subtree's keys and `K`. Where `K` would become the subtree's new minimum or maximum *and* sort
outside the neighbour boundary at any level the extreme change reaches, no local rebuild can publish
an ordered trie (I8/I12) — it is the shape the impossibility analysis says no narrow primitive
fixes. So `keyKeepsSpineOrder` asks the question at entry, before any candidate is built, and a
`false` hands the insert to the complete-frontier splice (case 9). Every branch-placement delegation
for this reason counts `BRANCH_SPINE_ORDER_DELEGATED`; the pair and strand sites below decline
through their handlers' own uncounted paths. Cases that place `K` *deeper* than d*'s own slot ask
again at that depth: case 1's and case 5's Direction-1 sub-insert, case 5's boundary-child
decomposition and case 7's boundary-node join. Case 6 asks the dual form for the slot its pair keeps
(`pairKeepsSpineOrder`), the strand discharge asks it for the leaf slot a BiNode takes over
(`strandDischargeSplitIntegrate`, where both of its entry points pass), and
`isSplitHalfDirectionOneSafe` asks it for a sub-insert into a freshly compressed split half, which
is not on the spine at all. All of them share one walk (`extremeKeepsSpineOrder`), which stops at
the first level whose slot has a neighbour on the side the extreme moves.

**A sub-insert must not give its child a root bit the node above does not admit.** The sub-insert
works on a route which starts at the child, so it cannot see that a leaf it splits has keys on both
sides of a bit at or above the node's MSB. `subInsertKeepsTrieCondition` asks before it starts, from
the MSDB of `K` with the child's extremes, and a decline goes to the complete frontier. It is asked in
cases 1 and 5 and for a split half in case 2; case 1 did not ask before FMT-309. In case 5 only a leaf
that takes `K` in place passes: β ∈ D(child) with an insert depth above the child means that β is the
child's own MSB, and `K` parts from the entry there.

**A split-half sub-insert, in detail.** Case 2's C2 arm
measures the split halves before the sub-insert and re-splits the original node afterwards, so the
half's MSB is the same both times while the affected child is not: the sub-insert splits whichever
leaf `K` lands in at that union's MSDB, and a leaf whose keys span a bit at or above the half's MSB
(a straddle its zero column in the half says nothing about) comes back as a node on that bit, which
the refreshed half then contradicts (I11) — on `K`'s own route, after `K` is already placed, where
the published-route validation can only fail the insert. That MSDB is never more significant than
the MSDB of `K` with the child's own extremes, so `subInsertKeepsHalfTrieCondition` declines the arm
when that MSDB is at or above the half's MSB, counted by `DIRECTION_ONE_SPLIT_ABOVE_HALF`, and the
generic leaf pair or the complete frontier places `K`.

The one exception is a child leaf that is **certain** to store `K` in place, which introduces no bit
at all. Certainty needs three things, and `leafTakesKeyInPlace` asks for all three: a free slot, free
bytes for the entry (the two length fields plus the key's suffix and the value), and a common prefix that `K` keeps. The third is not a formality: a leaf stores
suffixes under one byte-granular common prefix (§3.2.2), so a key that shortens it rewrites every
resident entry with the reclaimed bytes, needs `entryCount` times those bytes *on top of* the entry,
and — when the grown residents no longer fit the 64 KiB frame — is refused by the leaf
(`PREFIX_SHRINK_REFUSED_FOR_CAPACITY`) and splits it after all, at exactly the bit this guard is
about. No per-entry estimate can see that, and the shape is not exotic: the guard is only consulted
when `K` parts from the leaf's range at a high bit, which is precisely when that bit tends to fall
inside the leaf's prefix. The free bytes count from the full 64 KiB page. A stored leaf is in memory of
its exact size and gets a full page when it is written to, so its memory has no room, however small the
leaf is (`HOTStraddlingLastChildTest.theLeafTakesAKeyInPlace`). In an index that limits
its leaves (FMT-237, FMT-604) the free bytes count from the limit, because the insert splits the leaf there. A leaf with a packed body (its ordinary
size is not known before it is expanded) is not certain to have room.

`HOTOrderingGuardTest` pins both overflows from an assembled state — a full root over bits 1–7 of
the first key byte, whose child at partial 0x08 either is a full leaf of 0x08… and 0x2a… keys met by
a key 0x28… that parts from its successor at bit 6, or holds 500 of 512 slots of 0x2a00… keys with
124-byte values met by a key 0x0a… that breaks its two-byte prefix. Each fails without the decline,
with the Direction-1 handler publishing a malformed path. **These are constructed states, not
constructed streams.** A bounded search with the property generator — 36 seeded heavy streams of
8,000 work units each over PATH, CAS and NAME, plus longer 25,000-unit ones, which reached tries of
height 6 and took the Direction-1 arm dozens of times per stream — produced no put stream that
reaches the shape, so reachability from ordinary writes is unproven. The guard is kept because it is
a cheap decline to the complete frontier, which places `K` correctly either way.

Cases, in order:

1. β ∈ D(d*), d* not full: new leaf {K}, `addChildAtCombination(d*, subtreePrefix | βbit)`. Whether the
   partial is taken is read from the partials of d* before anything is made for `K`; on a
   partial-key collision try, in order, `subInsertAt` into the affected child if it keeps I8, the
   spine's order at the child's depth and the trie condition (a decline of the last goes straight to case 9;
   `#tryBranchIncremental` ("C2 -- comboPartial coincides")), a leaf-pair splice, an opposite-frontier wrap;
   strand and malformation guards before publishing (`#branchAddStrandsExisting` and `#nodeStructurallyMalformed`, called from `#tryBranchIncremental` ("h:combo-site1")).
2. β ∈ D(d*), d* full: `branchFullNodeAtExistingBit` → `foldIntoSplitHalf` → `publishFoldedSplit`.
   Declines before anything is allocated when the cascade above d* would not integrate cleanly
   (`canIntegrateBiNodeCleanly`), when either half of the split would break the trie condition, or
   when `K` would not stay on its own side of the boundary the two halves become
   (`splitHalvesKeepKeyApart`, §4.5.3). Its MSB split hands K's half back either compressed or, on a
   1:31 split, bare — as d*'s *own* child reference. A bare *leaf* child is no compound frontier and
   declines to the complete frontier; a bare *indirect* child is folded into, but only when it has
   room (`getNumChildren() < MAX_NODE_ENTRIES`; a compressed half always has room, a lone child was
   sized by its own inserts and may be at capacity), otherwise the fold is declined and counted by
   `FULL_EXISTING_BIT_LONE_HALF_FULL`. A C2 collision adds no child and needs no room: on one,
   `foldIntoSplitHalf` continues into `directionOneIntoSplitHalf`, which sub-inserts `K` into the
   affected child and re-splits the node — a second decomposition the trie-condition guard is *not*
   re-asked about, because by then the sub-insert has published and declining would place `K` twice,
   so `subInsertKeepsHalfTrieCondition` asks its own question *before* the sub-insert and declines
   the arm instead (`DIRECTION_ONE_SPLIT_ABOVE_HALF`, specified above and in §4.5.3). Every fold publishes the folded page
   under a **fresh** `PageReference`, around which the split's BiNode is rebuilt before `integrate`,
   never by re-pointing the half's reference. That is load-bearing for a bare half: its reference is
   d*'s own and already names the unfolded child in the transaction log, where `registerFreshPage`
   stops, so a page merely swizzled onto it is seen by a reader following the swizzle but never
   logged — the writer and the commit keep the unfolded child and K is lost with the trie
   well-formed. Folds into a lone indirect half are counted by `FULL_EXISTING_BIT_LONE_HALF_FOLD`.
3. β ∉ D, d* full, all children affected: wrap the node and the new leaf under a BiNode and integrate
   (`#tryBranchIncremental` ("The affected subtree is the whole node")).
4. β ∉ D, d* full, some children affected: `branchSplitFullNode` — `splitIndirectWithEntry`
   partitions the node at its MSB and folds `K`'s new leaf into the affected half. After the cascade
   and inter-half boundary pre-checks, both unpublished halves are checked with
   `freshStructuralPagesMalformed` before `integrate`. Sparse partials order subtree paths, not all
   keys in retained multi-entry leaves: `K` can overlap a leaf's range inside its half (I8/I12), and
   compression can violate I11 against an indirect child. The bounded checker validates fresh
   structural pages, trusting unchanged durable and transaction-log children. If either half is
   malformed, the writer closes the speculative key leaf, increments `BRANCH_COMPLETE_FRONTIER`
   and returns false to use case 9 before publishing either half. The affected
   children go on the other side of β than `K`. As in cases 3, 7 and 8, the writer then asks whether
   one of them has a key on `K`'s side of β (`affectedKeysPartFromKeyAt`): such a key would route to
   `K`'s leaf without being in it (I6). In a published HOT no child has one, since β is the mismatch
   bit of `K` with a single key and the affected children agree with that key up to it; a leaf page
   can have keys on both sides of a bit no node above it names. The two outer keys of the affected
   children decide it for all keys between them. If one of the two does not part from `K` at β, the
   insert goes to case 9, counted by `STRAND_COMPLETE_FRONTIER`. Valid candidates integrate as
   before; the rollback-only post-publication guard (§4.8) remains in force.
5. one affected entry that is a boundary child with β ∈ D(child): cases 1-2 one level down (`#tryBranchIncremental` ("beta already a disc bit of the boundary child")).
6. one affected entry that is a leaf (leaf pair): canonical-cut guard, then — the pair keeps the
   leaf's slot, whose range becomes `[min(leaf, K), max(leaf, K)]` — the spine-order guard for the
   side `K` moves (`pairKeepsSpineOrder`), then split the union at its MSDB and integrate
   (`#tryBranchIncremental` ("Canonical-cut guard"), `#strandDischargeSplitIntegrate`). A cut that is not canonical goes to the strand discharge, which
   asks the same question for the same slot.
7. one affected boundary node not full: `addEntryWithInsertInfo` (new partition root); full: wrap and
   integrate (`#tryBranchIncremental` ("the single affected entry is a boundary node")).
8. several affected entries: fold the new leaf into d* (`#tryBranchIncremental` ("K's leaf is folded into d*'s block")).
9. **any case that returns false**, and the cascade-refused merge-path overflow of §4.5.2 step 7 →
   `spliceCompleteFrontierIncrementally`: from d* upwards, find the minimal complete BiNode frontier
   that contains both the routed and the lexicographic slot; split only the boundary path (copying at
   most one leaf); build the canonical Patricia block over `<K`, `K`, `>K` (`joinOrderedAroundKey`):
   each level branches on the MSDB of its range, and a side that bit cuts through is split there in
   the same persistent way (`assignFrontierPaths`, counted by
   `FRONTIER_JOIN_STRADDLE_SPLIT`), so that every child is one-sided on the bits of its path — `K`'s
   sides are arbitrary key ranges, not complete `R(S)`-subtrees, and a child straddling a bit of the
   block has the keys on its other side routed to a neighbour. Without such a side this is a 1-2-bit
   mini-root. Preflight (the block routes each part's extremes to it, fresh pages not malformed, the
   routed descent contains the key, the splice can propagate); publish; propagate height changes up
   the spine without rewriting stored partial keys. If no level works:
   `IllegalStateException("could not construct an invariant-clean incremental frontier")` (`hot/AbstractHOTIndexWriter.java#spliceCompleteFrontierIncrementally`).
   What the boundary split may find of `K` is the caller's to state (`StructuralSplitKey`): a branch
   insert's key is absent and finding it is a defect; the bit boundary the block's own split uses
   may coincide with a stored key, which then opens the right half; and a merge-path overflow on a
   resident key drops that key's stale entry, always copying the boundary leaf and retiring the
   source, so `K`'s fresh leaf is its only home. Not finding an entry the caller says is there fails
   closed rather than publishing the key twice.

   The front slice starts at the node's first child and is a complete part of its Patricia trie. The
   rear slice is not: Binna cuts a node only at its MSB, where both sides are complete, while this
   split cuts at any child. A branch above the first retained child whose zero-side lies in front of
   the cut is gone, yet the children behind it still carry its 1. `dropCutAwayBranches`
   (`hot/HOTIncrementalInsert.java`) clears those bits: each child loses the 1s it shares with the
   first retained child above the bit at which the two part. The first partial becomes zero (I4),
   and order and routes stay, since every key below a cleared bit carries it. Left standing, the bits
   made every candidate malformed at every level, and the splice ended in its refusal above. This does
   not need large values: 519 path keys with one posting each reach it (`HOTSmallValueInsertTest`), and
   so did 69 of 100,000 random sequences of about 700 puts and deletes.

   Each level of that boundary split compresses the two slices of the node's children around the
   replaced child, and a compressed slice keeps only the columns which vary across the partials it
   retains — so, exactly as for a full-node split (§4.5.3), it can drop every column above a child's
   own MSB and land a less significant root bit over it (I11). `sliceKeepsTrieCondition` asks the
   question per slice: a slice that keeps the condition is compressed plainly, at its exact
   reference-only cost, and one that does not is rebuilt as a canonical block over the slice's own
   ordered children — the same `joinOrderedParts` the frontier join uses around `K`, so it may
   persistently split a child the block's bits cut through and copy one further boundary leaf per such
   child. Each rebuilt slice counts `FRONTIER_SPLIT_HALF_RECANONICALIZED`. Where no block exists over
   a slice at all — the fan-out is exhausted, a straddling part does not split, or the slice's stored
   children are not ordered, which is the invariant the guards above defend rather than a property of
   anything this split built — the split **declines**: every fresh page it made is retired, no half is
   published, and the candidate is rejected like any other, so `spliceCompleteFrontierIncrementally`
   goes on to the wider frontier at the same level and then the higher spine levels. Counted by
   `FRONTIER_SPLIT_HALF_DECLINED`; the decline itself never aborts the insert — only the splice's own
   refusal above does, once every level has declined.

#### 4.5.5 What happened to rebuilds and the straddle guard

- The `addEntry` straddle guard (`splitBitIsSafe`, `subtreeStraddles`, `HOTStraddleException`) no longer
  exists; β ∈ D cases are routed to `mergeBiNodeAtExistingDiscBit` and
  `splitIndirectWithSlotReplaceAndInsertion` (`hot/HOTIncrementalInsert.java#integrate`).
  `docs/HOT_STRADDLE_GUARD_REMOVAL_PLAN.md` is implemented.
- `docs/HOT_BETAISDISCBIT_REBUILD_ELIMINATION_PLAN.md` §4.1 is `branchFullNodeAtExistingBit`
  (`hot/AbstractHOTIndexWriter.java#branchFullNodeAtExistingBit`, citing the plan in its Javadoc), §4.2 is the boundary-child case
  (`#tryBranchIncremental` ("beta already a disc bit of the boundary child"), citing it in the same comment).
- `docs/HOT_REBUILD_FALLBACK_ELIMINATION_PLAN.md` is implemented and exceeded: `rebuildWholeIndex`,
  `rebuildSubtree` and `detectAndHeal` were removed in `09a20540c` (`git log -S`).
- Remaining `HOTBulkBuilder.build` calls on the mutation path are bounded: a split half that does not
  fit one leaf (`hot/HOTIncrementalInsert.java#buildHalf`); a two-leaf strand migration
  (`hot/AbstractHOTIndexWriter.java#tryTwoLeafMigration`); direct-leaf frontier canonicalization over ≤ 32 leaf
  children, refusing indirect children (`#tryCanonicalLeafFrontierSplice`).
- Dead remnants: `TransactionIntentLog.RELEASE_SITE_REBUILD_SUBTREE`, `REBUILD_EXISTING` and
  `LEAF_REBUILD_ROOT` have no callers (`cache/TransactionIntentLog.java#RELEASE_SITE_REBUILD_SUBTREE`, `#RELEASE_SITE_REBUILD_EXISTING`, `#RELEASE_SITE_LEAF_REBUILD_ROOT`); Javadoc still says
  "rebuilt canonically" (`hot/AbstractHOTIndexWriter.java#doIndex`) and "detectAndHeal's fixed point"
  (a code comment, not Javadoc, in `hot/HOTMalformedSubtreeDetector.java#firstRangeViolation`).

#### 4.5.6 Budgets and fail-closed behaviour

- Exact entry scans must fit `MAX_BOUNDED_REBUILD_*` = 32
  leaves, 63 pages, 16 384 entries, 8 192 side references, 8 MiB materialized; otherwise
  the scan does not run. The mandatory boolean helpers (`existingKeyRoutesToSlot`,
  `subtreeHasKeyWithBit`) throw `MutationTraversalRefusal` and make the transaction rollback-only.
- Optional incremental folds and whole-subtree wraps use `StrandVerdict`: endpoint proofs or a
  bounded scan can give an exact answer, but a source exceeding a size budget yields `UNDECIDABLE`.
  The caller discards its unpublished candidate and uses the complete structural frontier (§4.5.4
  case 9), counted by `STRAND_GUARD_BUDGET_DECLINED`, without poisoning the transaction or treating
  an uninspected suffix as "no match". Invalid, unresolvable, repeated, closed or malformed sources
  encountered by the preflight still refuse fail-closed. `HOTRebuildFootprintTest` covers the
  verdicts and refusal paths; `ProjectionSortedViewOversizedStrandGuardTest` exercises the oversized
  guard through a sorted-view slot stream and checks readability after commit.
- **The rollback-only rule, in one sentence: a transaction is poisoned where an index write may have
  been half done.** Every post-publication failure calls `markTransactionRollbackOnly`. On the merge
  path's split arm the marking is unconditional, and always was: `mergeIntoLeaf`,
  `handleOffPathOverflowFullN` and `spliceOverflowThroughFrontier` poison any failure they catch,
  before, inside or after `integrate`, because by then the key's document node is written while its
  index entry is not, so a caller that caught the failure and committed would hold a document with no
  posting. The routing added in §4.5.3 takes no exception to that: a split the handler could not
  construct, an overflow handed to the complete-frontier splice and a fault while the halves are
  retired are marked like any other failure of that arm. `HOTMergeOverflowPreIntegrateRollbackTest`
  pins the half of the rule a marking gated on reaching `integrate` would leave open: a fault
  injected at the writer's `mergeOverflowBeforeIntegrateTestHook` seam, with nothing published,
  still has to leave the transaction unable to commit until a rollback.

  A failure *inside* `integrate`, before it re-points its single spine reference, is covered by that
  same marking as **defence in depth for a case believed unreachable**, not a case known to occur.
  Both merge entries are pre-checked (§4.5.3), which is what makes it unreachable; no test exercises
  it, because none can be constructed while the pre-checks hold. A reader must not take it as
  evidence that something was observed.

  Whether the final `IllegalStateException` of the complete-frontier splice poisons the transaction on
  the branch path is unclear: `doMutation`'s insert arm has no catch that does it (§7).
- A leaf overflow whose integrate cascade would be refused at or *above* the leaf's immediate parent
  no longer fails: both merge entries to `integrate` ask `canIntegrateBiNodeCleanly` first and route a
  decline through the complete frontier (§4.5.3, §4.5.2 step 7), counted by
  `MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM` and `MERGE_OVERFLOW_ROUTED_FROM_FULL_PARENT`.
- A full-node decomposition on §4.5.4 case 2's C2 arm is still measured before the insert and
  re-split after it, and the re-split is still not re-checked (§4.5.3) — but the arm no longer
  accepts the shape that needed it. `subInsertKeepsHalfTrieCondition` declines before the sub-insert
  whenever `K` and the affected child's extremes span a bit at or above the half's MSB, unless the
  child is a leaf certain to store `K` in place by count, by free bytes and by keeping its common
  prefix (§4.5.4); the generic leaf pair or the complete frontier places `K` instead, counted by
  `DIRECTION_ONE_SPLIT_ABOVE_HALF`. `HOTOrderingGuardTest` pins both overflows that reach the
  decline, by count and by bytes, and each publishes a malformed path without it. Reachability from
  an ordinary stream remains unproven: the 100,000-record stream takes the arm four times without
  reaching the shape, and a bounded search with the property generator (36 seeded heavy streams of
  8,000 work units each over PATH, CAS and NAME, plus longer 25,000-unit ones) produced none either,
  so both regressions start from a constructed state.
- A cascade level whose split bit is the node's own MSB remains unguarded as described in §4.5.3;
  adding a guard belongs with the scenario that reaches it.
- Side-reference ownership, dropped projection-owner carry, and missing-owner refusal are
  specified in §4.5.2. `HOTFrontierSideReferenceCarryTest` constructs the replacing projection split
  and fails without the carry. Every entry to that route reaches the same split: the integrate arm's
  cascade pre-check and the full-parent handler both end in `spliceOverflowThroughFrontier`.
  CAS and VALIDTIME leaves can carry referenced posting pages, so the side-map invariant also
  applies to them.

#### 4.5.7 Complexity (derived from the code, not measured)

| Operation | Cost |
|---|---|
| merge without split | O(h) descent and deferred route copying (§4.9.2) + O(log 512) leaf search + the spine-order proof of §4.5.1: two comparisons against the leaf's end entries for a key inside its range, otherwise one upward walk that stops at the first level with a neighbour on the moving side and one descent to that neighbour's facing extreme leaf — every comparison in place, over the serialization buffer and the stored entry; the guard materializes no key arrays, while copy-on-write and leaf updates retain their page-, prefix- and value-dependent allocations (§3.2.2) |
| leaf split | O(entries) union materialization (one `Entry` object per key, `hot/HOTIncrementalInsert.java#splitLeafPage`) + O(h · 32) integration |
| branch cases | O(32) node re-encoding + guards O(children · h); exact scans ≤ 63 pages |
| merge after an overflow split | the same O(children · h) cascade pre-check as the branch arms, once per overflow; the merge fast path (no split) still pays the spine-order proof above, and a key that would extend its leaf past a spine neighbour enters the complete-frontier splice without any overflow (`MERGE_SPINE_ORDER_DELEGATED`, §4.5.1) |
| complete-frontier splice | O(h · 32) child tables + at most one leaf copy for `K`'s boundary and one per side the block's bits cut through (≤ 32 parts), plus one more per child a recanonicalized boundary slice has to split (§4.5.4 case 9) |
| consolidation | O(32) per attempt at the cadence and eligibility of §4.5.1, plus one O(h) route re-validation when it publishes a changed parent (§4.8) |

### 4.6 Delete

`HOTIndexWriter.remove` first uses the membership and delta/fold path of §4.5.1 for hot CAS/VALIDTIME
chunks. The direct path below resolves a referenced base before mutation; a nonempty replacement
updates both marker and side page, while an empty replacement tombstones the slot and removes the
side reference.

`removePostingBit` (`hot/AbstractHOTIndexWriter.java#removePostingBit`):

1. read-only guarded descent first; if the key or bit is absent return false **without copy-on-write**
   (`#removePostingBit`, `#preparePostingBitRemovalUnderGuard`);
2. compute the new chunk: plain payloads in place in scratch, a long list
   ([FMT-290](../spec/FMT-disk-format.md#fmt-290--long-posting-lists)) by recoding the block that holds the bit (`#preparePostingBitRemoval`);
3. copy-on-write descent; an empty chunk becomes a tombstone (`deleteAt`); otherwise update in place,
   or append a larger value, or tombstone and re-insert the payload (`#removePostingBit` ("final HOTLeafPage writableLeaf = navResult.leaf();"));
4. any failure makes the transaction rollback-only.

Deletes never remove keys physically and never merge underfull pages; the only merging is the
insert-driven consolidation of §4.5.1.

### 4.7 Bulk build

#### 4.7.1 `HOTBulkBuilder.build` (`hot/HOTBulkBuilder.java#build`)

1. **Input**: entries strictly ascending, no duplicates; checked, else `IllegalArgumentException`
   (`#build`, its validation loop).
2. **Phase 1**: build the binary Patricia trie R(S) by MSDB recursion over the sorted arrays
   (`#buildR`, `#msdb`, zero-padding bit semantics).
3. **Phase 2** `bulk(r)` (`#BulkContext.bulk`): if the group has ≤ 512 entries and
   `Σ(4 + keyLen + valueLen) ≤ 64 KiB`, emit a leaf (`#BulkContext.fitsLeafPage`, `#BulkContext.tryBuildLeaf`); a single entry that does not fit
   throws. Long posting lists ([FMT-290](../spec/FMT-disk-format.md#fmt-290--long-posting-lists)) count two bytes for
   each key and 59 more, up to the size of a bitmap, in a second sum with the same limit (`#BulkContext.longListsFitLeafPage`): a commit
   that changes one posting writes the whole leaf, so a leaf gets no more lists than with that many bytes; otherwise `buildIndirect`.
4. `buildIndirect` (`#BulkContext.buildIndirect`): start the frontier with the root's two children; repeatedly expand
   the **largest** expandable frontier node (one whose group does not fit a leaf) until 32 children
   or nothing is expandable; D = union of the expanded BiNodes' bits; sparse partial keys from the
   paths; recurse; assemble the frontier under the
   [routing and assembly contracts](#26-partial-keys-and-routing).

`MAX_FANOUT = 32`, `MAX_LEAF_ENTRIES = 512` (`#MAX_FANOUT`, `#MAX_LEAF_ENTRIES`). There is no fill-factor constant: a leaf is
the highest subtree of R(S) that fits. The builder does no I/O; all keys, values, one record per R(S)
node and all built pages are resident until the splice (`docs/HOT_BULK_BUILD.md#2-why-the-projection-slot-sink-accumulates-with-a-cap-not-one-splice-at-the-end`).

#### 4.7.2 Loaders and when bulk is used

- `AbstractHOTBulkIndexLoader` (sealed: `HOTBulkIndexLoader` for object keys,
  `HOTLongBulkIndexLoader` for PATH): `add` serializes `key ‖ chunkIdx` into 1 MiB blocks with index
  arrays doubling from 1024 (`hot/AbstractHOTBulkIndexLoader.java#BLOCK_BYTES`, `#INITIAL_ENTRIES`); `flush` sorts a permutation
  by (key, nodeKey) with `IntArrays.parallelQuickSort`, groups equal keys, deduplicates, writes each run
  with `serializeChunk` (byte-identical to `serialize`, `hot/NodeReferencesSerializer.java#serializeChunk`)
  and calls `spliceBulkBuiltRoot` (`hot/AbstractHOTBulkIndexLoader.java#flush`, `#compareKeys`, `#toEntry` of the loader). Memory ≈ n × (key bytes + 20); not streaming (the loader's class Javadoc, "A bulk load is not streaming").
- `HOTBulkSlotLoader` (projection, last writer wins): `tryAdd` returns false at the entry or arena cap
  or for a payload > 65 535 bytes (`hot/HOTBulkSlotLoader.java#MAX_PAYLOAD_BYTES`, `#tryAdd`); the projection storage
  caps it at 8 000 000 entries and 512 MiB and continues entry by entry after a cap trip
  (`proj/ProjectionIndexHOTStorage.java#BULK_SLOT_MAX_ENTRIES`, `#BULK_SLOT_MAX_ARENA_BYTES`, `#beginBulkSlotAccumulation`, `#finalizeBulkSlotAccumulation`).
- `spliceBulkBuiltRoot` (`hot/AbstractHOTIndexWriter.java#spliceBulkBuiltRoot`): no-op for empty input;
  **requires an empty tree** (the root is an empty leaf) else `IllegalStateException`; builds, publishes
  with `rootReference.setPage`, registers the fresh subtree; a failure after publication makes the
  transaction rollback-only.
- PATH, CAS and NAME index builders use a loader only when the tree is empty and fall back to
  incremental inserts otherwise (`idx/cas/CASIndexBuilder.java#bulkLoader`, `#add`, `#indexNode`;
  `idx/path/PathIndexBuilder.java#bulkLoader`, `#add`, `#processNode`; `idx/name/NameIndexBuilder.java#bulkLoader`,
  `#addPosting`). Change listeners (ongoing updates) are always incremental.

### 4.8 Structural validation (the malformed-subtree detector)

- `HOTMalformedSubtreeDetector.detect` does a pre-order walk from an indirect root, reports the
  **highest** malformed indirect pages and does not descend below them; `MAX_DEPTH = 64`; a cycle guard
  by page key; closed or unresolvable pages are skipped; it performs no mutation and no I/O of its own
  (`HOTMalformedSubtreeDetector.walk` and `resolve`).
- The detector's enforced invariants are listed in §2.8; it reports the first failure.
- **Leaf lifetime.** The detector MUST hold a guard on a leaf for as long as it reads that leaf's
  keys (the I5 key walk and the first and last key of a subtree), and releases it when the read ends,
  so it pins at most one leaf at a time. A resolved leaf alone has no lifetime guarantee (§4.9.2): the
  writer's traversal resolver hands out cache-backed leaves unguarded, and both the source resource
  and its derived resource evict from one global cache. A leaf that is closed or being torn down when
  the guard is asked for is resolved again, at most `MAX_LEAF_RETAIN_ATTEMPTS` (8) times per read;
  after that it is skipped like an unresolvable page, so the detector under-reports and never judges
  bytes it could not hold. Indirect pages need no guard: eviction only de-swizzles them
  (`HOTMalformedSubtreeDetector.resolveRetained`; `HOTMalformedSubtreeDetectorTests`).
  Before this rule the detector checked `isClosed()` once and read unguarded; an eviction during the
  read made it report I5, I8 or I12 in a sound trie and end the transaction
  (`docs/postmortems/2026-11-18-hot-validator-unguarded-leaf-read.md`).
- **Before the pages of an insert enter the log** (`hot/AbstractHOTIndexWriter.java#registerFreshSubtree`, the one place every
  structural publication passes; [FMT-311](../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log)
  clause 1). `hot/AbstractHOTIndexWriter.java#madeNodesMalformed` runs the writer guard of §2.8 on every node the insert made, with one
  addition: the node has to lead each key read at an edge to the child which holds it. Then
  `hot/AbstractHOTIndexWriter.java#requireUntouchedChildrenKept` compares the new part with the nodes of the route it replaces, both in
  memory. Every child the insert neither made nor changed has to be there once, under the same
  reference (page key, log key and checksum), in the same order. A child which is not there was taken
  over: a node is judged by its children, a leaf by its first and last key, which have to be readable
  in the new part on pages in memory; a page the insert never read is read once for that, on the way
  to the refusal. Two things show in memory that a kept child stands where its keys lead
  (`hot/AbstractHOTIndexWriter.java#keptPartialKeysDefect`): each one of its partial key has its branch in the node or was a one of
  that child before, at the same key bit, and two kept children which stood in one node and stand in
  one node again are told apart by the same key bit. A one without a branch is no fault by itself: the
  shapes of `HOTConstructedShapeIntegrationTest` hold such ones in stored nodes, and they stay true of
  the keys below the child. A child for which the two do not hold is read and judged by keys
  (`hot/AbstractHOTIndexWriter.java#keptChildOutOfPlace`, counted in `STRUCTURAL_KEPT_CHILD_READ`): the last key in front of it, its own
  first and last key and the first key behind it are in order, and the node leads each to the child
  which holds it. A kept child node below a parent whose most significant bit moved
  down is read for its own (the split of a full node whose children are nodes). A refusal counts
  `STRUCTURAL_CONSERVATION_FAILURE`. Scratch arrays of the writer; nothing is allocated.
- **After the pages entered the log**: `validatePublishedStructuralScopeBounded` runs the detector over
  the published part when `VALIDATE_STRUCTURAL_MUTATIONS` (default on) and the part fits the bounded
  budget; oversized parts are counted in `STRUCTURAL_VALIDATION_OVERSIZE_SKIPPED` and not checked
  (`hot/AbstractHOTIndexWriter.java#validatePublishedStructuralScope`, `#validatePublishedStructuralScopeBounded`, called from `#dispatchInsert`). The key's own route is always checked by
  `validatePublishedStructuralPath` (`#validatePublishedStructuralPath`): it proves every node on the route the transaction
  log resolves well-formed and that route ending in a live leaf. Neither reads a stored page which is
  not on the route: the detector and the guard pass over a child which is neither in the log nor on
  its reference (FMT-311 clause 2). With `hot.validate.structural.exhaustive` both read every child and
  every page of the part, as they did before; the property, stress and power-loss tests run so
  (`ExhaustiveStructuralChecks`, `HOTExhaustiveStructuralChecksTest`). Once per outermost mutation that
  published — the dispatch's own splice, and a periodic leaf consolidation that published a fresh
  parent — it also asks the terminal leaf for the key, never inside the dispatch `subInsertAt` runs,
  whose route from the root is not yet final. That terminus is read-your-write: a fresh page published
  where the registration walk does not look keeps every structural invariant and still loses the key,
  and no detector over the trie can see that, because nothing in the trie is wrong. A miss counts
  `STRUCTURAL_PUT_NOT_READABLE` and throws like any other defect.
- **On a defect**: count it, optionally dump it, `LOG.error`, throw `IllegalStateException`; the caller
  marks the transaction rollback-only. **It never repairs.**

### 4.9 Concurrency and visibility

#### 4.9.1 Snapshot isolation

- A `NodeStorageEngineReader` is bound to one revision and optionally to a writer's intent log
  (`trx/NodeStorageEngineReader.java#NodeStorageEngineReader`, the constructor taking the intent log); it requires single-thread access (its class Javadoc).
- A HOT reader resolves its root from its own revision root (`hot/AbstractHOTIndexReader.java#getRootReference`),
  so it sees only pages reachable from that revision.
- Immutability is the load-bearing assumption: "Content per PageReference is immutable, so a retry
  re-derives the identical answer" (`hot/reader/HOTTrieReader.java#get(PageReference, byte[])`); "everything below a committed
  PageReference is immutable (swizzle/evict cycles reload identical content)" (`#HOTTrieReader`, the constructor).
- There is no reader/writer lock on the HOT read path.

#### 4.9.2 Writers: copy-on-write through the intent log

An operation decides before it copies
([TXN-313](../spec/TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change)):
a page in the TIL is stored at the commit, so only pages the operation changes go there.

1. The index container page is copied into the TIL and the root reference re-resolved from that copy,
   so the previous revision's reference object is never mutated (`hot/AbstractHOTIndexWriter.java#prepareIndexPage`,
   `#descendToLeaf` ("The caller hands us a cached root reference"), `#prepareIndexPageRootReference`).
2. The descent (`#descendToLeaf`, `#walkToLeaf`) uses the TIL copy of a page where there is one and
   the stored page elsewhere, and holds the stored leaf it ends at. The route records how many of its
   nodes the TIL owns and how many are the writer's own copies. Three requests hand pages over:
   - `#privatizeRoute`: copies of the nodes a replacement is built from, not yet in the TIL. A
     replacement node shares the reference objects of the node it replaces, and a stored node may be
     shared with readers of its revision;
   - `#logRoute`: `log.put(ref, PageContainer(copy, copy))` for the nodes above the place of the
     change, each of which gets a child reference with a new key. The node which a replacement
     supersedes is not stored (`#publishAt`, `#integrateAt`);
   - `#ownLeaf`: the route and its leaf.
3. A leaf to be changed: reuse a modified TIL leaf; else acquire a guard on the source (spin 256, yield 512, park
   1 µs to 100 µs, 5 s deadline, `#HOT_LEAF_GUARD_SPIN_ATTEMPTS`, `#HOT_LEAF_GUARD_YIELD_ATTEMPTS`, `#HOT_LEAF_GUARD_PARK_MIN_NANOS`, `#HOT_LEAF_GUARD_PARK_MAX_NANOS`, `#HOT_LEAF_GUARD_RETRY_DEADLINE_NANOS_DEFAULT`, `#backOffBeforeHOTLeafGuardRetry`), remove the source from the shared leaf cache,
   run `combineHOTLeafPagesForModification` (§3.5.3) and
   `log.put(ref, PageContainer(source, modified))` (`#cowHOTLeafForModification`, `#cowHOTLeafForModificationUnpoisoned`).
   A merge into a leaf the operation holds already takes the copy first and the log entry after the
   merge succeeded (`#mergeIntoStoredLeaf`, `#tryLogLeafCopy`). A stored leaf that a branch puts under
   a new parent keeps its page through a second reference (`#referenceToStoredPage`), and so does a
   leaf that a canonical frontier rebuild reproduces entry for entry (`#keepStoredLeaves`): the one
   with the same number of entries and the same first and last key as a source, and without the key
   the operation adds, which the rebuild may have folded into an entry a source already had.
4. Fresh structural pages get keys from the container's persistent counter and are registered
   post-order, stopping at references that already have a disk or log key (shared subtrees); fresh leaves
   are marked `completeDump` (`#registerFreshSubtree`, `#registerFreshPage` ("freshLeaf.setCompleteDump(true)")).
5. Replaced leaves are retired with a forward pointer to their replacement; descents follow at most 16
   forwards (`#retireReplacedLeaf`, `#MAX_RELEASED_LEAF_FORWARDS`, `#resolveHOTPageForTraversal`).
6. `TransactionIntentLog.put` resets the reference's disk key, so every staged page gets a new location
   (`cache/TransactionIntentLog.java#put(PageReference, PageContainer)`).
7. Before recursion, a pending dirty HOT subtree is normalized according to §2.6 by
   `HOTCommitNormalizer`, using `InternalResourceSession.getHOTCommitScratch`. Commit then recurses
   `page.commit(writer)` (indirect → staged children; leaf → side-map overflow pages),
   writes the page, propagates the disk key to copies sharing the log key, and closes both pages of the
   container (`NodeStorageEngineWriter.commit(PageReference)`).

Before a structural split, integration or recompression reads child heights, the writer resolves
every required direct child and retains guards on cache-backed leaves through the operation,
releasing them on success or failure. Required are the children of a full node above height 1 which
the operation may split, as far up the route as each node is full: a node of height 1 holds leaves
only, and a fold into a node which is not full needs the pages of what is folded in
(`HOTIncrementalInsert.heightOfTallest`; FMT-311 clause 3). A swizzled leaf alone has no lifetime guarantee: even the
allocating writer thread can synchronously evict it under allocator pressure. TIL-owned pages
already have transaction lifetime. `ensurePathChildrenLoaded`, `ensureNodeChildrenLoaded` and
`ChildPageGuards` implement this boundary; `HOTStructuralChildEvictionTest` exercises it under
a cache smaller than one leaf.

**Mutation-wide retention covers sibling reads**, with the exceptions below
([FMT-304](../spec/FMT-disk-format.md#fmt-304--hot-mutation-leaf-lifetime)).
Direct children are a small part of what a put reads: the first and last key of a neighbouring
subtree, every key of the leaves a strand guard planned to scan, the pair of leaves a consolidation
merges and the source leaf of a two-leaf migration all lie outside that boundary. `doIndex`,
`doRemovePostingBit`, `doReplacePostingChunk` and `prepareLeafOfEntry` therefore bracket their work
(`enterMutation`, `exitMutation`). Inside a mutation the writer's resolver takes a guard on each leaf it resolves
from the page cache and keeps it until the mutation ends, normally or by exception; the exit then
releases all of them. Three kinds of page are not held, because the cache cannot evict them: a page
the TIL owns, an indirect page (eviction only de-swizzles it), and a leaf the mutation built and has
not published (its reference has neither a disk key nor a log key). A leaf that cannot be held,
because eviction won between its resolution and the guard, is loaded again through the guarded
handoff (§4.9.4); it is never read unheld. The writer lazily allocates its guard set on the first
call to the holding resolver inside a mutation; its backing array is allocated only with the first
retained leaf. A put that stays inside the TIL takes no guard; a put that merges into a stored leaf
holds that leaf and no other. Two reads stay outside the rule,
because every put makes them. The descent to the key's own leaf (`walkToLeaf`) resolves each hop
without the guard set (`resolveUnheld`). A leaf the TIL owns needs no guard; a stored leaf is held
before anything of it is read, in a field of its own (`holdRouteLeaf`), so that the first put into a
stored leaf allocates no guard set; if eviction wins in between, the leaf is loaded again through the
guarded handoff. The hops must resolve with the guard set a constant `null`: that is what lets the
JIT fold the holding code out of the resolver and inline the rest into the descent, and reading the guard set from a field there cost every put a call per
hop. The other is optimistic: the neighbour comparison of a put that extends its leaf's range
(`compareSubtreeExtreme`) would otherwise put a guard acquire and release, three interlocked
instructions on a page other threads read, into every such put. It compares on the unheld leaf and
trusts the result only if the leaf is not orphaned afterwards; otherwise it repeats the comparison
on a held leaf. The check is sound
because every path that releases a leaf's frame (`close`, `markOrphaned`, the last `releaseGuard`)
sets the orphaned flag first and nothing clears it, so a leaf that is not orphaned after the read
owned its frame during the read. It needs no stamp (§4.9.3): a committed leaf is never re-bound to
another frame, and the flag sits in the leaf object the comparison has just read. Standalone
consolidation splits leaf-lifetime responsibility with its caller, as documented in
[`consolidateNodeLeaves`](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java),
which owns the retention preconditions and the scratch-array ownership bound.
The [postmortem](postmortems/2026-11-hot-writer-unheld-leaf-reads.md) records the regression
coverage and the writer's earlier failures.

Readers inside a write transaction resolve TIL modified → TIL complete → swizzle → leaf cache → disk
(`trx/NodeStorageEngineReader.java#getHOTLeafPage`; `trx/NodeStorageEngineWriter.java#getHOTLeafPage`, `#loadHOTPage`), and three
memos are disabled for them: the lookup cache, the root memo and the subtree-extrema memo
(`hot/AbstractHOTIndexReader.java#usesTrxIntentLog`, `#getRootReference`; `hot/reader/HOTTrieReader.java#firstKeyCacheEnabled`).

The old revision stays readable because its container page, indirect pages and leaf images are never
mutated, new pages get new offsets, and leaf history is a fragment chain (`set/VersioningType.java#combineHOTLeafPages`, `#mergeHOTFragmentsByKey`).

#### 4.9.3 Optimistic leaf reads (seqlock over frame-slot versions)

Query readers optimistically read leaves without pins; the writer's neighbour comparison uses
the separate validation described in §4.9.2. The query-read protocol
(`hot/page/HOTLeafPage.java#readStampBinding`, `#readStamp`, `#validateStamp`, `#slotCapacity`):

```
binding = leaf.readStampBinding()     // even = stable binding; odd = rebind in flight or torn down
stamp   = leaf.readStamp()            // unbacked: 0 (1 if closed); backed: FrameSlotAllocator.acquireVersion,
                                      // THEN the closed check ("ORDER IS LOAD-BEARING … ABA window")
... any number of reads; clamp every length read to slotCapacity() before allocating ...
ok = leaf.validateStamp(binding, stamp)
     // acquireFence; fail if binding changed or odd; unbacked → !closed; odd stamp → fail;
     // else FrameSlotAllocator.validateVersion: now == pre && even
if !ok: re-resolve the PageReference and redo (slot indices stay valid: content is immutable)
```

- The writer side publishes a new `slotMemory` only through `publishSlotMemory`: generation + 1 (odd),
  `storeStoreFence`, swap, generation + 2 (even) (`hot/page/HOTLeafPage.java#publishSlotMemory`). Teardown sets the generation odd
  permanently before releasing memory (`hot/page/HOTLeafPage.java#releaseMemory`, "stampBindingGeneration |= 1L").
- "A stamp is a per-SLOT sequence number and proves nothing without the slot it belongs to", hence the
  binding (`hot/reader/HOTTrieReader.java#currentLeafBinding`).
- **Torn read vs. corruption**: every read batch is wrapped in a `catch (RuntimeException)`; if the stamp
  still validates the exception is corruption and rethrown, otherwise the batch is retried
  (`hot/reader/HOTTrieReader.java#get` ("genuine corruption, not a torn read"); `hot/reader/HOTRangeCursor.java#advanceToValid`;
  `hot/AbstractHOTIndexReader.java#collectChunksViaLowerBoundWalk`; `hot/NodeReferencesSerializer.java#mergeChunksInPrefixRange`).

#### 4.9.4 Guarded fallback and progress under eviction

- After a failed validation, or an odd binding or stamp at load, the reader sets `guardReads` for the
  rest of the walk (`hot/reader/HOTTrieReader.java#guardReads`, `#loadPage`, `#validateCurrentLeaf`).
- `loadGuardedPage` releases the previous guard, loads with `loadHOTPageAndGuard`, rejects an odd stamp
  as `IllegalStateException("Guarded HOT leaf has an invalid lifetime stamp")`, and adopts the leaf as
  guarded: **at most one guarded leaf per reader** (`hot/reader/HOTTrieReader.java#loadGuardedPage`, `#clearCurrentLeaf`).
- Guards: `acquireGuard` increments and re-checks closed/orphaned; `releaseGuard` frees an orphaned page
  at zero; `close()` orphans and frees only without guards; eviction skips guarded pages
  (`hot/page/HOTLeafPage.java#acquireGuard`, `#releaseGuard`, `#markOrphaned`, `#close`). The frame-cache
  reclamation contract is [MEM-202](../spec/MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall).
- This is what the commit "Guarantee HOT read progress with guarded recovery after eviction"
  (`5d76b53ac`) added: a reader under continuous eviction makes progress because it stops relying on
  validation once validation has failed.
- **Ending a walk releases the guard.** `HOTTrieReader.endWalk()` clears the current leaf, drops
  `guardReads` and clears the path; `close()` is exactly `endWalk()`, and `HOTRangeCursor.close()` —
  idempotent, so a repeated close can never end a later walk on a reused reader — calls it
  (`hot/reader/HOTTrieReader.java#endWalk`, `#close`; `hot/reader/HOTRangeCursor.java#close`). Before PR #1214 the cursor
  only called `clearPath()` and its Javadoc claimed "neither the cursor nor the reader pins leaves",
  which was false in guarded mode: the guard survived until `HOTTrieReader.close()`. A cursor whose
  `descendToFirstEntry` throws now closes itself before rethrowing (`hot/reader/HOTRangeCursor.java#HOTRangeCursor`, the constructor).
  A borrowed reader can therefore survive cursor close for reuse; the valid-time store's ownership
  contract is documented in [`HotOrderedStore`](../bundles/sirix-core/src/main/java/io/sirix/index/interval/HotOrderedStore.java).
- `FrameReusedException` is not caught explicitly on the HOT read path; as a `RuntimeException` it falls
  into the validate-then-retry-or-rethrow handling (`cache/FrameReusedException.java`).

#### 4.9.5 Shared structures

| Structure | Sharing | Mechanism |
|---|---|---|
| `HOTTrieReader`, `HOTRangeCursor`, `ChunkAccumulator` | single-threaded | per walk state; "Not thread-safe; pool per reader or per iterator" (`hot/NodeReferencesSerializer.java#ChunkAccumulator`) |
| `AbstractHOTIndexReader` walk state | pooled via `AtomicReference` "so concurrent lookups through the same reader instance stay correct" (`hot/AbstractHOTIndexReader.java#pooledWalkState`) | but the storage reader below is single-threaded (§7) |
| `HOTLookupCache` | JVM-global | VarHandle acquire/release + generation handshake (§4.2.3) |
| `HOTIndirectPage.childFirstKeyCache` | shared page | volatile `AtomicReferenceArray`; idempotent racing initializers (`hot/page/HOTIndirectPage.java#cacheChildFirstKey`, `#cachedChildFirstKey`) |
| `PageReference.setPage` | shared reference | volatile, idempotent for the prefetch race (`hot/reader/HOTTrieReader.java#loadPage`, `#prefetchPage`) |
| leaf and fragment caches | JVM-global | `ShardedPageCache` + guards |

### 4.10 Read path at a glance

```mermaid
flowchart TD
  A["HOTIndexReader.get(key, EQUAL)"] --> B{"HOTLookupCache hit?"}
  B -- "hit" --> Z["copy of node keys / null"]
  B -- "miss" --> C["capture generation; lowerBound(prefix ‖ 00000000)"]
  C --> D["loadPage(ref)"]
  D --> E{"swizzled & live?"}
  E -- "yes" --> G
  E -- "no" --> F["loadHOTPage: TIL → leaf cache → Reader.read → combine fragments → adopt"]
  F --> G{"page kind"}
  G -- "indirect" --> H["PEXT extract + SIMD subset search → child; push path"]
  H --> D
  G -- "leaf" --> I["snapshot binding+stamp; findEntry"]
  I --> J["walk logical group; resolve bases; addChunk / applyDelta"]
  J --> K{"validateStamp"}
  K -- "torn" --> C
  K -- "ok, more chunks" --> L["advanceToNextLeaf (sibling window hint)"]
  L --> D
  K -- "ok, done" --> M["NodeReferences; memoize with generation check"]
```

---

## 5. Correctness arguments and their status

### 5.1 What each argument establishes

| Source | Establishes | Method | Status against the merged tree |
|---|---|---|---|
| `docs/HOT_FORMAL_FOUNDATION.md` | Theorem 1: `bulkBuild(S)` (SMHP compression of R(S), leaves cut as complete subtrees, sparse-path partials) satisfies I1, I3-I8, I11 and is the unique canonical HOT; Theorem 2: I5 + valid sparse-path encoding ⇒ routing reaches the key's leaf (I6); Theorem 3: repairing one node's mask is not a contraction (§4 to §7) | proof sketches building on Binna's Lemmas 2-3 (§3.1 and §3.2) | theorems are code-independent and current; the commit-time "detect-and-rebuild" of its §8 is **not** implemented (the detector exists, the rebuild was removed); machine-checked proofs (V6) deferred (§9, V6); open question Q1 (can a pathological key set force a leaf cut that reintroduces a straddle?) is answered only "Conjecture: no, … needs proof" (§10, Q1) |
| `docs/HOT_INCREMENTAL_SPLIT_VERIFICATION.md` | Binna's split-and-integrate insert terminates in O(H) (Thm I), preserves I11 (Thm II), preserves I1, I4, I5, I7, I8 (Thm III, "sketch — this is Binna's split correctness"), grows height by ≤ 1 per insert and yields the canonical HOT (Thm IV) (§4 to §6) | proof sketches from the C++ reference and the thesis | design basis of `HOTIncrementalInsert` (cited at `hot/HOTIncrementalInsert.java`, class Javadoc); covers single-entry-leaf reasoning and Binna's cases, **not** the SirixDB-specific branch, Direction-1, strand-migration, frontier-splice and consolidation handlers |
| `docs/HOT_PAPER_IMPOSSIBILITY.md` | with multi-entry leaves, no localized single-slot primitive keeps PEXT routing correct in some configurations (Thm 1); unbounded touches may be needed (Thm 2); a scoped rebuild is Θ(n) and optimal (Thm 4) (§6) | formal proofs + empirical §7 | theorems stand; its mechanism (self-heal via `rebuildExistingSubtree`, `rebuildSubtree(insertDepth)`) and §7 figures describe an earlier writer. The current writer avoids rebuilds with the complete-frontier splice and fails closed (`hot/AbstractHOTIndexWriter.java#spliceCompleteFrontierIncrementally`, `#dispatchInsert`). No archive note; partially stale |
| `docs/HOT_INVARIANTS_CATALOG.md` | catalogue of 16+ invariants with predicates (§1) | literature and code survey | archive; names still used by the test validator and detector |
| `docs/HOT_OPERATIONS_INVARIANTS_MATRIX.md` | 35 operations × 16 invariants of the removed `HOTTrieWriter` | static reading | historical; renumbers invariants (I1, I2, I9, I10, I12 differ from the catalog) |
| `docs/HOT_EMPIRICAL_FAILURE_TABLE.md` | first-failure attribution under `-Dhot.strict.*` flags on the removed writer, e.g. "Total hits: **72** out of 50 000 (0.14 %)" (§4) | empirical | historical: writer, flags and reproducer (`diagnosticMicrobenchPatternReproducer`) are gone; not reproducible at HEAD |
| `docs/HOT_CAMPAIGN_RESULTS.md` | strict-Binna campaign table: 50K microbench-pattern violations 127 → **1** (**99.2 %**); 100K CAS production workload 0 → **0**; 1M production workload 0 → **0** (§1) | empirical | historical; the reader-side masking of the last violation "is no longer accepted: current readers use the canonical PEXT route only" (§1) |
| `docs/DEWEYID_HOT_INDEX_FORMAL_PROOF.md` | order preservation and bijection of the DeweyID byte encoding (Thms 4.1, 4.2); lookup and range correctness of a proposed DeweyID HOT index (Thms 4.3, 4.4) | proof sketches | encoding **implemented** (`bundles/sirix-core/src/main/java/io/sirix/node/DeweyIDEncoder.java`, `bundles/sirix-core/src/main/java/io/sirix/node/SirixDeweyID.java#toBytes`, `#compareTo`, `#compare`) and tested; the index is **proposal only** (§1.1). Errors: the tier-3 bound is `270546943` in the document (§5.2.1 twice, and Appendix B, Tier Boundaries (After Fix)) and `270549119` in the code (`bundles/sirix-core/src/main/java/io/sirix/node/DeweyIDEncoder.java#TIER_3_MAX`); Thm 4.4's byte-prefix claim does not hold when an ID ends in a 35-bit tier-4 division that does not end on a byte boundary (derived from `bundles/sirix-core/src/main/java/io/sirix/node/DeweyIDEncoder.java#TIER_4_BITS`, `#encode` ("(totalBits + 7) >>> 3"); not tested, and moot while no DeweyID range index exists) |

**Warning on invariant numbers.** The catalog, the operations matrix and the paper use three different
numberings, and code tag strings differ again: "I12" is "disc-bit-monotone" in the catalog and matrix but
"subtree-ranges-disjoint" in the validator and detector. Resolve invariants by their tag string
(`I8-children-sorted-by-firstkey`), not by number. §2.8 uses the code's meanings.

### 5.2 What the tests establish

Test paths are under `test/` unless noted. Counts are `@Test`-style annotations, not executions.

| Area | Suites | Establishes |
|---|---|---|
| Formal model | `index/hot/HOTFormalModelTest` (3) | clean-room model (64-bit keys, leaf capacity 4, fanout 4): `validate(bulkBuild(S))` empty over 6 generators × 8 sizes × 100 seeds = 4 800 key sets; in-order leaves sorted; every indirect subtree equals the bulk build of its keys (`HOTFormalModelTest` class Javadoc, `test/index/hot/HOTFormalModelTest.java#GENERATORS`, `#v1ConstructionSoundness`, `#v2LexOrder`, `#v3SubtreeRebuildIsCanonical`). Independent of production code |
| Bulk builder | [`index/hot/HOTBulkBuilderTest`](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTBulkBuilderTest.java) | production `HOTBulkBuilder` against the test validator and a routing oracle: adversarial, variable-length, degenerate sizes, determinism, multi-mask, leaf count = fitting-subtree oracle, CAS/VALIDTIME key-length limits |
| Workload verification | `index/hot/HOTFormalVerificationTest` (36, `@Tag("heavy")`) | NAME/CAS workloads, adversarial fuzz, 100K height bound, multi-revision isolation, 10K-200K sweeps, each followed by `HOTInvariantValidator.assertOk()` and a `TreeMap` oracle (`HOTFormalVerificationTest` class Javadoc); the 1M-entry case is `@Disabled` with a manual note "Verified manually: N=1M, observedHeight=3, violations=0" (`test/index/hot/HOTFormalVerificationTest.java#casIndexMillionEntryHeightBound`) |
| Primitives | `HOTLeafPageSplitFaithfulTest` (3), `HOTIndirectPageSplitFaithfulTest` (15), `HOTDescentAnalysisTest` (4), `HOTIntegrateTest` (4) | MSDB leaf split into complete R(S) halves; `splitIndirect`/`addEntry` on canonical tries; β and d*; `integrate` including cascade to a new root |
| Full-node branch split | `HOTBranchSplitOverlapTest` | seeds validated sparse paths and retained leaf endpoints, then reaches §4.5.4 case 4 through public writer puts in either split half under every `VersioningType`; checks rejection before publication, ordered exact physical scans, postings and structural invariants after inserts and commits, all historical revisions, and cold reopen |
| Detector and validator | `HOTMalformedSubtreeDetectorTest` (11), `HOTIndirectCardinalityTest`, `HOTInvariantValidatorChecksTest` (6), [`HOTInvariantValidatorWorkTest`](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTInvariantValidatorWorkTest.java) | detector: no false positives on bulk tries, detects synthetic I3, I4, I5, I7, I8, I11 defects; cardinality: factory, decode, detector and writer-preflight enforcement of I10 in both layouts; validator: I1, I4, I6, I11, leaf-insert precondition and unreadable slots; reuse scope is specified in [Verification](VERIFICATION.md#running-the-layers) |
| Versioning | `HOTVersionedLeafStressTest` (19; soak gated by `-Dhot.soak.run`, `test/index/hot/HOTVersionedLeafStressTest.java#soakWithConcurrentReaders`), `HOTMultiVersionInvariantsTest` (12), `HOTDifferentialVersioningFragmentChainTest` (2), `HOTMultiRevisionFragmentChainTest` (3), `index/hot/page/HOTCompleteDumpMergeTest` (5), `index/hot/page/HOTLeafPageCowTest` (15), `index/hot/page/HOTTombstoneEvictionTest` (3) | per-revision readability, fragment chains under all versioning types, complete-dump boundary, sparse images, tombstones across eviction and split, strict validation every revision for 3 seeds × 15 revisions × 2000 inserts (`test/index/hot/HOTVersionedLeafStressTest.java#interleavedInsertDeleteScaleFuzz`) |
| Writer mechanics | `HOTRebuildFootprintTest`, `HOTTwoLeafMigrationTest` (9), `HOTStructuralPublicationAtomicityTest` (1), `HOTDirectionOneSplitHalfAtomicityTest` (2), `HOTIncrementalHeightResolutionTest` (2), `HOTProjectionPropagationFallbackTest` (2), `HOTLoneHalfFoldPublicationTest` (5, 4 of them over every `VersioningType`), `HOTDeclinedOverflowFrontierRouteTest` (4), `HOTMergeOverflowPreIntegrateRollbackTest` (1), `HOTOrderingGuardTest` | bounded footprints, fail-closed refusal, poisoning after a failed publication; a key folded into a split's lone indirect half is readable and survives the commit under all four versioning types (§4.5.4 case 2), and a structural put the transaction log cannot produce is refused rather than committed (§4.8); a leaf overflow whose integrate cascade either merge entry's pre-check refuses is routed through the complete frontier instead of failing, each scenario pinning the counter of the entry it claims (§4.5.2 step 7), and a merge-path overflow failing *before* the integration still leaves the transaction unable to commit (§4.5.6); over constructed tries, a pair, a branch placement, a split-half sub-insert and a strand discharge whose new extreme would cross a neighbour decline to the complete frontier instead of publishing an unordered path, a boundary slice whose plain compression would drop a child's more significant bit is rebuilt as a canonical block, and a slice with no canonical block declines its candidate inside the retry loop rather than aborting the insert (§4.5.4) — most fixtures call the predicate or the handler directly and do not claim that an ordinary insertion reaches that candidate for these small tries |
| Concurrency and lifetime | `HOTLeafWriterGuardTest` (10), `HOTLeafUseAfterCloseTest` (1), `HOTReaderEvictionProgressTest` (4), `HOTPostingDeleteEvictionTest` (1), `index/hot/page/HOTLeafPageStampTest` (10), `access/trx/page/HOTLeafCacheCanonicalizationTest` (11), `index/hot/cache/HOTLookupCache*Test` (34) | stamps, guards, eviction progress, cache canonicalization, lookup-cache key exactness and invalidation |
| Reader | `HOTTrieReaderPextSeekTest` (5), `HOTRangeScanOrderTest` (2), `HOTTrieReaderBoundContractTest`, `HOTTrieReaderBoundPropertyTest`, `HOTTrieReaderCasRangeRegressionTest`, `HOTTrieReaderStraddlingLeafBoundTest` (its 40-stream sweep `@Tag("stress")` and `@Tag("heavy")`), `HOTVersionedBoundPropertyTest` | PEXT seek against an unsigned-lex oracle after cold reopen; each key in range exactly once, ascending; the lower- and upper-bound contract of §4.3.1: on hand-built tries for every probe of their key universe, including search keys routed below or above their leaf and keys no bit separates from a stored key; on bulk-built and writer-built tries against a sorted reference for fixed seeds (fresh seeds in `test/property/HotBoundSeekOracleRandomTest`); and end to end through CAS range filters with absent lower bounds. Each suite asserts that its probes reach the geometry it claims |
| Index builds | `index/JsonCASIndexBuildTest`, `JsonPathAndNameIndexBuildTest`, `JsonIndexDropRecreateVersioningTest` | `STRUCTURAL_VALIDATION_FAILURE` stays zero during real index builds (`test/index/JsonCASIndexBuildTest.java#buildingOverAnExistingRevisionRebuildsNoSubtree`) |
| Query level (sirix-query) | `HOTIndexJsoniqDifferentialTest` (20), `HOTIndexMemoizationJsoniqTest` (21), `HOTIndexStressTest` (4, `@Tag("stress")`) | JSONiq results with and without indexes; memoization |

Gating: `@Tag("heavy")` suites are excluded only with `-PexcludeHeavyTests`; the sirix-core test JVM sets
`sirix.hot.mergeDiag=true` so the "walked past a complete dump" sentinel is live and asserted
(see [the core test configuration](../bundles/sirix-core/build.gradle)).
There are no jqwik property tests of the trie; jqwik covers
`CASKeySerializer` (`test/property/CASKeySerializerPropertyTest.java`) and prefix-free CAS
framing (`test/index/hot/CASKeyPrefixPropertyTest.java`).

### 5.3 What remains asserted only

1. **The production insert handler set.** No document proves that the multi-entry-leaf writer's branch
   cases, Direction-1 handlers, strand migration, complete-frontier splice and consolidation preserve the
   invariants or always find a valid frontier. Correctness rests on the pre-publication guard (which does
   not check I5), the bounded post-publication detector (skipped for oversized scopes) and the tests.
2. **I5 for large scopes at runtime.** When the validation scope exceeds the budget, nothing checks I5
   (`hot/AbstractHOTIndexWriter.java#validatePublishedStructuralScopeBounded`, `#nodeStructurallyMalformed`).
3. **Incremental shape = bulk shape** (Split-Verification Thm IV corollary). `HOTInsertionOrderShapeProbe`
   reports shape equality but asserts only semantic equivalence (`test/index/hot/HOTInsertionOrderShapeProbe.java`, class Javadoc);
   the paper says the structure is "not minimum-height" (`docs/HOT_PAPER_IMPOSSIBILITY.md`, §8.4b).
4. **Termination and height of the live writer.** Enforced only by caps (`MAX_PATH_DEPTH = 64`,
   16 released-leaf forwards, detector depth 64); the ≤ H + 1 pages-touched bound is not tested.
5. **Delete, tombstone and consolidation paths.** No proof; tests only.
6. **Copy-on-write and multi-revision isolation.** No proof; tests only.
7. **Remaining validator self-coverage.** No fault-injection test shows that the test validator's
   I2-I3, I5, I7-I10, I12 and sparse-path checks, or the detector's I12 check, fire on a broken tree.
8. **The NAME prefix discriminative-bit case** of §2.5.
9. **Campaign figures** in the archive documents cannot be reproduced at HEAD (reproducer and flags removed).

---

## 6. Configuration and diagnostics

Inventory: `grep -rn 'System.getProperty\|Boolean.getBoolean\|Integer.getInteger\|Long.getLong'`
over `bundles/sirix-core/src/main/java`, restricted to properties that change HOT behaviour or report on
it. The I/O properties that HOT hints pass through are specified in
[SEGMENT_PROJECTION_INDEXES.md §8 and Appendix A](SEGMENT_PROJECTION_INDEXES.md). All are read once into static finals
unless noted.

### 6.1 Behaviour

| Property | Default | Effect | Cite |
|---|---|---|---|
| `sirix.hot.prefetch.window` | 16 | sibling window width for range-scan hints; also the size of the hint scratch array | `hot/reader/HOTTrieReader.java#PREFETCH_WINDOW`, `#spanScratch` |
| `sirix.hot.prefetch.parallelism` | 0 | permits for virtual-thread sibling prefetch on non-advisory backends; 0 disables | `hot/reader/HOTTrieReader.java#PREFETCH_LIMIT`, `#initialPrefetchLimit` |
| `sirix.hotLookupCache.maxEntries` | budget-derived, 1 024 to 65 536 before the heap-share bound | lookup-cache capacity; 0 disables; negative or invalid values warn and use the default; values above 2^24 are clamped. The [heap-envelope share](DERIVED_QUERY_CACHES.md#heap-envelope) further caps defaults and overrides; fewer than eight affordable entries disables retention | `cache/BufferManagerImpl.java#hotLookupCacheEntries` and constructor |
| `hot.validate.structural.disable` | false (validation on) | skips the comparison before the pages enter the log, the post-publication detector and route validation | `hot/AbstractHOTIndexWriter.java#VALIDATE_STRUCTURAL_MUTATIONS`, `#dispatchInsert`, `#registerFreshSubtree` |
| `hot.validate.structural.exhaustive` | false | the structural checks read and judge every child of every node of the route and every page of the published part, not only what the insert made or changed (FMT-311 clause 5); tests switch it per class | `hot/AbstractHOTIndexWriter.java#setExhaustiveStructuralChecks`, `#nodeStructurallyMalformed` |
| `sirix.filechannel.prefetchBatch` | 32 (clamped 0..1024) | the batch size `FileChannelReader` advertises; 0 turns off the advisory route, so HOT falls back to the (disabled) virtual-thread route | `io/filechannel/FileChannelReader.java#PREFETCH_BATCH` |
| `sirix.mm.prefetchBatch` / `sirix.mm.prefetchSpan` | 128 / 64 KiB | the same for the memory-mapped backend | `io/memorymapped/MMFileReader.java#PREFETCH_BATCH`, `#PREFETCH_SPAN_BYTES` |

The resource configuration's `VersioningType` and `maxNumberOfRevisionsToRestore` (default
SLIDING_SNAPSHOT, 3) govern leaf chains (§3.5). HOT cache budgets and their controls follow
[Projection read performance](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads).

### 6.2 Diagnostics (off by default, no effect on results)

| Property | Effect | Cite |
|---|---|---|
| `hot.diag.validationDump` | print each detected defect to stderr before failing (read per call) | `hot/AbstractHOTIndexWriter.java#validatePublishedStructuralScopeBounded` |
| `hot.diag.directionOneFallback` | dump the shape when a Direction-1 fallback is taken | `#tryBranchIncremental` (the "site1" and "site3" `dumpDirectionOneFallback` calls) |
| `hot.diag.branchFallback` | dump a malformed combo-add candidate | `#tryBranchIncremental` (`dumpMalformedComboAdd`) |
| `hot.localize.i8`, `hot.localize.fromRev` (0) | after each dispatch, locate the first I4/I7/I8 violation from the root and report the handler (≤ 60 reports) | `#LOCALIZE_I8`, `#doMutation`, `#dispatchInsert` |
| `sirix.hot.mergeDiag` | HOT work counters: [diagnostics inventory](SEGMENT_PROJECTION_INDEXES.md#a6-diagnostics-no-intended-effect-on-results); **on in the sirix-core and sirix-query test JVMs**; read-counter semantics: [Projection read performance](PROJECTION_READ_PERFORMANCE.md#versioned-hot-projection-slot-reads); posting-counter semantics below | `set/VersioningType.java`, `hot/page/HOTLeafPage.java`, `hot/page/HOTIndirectPage.java`, `hot/HOTIndexWriter.java`, `hot/AbstractHOTIndexWriter.java` |

**Posting counters** (enabled only by `-Dsirix.hot.mergeDiag=true`):
`HOTIndexWriter.postingDeltaWrites()` counts single-posting delta slots, excluding the operation
incorporated directly into a fold; `postingDeltaFolds()` counts in-memory base replacements;
`AbstractHOTIndexWriter.REFERENCED_CHUNK_WRITES` counts folds stored as referenced side pages.
These are process-wide monotonic totals; capture differences around an operation. Disabled
instrumentation does not increment them. `EngineWorkCounters.HOT_POSTINGS` catalogs the first two
for work-budget tests; the catalog and budget rules are owned by
[`budget/README.md`](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md).

Always-on counters (public `AtomicLong`s): `STRUCTURAL_VALIDATION_FAILURE` ("Must stay zero"),
`STRUCTURAL_PUT_NOT_READABLE` (also "must stay zero"; §4.8),
`STRUCTURAL_VALIDATION_OVERSIZE_SKIPPED`, `DIRECTION_ONE_SUBINSERT`, `DIRECTION_ONE_FALLBACK`,
`BRANCH_COMPLETE_FRONTIER`, `FULL_EXISTING_BIT_LONE_HALF_FOLD` and
`FULL_EXISTING_BIT_LONE_HALF_FULL` (§4.5.4 case 2), `FULL_NODE_SPLIT_BREAKS_TRIE_CONDITION` (§4.5.3),
`BRANCH_SPINE_ORDER_DELEGATED` (a branch placement handed to the complete frontier because `K` would
move a subtree's extreme past a neighbour, §4.5.4), `MERGE_SPINE_ORDER_DELEGATED` (the same for an
in-place merge whose key would extend the routed leaf past a spine neighbour, §4.5.1),
`FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES` (replacing frontier splits whose dropped boundary entry
owned side references, carried onto the key's fresh leaf, §4.5.2 step 7), `FRONTIER_SPLIT_HALF_RECANONICALIZED` and
`FRONTIER_SPLIT_HALF_DECLINED` (a boundary slice of the frontier's persistent split rebuilt as a
canonical block, and one for which no block exists, §4.5.4 case 9),
`MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM` and `MERGE_OVERFLOW_ROUTED_FROM_FULL_PARENT` (§4.5.2 step
7) and the per-(invariant, handler) tally
(`hot/AbstractHOTIndexWriter.java#BRANCH_SPINE_ORDER_DELEGATED`, `#MERGE_SPINE_ORDER_DELEGATED`, `#FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES`, `#FRONTIER_SPLIT_HALF_RECANONICALIZED`, `#MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM`, `#STRUCTURAL_VALIDATION_TALLY`).
`HOTIncrementalInsert` carries its own (`hot/HOTIncrementalInsert.java#SPLIT_SEGMENT_REF_CARRIES`, `#SPLIT_SEGMENT_REFS_ROUTED`, `#PREFIX_SHRINK_REFUSED_FOR_CAPACITY`, `#CONSOLIDATION_PAIR_DID_NOT_FIT`, `#FRESH_BIT_FOLD_NOT_ADJACENT`):
`SPLIT_SEGMENT_REF_CARRIES` and `SPLIT_SEGMENT_REFS_ROUTED` for side maps re-homed by a split,
`FRESH_BIT_FOLD_NOT_ADJACENT` for a fresh-bit fold declined because the split child's next sibling
parts from it below the split bit (§4.5.3), and the writer's `DIRECTION_ONE_SPLIT_ABOVE_HALF` for a
split-half sub-insert declined because the key and the affected child span the half's MSB (§4.5.4),
`PREFIX_SHRINK_REFUSED_FOR_CAPACITY` for a leaf that refused a prefix shrink because the rebuilt
residents plus the pending entry do not fit (§3.2.2, incremented in `hot/page/HOTLeafPage.java#rebuildForShorterPrefix`),
and `CONSOLIDATION_PAIR_DID_NOT_FIT` for a consolidation pair left unmerged because the union did
not fit, whatever the reason (`hot/HOTIncrementalInsert.java#consolidateNodeLeaves`).

### 6.3 Properties that no longer exist

Read by no `src/main` code, though documents or tests still mention them: `hot.strict.binna` (set by
`test/index/hot/HOTMicrobenchmark.java#smallCombinedMicrobench`), `hot.strict.validate`, `hot.debug.constancy`,
`hot.debug.postmutation`, `hot.diag.healDump`, `sirix.hot.routing.diag`. Test-only: `hot.debug.i6trace`,
`hot.soak.run` and its `hot.soak.*` parameters.

---

## 7. Known limits and open questions

### 7.1 Limits by construction

| Limit | Value | Source |
|---|---|---|
| entries per leaf | 512 | `hot/page/HOTLeafPage.java#MAX_ENTRIES` |
| key suffix, value | 65 535 bytes per length field; a value of more than 65 532 bytes does not fit a leaf of its own and is refused (FMT-309) | `hot/page/HOTLeafPage.java#MAX_KEY_VALUE_LENGTH`; `hot/AbstractHOTIndexWriter.java#splitLeafAndDischargeOverflow` |
| children per indirect page | 32 | `hot/page/HOTIndirectPage.java#MAX_NODE_ENTRIES` |
| discriminative bits per node | 32 (implied by int partial keys) | §2.6.3 |
| tree height | 64 | `hot/reader/HOTTrieReader.java#MAX_TREE_HEIGHT` |
| fragments per child reference | 255 | `page/PageKind.java#HOT_INDIRECT_PAGE` ("Too many page fragments to serialize") |
| node keys in posting indexes | < 2^48 | `hot/AbstractHOTIndexWriter.java#MAX_NODE_KEY` |
| CAS string bytes before framing | truncation and candidate re-checking as described in §2.4; stored framing in [On-disk format](DISK_FORMAT.md#cas-and-validtime-posting-chunks) | `CASKeySerializer.MAX_STRING_VALUE_BYTES` |
| cached posting list | 256 node keys | `hot/cache/HOTLookupCache.java#MAX_CACHED_NODE_KEYS` |
| bulk loader memory | ≈ n × (key bytes + 20), all in memory; bulk only into an empty tree | §4.7.2 |
| deletes | never shrink the tree; tombstones stay until a split or complete dump drops their image from the window | §4.6, §3.5 |
| stored HOT child references | 8 bytes of checksum per child; 1 byte and 8 per older image in the leaf image | §3.6 |

### 7.2 Open questions

1. **NAME keys of node keys from 2^40 on** (§2.5): the first byte of the chunk index is zero below
   that bound. Above it the name `a` in chunk 2^24 and the name `a` followed by U+0001 in chunk 0 have
   keys that differ only in a zero at the end, and the split of a leaf that holds both fails.
2. **Transaction state after a failed frontier splice**: `spliceCompleteFrontierIncrementally` throws
   after intent-log copies exist, and marks the transaction rollback-only itself only once its splice is published, while the insert arm of `doMutation` has no catch that marks the
   transaction rollback-only (`hot/AbstractHOTIndexWriter.java#doMutation`, `#spliceCompleteFrontierIncrementally`, `#trySpliceCompleteFrontier` ("if (published)")). Whether a
   higher layer does was not traced.
3. **Thread-safety of one index reader** across threads: the walk-state pool suggests yes, the storage
   reader contract says no (§4.9.5).
4. **Remaining excess height on skewed descending inserts**: see §2.6 for the normalization
   contract, regression bounds and remaining frontier-shape follow-up under issue #1457.
5. **I5 coverage for oversized mutation scopes** (§5.3 item 2).
6. **Height optimality** under multi-entry leaves is not established; the paper states the structure is
   not minimum-height (§5.3 item 3).

---

## 8. Existing documents: coverage and staleness

### 8.1 Map

This specification and its sibling documents used to cite code as hand-copied `File.java:line` ranges
that aged with every commit to the cited file. They are now symbol-anchored (`File.java#member`, §0.1),
so a citation survives edits to the file, and the documentation check refuses a line number or a symbol
that does not exist ([CONV-106](../spec/CONV-conventions.md#conv-106--documents-cite-code-by-symbol)).
Code that has been removed is named as `HOTTrieWriter.member`, without the citation form. The verdicts
below say how far a document describes the merged tree.

| Document | Covers | Verdict on the merged tree |
|---|---|---|
| `docs/DISK_FORMAT.md` | file layout, envelope, kind ids, index container pages, projection slot layout, CAS/VALIDTIME posting layout | owns posting key and marker formats; HOT page-body details and integrity limits remain in §3.6 |
| `docs/HOT_BULK_BUILD.md` | canonicity verdict, memory arithmetic, bulk vs incremental shape | historical probe shapes; current height contract is in §2.6; "zero-self-heal witness" and "Stage-3c machinery" (now `propagateStructuralSpliceUpSpine`) remain stale |
| `docs/HOT_FORMAL_FOUNDATION.md` | formal model, Theorems 1-3 | theorems current; §8 detect-and-rebuild not implemented; "right-padded keys" model (its model section) differs from unsigned-prefix order (§2.5); line references stale (for example its citation of `findChildIndex`) |
| `docs/HOT_INCREMENTAL_SPLIT_VERIFICATION.md` | Binna split proofs | archive note; design basis of `HOTIncrementalInsert`; does not cover SirixDB-specific handlers |
| `docs/HOT_PAPER_IMPOSSIBILITY.md` | impossibility of local fixes | historical paper draft; self-heal mechanism and figures stale; current height contract is in §2.6 |
| `docs/HOT_STRADDLE_GUARD_REMOVAL_PLAN.md` | removal of the straddle guard | historical design and review record; minimum-height arguments withdrawn; current height contract is in §2.6; rebuild descriptions and line references predate removal of `rebuildSubtree` |
| `docs/HOT_BETAISDISCBIT_REBUILD_ELIMINATION_PLAN.md` | β ∈ D cases without rebuild | **implemented**; status line and line references stale |
| `docs/HOT_REBUILD_FALLBACK_ELIMINATION_PLAN.md` | removal of rebuild fallbacks | implemented and exceeded; mentions `-Dhot.diag.healDump`, `detectAndHeal` and "heal machinery stays", all removed; `propagateRebuildUpSpine` is now `propagateStructuralSpliceUpSpine` |
| `docs/HOT_ADDENTRY_STRADDLE_FIX.md` | straddle guard + `rebuildSubtree` | self-declared superseded; historical |
| `docs/HOT_CAMPAIGN_RESULTS.md`, `HOT_EMPIRICAL_FAILURE_TABLE.md`, `HOT_INVARIANTS_CATALOG.md`, `HOT_OPERATIONS_INVARIANTS_MATRIX.md`, `HOT_EXISTING_CODE_AUDIT.md`, `HOT_FIX_DESIGN.md`, `HOT_FIX_DESIGN_V2.md`, `HOT_STRICT_BINNA_DESIGN.md`, `HOT_ROUTING_ENCODING_REWRITE.md`, `HOT_OPTION_B_PHASE_5_DESIGN.md`, `HOT_PHASE_4B_DIAGNOSIS.md`, `HOT_PHASE_7_DESIGN.md`, `HOT_PHASE_7Q_DESIGN.md`, `HOT_INCREMENTAL_PORT_PLAN.md` | the strict-Binna campaign on the removed `HOTTrieWriter` | historical (archive notes); `HOT_STRICT_BINNA_DESIGN.md` gates on `hot.debug.constancy`/`hot.strict.binna`, which nothing reads |
| `docs/HOT_WRITER_GETRECORD_AUDIT.md` | writer-side `getRecord` callers | historical; refers to removed `RBTreeReader`/`RBTreeWriter` |
| `docs/DEWEYID_HOT_INDEX_FORMAL_PROOF.md` | DeweyID encoding and a proposed DeweyID HOT index | encoding implemented; index not implemented; tier-3 constant wrong (§5.1) |
| `docs/RECORD_PATH_DEPINNING.md` | stamp-validated optimistic reads for record pages, modelled on HOT | background for §4.9.3 |
| `docs/KNOWN_LIMITATIONS.md` | disabled tests | stale for HOT: its line numbers into `HOTFormalVerificationTest.java` (the file is now ~1 700 lines) and `HOTIndexIntegrationTest.java` (the commented-out `@Disabled` has moved) no longer match; it cites a nonexistent `HOTSoakTest`; lists `HOTMicrobenchmark` as disabled although the file has no `@Disabled` annotation, only the word in its Javadoc; omits the fully qualified `@org.junit.jupiter.api.Disabled` of `HOTMergeSplitStressTest` (two methods) and of `HOTFormalVerificationTest` |

### 8.2 Code comments that contradict the code

- `hot/DiscriminativeBitComputer.java` class Javadoc ("Branchless computation") vs early exits.
- `hot/reader/HOTTrieReader.java#advanceToNextLeaf` and `#prefetchSiblingWindow` mention an io_uring prefetch that has no implementation
  in this repository.

### 8.3 Byte-order comments

The in-memory masks use big-endian key words (`hot/page/HOTLeafPage.java#buildPextIndex`,
`hot/page/HOTIndirectPage.java#computeMultiMaskPartialKey`). The page codec writes those masks
as little-endian `u64` values (see [endianness](DISK_FORMAT.md#endianness)).
