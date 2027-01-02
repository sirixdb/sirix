package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.node.LE;
import io.sirix.settings.Constants;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Slotted page layout (PostgreSQL/LeanStore-style: Header + Bitmap + Directory + Heap) for
 * {@link KeyValueLeafPage}.
 *
 * <p>
 * All page metadata, slot directory, and record data live in a single contiguous
 * {@link MemorySegment}. The persisted encoding and header-retention rationale are specified in
 * {@code docs/DISK_FORMAT.md} §§2 and 5.
 *
 * <h2>Page Layout (Runtime)</h2>
 * 
 * <pre>
 * Offset   Size      Field                      Disk?
 * ──────── ───────── ────────────────────────── ─────
 * 0        8         recordPageKey (long)        YES
 * 8        4         revision (int)              YES
 * 12       2         populatedCount (u16)        YES
 * 14       4         heapEnd (int)               YES
 * 18       4         heapUsed (int)              YES
 * 22       1         indexType (byte)             YES
 * 23       1         flags                       YES
 * 24       8         page salt                   YES
 * ──────── ───────── ────────────────────────── ─────
 * 32       128       slotBitmap (1024 bits)      YES
 * ─── DISK_HEADER_BITMAP_SIZE = 160 ────────── ─────
 * 160      128       preservationBitmap          NO (runtime-only)
 * ──────── ───────── ────────────────────────── ─────
 * 288      8192      slotDirectory (1024 × 8B)   NO (rebuilt on read)
 * ──────── ───────── ────────────────────────── ─────
 * 8480     ...       heap                        YES (slot-by-slot)
 * </pre>
 *
 * <h2>Slot Directory Entry (8 bytes each)</h2>
 * 
 * <pre>
 * Bytes 0-3: heapOffset (int) — offset into heap region (relative to HEAP_START)
 * Bytes 4-6: dataLength (3 bytes, unsigned) — total byte length of the record in the heap
 * Byte 7:   nodeKindId (1 byte) — NodeKind id for fast dispatch
 * </pre>
 *
 * <h2>Heap Record Format</h2>
 * 
 * <pre>
 * [nodeKind: 1 byte]
 * [fieldOffsetTable: fieldCount × 1 byte] — O(1) access to any field
 * [data region: varint fields + hash + optional payload]
 * </pre>
 */
public final class PageLayout {

  private PageLayout() {
    throw new AssertionError("Utility class");
  }

  // ==================== PAGE SIZING ====================

  /** Initial page allocation size (64 KB). */
  public static final int INITIAL_PAGE_SIZE = 64 * 1024;

  /** Maximum slots per page (must match Constants.NDP_NODE_COUNT). */
  public static final int SLOT_COUNT = Constants.NDP_NODE_COUNT; // 1024

  /** Slot count exponent: 2^10 = 1024 */
  public static final int SLOT_COUNT_EXPONENT = Constants.NDP_NODE_COUNT_EXPONENT; // 10

  // ==================== HEADER LAYOUT (32 bytes) ====================

  /** Total header size in bytes. */
  public static final int HEADER_SIZE = 32;

  /** Offset of recordPageKey (long, 8 bytes). */
  public static final int OFF_RECORD_PAGE_KEY = 0;

  /** Offset of revision (int, 4 bytes). */
  public static final int OFF_REVISION = 8;

  /** Offset of populatedCount (unsigned short, 2 bytes). */
  public static final int OFF_POPULATED_COUNT = 12;

  /** Offset of heapEnd (int, 4 bytes) — relative to HEAP_START. */
  public static final int OFF_HEAP_END = 14;

  /** Offset of heapUsed (int, 4 bytes) — bytes of live (non-abandoned) data. */
  public static final int OFF_HEAP_USED = 18;

  /** Offset of indexType (byte, 1 byte). */
  public static final int OFF_INDEX_TYPE = 22;

  /** Offset of flags (byte, 1 byte). */
  public static final int OFF_FLAGS = 23;

  /** Offset of the opaque record-page salt (8 bytes); zero in deterministic mode. */
  public static final int OFF_SALT = 24;

  /** @deprecated Use {@link #OFF_SALT}. */
  @Deprecated
  public static final int OFF_RESERVED = 24;

  // ==================== FLAGS ====================

  /** Flag bit 0: DeweyIDs are stored inline in records. */
  public static final int FLAG_DEWEY_IDS_STORED = 1;

  /** Flag bit 1: FSST symbol table is present. */
  public static final int FLAG_HAS_FSST_TABLE = 2;

  /**
   * Flag bit 2: every record is represented by the inline body/regions (no overflow references).
   * Positive certification keeps older V0 pages conservative: an absent bit means "unknown", never
   * permission to return a column-only answer.
   */
  public static final int FLAG_COMPLETE_COLUMN_COVERAGE = 4;

  // ==================== BITMAP LAYOUT (128 bytes) ====================

  /** Offset where the slot bitmap starts. */
  public static final int BITMAP_OFF = HEADER_SIZE; // 32

  /** Number of 64-bit words in the bitmap. */
  public static final int BITMAP_WORDS = 16;

  /** Total size of the bitmap region in bytes. */
  public static final int BITMAP_SIZE = BITMAP_WORDS * Long.BYTES; // 128

  // ==================== DISK FORMAT BOUNDARY ====================

  /**
   * Size of the on-disk header + bitmap region (V0 format). The serializer writes exactly these bytes
   * to disk. NEVER changes.
   */
  public static final int DISK_HEADER_BITMAP_SIZE = HEADER_SIZE + BITMAP_SIZE; // 160

  // ==================== PRESERVATION BITMAP (runtime-only, 128 bytes) ====================

  /** Offset where the runtime-only preservation bitmap starts. */
  public static final int PRESERVATION_BITMAP_OFF = DISK_HEADER_BITMAP_SIZE; // 160

  /** Total size of the preservation bitmap region in bytes. */
  public static final int PRESERVATION_BITMAP_SIZE = BITMAP_WORDS * Long.BYTES; // 128

  // ==================== SLOT DIRECTORY LAYOUT (8192 bytes) ====================

  /** Offset where the slot directory starts (after preservation bitmap). */
  public static final int DIR_OFF = PRESERVATION_BITMAP_OFF + PRESERVATION_BITMAP_SIZE; // 288

  /** Size of each directory entry in bytes. */
  public static final int DIR_ENTRY_SIZE = 8;

  /** Total size of the slot directory region in bytes. */
  public static final int DIR_SIZE = SLOT_COUNT * DIR_ENTRY_SIZE; // 8192

  // ==================== COMPACT DIRECTORY (on-disk only) ====================

  /**
   * Size of each compact on-disk directory entry: 10 bits of data length and 6 bits of node kind.
   *
   * <p>
   * The ordinary in-memory directory deliberately remains eight bytes per slot. This two-byte shape
   * is only the sequential wire directory rebuilt into that runtime representation on page load.
   */
  public static final int COMPACT_DIR_ENTRY_SIZE = Short.BYTES;

  /** Number of low bits occupied by the persisted node-kind id. */
  private static final int COMPACT_DIR_KIND_BITS = 6;

  /** Bits left for the record length in a two-byte compact directory entry. */
  private static final int COMPACT_DIR_DATA_BITS = Short.SIZE - COMPACT_DIR_KIND_BITS;

  /** Largest node-kind id representable by the compact wire directory. */
  public static final int MAX_COMPACT_DIR_NODE_KIND_ID = (1 << COMPACT_DIR_KIND_BITS) - 1;

  /**
   * Largest inline record length this wire format can express — the width of the entry's length
   * field, derived rather than restated, so widening the entry moves the ceiling in one place.
   */
  public static final int MAX_COMPACT_DIR_DATA_LENGTH = (1 << COMPACT_DIR_DATA_BITS) - 1;

  static {
    // The inline-record cap and the directory's reach are two names for one number. Letting them
    // drift silently truncates a committed page's directory entry, so the disagreement is fatal at
    // class load: a stale separately-compiled Constants is exactly the case a compile-time-only
    // check would miss.
    if (PageConstants.MAX_RECORD_SIZE > MAX_COMPACT_DIR_DATA_LENGTH) {
      throw new IllegalStateException(
          "MAX_RECORD_SIZE=" + PageConstants.MAX_RECORD_SIZE + " exceeds the compact directory's "
              + COMPACT_DIR_DATA_BITS + "-bit length field (max " + MAX_COMPACT_DIR_DATA_LENGTH + ")");
    }
  }

  /** Low-bit mask for the persisted node-kind id. */
  private static final int COMPACT_DIR_KIND_MASK = MAX_COMPACT_DIR_NODE_KIND_ID;

  /**
   * Pack one compact wire-directory entry.
   *
   * <p>
   * Inline records are capped at {@link PageConstants#MAX_RECORD_SIZE}; values beyond that are
   * represented by an {@link OverflowPage}. The current persisted node-kind id space ends below 64.
   * Enforcing both facts here makes a future threshold or kind-space expansion fail at the writer
   * boundary instead of truncating a committed page.
   */
  public static int packCompactDirEntry(final int dataLength, final int nodeKindId) {
    if (dataLength < 0 || dataLength > PageConstants.MAX_RECORD_SIZE || dataLength > MAX_COMPACT_DIR_DATA_LENGTH) {
      final int maxInlineLength = Math.min(PageConstants.MAX_RECORD_SIZE, MAX_COMPACT_DIR_DATA_LENGTH);
      throw new IllegalArgumentException(
          "compact-directory dataLength must be in [0," + maxInlineLength + "]: " + dataLength);
    }
    if (nodeKindId < 0 || nodeKindId > MAX_COMPACT_DIR_NODE_KIND_ID) {
      throw new IllegalArgumentException(
          "compact-directory nodeKindId must be in [0," + MAX_COMPACT_DIR_NODE_KIND_ID + "]: " + nodeKindId);
    }
    if (!isPersistedSlottedNodeKindId(nodeKindId)) {
      throw new IllegalArgumentException("unsupported compact-directory nodeKindId: " + nodeKindId);
    }
    if (dataLength == 0 && nodeKindId != 0) {
      throw new IllegalArgumentException("only the raw-record sentinel kind 0 may have dataLength 0");
    }
    return (dataLength << COMPACT_DIR_KIND_BITS) | nodeKindId;
  }

  /**
   * Whether an ID is legal in a persisted slotted-page directory.
   *
   * <p>
   * Zero is the generic/raw-record sentinel. Every nonzero ID must describe a flyweight record that
   * {@link FlyweightNodeFactory} can bind; merely fitting in six bits, or merely being assigned to
   * some non-flyweight {@code NodeKind}, is not sufficient.
   * </p>
   */
  public static boolean isPersistedSlottedNodeKindId(final int nodeKindId) {
    return nodeKindId == 0 || nodeKindId > 0 && nodeKindId <= MAX_COMPACT_DIR_NODE_KIND_ID
        && FlyweightNodeFactory.supportsNodeKindId(nodeKindId);
  }

  /** Unpack data length from a compact directory entry. */
  public static int unpackDataLength(final int packed) {
    return packed >>> COMPACT_DIR_KIND_BITS;
  }

  /** Unpack node kind ID from a compact directory entry. */
  public static int unpackNodeKindId(final int packed) {
    return packed & COMPACT_DIR_KIND_MASK;
  }

  /**
   * Store one checked compact-directory word in the page wire's big-endian byte order.
   */
  static void writeCompactDirEntry(final MemorySegment target, final long offset, final int dataLength,
      final int nodeKindId) {
    final int packed = packCompactDirEntry(dataLength, nodeKindId);
    target.set(LE.SHORT, offset, Short.reverseBytes((short) packed));
  }

  /**
   * Read one compact-directory word from the page wire and reject corrupt inline lengths.
   */
  static int readCompactDirEntry(final MemorySegment source, final long offset) {
    final int packed = Short.reverseBytes(source.get(LE.SHORT, offset)) & 0xFFFF;
    return validateCompactDirEntry(packed);
  }

  /** Read one compact-directory word from a byte-oriented page source. */
  static int readCompactDirEntry(final BytesIn<?> source) {
    final int packed = ((source.readByte() & 0xFF) << Byte.SIZE) | (source.readByte() & 0xFF);
    return validateCompactDirEntry(packed);
  }

  /** Validate an unsigned compact-directory word already read from a byte-oriented source. */
  static int validateCompactDirEntry(final int packed) {
    if ((packed & ~0xFFFF) != 0) {
      throw new IllegalArgumentException("compact-directory word is outside the unsigned-short range: " + packed);
    }
    final int dataLength = unpackDataLength(packed);
    if (dataLength < 0 || dataLength > MAX_COMPACT_DIR_DATA_LENGTH || dataLength > PageConstants.MAX_RECORD_SIZE) {
      throw new IllegalArgumentException("compact-directory dataLength is outside [0,"
          + Math.min(MAX_COMPACT_DIR_DATA_LENGTH, PageConstants.MAX_RECORD_SIZE) + "]: " + dataLength);
    }
    final int nodeKindId = unpackNodeKindId(packed);
    if (!isPersistedSlottedNodeKindId(nodeKindId)) {
      throw new IllegalArgumentException("unsupported compact-directory nodeKindId: " + nodeKindId);
    }
    if (dataLength == 0 && nodeKindId != 0) {
      throw new IllegalArgumentException("only the raw-record sentinel kind 0 may have dataLength 0");
    }
    return packed;
  }

  // ==================== HEAP LAYOUT ====================

  /** Offset where the heap region starts (bump-allocated forward). */
  public static final int HEAP_START = DIR_OFF + DIR_SIZE; // 8480

  // ==================== DIRECTORY ENTRY FIELD OFFSETS ====================

  /** Offset within a directory entry for the heap offset (int, 4 bytes). */
  private static final int DIRENTRY_OFF_HEAP_OFFSET = 0;

  /** Offset within a directory entry for dataLength (3 bytes) + nodeKindId (1 byte). */
  private static final int DIRENTRY_OFF_LENGTH_AND_KIND = 4;

  /** Sentinel value indicating an empty directory entry. */
  public static final int DIR_ENTRY_EMPTY = -1;

  // ==================== VALUE LAYOUTS ====================

  // Little-endian pinned (see io.sirix.node.LE): the header/bitmap block is bulk-copied to disk
  // verbatim, so its scalar byte order IS on-disk format, not an in-memory detail.
  private static final ValueLayout.OfLong JAVA_LONG_UNALIGNED = LE.LONG;

  private static final ValueLayout.OfInt JAVA_INT_UNALIGNED = LE.INT;

  private static final ValueLayout.OfShort JAVA_SHORT_UNALIGNED = LE.SHORT;

  // ==================== STATIC ASSERTIONS ====================

  static {
    assert DISK_HEADER_BITMAP_SIZE == HEADER_SIZE + BITMAP_SIZE
        : "DISK_HEADER_BITMAP_SIZE must equal HEADER_SIZE + BITMAP_SIZE";
  }

  // ==================== HEADER ACCESSORS ====================

  /**
   * Initialize the salt on the write path only. A nonzero header salt survives copying, cache
   * invalidation and reload without any reader work. Zero denotes an unsalted page, so map the random
   * source's zero to one with no retry.
   */
  static void initializeSalt(final MemorySegment page, final boolean enabled) {
    page.set(JAVA_LONG_UNALIGNED, OFF_SALT, saltForWrite(page, enabled));
  }

  /** Select a wire salt without mutating a speculative disposable frame. */
  static long saltForWrite(final MemorySegment page, final boolean enabled) {
    if (!enabled) {
      return 0L;
    }
    final long salt = page.get(JAVA_LONG_UNALIGNED, OFF_SALT);
    return salt == 0L
        ? nonzeroSalt(RecordPageSaltSource.current().nextSalt())
        : salt;
  }

  /** Keep the initialization marker out of random salts, including the rare zero draw. */
  static long nonzeroSalt(final long salt) {
    return salt == 0L
        ? 1L
        : salt;
  }

  /** Read the recordPageKey from the page header. */
  public static long getRecordPageKey(final MemorySegment page) {
    return page.get(JAVA_LONG_UNALIGNED, OFF_RECORD_PAGE_KEY);
  }

  /** Write the recordPageKey into the page header. */
  public static void setRecordPageKey(final MemorySegment page, final long key) {
    page.set(JAVA_LONG_UNALIGNED, OFF_RECORD_PAGE_KEY, key);
  }

  /** Read the revision from the page header. */
  public static int getRevision(final MemorySegment page) {
    return page.get(JAVA_INT_UNALIGNED, OFF_REVISION);
  }

  /** Write the revision into the page header. */
  public static void setRevision(final MemorySegment page, final int revision) {
    page.set(JAVA_INT_UNALIGNED, OFF_REVISION, revision);
  }

  /** Read the populated slot count from the page header. */
  public static int getPopulatedCount(final MemorySegment page) {
    return Short.toUnsignedInt(page.get(JAVA_SHORT_UNALIGNED, OFF_POPULATED_COUNT));
  }

  /** Write the populated slot count into the page header. */
  public static void setPopulatedCount(final MemorySegment page, final int count) {
    page.set(JAVA_SHORT_UNALIGNED, OFF_POPULATED_COUNT, (short) count);
  }

  /** Read the heap end position (relative to HEAP_START) from the page header. */
  public static int getHeapEnd(final MemorySegment page) {
    return page.get(JAVA_INT_UNALIGNED, OFF_HEAP_END);
  }

  /** Write the heap end position (relative to HEAP_START) into the page header. */
  public static void setHeapEnd(final MemorySegment page, final int heapEnd) {
    page.set(JAVA_INT_UNALIGNED, OFF_HEAP_END, heapEnd);
  }

  /** Read the heap used bytes from the page header. */
  public static int getHeapUsed(final MemorySegment page) {
    return page.get(JAVA_INT_UNALIGNED, OFF_HEAP_USED);
  }

  /** Write the heap used bytes into the page header. */
  public static void setHeapUsed(final MemorySegment page, final int heapUsed) {
    page.set(JAVA_INT_UNALIGNED, OFF_HEAP_USED, heapUsed);
  }

  /** Read the index type byte from the page header. */
  public static byte getIndexType(final MemorySegment page) {
    return page.get(ValueLayout.JAVA_BYTE, OFF_INDEX_TYPE);
  }

  /** Write the index type byte into the page header. */
  public static void setIndexType(final MemorySegment page, final byte indexType) {
    page.set(ValueLayout.JAVA_BYTE, OFF_INDEX_TYPE, indexType);
  }

  /** Read the flags byte from the page header. */
  public static byte getFlags(final MemorySegment page) {
    return page.get(ValueLayout.JAVA_BYTE, OFF_FLAGS);
  }

  /** Write the flags byte into the page header. */
  public static void setFlags(final MemorySegment page, final byte flags) {
    page.set(ValueLayout.JAVA_BYTE, OFF_FLAGS, flags);
  }

  /** Check if DeweyIDs are stored (flag bit 0). */
  public static boolean areDeweyIDsStored(final MemorySegment page) {
    return (getFlags(page) & FLAG_DEWEY_IDS_STORED) != 0;
  }

  /** Whether the flags of an on-disk header held in a byte array say that DeweyIDs are stored. */
  static boolean areDeweyIDsStored(final byte[] header) {
    return (getFlags(header) & FLAG_DEWEY_IDS_STORED) != 0;
  }

  /** Check if FSST symbol table is present (flag bit 1). */
  public static boolean hasFsstTable(final MemorySegment page) {
    return (getFlags(page) & FLAG_HAS_FSST_TABLE) != 0;
  }

  /** Whether column regions cover every record value on the page. */
  public static boolean hasCompleteColumnCoverage(final MemorySegment page) {
    return (getFlags(page) & FLAG_COMPLETE_COLUMN_COVERAGE) != 0;
  }

  // ==================== BITMAP ACCESSORS ====================

  /** Read a bitmap word (one of 16 longs). */
  public static long getBitmapWord(final MemorySegment page, final int wordIndex) {
    return page.get(JAVA_LONG_UNALIGNED, BITMAP_OFF + ((long) wordIndex << 3));
  }

  // ==================== ON-DISK HEADER HELD IN A BYTE ARRAY ====================
  //
  // The deserializer reads the 160-byte on-disk header into a byte array before the page's native
  // memory exists. It stays an array on purpose. Every MemorySegment accessor above is a thin wrapper
  // over one JDK access path whose receiver-type profile is process-wide. Record-path segment
  // accesses must use native memory; heap buffers use byte-array accessors. Wrapping the header as a
  // heap segment mixes receiver types and can make the JIT compile the column-region builders with
  // both branches and hoist a heap-only guard above their native loops, causing deoptimization.
  // Byte-array view handles keep the header off that path while remaining bounds-checked.

  /** Little-endian long view over a byte array, for the on-disk header; see the note above. */
  private static final VarHandle HEADER_LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  /** Little-endian int view over a byte array, for the on-disk header; see the note above. */
  private static final VarHandle HEADER_INT_LE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

  /** Little-endian short view over a byte array, for the on-disk header; see the note above. */
  private static final VarHandle HEADER_SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

  /** Read a bitmap word of an on-disk header held in a byte array. */
  public static long getBitmapWord(final byte[] header, final int wordIndex) {
    Objects.checkIndex(wordIndex, BITMAP_WORDS);
    return (long) HEADER_LONG_LE.get(header, BITMAP_OFF + (wordIndex << 3));
  }

  /** Read the populated slot count of an on-disk header held in a byte array. */
  public static int getPopulatedCount(final byte[] header) {
    return Short.toUnsignedInt((short) HEADER_SHORT_LE.get(header, OFF_POPULATED_COUNT));
  }

  /** The flags a 1.0 reader knows (FMT-245). */
  private static final int KNOWN_FLAGS = FLAG_DEWEY_IDS_STORED | FLAG_HAS_FSST_TABLE | FLAG_COMPLETE_COLUMN_COVERAGE;

  /** The flags of an on-disk header held in a byte array that a 1.0 reader does not know, or 0. */
  static int unknownFlags(final byte[] header) {
    return header[OFF_FLAGS] & 0xFF & ~KNOWN_FLAGS;
  }

  /**
   * Whether an on-disk header held in a byte array repeats these values, which precede it (FMT-245).
   */
  static boolean repeats(final byte[] header, final long recordPageKey, final int revision, final byte indexType) {
    return (long) HEADER_LONG_LE.get(header, OFF_RECORD_PAGE_KEY) == recordPageKey
        && (int) HEADER_INT_LE.get(header, OFF_REVISION) == revision && header[OFF_INDEX_TYPE] == indexType;
  }

  /** The end of the heap in memory that an on-disk header held in a byte array names (FMT-245). */
  static int getHeapEnd(final byte[] header) {
    return (int) HEADER_INT_LE.get(header, OFF_HEAP_END);
  }

  /** The bytes used of the heap in memory that an on-disk header held in a byte array names (FMT-245). */
  static int getHeapUsed(final byte[] header) {
    return (int) HEADER_INT_LE.get(header, OFF_HEAP_USED);
  }

  /** Read the flags byte of an on-disk header held in a byte array. */
  public static byte getFlags(final byte[] header) {
    return header[OFF_FLAGS];
  }

  /** Whether an on-disk header held in a byte array declares complete column coverage. */
  public static boolean hasCompleteColumnCoverage(final byte[] header) {
    return (getFlags(header) & FLAG_COMPLETE_COLUMN_COVERAGE) != 0;
  }

  /** Copy the slot bitmap of an on-disk header held in a byte array into {@code dest}. */
  public static void copyBitmapTo(final byte[] header, final long[] dest) {
    for (int i = 0; i < BITMAP_WORDS; i++) {
      dest[i] = getBitmapWord(header, i);
    }
  }

  /** Write a bitmap word (one of 16 longs). */
  public static void setBitmapWord(final MemorySegment page, final int wordIndex, final long word) {
    page.set(JAVA_LONG_UNALIGNED, BITMAP_OFF + ((long) wordIndex << 3), word);
  }

  /** Check if a slot is populated in the bitmap. */
  public static boolean isSlotPopulated(final MemorySegment page, final int slotIndex) {
    final long word = getBitmapWord(page, slotIndex >>> 6);
    return (word & (1L << (slotIndex & 63))) != 0;
  }

  /** Set a slot's bit in the bitmap. */
  public static void markSlotPopulated(final MemorySegment page, final int slotIndex) {
    final int wordIndex = slotIndex >>> 6;
    final long word = getBitmapWord(page, wordIndex);
    setBitmapWord(page, wordIndex, word | (1L << (slotIndex & 63)));
  }

  /** Clear a slot's bit in the bitmap. */
  public static void clearSlotPopulated(final MemorySegment page, final int slotIndex) {
    final int wordIndex = slotIndex >>> 6;
    final long word = getBitmapWord(page, wordIndex);
    setBitmapWord(page, wordIndex, word & ~(1L << (slotIndex & 63)));
  }

  /**
   * Count populated slots using Long.bitCount across all bitmap words.
   *
   * @return number of populated slots (0 to 1024)
   */
  public static int countPopulatedSlots(final MemorySegment page) {
    int count = 0;
    for (int i = 0; i < BITMAP_WORDS; i++) {
      count += Long.bitCount(getBitmapWord(page, i));
    }
    return count;
  }

  /**
   * Copy the entire bitmap from the page into a Java long[] array. Useful for snapshot/iteration
   * without repeated segment access.
   */
  public static void copyBitmapTo(final MemorySegment page, final long[] dest) {
    for (int i = 0; i < BITMAP_WORDS; i++) {
      dest[i] = getBitmapWord(page, i);
    }
  }

  /**
   * Write the entire bitmap from a Java long[] array into the page.
   */
  public static void copyBitmapFrom(final MemorySegment page, final long[] src) {
    for (int i = 0; i < BITMAP_WORDS; i++) {
      setBitmapWord(page, i, src[i]);
    }
  }

  // ==================== PRESERVATION BITMAP ACCESSORS ====================

  /**
   * Check if a slot is marked for preservation in the runtime-only preservation bitmap. Used by
   * DIFFERENTIAL/INCREMENTAL/SLIDING_SNAPSHOT versioning at commit time.
   */
  public static boolean isSlotPreserved(final MemorySegment page, final int slotIndex) {
    final long word = page.get(JAVA_LONG_UNALIGNED, PRESERVATION_BITMAP_OFF + ((long) (slotIndex >>> 6) << 3));
    return (word & (1L << (slotIndex & 63))) != 0;
  }

  /**
   * Mark a slot for preservation in the runtime-only preservation bitmap.
   */
  public static void markSlotPreserved(final MemorySegment page, final int slotIndex) {
    final int wordIndex = slotIndex >>> 6;
    final long offset = PRESERVATION_BITMAP_OFF + ((long) wordIndex << 3);
    final long word = page.get(JAVA_LONG_UNALIGNED, offset);
    page.set(JAVA_LONG_UNALIGNED, offset, word | (1L << (slotIndex & 63)));
  }

  /**
   * Clear the entire preservation bitmap (set all 128 bytes to 0).
   */
  public static void clearPreservationBitmap(final MemorySegment page) {
    page.asSlice(PRESERVATION_BITMAP_OFF, PRESERVATION_BITMAP_SIZE).fill((byte) 0);
  }

  /**
   * Check if any slot is marked for preservation.
   */
  public static boolean hasPreservedSlots(final MemorySegment page) {
    for (int i = 0; i < BITMAP_WORDS; i++) {
      if (page.get(JAVA_LONG_UNALIGNED, PRESERVATION_BITMAP_OFF + ((long) i << 3)) != 0) {
        return true;
      }
    }
    return false;
  }

  // ==================== SLOT DIRECTORY ACCESSORS ====================

  /**
   * Compute the absolute byte offset of a slot directory entry.
   */
  public static long dirEntryOffset(final int slotIndex) {
    return DIR_OFF + (long) slotIndex * DIR_ENTRY_SIZE;
  }

  /**
   * Read the heap offset from a slot directory entry. Returns {@link #DIR_ENTRY_EMPTY} if the slot is
   * not populated (caller must check bitmap first for correctness).
   */
  public static int getDirHeapOffset(final MemorySegment page, final int slotIndex) {
    return page.get(JAVA_INT_UNALIGNED, dirEntryOffset(slotIndex) + DIRENTRY_OFF_HEAP_OFFSET);
  }

  /**
   * Where the record of a populated slot starts, counted from the start of its page, for a loop that
   * checks the place itself.
   *
   * @param memory a segment that has the whole page
   * @param pageAt where the page starts in it
   * @param slotIndex the slot index (0-1023)
   */
  public static long getRecordOffset(final MemorySegment memory, final long pageAt, final int slotIndex) {
    return HEAP_START + Integer.toUnsignedLong(
        memory.get(JAVA_INT_UNALIGNED, pageAt + (DIRENTRY_OFF_HEAP_OFFSET + dirEntryOffset(slotIndex))));
  }

  /**
   * Read the data length from a slot directory entry. The length is stored in 3 bytes (unsigned,
   * big-endian packing within the 4-byte field). Byte layout:
   * [dataLength_b2][dataLength_b1][dataLength_b0][nodeKindId]
   *
   * @return data length in bytes (0 to 16,777,215)
   */
  public static int getDirDataLength(final MemorySegment page, final int slotIndex) {
    final long base = dirEntryOffset(slotIndex) + DIRENTRY_OFF_LENGTH_AND_KIND;
    // Read 4 bytes as int, mask off the lowest byte (nodeKindId)
    final int packed = page.get(JAVA_INT_UNALIGNED, base);
    return packed >>> 8; // top 3 bytes = data length
  }

  /**
   * Read the node kind ID from a slot directory entry (lowest byte of the 4-byte field).
   *
   * @return node kind ID (0-255)
   */
  public static int getDirNodeKindId(final MemorySegment page, final int slotIndex) {
    final long base = dirEntryOffset(slotIndex) + DIRENTRY_OFF_LENGTH_AND_KIND;
    final int packed = page.get(JAVA_INT_UNALIGNED, base);
    return packed & 0xFF;
  }

  /**
   * Read a whole 8-byte slot directory entry in ONE access.
   *
   * <p>
   * The entry holds the heap offset and the packed length+kind in adjacent ints, and the cursor's
   * same-page bind needs both. Reading them separately costs two bounds-checked {@code MemorySegment}
   * accesses on the hottest step of a traversal — measured at 48.9 % of warm scan CPU in
   * {@code AbstractNodeReadOnlyTrx.moveToSingleton}, with segment bounds checking a further 7.5 %.
   * This is the read counterpart of {@link #setDirEntry}, which already packs the same two halves
   * into a single long write, and it makes the same little-endian assumption that method documents
   * and asserts.
   *
   * @param page the page segment
   * @param slotIndex the slot index
   * @return the raw entry; decode with {@link #dirEntryHeapOffset}, {@link #dirEntryDataLength}, and
   *         {@link #dirEntryNodeKindId}
   */
  public static long getDirEntry(final MemorySegment page, final int slotIndex) {
    assert DIRENTRY_OFF_HEAP_OFFSET == 0 && DIRENTRY_OFF_LENGTH_AND_KIND == 4
        : "packed getDirEntry assumes hot-then-cold field order";
    return page.get(JAVA_LONG_UNALIGNED, dirEntryOffset(slotIndex));
  }

  /** Heap offset out of a {@link #getDirEntry} result. */
  public static int dirEntryHeapOffset(final long entry) {
    return (int) entry;
  }

  /** Data length out of a {@link #getDirEntry} result; 0 denotes an empty directory slot. */
  public static int dirEntryDataLength(final long entry) {
    return (int) (entry >>> 40);
  }

  /** Node kind id out of a {@link #getDirEntry} result; 0 means "not a flyweight slot". */
  public static int dirEntryNodeKindId(final long entry) {
    return (int) (entry >>> 32) & 0xFF;
  }

  /**
   * Write a complete slot directory entry.
   *
   * @param page the page MemorySegment
   * @param slotIndex the slot index (0 to SLOT_COUNT-1)
   * @param heapOffset offset into the heap region (relative to HEAP_START)
   * @param dataLength total byte length of the record in the heap (0 to 16,777,215)
   * @param nodeKindId NodeKind ordinal (0 to 255)
   */
  public static void setDirEntry(final MemorySegment page, final int slotIndex, final int heapOffset,
      final int dataLength, final int nodeKindId) {
    final long base = dirEntryOffset(slotIndex);
    // Pack heapOffset (low 32 bits) + lengthAndKind (high 32 bits) into one
    // unaligned long write — halves the VarHandle dispatch on the dir-rebuild
    // hot path during page deserialization. On little-endian (x86_64) the
    // lower 32 bits land at base+0..3 (= DIRENTRY_OFF_HEAP_OFFSET) and the
    // upper 32 bits land at base+4..7 (= DIRENTRY_OFF_LENGTH_AND_KIND), which
    // matches the field layout. The asserts below catch any future change.
    assert DIRENTRY_OFF_HEAP_OFFSET == 0 && DIRENTRY_OFF_LENGTH_AND_KIND == 4
        : "packed setDirEntry assumes hot-then-cold field order";
    final int packed = (dataLength << 8) | (nodeKindId & 0xFF);
    final long entry = ((long) heapOffset & 0xFFFFFFFFL) | (((long) packed) << 32);
    page.set(JAVA_LONG_UNALIGNED, base, entry);
  }

  /**
   * Clear a slot directory entry (set to all zeros).
   */
  public static void clearDirEntry(final MemorySegment page, final int slotIndex) {
    final long base = dirEntryOffset(slotIndex);
    page.set(JAVA_LONG_UNALIGNED, base, 0L);
  }

  // ==================== HEAP MANAGEMENT ====================

  /**
   * Compute the absolute byte offset for a heap-relative offset.
   *
   * @param heapRelativeOffset offset relative to HEAP_START
   * @return absolute byte offset in the page
   */
  public static long heapAbsoluteOffset(final int heapRelativeOffset) {
    return HEAP_START + (long) heapRelativeOffset;
  }

  /**
   * Allocate space in the heap using bump allocation. Updates the heapEnd in the page header.
   *
   * @param page the page MemorySegment
   * @param size number of bytes to allocate
   * @return heap-relative offset of the allocated region
   * @throws IllegalStateException if the page doesn't have enough space
   */
  public static int allocateHeap(final MemorySegment page, final int size) {
    final int heapEnd = getHeapEnd(page);
    final int newHeapEnd = heapEnd + size;

    // Check if we've exceeded the page capacity (use long arithmetic to prevent int overflow)
    if ((long) HEAP_START + newHeapEnd > page.byteSize()) {
      throw new IllegalStateException("Heap overflow: need " + ((long) HEAP_START + newHeapEnd) + " bytes but page is "
          + page.byteSize() + " bytes");
    }

    setHeapEnd(page, newHeapEnd);
    // Update heapUsed (for live data tracking — initially same as heapEnd)
    setHeapUsed(page, getHeapUsed(page) + size);
    return heapEnd;
  }

  /**
   * Get the remaining heap capacity in bytes.
   *
   * @param page the page MemorySegment
   * @return remaining bytes available for heap allocation
   */
  public static int heapCapacityRemaining(final MemorySegment page) {
    return (int) page.byteSize() - HEAP_START - getHeapEnd(page);
  }

  /**
   * Compute the heap fragmentation ratio.
   *
   * @return ratio of dead space to total allocated (0.0 = no fragmentation, 1.0 = all dead)
   */
  public static double heapFragmentation(final MemorySegment page) {
    final int heapEnd = getHeapEnd(page);
    if (heapEnd == 0) {
      return 0.0;
    }
    final int heapUsed = getHeapUsed(page);
    return 1.0 - ((double) heapUsed / heapEnd);
  }

  // ==================== PAGE INITIALIZATION ====================

  /**
   * Initialize a fresh page MemorySegment with default header values. Zeroes the bitmap and directory
   * regions.
   *
   * @param page the page MemorySegment (must be at least INITIAL_PAGE_SIZE)
   * @param recordPageKey the page key
   * @param revision the revision number
   * @param indexType the index type byte
   * @param areDeweyIDs whether DeweyIDs will be stored
   */
  public static void initializePage(final MemorySegment page, final long recordPageKey, final int revision,
      final byte indexType, final boolean areDeweyIDs) {
    // Clear header + bitmap + directory (all zeros)
    page.asSlice(0, HEAP_START).fill((byte) 0);

    // Write header fields
    setRecordPageKey(page, recordPageKey);
    setRevision(page, revision);
    setPopulatedCount(page, 0);
    setHeapEnd(page, 0);
    setHeapUsed(page, 0);
    setIndexType(page, indexType);
    byte flags = 0;
    if (areDeweyIDs) {
      flags |= (byte) FLAG_DEWEY_IDS_STORED;
    }
    setFlags(page, flags);
  }

  // ==================== PAGE RESIZING ====================

  /**
   * Compute the new page size for growth (doubling strategy).
   *
   * @param currentSize the current page size
   * @param needed the minimum total size needed
   * @return the new page size (at least needed, typically 2x current)
   */
  public static int computeGrowthSize(final int currentSize, final int needed) {
    int newSize = currentSize;
    while (newSize < needed) {
      newSize <<= 1; // double
    }
    return newSize;
  }

  // ==================== RECORD OFFSET TABLE ====================

  /**
   * Read a field offset from a record's offset table. The offset table starts at recordBase + 1
   * (after the nodeKind byte).
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of the record start
   * @param fieldIndex the field index (0 to fieldCount-1)
   * @return the field offset (0-255) relative to the data region start
   */
  public static int readFieldOffset(final MemorySegment page, final long recordBase, final int fieldIndex) {
    return page.get(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex) & 0xFF;
  }

  /**
   * Write a field offset into a record's offset table.
   *
   * <p>
   * The table entry is a single unsigned byte, so offsets are limited to 0-255. Current layouts keep
   * the one unbounded (variable-length value) field last so preceding offsets stay in range; the
   * guard turns a violation of that invariant into a loud error instead of a silently truncated
   * offset that corrupts the record.
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of the record start
   * @param fieldIndex the field index (0 to fieldCount-1)
   * @param offset the field offset (0-255) relative to the data region start
   * @throws IllegalStateException if the offset exceeds the unsigned-byte range of the table entry
   */
  public static void writeFieldOffset(final MemorySegment page, final long recordBase, final int fieldIndex,
      final int offset) {
    if ((offset & ~0xFF) != 0) {
      throw new IllegalStateException("Record field offset " + offset + " for field " + fieldIndex
          + " exceeds the 1-byte offset-table range (0-255)");
    }
    page.set(ValueLayout.JAVA_BYTE, recordBase + 1 + fieldIndex, (byte) offset);
  }

  /**
   * Compute the absolute offset of the data region for a record. Data region starts after: [nodeKind:
   * 1 byte] + [offset table: fieldCount bytes].
   *
   * @param recordBase absolute byte offset of the record start
   * @param fieldCount number of fields in the offset table
   * @return absolute byte offset where the data region begins
   */
  public static long dataRegionStart(final long recordBase, final int fieldCount) {
    return recordBase + 1 + fieldCount;
  }

  /**
   * Read the nodeKind byte from a record in the heap.
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of the record start
   * @return the nodeKind byte
   */
  public static byte readRecordKind(final MemorySegment page, final long recordBase) {
    return page.get(ValueLayout.JAVA_BYTE, recordBase);
  }

  /**
   * Write the nodeKind byte for a record in the heap.
   *
   * @param page the page MemorySegment
   * @param recordBase absolute byte offset of the record start
   * @param kindId the nodeKind byte
   */
  public static void writeRecordKind(final MemorySegment page, final long recordBase, final byte kindId) {
    page.set(ValueLayout.JAVA_BYTE, recordBase, kindId);
  }

  // ==================== DEWEY ID INLINE SUPPORT ====================

  /**
   * Size of the DeweyID length trailer appended to each heap allocation when FLAG_DEWEY_IDS_STORED is
   * set. Unsigned 16-bit (0-65535).
   */
  public static final int DEWEY_ID_TRAILER_SIZE = 2;

  /**
   * The longest encoded DeweyID a slot can hold. The body of a record that does not fit beside it
   * moves to an {@link OverflowPage}; the DeweyID itself always stays in the page.
   */
  public static final int MAX_DEWEY_ID_BYTES = PageConstants.MAX_RECORD_SIZE - DEWEY_ID_TRAILER_SIZE;

  /**
   * The longest encoded DeweyID of a JSON resource. The page keeps the fields of an object field's
   * record beside its DeweyID, whatever moves to an {@link OverflowPage}. They take at most 116
   * bytes: the kind, 12 offsets, the hash and 95 bytes of variable-length keys, revisions and counts.
   */
  public static final int MAX_JSON_DEWEY_ID_BYTES = MAX_DEWEY_ID_BYTES - 128;

  /**
   * Read the DeweyID length from the trailer at the end of a slot's heap allocation. Returns 0 if
   * DeweyIDs are not stored or the slot has no DeweyID.
   *
   * @param page the page MemorySegment
   * @param slotIndex the slot index
   * @return DeweyID data length in bytes (0 if none)
   */
  public static int getDeweyIdLength(final MemorySegment page, final int slotIndex) {
    if (!areDeweyIDsStored(page)) {
      return 0;
    }
    final int dataLength = getDirDataLength(page, slotIndex);
    if (dataLength < DEWEY_ID_TRAILER_SIZE) {
      return 0;
    }
    final int heapOffset = getDirHeapOffset(page, slotIndex);
    final long trailerPos = heapAbsoluteOffset(heapOffset) + dataLength - DEWEY_ID_TRAILER_SIZE;
    return Short.toUnsignedInt(page.get(JAVA_SHORT_UNALIGNED, trailerPos));
  }

  /**
   * Get the record-only data length (excluding DeweyID data and trailer). When DeweyIDs are not
   * stored, this equals the full dataLength.
   *
   * @param page the page MemorySegment
   * @param slotIndex the slot index
   * @return record-only byte length
   */
  public static int getRecordOnlyLength(final MemorySegment page, final int slotIndex) {
    final int dataLength = getDirDataLength(page, slotIndex);
    if (!areDeweyIDsStored(page)) {
      return dataLength;
    }
    if (dataLength < DEWEY_ID_TRAILER_SIZE) {
      return dataLength;
    }
    final int deweyIdLen = getDeweyIdLength(page, slotIndex);
    return dataLength - deweyIdLen - DEWEY_ID_TRAILER_SIZE;
  }

  /**
   * Get the DeweyID data from a slot's heap allocation as a MemorySegment slice. Returns null if the
   * slot has no DeweyID.
   *
   * @param page the page MemorySegment
   * @param slotIndex the slot index
   * @return MemorySegment slice containing DeweyID bytes, or null
   */
  public static MemorySegment getDeweyId(final MemorySegment page, final int slotIndex) {
    final int deweyIdLen = getDeweyIdLength(page, slotIndex);
    if (deweyIdLen == 0) {
      return null;
    }
    final int dataLength = getDirDataLength(page, slotIndex);
    final int heapOffset = getDirHeapOffset(page, slotIndex);
    // DeweyID data is between record data and the 2-byte trailer
    final long deweyIdStart = heapAbsoluteOffset(heapOffset) + dataLength - DEWEY_ID_TRAILER_SIZE - deweyIdLen;
    return page.asSlice(deweyIdStart, deweyIdLen);
  }

  /**
   * Write a 2-byte DeweyID length trailer (u16) at the end of a heap allocation.
   *
   * @param page the page MemorySegment
   * @param absEnd absolute byte position of the allocation end (where trailer goes)
   * @param deweyIdLen length of the DeweyID data (0 if none)
   */
  public static void writeDeweyIdTrailer(final MemorySegment page, final long absEnd, final int deweyIdLen) {
    page.set(JAVA_SHORT_UNALIGNED, absEnd - DEWEY_ID_TRAILER_SIZE, (short) deweyIdLen);
  }

  // ==================== COMPACTION ====================

  /**
   * Check whether the heap needs compaction. Returns true when dead space exceeds the compaction
   * threshold (25%).
   */
  public static boolean needsCompaction(final MemorySegment page) {
    return heapFragmentation(page) > 0.25;
  }
}
