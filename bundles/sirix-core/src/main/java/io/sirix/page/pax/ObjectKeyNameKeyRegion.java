/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.exception.SirixIOException;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Dict-encoded PAX region for OBJECT_KEY nameKey values. Stores the nameKey ONLY here — the
 * in-record varint is zeroed at serialize time so the page is smaller overall.
 *
 * <h2>Wire format</h2>
 * 
 * <pre>
 *   byte   numUnique        // distinct nameKeys (typically 5-10)
 *   int[numUnique] dictKeys // the unique nameKeys (little-endian)
 *   short  okCount          // number of OBJECT_KEY slots
 *   long[16] objectKeyBitmap // which of the 1024 slots are OBJECT_KEY
 *   byte[okCount] dictIds   // per-OBJECT_KEY dict index, bitmap order
 * </pre>
 *
 * <p>
 * For ~465 OBJECT_KEY slots × 5 unique nameKeys: 1 + 20 + 2 + 128 + 465 = 616 bytes. Much smaller
 * than the in-record varint storage it replaces (~930 bytes of nameKey varints + field-offset
 * bytes). LZ4 compresses the dictIds column (5 repeating values) to near zero.
 */
public final class ObjectKeyNameKeyRegion {

  /** A page has exactly this many addressable slots. */
  private static final int MAX_SLOTS = 1024;

  /** Returned by {@link #encodeInto} when the dictionary cannot represent the input. */
  public static final int ENCODE_FAILED = -1;

  private static final VectorSpecies<Byte> BYTE_SPECIES = ByteVector.SPECIES_PREFERRED;
  private static final int LANES = BYTE_SPECIES.length();

  /**
   * Whether the SIMD dict-id loops may run. Under a GraalVM NATIVE IMAGE the compiler miscompiles
   * {@code ByteVector.fromMemorySegment} over a NATIVE segment (it addresses the segment as
   * heap-backed and segfaults — oracle/graal#14255, reproduced only in this compilation context), so
   * the scalar tails serve the whole range there. {@code -Dsirix.pax.scalarOnly=true} forces the same
   * on the JVM for A/B measurement.
   *
   * <p>
   * The native-image half must be TESTED, not assumed: this field claimed the image was excluded
   * "because the imagecode property is set at build-time class initialization" while reading only
   * {@code sirix.pax.scalarOnly}, which nothing in the tree sets — so every image built with
   * {@code --add-modules=jdk.incubator.vector} (sirix-rest-api/build.gradle) ran the very loops the
   * comment said were disabled. {@link #vectorLoopsEnabled()} composes both terms and is exercised by
   * {@code ObjectKeyNameKeyRegionTest}.
   * </p>
   *
   * <p>
   * Stays a {@code static final} so the loop guard folds away: on HotSpot the JIT drops the dead
   * branch, in an image the loops are removed at build time.
   * </p>
   */
  private static final boolean VECTOR_OK = vectorLoopsEnabled();

  /**
   * The {@link #VECTOR_OK} decision, readable live so a test can pin BOTH of its terms. Package
   * private for that test only; production code reads the folded constant.
   *
   * @return whether the SIMD dict-id loops may run in this process
   */
  static boolean vectorLoopsEnabled() {
    return !Boolean.getBoolean("sirix.pax.scalarOnly") && !inNativeImage();
  }

  /**
   * Whether we are running inside a GraalVM native image. The
   * {@code org.graalvm.nativeimage.imagecode} property is set to {@code "buildtime"} by the image
   * builder and {@code "runtime"} inside the image, and is never set on HotSpot; checking presence
   * (not a value) keeps the answer correct even when this class initializes at image build time, and
   * avoids a compile dependency on the GraalVM SDK's {@code ImageInfo}.
   *
   * @return whether this process is a native image
   */
  private static boolean inNativeImage() {
    return System.getProperty("org.graalvm.nativeimage.imagecode") != null;
  }

  // Array VarHandles for the ENCODE path, which builds its output in a byte[] before the region
  // table copies it off-heap. Reads go through the payload segment instead (see the accessors
  // below): payloads are native now, so there is no ofArray wrapper left to avoid.
  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

  private static long getLong(final MemorySegment buf, final long off) {
    return buf.get(LE.LONG, off);
  }

  private static int getInt(final MemorySegment buf, final long off) {
    return buf.get(LE.INT, off);
  }

  private static int getShortU(final MemorySegment buf, final long off) {
    return buf.get(LE.SHORT, off) & 0xFFFF;
  }

  private ObjectKeyNameKeyRegion() {}

  /** Node kinds of a named member: true or false, number, text, null, object, array. */
  private static final int FIRST_NAMED_KIND = NodeKind.OBJECT_NAMED_BOOLEAN.getId();
  private static final int LAST_NAMED_KIND = NodeKind.OBJECT_NAMED_ARRAY.getId();
  private static final long TEXT_AND_NULL_KINDS =
      1L << NodeKind.OBJECT_NAMED_STRING.getId() | 1L << NodeKind.OBJECT_NAMED_NULL.getId();

  /** The names from this dictionary position on share one bit of {@link #namesOfOtherValues}. */
  private static final int SHARED_NAME_BIT = 63;

  /**
   * The names under which this page holds a value that is neither a text nor null, one bit for each
   * dictionary position (QRY-208).
   *
   * @param directory the slot directory of the page body, two bytes for each populated slot in slot
   *        order, whose low six bits are the node kind
   * @param slots how many slots it describes
   * @return the names; all of them if the directory does not describe the members of this column
   */
  public static long namesOfOtherValues(final MemorySegment payload, final byte[] directory, final int slots) {
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    final int members = numUnique == 0
        ? 0
        : getShortU(payload, countOffset(numUnique));
    final int dictIdsOff = dictIdsOffset(numUnique);
    long names = 0L;
    int member = 0;
    for (int slot = 0; slot < slots; slot++) {
      final int kind = directory[2 * slot + 1] & 0x3F;
      if (kind >= FIRST_NAMED_KIND && kind <= LAST_NAMED_KIND) {
        if (member == members) {
          return -1L;
        }
        if ((TEXT_AND_NULL_KINDS >>> kind & 1L) == 0L) {
          final int name = payload.get(ValueLayout.JAVA_BYTE, dictIdsOff + member) & 0xFF;
          names |= 1L << Math.min(name, SHARED_NAME_BIT);
        }
        member++;
      }
    }
    return member == members
        ? names
        : -1L;
  }

  /**
   * Whether {@code names}, a result of {@link #namesOfOtherValues}, has the field {@code fieldKey}.
   */
  public static boolean isNameIn(final MemorySegment payload, final int fieldKey, final long names) {
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    for (int name = 0; name < numUnique; name++) {
      if (getInt(payload, 1 + name * 4) == fieldKey) {
        return (names >>> Math.min(name, SHARED_NAME_BIT) & 1L) != 0L;
      }
    }
    return false;
  }

  /**
   * Encode from parallel arrays (bitmap order).
   */
  public static byte[] encode(final int[] nameKeys, final int[] slots, final int count) {
    final EncodeScratch scratch = ENCODE_SCRATCH.get();
    final int encodedLength = encodeInto(nameKeys, slots, count, scratch.output);
    return encodedLength == ENCODE_FAILED
        ? null
        : Arrays.copyOf(scratch.output, encodedLength);
  }

  /**
   * Encode into caller-owned reusable storage.
   *
   * <p>
   * The returned prefix is valid only until the caller reuses {@code out}. A caller retaining the
   * payload must copy it before then; {@link RegionTable#set(byte, byte[], int)} does exactly that.
   * The method allocates only on the first call made by a thread, when its dictionary/bitmap scratch
   * is initialized.
   *
   * @return bytes written, or {@link #ENCODE_FAILED} when more than 255 distinct name keys are
   *         present
   */
  public static int encodeInto(final int[] nameKeys, final int[] slots, final int count, final byte[] out) {
    if (nameKeys == null || slots == null || out == null) {
      throw new NullPointerException("nameKeys, slots, and out must be non-null");
    }
    if (count < 0 || count > MAX_SLOTS || count > nameKeys.length || count > slots.length) {
      throw new IllegalArgumentException(
          "count=" + count + " nameKeys.length=" + nameKeys.length + " slots.length=" + slots.length);
    }

    final EncodeScratch scratch = ENCODE_SCRATCH.get();
    final int[] dict = scratch.dict;
    final byte[] dictIds = scratch.dictIds;

    // Build dict.
    int numUnique = 0;
    for (int i = 0; i < count; i++) {
      final int nk = nameKeys[i];
      int id = -1;
      for (int j = 0; j < numUnique; j++) {
        if (dict[j] == nk) {
          id = j;
          break;
        }
      }
      if (id < 0) {
        if (numUnique >= 255) {
          return ENCODE_FAILED;
        }
        id = numUnique;
        dict[numUnique++] = nk;
      }
      dictIds[i] = (byte) id;
    }

    // Build OBJECT_KEY bitmap.
    final long[] bitmap = scratch.bitmap;
    Arrays.fill(bitmap, 0L);
    for (int i = 0; i < count; i++) {
      final int slot = slots[i];
      if (slot < 0 || slot >= MAX_SLOTS) {
        throw new IllegalArgumentException("slot " + slot + " at index " + i + " is outside [0, 1024)");
      }
      bitmap[slot >>> 6] |= 1L << (slot & 63);
    }

    // Wire.
    final int size = dictIdsOffset(numUnique) + count;
    if (out.length < size) {
      throw new IllegalArgumentException("output too small: " + out.length + " bytes for " + size);
    }
    out[0] = (byte) numUnique;
    int off = 1;
    for (int i = 0; i < numUnique; i++) {
      INT_LE.set(out, off, dict[i]);
      off += 4;
    }
    SHORT_LE.set(out, off, (short) count);
    off += 2;
    for (int i = 0; i < 16; i++) {
      LONG_LE.set(out, off, bitmap[i]);
      off += 8;
    }
    System.arraycopy(dictIds, 0, out, off, count);
    return size;
  }

  /** Maximum output bytes for a valid page prefix containing {@code count} slots. */
  public static int maxEncodedSize(final int count) {
    if (count < 0 || count > MAX_SLOTS) {
      throw new IllegalArgumentException("count=" + count);
    }
    return dictIdsOffset(Math.min(count, 255)) + count;
  }

  /** Per-thread mutable state; no reference to it escapes an encode call. */
  private static final class EncodeScratch {
    private final int[] dict = new int[256];
    private final byte[] dictIds = new byte[MAX_SLOTS];
    private final long[] bitmap = new long[16];
    private final byte[] output = new byte[maxEncodedSize(MAX_SLOTS)];
  }

  private static final ThreadLocal<EncodeScratch> ENCODE_SCRATCH = ThreadLocal.withInitial(EncodeScratch::new);

  // ── wire layout ─────────────────────────────────────────────────────────────
  // byte numUnique
  // int[numUnique] dictKeys
  // short okCount
  // long[16] slot bitmap (BITMAP_BYTES)
  // byte[okCount] dictIds, in bitmap order
  //
  // The offsets below are the ONE derivation of that layout. Eight kernels used to inline the
  // same arithmetic; a format change re-derived in seven of them still reads in-bounds bytes at
  // wrong offsets — a shifted bitmap or a wrong okCount that silently returns wrong slots.

  /** Bytes of the slot bitmap. */
  private static final int BITMAP_BYTES = 128;

  /** Offset of the {@code okCount} short. */
  private static int countOffset(final int numUnique) {
    return 1 + numUnique * 4;
  }

  /** Offset of the slot bitmap. */
  private static int bitmapOffset(final int numUnique) {
    return countOffset(numUnique) + 2;
  }

  /** Offset of the dictIds column. */
  private static int dictIdsOffset(final int numUnique) {
    return bitmapOffset(numUnique) + BITMAP_BYTES;
  }

  public static int count(final MemorySegment payload) {
    if (payload == null || payload.byteSize() < 3)
      return 0;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    final int countOff = countOffset(numUnique);
    if (payload.byteSize() < countOff + 2)
      return 0;
    return getShortU(payload, countOff);
  }

  /**
   * Extract the distinct {@code nameKey}s present on this page. Reads directly from the dictKeys
   * header — O(numUnique) with one VarHandle load per entry. Empty array if the region is absent or
   * the page has no OBJECT_KEY slots.
   *
   * <p>
   * Used by the page-skip index builder to determine, per leaf page, which field names are present —
   * the presence set is then folded into a per-{@code nameKey}
   * {@link org.roaringbitmap.RoaringBitmap} of pages so scans can skip pages that have no slot with
   * their anchor field.
   */
  public static int[] uniqueNameKeys(final MemorySegment payload) {
    if (payload == null)
      return EMPTY_INT_ARRAY;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0)
      return EMPTY_INT_ARRAY;
    final int[] out = new int[numUnique];
    for (int i = 0; i < numUnique; i++) {
      out[i] = getInt(payload, 1 + i * 4);
    }
    return out;
  }

  private static final int[] EMPTY_INT_ARRAY = new int[0];

  /**
   * Look up nameKey for the N-th OBJECT_KEY slot (0-based in bitmap order). Returns the nameKey, or
   * -1 if index is out of range.
   */
  public static int nameKeyAt(final MemorySegment payload, final int bitmapIndex) {
    if (payload == null)
      return -1;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    final int okCount = getShortU(payload, countOffset(numUnique));
    if (bitmapIndex < 0 || bitmapIndex >= okCount)
      return -1;
    final int dictId = payload.get(ValueLayout.JAVA_BYTE, dictIdsOffset(numUnique) + bitmapIndex) & 0xFF;
    if (dictId >= numUnique)
      return -1;
    return getInt(payload, 1 + dictId * 4);
  }

  /**
   * Look up nameKey for a given slot index (0-1023). Converts slot to bitmap-order index, then reads
   * from dictIds. Returns -1 if the slot is not an OBJECT_KEY on this page.
   *
   * <p>
   * HFT hot path: called once per OBJECT_KEY slot during {@code buildObjectKeySlotsForNameKey}. Uses
   * direct {@code byte[]} VarHandle reads — no {@code MemorySegment.ofArray} allocation.
   */
  public static int nameKeyForSlot(final MemorySegment payload, final int slotIndex) {
    if (payload == null || slotIndex < 0 || slotIndex > 1023)
      return -1;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    final int bitmapOff = bitmapOffset(numUnique);
    // Check if this slot is set in the OBJECT_KEY bitmap.
    final int wordIdx = slotIndex >>> 6;
    final long bit = 1L << (slotIndex & 63);
    final long word = getLong(payload, bitmapOff + wordIdx * 8);
    if ((word & bit) == 0)
      return -1;
    // Count set bits before this slot to find the bitmap-order index.
    int bitmapIndex = 0;
    for (int w = 0; w < wordIdx; w++) {
      bitmapIndex += Long.bitCount(getLong(payload, bitmapOff + w * 8));
    }
    bitmapIndex += Long.bitCount(word & (bit - 1));
    // Inlined nameKeyAt body — avoids the redundant numUnique/countOff re-read
    // and the nested array-bounds check the JIT occasionally leaves un-hoisted.
    final int okCount = getShortU(payload, countOffset(numUnique));
    if (bitmapIndex >= okCount)
      return -1;
    final int dictId = payload.get(ValueLayout.JAVA_BYTE, dictIdsOffset(numUnique) + bitmapIndex) & 0xFF;
    if (dictId >= numUnique)
      return -1;
    return getInt(payload, 1 + dictId * 4);
  }

  /**
   * How many OBJECT_KEY slots on this page carry {@code fieldKey} — the count alone, without
   * materializing which slots they are.
   *
   * <p>
   * {@link #findMatchingSlots} has to expand the 1024-bit slot bitmap into bitmap-order slot indices
   * before it can report anything. A caller that only needs the cardinality — the region-scan
   * completeness check, which compares this against the number-region's tag count — pays none of
   * that: it is one dictionary probe plus a SIMD popcount over the dict-id bytes.
   *
   * @param payload the region payload, or {@code null}
   * @param fieldKey the nameKey to count
   * @return the number of matching slots; {@code 0} when the region is absent or the key unknown
   */
  public static int countMatchingSlots(final MemorySegment payload, final int fieldKey) {
    if (payload == null || payload.byteSize() < 3)
      return 0;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0)
      return 0;

    int targetId = -1;
    for (int i = 0; i < numUnique; i++) {
      if (getInt(payload, 1 + i * 4) == fieldKey) {
        targetId = i;
        break;
      }
    }
    if (targetId < 0)
      return 0;

    final int okCount = getShortU(payload, countOffset(numUnique));
    if (okCount == 0)
      return 0;
    final int dictIdsOff = dictIdsOffset(numUnique);

    final ByteVector bNeedle = ByteVector.broadcast(BYTE_SPECIES, (byte) targetId);
    int matched = 0;
    int i = 0;
    for (; VECTOR_OK && i <= okCount - LANES; i += LANES) {
      final ByteVector v =
          ByteVector.fromMemorySegment(BYTE_SPECIES, payload, (long) dictIdsOff + i, ByteOrder.LITTLE_ENDIAN);
      matched += v.compare(VectorOperators.EQ, bNeedle).trueCount();
    }
    for (; i < okCount; i++) {
      if ((payload.get(ValueLayout.JAVA_BYTE, dictIdsOff + i) & 0xFF) == targetId) {
        matched++;
      }
    }
    return matched;
  }

  /**
   * SIMD filter reporting BITMAP-ORDER positions rather than slot numbers.
   *
   * <p>
   * {@link #findMatchingSlots} answers "which page slots carry this field", which is what a
   * record-reading caller needs. A caller that wants to index a parallel per-OBJECT_KEY column —
   * {@link RecordOrdinalRegion}'s ordinals, or the dictIds themselves — needs the position within the
   * OBJECT_KEY sequence instead, and going through slot numbers to get it means expanding the
   * 1024-bit slot bitmap and then inverting the mapping. That work is pure loss here: the positions
   * are exactly where the dict-id scan already finds its matches.
   *
   * @param out destination, must hold at least {@link #count(MemorySegment)} entries
   * @return the number of matches written, ascending
   */
  public static int findMatchingBitmapIndices(final MemorySegment payload, final int fieldKey, final int[] out) {
    if (payload == null || payload.byteSize() < 3 || out == null) {
      return 0;
    }
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0) {
      return 0;
    }
    int targetId = -1;
    for (int i = 0; i < numUnique; i++) {
      if (getInt(payload, 1 + i * 4) == fieldKey) {
        targetId = i;
        break;
      }
    }
    if (targetId < 0) {
      return 0;
    }
    final int okCount = getShortU(payload, countOffset(numUnique));
    if (okCount == 0) {
      return 0;
    }
    if (out.length < okCount) {
      throw new IllegalArgumentException(
          "output too small: " + out.length + " entries for " + okCount + " OBJECT_KEY slots");
    }
    final int dictIdsOff = dictIdsOffset(numUnique);

    // Vector compare to locate the matching lanes, then trailing-zero iteration over the mask to
    // write them. The write side cannot vectorize — a compress-store would need the positions as
    // ints, and materializing lane ordinals costs more than walking a mask that is usually sparse.
    final ByteVector bNeedle = ByteVector.broadcast(BYTE_SPECIES, (byte) targetId);
    int matched = 0;
    int i = 0;
    for (; VECTOR_OK && i <= okCount - LANES; i += LANES) {
      final ByteVector v =
          ByteVector.fromMemorySegment(BYTE_SPECIES, payload, (long) dictIdsOff + i, ByteOrder.LITTLE_ENDIAN);
      long bits = v.compare(VectorOperators.EQ, bNeedle).toLong();
      while (bits != 0) {
        out[matched++] = i + Long.numberOfTrailingZeros(bits);
        bits &= bits - 1;
      }
    }
    for (; i < okCount; i++) {
      if ((payload.get(ValueLayout.JAVA_BYTE, dictIdsOff + i) & 0xFF) == targetId) {
        out[matched++] = i;
      }
    }
    return matched;
  }

  /**
   * The page slot behind {@code bitmapIndex} of the region's bitmap-ordered columns, or {@code -1}
   * when the index is out of range or the payload unreadable.
   *
   * <p>
   * A select-nth-set-bit over the region's own 128-byte slot bitmap — at most sixteen popcounts and
   * one word's bit-clear walk. This is the right tool when ONE position needs resolving (the fused
   * kernel's pending boundary slot); resolving it through {@link #findMatchingSlots} would re-scan
   * the whole dictIds column and expand the bitmap into a scratch array to read a single element.
   */
  public static int slotAt(final MemorySegment payload, final int bitmapIndex) {
    if (payload == null || payload.byteSize() < 3 || bitmapIndex < 0) {
      return -1;
    }
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0) {
      return -1;
    }
    final int countOff = countOffset(numUnique);
    if (payload.byteSize() < dictIdsOffset(numUnique)) {
      return -1; // truncated or corrupt: decline, as every reader of this format does, not throw
    }
    final int okCount = getShortU(payload, countOff);
    if (bitmapIndex >= okCount) {
      return -1;
    }
    final int bitmapOff = bitmapOffset(numUnique);
    int remaining = bitmapIndex;
    for (int w = 0; w < 16; w++) {
      long word = getLong(payload, bitmapOff + w * 8);
      final int bits = Long.bitCount(word);
      if (remaining < bits) {
        for (int i = 0; i < remaining; i++) {
          word &= word - 1;
        }
        return (w << 6) + Long.numberOfTrailingZeros(word);
      }
      remaining -= bits;
    }
    return -1;
  }

  /**
   * Every object-key slot on the page, in bitmap order, in ONE pass.
   *
   * <p>
   * {@link #slotAt} answers one position with a select-nth-set-bit, which is the right shape for one
   * lookup and the wrong one for a loop: a kernel walking a page's anchors calls it once per anchor
   * and once per anchor's successor, so a page with ~70 anchors pays ~140 rank scans over the same
   * 128-byte bitmap. Expanding the bitmap once and indexing it turns that into a single pass plus
   * array reads.
   *
   * @param out receives the slot numbers; must hold at least the region's object-key count
   * @return the number of slots written, or {@code -1} if the region is unreadable or {@code out} is
   *         too small
   */
  public static int decodeSlotsInto(final MemorySegment payload, final int[] out) {
    if (payload == null || payload.byteSize() < 3 || out == null) {
      return -1;
    }
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0) {
      return -1;
    }
    if (payload.byteSize() < dictIdsOffset(numUnique)) {
      return -1;
    }
    final int okCount = getShortU(payload, countOffset(numUnique));
    if (okCount > out.length) {
      return -1;
    }
    final int bitmapOff = bitmapOffset(numUnique);
    int n = 0;
    for (int w = 0; w < 16; w++) {
      long word = getLong(payload, bitmapOff + w * 8);
      final int base = w << 6;
      while (word != 0L) {
        if (n >= out.length) {
          return -1;
        }
        out[n++] = base + Long.numberOfTrailingZeros(word);
        word &= word - 1L;
      }
    }
    return n == okCount
        ? n
        : -1; // a bitmap that disagrees with the count is not usable
  }

  /**
   * SIMD filter: find OBJECT_KEY slots where nameKey == fieldKey. Writes matching slot indices into
   * out[]. Returns match count.
   */
  public static int findMatchingSlots(final MemorySegment payload, final int fieldKey, final int[] out) {
    if (payload == null || payload.byteSize() < 3)
      return 0;
    final int numUnique = payload.get(ValueLayout.JAVA_BYTE, 0) & 0xFF;
    if (numUnique == 0)
      return 0;

    // Dict lookup — byte[] VarHandle read, no MemorySegment wrapper.
    int targetId = -1;
    for (int i = 0; i < numUnique; i++) {
      if (getInt(payload, 1 + i * 4) == fieldKey) {
        targetId = i;
        break;
      }
    }
    if (targetId < 0)
      return 0;

    final int okCount = getShortU(payload, countOffset(numUnique));
    if (okCount == 0)
      return 0;
    final int bitmapOff = bitmapOffset(numUnique);
    final int dictIdsOff = dictIdsOffset(numUnique);

    // SIMD scan of dictIds, whose places in their list come first.
    final byte needle = (byte) targetId;
    final ByteVector bNeedle = ByteVector.broadcast(BYTE_SPECIES, needle);
    int written = 0;
    int i = 0;
    for (; VECTOR_OK && i <= okCount - LANES; i += LANES) {
      // Loads straight out of the payload segment. Payloads are native (see ColumnLoad), which is
      // the case fromMemorySegment intrinsifies; the heap-backed case, which does not, no longer
      // arises here.
      final ByteVector v =
          ByteVector.fromMemorySegment(BYTE_SPECIES, payload, (long) dictIdsOff + i, ByteOrder.LITTLE_ENDIAN);
      // In a page of wide records nearly every vector has a match, so the lanes are not asked one by one.
      for (long hits = v.compare(VectorOperators.EQ, bNeedle).toLong(); hits != 0; hits &= hits - 1) {
        out[written++] = i + Long.numberOfTrailingZeros(hits);
      }
    }
    for (; i < okCount; i++) {
      if ((payload.get(ValueLayout.JAVA_BYTE, dictIdsOff + i) & 0xFF) == targetId) {
        out[written++] = i;
      }
    }
    placesToSlots(payload, bitmapOff, out, written);
    return written;
  }

  /**
   * Put the slot of the n-th set bit in the place of each n. One walk over the bitmap that writes nothing for the other slots, which are
   * most of them.
   *
   * @param places ascending
   */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private static void placesToSlots(final MemorySegment payload, final int bitmapOff, final int[] places,
      final int count) {
    int word = 0;
    long rest = getLong(payload, bitmapOff);
    int first = 0; // the place that belongs to the lowest bit of rest
    for (int i = 0; i < count; i++) {
      final int place = places[i];
      for (int inWord = Long.bitCount(rest); place - first >= inWord; inWord = Long.bitCount(rest)) {
        if (++word == MAX_SLOTS >>> 6) {
          throw new SirixIOException("Damaged column of name keys: it has more names than slots");
        }
        first += inWord;
        rest = getLong(payload, bitmapOff + word * Long.BYTES);
      }
      for (; first < place; first++) {
        rest &= rest - 1;
      }
      places[i] = (word << 6) + Long.numberOfTrailingZeros(rest);
    }
  }
}
