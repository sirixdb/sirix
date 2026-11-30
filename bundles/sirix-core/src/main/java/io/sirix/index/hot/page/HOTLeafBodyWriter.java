package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import io.sirix.index.hot.HOTPostingFrame;
import io.sirix.node.BytesOut;
import io.sirix.node.SegmentAccess;

import java.lang.foreign.MemorySegment;

/**
 * Write-side scratch and exact size selection for one packed HOT leaf frame, restricted to the
 * body-mode bits a writer policy enables (FMT-217).
 */
public final class HOTLeafBodyWriter {
  /**
   * FMT-217: the 1.0 writer emits every kind-12 frame in mode zero. The native fresh-process gate
   * read cold and committed slower with packed leaves; the u16 directory alone keeps leaves below the
   * retired i32 layout at no read cost. Readers still accept every FMT-210 mode.
   */
  public static final int DEFAULT_MODES = 0;
  private static final int MAX_ENTRIES = HOTLeafPage.MAX_ENTRIES;
  // Fixed-size owned primitive buffers only; retain per thread to keep serialization allocation-free.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<HOTLeafBodyWriter> WRITER = ThreadLocal.withInitial(HOTLeafBodyWriter::new);

  private final int[] keys = new int[MAX_ENTRIES];
  private final int[] keyLengths = new int[MAX_ENTRIES];
  private final int[] values = new int[MAX_ENTRIES];
  private final int[] valueLengths = new int[MAX_ENTRIES];
  private final int[] offsets = new int[MAX_ENTRIES];
  private final boolean[] packedValues = new boolean[MAX_ENTRIES];
  private final MemorySegment postings = MemorySegment.ofArray(new byte[HOTLeafPage.DEFAULT_SIZE]);
  private int used;
  private int mode;

  private HOTLeafBodyWriter() {}

  /**
   * Select the smallest frame for the emitted slots using only {@code enabledModes}; {@link #mode()}
   * is zero when no enabled bit saves a byte.
   */
  public static HOTLeafBodyWriter prepare(final HOTLeafPage leaf, final int count, final boolean sparse,
      final int enabledModes) {
    if ((enabledModes & ~HOTLeafBody.KNOWN_MODES) != 0) {
      throw new IllegalArgumentException("Unassigned HOT leaf body-mode bits " + enabledModes);
    }
    final HOTLeafBodyWriter writer = WRITER.get();
    writer.select(leaf, count, sparse, enabledModes);
    return writer;
  }

  public int mode() {
    return mode;
  }

  public int used() {
    return used;
  }

  private void select(final HOTLeafPage leaf, final int count, final boolean sparse, final int enabledModes) {
    final MemorySegment slots = leaf.slots();
    final int sourceUsed = leaf.getUsedSlotsSize();
    if (sourceUsed < 0 || sourceUsed > slots.byteSize()) {
      throw new IllegalStateException("Invalid used HOT slot region " + sourceUsed);
    }
    final boolean postingIndex =
        (enabledModes & HOTLeafBody.POSTING_FRAMES) != 0 && HOTLeafBody.supportsPostingFrames(leaf.getIndexType());
    int ordinaryBytes = 0;
    int postingBytes = 0;
    mode = 0;
    int ordinal = 0;
    // FMT-217: projection keys of at most one word stay in mode zero, whose cached lookups beat the
    // packed search (paired leaf gate, one- and eight-byte keys).
    boolean wordProjection = leaf.getIndexType() == IndexType.PROJECTION;
    final int prefixLength = leaf.getCommonPrefixLen();
    for (int index = 0; index < leaf.getEntryCount(); index++) {
      if (sparse && !leaf.isEntryDirty(index)) {
        continue;
      }
      final int slot = leaf.getSlotOffset(index);
      if (slot < 0 || slot > sourceUsed - 2 * Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int keyLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, slot));
      final int key = slot + Short.BYTES;
      wordProjection &= prefixLength + keyLength <= Long.BYTES;
      if (keyLength > sourceUsed - key - Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int valueLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, (long) key + keyLength));
      final int value = key + keyLength + Short.BYTES;
      ordinaryBytes += 2 * Short.BYTES + keyLength + valueLength;
      if (valueLength > sourceUsed - value || ordinaryBytes > sourceUsed) {
        throw invalidSourceSlot(index);
      }
      final int packed = postingIndex
          ? HOTPostingFrame.encodeIfSmaller(slots, value, valueLength, postings, postingBytes)
          : 0;
      keys[ordinal] = key;
      keyLengths[ordinal] = keyLength;
      packedValues[ordinal] = packed != 0;
      if (packed != 0) {
        values[ordinal] = postingBytes;
        valueLengths[ordinal] = packed;
        postingBytes += packed;
        mode |= HOTLeafBody.POSTING_FRAMES;
      } else {
        values[ordinal] = value;
        valueLengths[ordinal] = valueLength;
      }
      ordinal++;
    }
    if (ordinal != count) {
      throw new IllegalStateException("Invalid live HOT leaf slots: count " + ordinal + ", bytes " + ordinaryBytes);
    }
    // Word-sized projection reads use the ordinary slot reader to avoid packed validation.
    if (wordProjection) {
      used = ordinaryBytes;
      return;
    }
    int maxKey = 0;
    int maxValue = 0;
    for (int i = 0; i < count; i++) {
      maxKey = Math.max(maxKey, keyLengths[i]);
      maxValue = Math.max(maxValue, valueLengths[i]);
    }
    if (maxKey <= 255) {
      mode |= enabledModes & HOTLeafBody.KEY_U8;
    }
    if (maxValue <= 255) {
      mode |= enabledModes & HOTLeafBody.VALUE_U8;
    }

    final int headerBytes = keyWidth() + valueWidth();
    used = 0;
    for (int i = 0; i < count; i++) {
      offsets[i] = used;
      used += headerBytes + keyLengths[i] + valueLengths[i];
    }
    // The mode byte is the only metadata a packed frame adds (FMT-211).
    if (used + 1 >= ordinaryBytes) {
      mode = 0;
    }
  }

  private static IllegalStateException invalidSourceSlot(final int index) {
    return new IllegalStateException("HOT source slot " + index + " extends beyond its used region");
  }

  private MemorySegment valueSource(final MemorySegment slots, final int index) {
    return packedValues[index]
        ? postings
        : slots;
  }

  public void write(final BytesOut<?> sink, final HOTLeafPage leaf, final int count) {
    final MemorySegment slots = leaf.slots();
    for (int i = 0; i < count; i++) {
      sink.writeShort((short) offsets[i]);
    }
    final int keyWidth = keyWidth();
    final int valueWidth = valueWidth();
    for (int i = 0; i < count; i++) {
      writeLength(sink, keyLengths[i], keyWidth);
      sink.writeSegment(slots, keys[i], keyLengths[i]);
      writeLength(sink, valueLengths[i], valueWidth);
      sink.writeSegment(valueSource(slots, i), values[i], valueLengths[i]);
    }
  }

  private int keyWidth() {
    return (mode & HOTLeafBody.KEY_U8) == 0
        ? Short.BYTES
        : 1;
  }

  private int valueWidth() {
    return (mode & HOTLeafBody.VALUE_U8) == 0
        ? Short.BYTES
        : 1;
  }

  private static void writeLength(final BytesOut<?> sink, final int length, final int width) {
    if (width == 1) {
      sink.writeByte((byte) length);
    } else {
      sink.writeShort((short) length);
    }
  }
}
