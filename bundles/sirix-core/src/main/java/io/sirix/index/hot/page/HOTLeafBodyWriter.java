package io.sirix.index.hot.page;

import io.sirix.node.BytesOut;
import io.sirix.node.SegmentAccess;
import io.sirix.page.pax.BitUnpackSimd;

import java.lang.foreign.MemorySegment;

/**
 * Encodes the ordinary slots of a HOT leaf into the key section and the value section (FMT-233 to
 * FMT-235). {@link #prepare} reads and checks every slot and decides the forms (FMT-217);
 * {@link #write} emits the bytes. The source leaf is not changed.
 */
public final class HOTLeafBodyWriter {
  private static final int MAX_ENTRIES = HOTLeafPage.MAX_ENTRIES;
  /** Each ordinal takes eight bytes of a slot region. */
  private static final int MAX_ORDINALS = HOTLeafPage.DEFAULT_SIZE / Long.BYTES;
  // Fixed-size owned primitive buffers only; retain per thread to keep serialization allocation-free.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<HOTLeafBodyWriter> WRITER = ThreadLocal.withInitial(HOTLeafBodyWriter::new);

  private final int[] keys = new int[MAX_ENTRIES];
  private final int[] keyLengths = new int[MAX_ENTRIES];
  private final int[] values = new int[MAX_ENTRIES];
  private final int[] valueLengths = new int[MAX_ENTRIES];
  private final int[] ordinalCounts = new int[MAX_ENTRIES];
  private final int[] carried = new int[MAX_ENTRIES];
  /** Suffix word {@code w} of entry {@code i} at {@code w * MAX_ENTRIES + i}. */
  private final long[] keyWords = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES * MAX_ENTRIES];
  private final long[] stored = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES];
  private final long[] constant = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES];
  private final char[] ordinals = new char[MAX_ORDINALS];
  /** One column, or a run of a longer one: 512 values of any width are whole bytes. */
  private final long[] column = new long[MAX_ENTRIES];
  private final byte[] packed = new byte[MAX_ENTRIES * Long.BYTES];

  private int count;
  private boolean bitKeys;
  private int leastKey;
  private int longestKey;
  private int keyTotal;
  private boolean postings;
  /** Value lengths, or ordinals per posting. */
  private int leastValue;
  private int valueTotal;
  private int leastOrdinal;
  private int mostOrdinal;
  private int carriedCount;

  private HOTLeafBodyWriter() {}

  /**
   * Read the {@code count} emitted slots of {@code leaf}, all of them or the changed ones, and choose
   * the forms of their sections.
   */
  public static HOTLeafBodyWriter prepare(final HOTLeafPage leaf, final int count, final boolean sparse) {
    final int valueForm = HOTLeafBody.valueForm(leaf.getIndexType());
    if (valueForm < 0) {
      throw new IllegalStateException("Index kind " + leaf.getIndexType() + " has no HOT leaves");
    }
    final HOTLeafBodyWriter writer = WRITER.get();
    writer.postings = valueForm == HOTLeafBody.VALUE_POSTINGS;
    final MemorySegment slots = leaf.slots();
    writer.readSlots(leaf, slots, count, sparse);
    writer.chooseKeyForm(slots);
    if (writer.postings) {
      writer.readPostings(slots);
    }
    return writer;
  }

  private void readSlots(final HOTLeafPage leaf, final MemorySegment slots, final int emitted, final boolean sparse) {
    final int used = leaf.getUsedSlotsSize();
    if (used < 0 || used > slots.byteSize()) {
      throw new IllegalStateException("Invalid used HOT slot region " + used);
    }
    int ordinaryBytes = 0;
    int entry = 0;
    leastKey = Integer.MAX_VALUE;
    longestKey = 0;
    keyTotal = 0;
    leastValue = Integer.MAX_VALUE;
    valueTotal = 0;
    for (int index = 0; index < leaf.getEntryCount(); index++) {
      if (sparse && !leaf.isEntryDirty(index)) {
        continue;
      }
      final int slot = leaf.getSlotOffset(index);
      if (slot > used - 2 * Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int keyLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, slot));
      final int key = slot + Short.BYTES;
      if (keyLength > used - key - Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int valueLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, (long) key + keyLength));
      final int value = key + keyLength + Short.BYTES;
      ordinaryBytes += 2 * Short.BYTES + keyLength + valueLength;
      if (valueLength > used - value || ordinaryBytes > used) {
        throw invalidSourceSlot(index);
      }
      if (entry > 0 && !ascends(slots, keys[entry - 1], keyLengths[entry - 1], key, keyLength)) {
        throw new IllegalStateException("HOT source keys do not ascend at slot " + index);
      }
      keys[entry] = key;
      keyLengths[entry] = keyLength;
      values[entry] = value;
      valueLengths[entry] = valueLength;
      leastKey = Math.min(leastKey, keyLength);
      longestKey = Math.max(longestKey, keyLength);
      keyTotal += keyLength;
      leastValue = Math.min(leastValue, valueLength);
      valueTotal += valueLength;
      entry++;
    }
    if (entry != emitted || entry == 0) {
      throw new IllegalStateException("Invalid live HOT leaf slots: count " + entry + " of " + emitted);
    }
    count = entry;
  }

  private static IllegalStateException invalidSourceSlot(final int index) {
    return new IllegalStateException("HOT source slot " + index + " extends beyond its used region");
  }

  private static boolean ascends(final MemorySegment slots, final int left, final int leftLength, final int right,
      final int rightLength) {
    final long at =
        MemorySegment.mismatch(slots, left, (long) left + leftLength, slots, right, (long) right + rightLength);
    if (at == leftLength) {
      return true;
    }
    return at >= 0 && at < rightLength && Byte.toUnsignedInt(
        SegmentAccess.getByte(slots, left + at)) < Byte.toUnsignedInt(SegmentAccess.getByte(slots, right + at));
  }

  // ------------------------------------------------------------------ keys

  /** FMT-217: bit columns when every suffix has at most 64 bytes and they are not the larger form. */
  private void chooseKeyForm(final MemorySegment slots) {
    bitKeys = false;
    if (longestKey > HOTLeafBody.MAX_BIT_KEY_LENGTH) {
      return;
    }
    int size = 2 + 2 * longestKey + BitUnpackSimd.packedBytes(count, width(longestKey - leastKey));
    int bits = 0;
    for (int word = 0; word < words(); word++) {
      long any = 0;
      long all = -1;
      for (int i = 0, at = word * MAX_ENTRIES; i < count; i++, at++) {
        final long value = suffixWord(slots, i, word);
        keyWords[at] = value;
        any |= value;
        all &= value;
      }
      stored[word] = storedBits(any & ~all);
      constant[word] = all & ~stored[word];
      final int more = Long.bitCount(stored[word]);
      if (bits + more > Long.SIZE) {
        size += BitUnpackSimd.packedBytes(count, bits);
        bits = 0;
      }
      bits += more;
    }
    size += BitUnpackSimd.packedBytes(count, bits);
    bitKeys = size <= 2 * Short.BYTES + BitUnpackSimd.packedBytes(count, width(keyTotal - count * leastKey)) + keyTotal;
  }

  /**
   * FMT-234: everything between the highest and the lowest varying bit, without the longest run
   * between them that does not vary, the most significant one of equal runs.
   */
  private static long storedBits(final long varying) {
    if (varying == 0) {
      return 0;
    }
    final long span = -1L >>> Long.numberOfLeadingZeros(varying) & -1L << Long.numberOfTrailingZeros(varying);
    long gaps = span & ~varying;
    long widest = 0;
    while (gaps != 0) {
      // Adding the lowest bit of the lowest gap carries through it to a varying bit.
      final long gap = gaps & ~(gaps + (gaps & -gaps));
      if (Long.bitCount(gap) >= Long.bitCount(widest)) {
        widest = gap;
      }
      gaps ^= gap;
    }
    return span & ~widest;
  }

  private int words() {
    return longestKey + Long.BYTES - 1 >>> 3;
  }

  private static int width(final int range) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(range);
  }

  /** Eight suffix bytes as a big-endian number, continued by zeros behind the suffix. */
  private long suffixWord(final MemorySegment slots, final int entry, final int word) {
    final int left = keyLengths[entry] - word * Long.BYTES;
    if (left <= 0) {
      return 0;
    }
    final long at = (long) keys[entry] + word * Long.BYTES;
    if (at <= slots.byteSize() - Long.BYTES) {
      final long value = SegmentAccess.getLongBE(slots, at);
      return left >= Long.BYTES
          ? value
          : value & -1L << (Long.BYTES - left) * Byte.SIZE;
    }
    long value = 0;
    for (int i = 0; i < left; i++) {
      value |= (SegmentAccess.getByte(slots, at + i) & 0xffL) << (Long.SIZE - Byte.SIZE - i * Byte.SIZE);
    }
    return value;
  }

  // ------------------------------------------------------------------ postings

  /** Sort the values into plain postings, tombstones and values carried as bytes (FMT-235). */
  private void readPostings(final MemorySegment slots) {
    leastValue = Integer.MAX_VALUE;
    valueTotal = 0;
    leastOrdinal = Integer.MAX_VALUE;
    mostOrdinal = 0;
    carriedCount = 0;
    for (int i = 0; i < count; i++) {
      final int ordinalCount = readPlainPosting(slots, values[i], valueLengths[i]);
      if (ordinalCount == 0
          && (valueLengths[i] != 1 || SegmentAccess.getByte(slots, values[i]) != HOTLeafBody.TOMBSTONE)) {
        carried[carriedCount++] = i;
      }
      if (ordinalCount != 0) {
        leastOrdinal = Math.min(leastOrdinal, ordinals[valueTotal]);
        mostOrdinal = Math.max(mostOrdinal, ordinals[valueTotal + ordinalCount - 1]);
      }
      ordinalCounts[i] = ordinalCount;
      valueTotal += ordinalCount;
      leastValue = Math.min(leastValue, ordinalCount);
    }
    leastOrdinal = Math.min(leastOrdinal, mostOrdinal);
  }

  /** Append the ordinals of a plain posting and return their number; 0 for any other value. */
  private int readPlainPosting(final MemorySegment slots, final int value, final int length) {
    if (length < HOTLeafBody.POSTING_HEADER_BYTES + Long.BYTES
        || SegmentAccess.getByte(slots, value) != HOTLeafBody.POSTING_TAG) {
      return 0;
    }
    final int ordinalCount = Byte.toUnsignedInt(SegmentAccess.getByte(slots, value + 1L));
    if (ordinalCount > HOTLeafBody.MAX_POSTING_COUNT
        || length != HOTLeafBody.POSTING_HEADER_BYTES + ordinalCount * Long.BYTES) {
      return 0;
    }
    long previous = -1;
    long at = (long) value + HOTLeafBody.POSTING_HEADER_BYTES;
    for (int i = 0; i < ordinalCount; i++, at += Long.BYTES) {
      final long ordinal = SegmentAccess.getLongBE(slots, at);
      if (ordinal <= previous || ordinal > HOTLeafBody.MAX_ORDINAL) {
        return 0;
      }
      ordinals[valueTotal + i] = (char) ordinal;
      previous = ordinal;
    }
    return ordinalCount;
  }

  // ------------------------------------------------------------------ output

  /** Write the forms byte and both sections of the prepared {@code leaf}. */
  public void write(final BytesOut<?> sink, final HOTLeafPage leaf) {
    final MemorySegment slots = leaf.slots();
    final int keyForm = bitKeys
        ? HOTLeafBody.KEY_BITS
        : HOTLeafBody.KEY_BYTES;
    final int valueForm = postings
        ? HOTLeafBody.VALUE_POSTINGS
        : HOTLeafBody.VALUE_OPAQUE;
    sink.writeByte((byte) (keyForm | valueForm << HOTLeafBody.VALUE_FORM_SHIFT));
    if (bitKeys) {
      writeBitColumns(sink);
    } else {
      sink.writeShort((short) leastKey);
      sink.writeShort((short) keyTotal);
      writeSpans(sink, keyLengths, leastKey, keyTotal);
      for (int i = 0; i < count; i++) {
        sink.writeSegment(slots, keys[i], keyLengths[i]);
      }
    }
    if (postings) {
      writePostings(sink, slots);
    } else {
      sink.writeShort((short) leastValue);
      sink.writeShort((short) valueTotal);
      writeSpans(sink, valueLengths, leastValue, valueTotal);
      for (int i = 0; i < count; i++) {
        sink.writeSegment(slots, values[i], valueLengths[i]);
      }
    }
  }

  private void writeBitColumns(final BytesOut<?> sink) {
    sink.writeByte((byte) leastKey);
    sink.writeByte((byte) longestKey);
    writeMask(sink, stored);
    writeMask(sink, constant);
    for (int i = 0; i < count; i++) {
      column[i] = keyLengths[i];
    }
    writeColumn(sink, count, leastKey, width(longestKey - leastKey));
    int bits = 0;
    for (int word = 0; word < words(); word++) {
      final int more = Long.bitCount(stored[word]);
      if (bits + more > Long.SIZE) {
        writeColumn(sink, count, 0, bits);
        bits = 0;
      }
      if (more != 0) {
        appendCodes(word, bits, more);
        bits += more;
      }
    }
    writeColumn(sink, count, 0, bits);
  }

  /** Join the codes of one suffix word to the group in {@link #column}, below its {@code bits}. */
  private void appendCodes(final int word, final int bits, final int more) {
    final long low = stored[word] & ~(stored[word] + (stored[word] & -stored[word]));
    final long high = stored[word] ^ low;
    final int lowShift = Long.numberOfTrailingZeros(low);
    final int highShift = high == 0
        ? 0
        : Long.numberOfTrailingZeros(high) - Long.bitCount(low);
    for (int i = 0, at = word * MAX_ENTRIES; i < count; i++, at++) {
      final long code = (keyWords[at] & high) >>> highShift | (keyWords[at] & low) >>> lowShift;
      column[i] = bits == 0
          ? code
          : column[i] << more | code;
    }
  }

  private void writeMask(final BytesOut<?> sink, final long[] mask) {
    for (int i = 0; i < longestKey; i++) {
      sink.writeByte((byte) (mask[i >>> 3] >>> (Long.SIZE - Byte.SIZE - ((i & 7) << 3))));
    }
  }

  /** The ends of the spans of {@code lengths} without their least part (FMT-233). */
  private void writeSpans(final BytesOut<?> sink, final int[] lengths, final int least, final int total) {
    long end = 0;
    for (int i = 0; i < count; i++) {
      end += lengths[i] - least;
      column[i] = end;
    }
    writeColumn(sink, count, 0, width(total - count * least));
  }

  private void writeColumn(final BytesOut<?> sink, final int length, final long base, final int width) {
    if (width != 0) {
      sink.write(packed, 0, BitUnpackSimd.pack(packed, 0, column, 0, length, base, width));
    }
  }

  private void writePostings(final BytesOut<?> sink, final MemorySegment slots) {
    final int ordinalWidth = width(mostOrdinal - leastOrdinal);
    sink.writeByte((byte) leastValue);
    sink.writeShort((short) valueTotal);
    sink.writeShort((short) leastOrdinal);
    sink.writeByte((byte) ordinalWidth);
    sink.writeShort((short) carriedCount);
    writeSpans(sink, ordinalCounts, leastValue, valueTotal);
    for (int from = 0; from < valueTotal; from += MAX_ENTRIES) {
      final int run = Math.min(MAX_ENTRIES, valueTotal - from);
      for (int i = 0; i < run; i++) {
        column[i] = ordinals[from + i];
      }
      writeColumn(sink, run, leastOrdinal, ordinalWidth);
    }
    for (int i = 0; i < carriedCount; i++) {
      sink.writeShort((short) carried[i]);
    }
    int carriedEnd = 0;
    for (int i = 0; i < carriedCount; i++) {
      carriedEnd += valueLengths[carried[i]];
      sink.writeShort((short) carriedEnd);
    }
    for (int i = 0; i < carriedCount; i++) {
      sink.writeSegment(slots, values[carried[i]], valueLengths[carried[i]]);
    }
  }
}
