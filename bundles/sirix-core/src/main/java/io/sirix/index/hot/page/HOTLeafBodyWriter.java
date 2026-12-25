package io.sirix.index.hot.page;

import io.sirix.node.BytesOut;
import io.sirix.node.SegmentAccess;
import io.sirix.page.pax.BitUnpackSimd;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Encodes the ordinary slots of a HOT leaf into the key section and the value section (FMT-233 to
 * FMT-235). {@link #prepare} reads and checks every slot and decides the forms (FMT-217);
 * {@link #write} emits the bytes. The source leaf is not changed.
 */
public final class HOTLeafBodyWriter {
  private static final int MAX_ENTRIES = HOTLeafPage.MAX_ENTRIES;
  /** Each ordinal takes eight bytes of a slot region. */
  private static final int MAX_ORDINALS = HOTLeafPage.DEFAULT_SIZE / Long.BYTES;
  /** Least count, ordinal total, least ordinal, ordinal width, carried count (FMT-235). */
  private static final int POSTING_SECTION_HEADER_BYTES = 8;
  private static final int MAX_COLUMN_BYTES = MAX_ENTRIES * Long.BYTES;
  private static final VarHandle LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN).withInvokeExactBehavior();
  private static final VarHandle SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN).withInvokeExactBehavior();
  // Fixed-size owned primitive buffers only; retain per thread to keep serialization allocation-free.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<HOTLeafBodyWriter> WRITER = ThreadLocal.withInitial(HOTLeafBodyWriter::new);

  /**
   * The slots being encoded or decoded, with room for a whole word at the last byte. Work on a heap
   * array and one bulk copy take a fraction of the instructions of single accesses to a segment.
   */
  private final byte[] source = new byte[HOTLeafPage.DEFAULT_SIZE + Long.BYTES];
  private byte[] sections = new byte[HOTLeafPage.DEFAULT_SIZE / 4];
  private final int[] keys = new int[MAX_ENTRIES];
  private final int[] keyLengths = new int[MAX_ENTRIES];
  private final int[] values = new int[MAX_ENTRIES];
  private final int[] valueLengths = new int[MAX_ENTRIES];
  private final int[] ordinalCounts = new int[MAX_ENTRIES];
  private final int[] carried = new int[MAX_ENTRIES];
  /** Suffix word {@code w} of entry {@code i} at {@code w * count + i}. */
  private final long[] keyWords = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES * MAX_ENTRIES];
  private final long[] stored = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES];
  private final long[] constant = new long[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES];
  /** Whether the codes of a word start a group because those in front of them leave no room. */
  private final boolean[] opensGroup = new boolean[HOTLeafBody.MAX_BIT_KEY_LENGTH / Long.BYTES];
  private final char[] ordinals = new char[MAX_ORDINALS];
  /** One column, or a run of a longer one: 512 values of any width are whole bytes. */
  private final long[] column = new long[MAX_ENTRIES];
  /** Section bytes on their way to the sink: single writes to a sink cost more than the bytes. */
  private final byte[] output = new byte[4 * MAX_COLUMN_BYTES];
  private int outputEnd;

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
   * This thread's array for the ordinary slots of one leaf and a word behind them. It is valid until
   * the thread prepares or copies the next leaf.
   */
  static byte[] slotScratch() {
    return WRITER.get().source;
  }

  /**
   * This thread's array for the stored sections of one leaf and a word behind them. It grows to the
   * largest leaf the thread has decoded.
   */
  static byte[] sectionScratch(final int size) {
    final HOTLeafBodyWriter writer = WRITER.get();
    if (writer.sections.length < size + Long.BYTES) {
      writer.sections = new byte[size + size / 2 + Long.BYTES];
    }
    return writer.sections;
  }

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
    writer.chooseKeyForm();
    if (writer.postings) {
      writer.readPostings();
    }
    return writer;
  }

  private void readSlots(final HOTLeafPage leaf, final MemorySegment slots, final int emitted, final boolean sparse) {
    final int used = leaf.getUsedSlotsSize();
    if (used > slots.byteSize()) {
      throw new IllegalStateException("Invalid used HOT slot region " + used);
    }
    if (!sparse) {
      MemorySegment.copy(slots, ValueLayout.JAVA_BYTE, 0, source, 0, used);
    }
    int entry = 0;
    int taken = 0;
    // Totals stay in locals: as fields they would be read and written for every entry.
    int least = Integer.MAX_VALUE;
    int longest = 0;
    int keyBytes = 0;
    int leastLength = Integer.MAX_VALUE;
    int valueBytes = 0;
    for (int index = nextEntry(leaf, 0, sparse); index >= 0; index = nextEntry(leaf, index + 1, sparse)) {
      final int slot = leaf.getSlotOffset(index);
      if (slot > used - 2 * Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int keyLength = lengthAt(slots, slot, sparse);
      int key = slot + Short.BYTES;
      if (keyLength > used - key - Short.BYTES) {
        throw invalidSourceSlot(index);
      }
      final int valueLength = lengthAt(slots, key + keyLength, sparse);
      final int size = 2 * Short.BYTES + keyLength + valueLength;
      if (size > used - slot || taken + size > used) {
        throw invalidSourceSlot(index);
      }
      if (sparse) {
        // Few slots of a large region: take these alone.
        MemorySegment.copy(slots, ValueLayout.JAVA_BYTE, slot, source, taken, size);
        key = taken + Short.BYTES;
      }
      taken += size;
      keys[entry] = key;
      keyLengths[entry] = keyLength;
      values[entry] = key + keyLength + Short.BYTES;
      valueLengths[entry] = valueLength;
      least = Math.min(least, keyLength);
      longest = Math.max(longest, keyLength);
      keyBytes += keyLength;
      leastLength = Math.min(leastLength, valueLength);
      valueBytes += valueLength;
      entry++;
    }
    if (entry != emitted || entry == 0) {
      throw new IllegalStateException("Invalid live HOT leaf slots: count " + entry + " of " + emitted);
    }
    count = entry;
    leastKey = least;
    longestKey = longest;
    keyTotal = keyBytes;
    leastValue = leastLength;
    valueTotal = valueBytes;
  }

  /** The first emitted entry from {@code from} on, or -1; a sparse leaf emits its changed entries. */
  private static int nextEntry(final HOTLeafPage leaf, final int from, final boolean sparse) {
    final int next = sparse
        ? leaf.nextDirtyEntry(from)
        : from;
    return next < leaf.getEntryCount()
        ? next
        : -1;
  }

  private int lengthAt(final MemorySegment slots, final int at, final boolean sparse) {
    return Short.toUnsignedInt(sparse
        ? SegmentAccess.getShortLE(slots, at)
        : (short) SHORT_LE.get(source, at));
  }

  private static IllegalStateException invalidSourceSlot(final int index) {
    return new IllegalStateException("HOT source slot " + index + " extends beyond its used region");
  }

  private static IllegalStateException unorderedKeys(final int entry) {
    return new IllegalStateException("HOT source keys do not ascend at entry " + entry);
  }

  // ------------------------------------------------------------------ keys

  /**
   * FMT-217: bit columns when every suffix has at most 64 bytes and they are not the larger form.
   * Both ways compare each key with the one in front of it.
   */
  private void chooseKeyForm() {
    bitKeys = false;
    if (longestKey > HOTLeafBody.MAX_BIT_KEY_LENGTH) {
      for (int i = 1; i < count; i++) {
        final int left = keys[i - 1];
        final int right = keys[i];
        if (Arrays.compareUnsigned(source, left, left + keyLengths[i - 1], source, right, right + keyLengths[i]) >= 0) {
          throw unorderedKeys(i);
        }
      }
      return;
    }
    final int entries = count;
    int size = 2 + 2 * longestKey + BitUnpackSimd.packedBytes(entries, width(longestKey - leastKey));
    int bits = 0;
    for (int word = 0; word < words(); word++) {
      long any = 0;
      long all = -1;
      for (int i = 0, at = word * entries; i < entries; i++, at++) {
        final long value = suffixWord(i, word);
        keyWords[at] = value;
        any |= value;
        all &= value;
      }
      final long varying = storedBits(any & ~all);
      stored[word] = varying;
      constant[word] = all & ~varying;
      final int more = Long.bitCount(varying);
      opensGroup[word] = bits + more > Long.SIZE;
      if (opensGroup[word]) {
        size += BitUnpackSimd.packedBytes(entries, bits);
        bits = 0;
      }
      bits += more;
    }
    requireAscendingWords();
    size += BitUnpackSimd.packedBytes(entries, bits);
    bitKeys =
        size <= 2 * Short.BYTES + BitUnpackSimd.packedBytes(entries, width(keyTotal - entries * leastKey)) + keyTotal;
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
    return Math.ceilDiv(longestKey, Long.BYTES);
  }

  private static int width(final int range) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(range);
  }

  /** Eight suffix bytes as a big-endian number, continued by zeros behind the suffix. */
  private long suffixWord(final int entry, final int word) {
    final int left = keyLengths[entry] - word * Long.BYTES;
    if (left <= 0) {
      return 0;
    }
    final long value = (long) LONG_BE.get(source, keys[entry] + word * Long.BYTES);
    return value & -1L << Math.max(0, Long.BYTES - left) * Byte.SIZE;
  }

  /** Zeros behind a suffix keep the order of its words, and equal words are decided by the length. */
  private void requireAscendingWords() {
    final int end = words() * count;
    for (int i = 1; i < count; i++) {
      int at = i;
      while (at < end && keyWords[at - 1] == keyWords[at]) {
        at += count;
      }
      if (at < end
          ? Long.compareUnsigned(keyWords[at - 1], keyWords[at]) > 0
          : keyLengths[i - 1] >= keyLengths[i]) {
        throw unorderedKeys(i);
      }
    }
  }

  // ------------------------------------------------------------------ postings

  /** Sort the values into plain postings, tombstones and values carried as bytes (FMT-235). */
  private void readPostings() {
    int fewest = Integer.MAX_VALUE;
    int total = 0;
    int least = Integer.MAX_VALUE;
    int most = 0;
    carriedCount = 0;
    for (int i = 0; i < count; i++) {
      final int ordinalCount = readPlainPosting(values[i], valueLengths[i], total);
      if (ordinalCount != 0) {
        least = Math.min(least, ordinals[total]);
        most = Math.max(most, ordinals[total + ordinalCount - 1]);
      } else if (valueLengths[i] != 1 || source[values[i]] != HOTLeafBody.TOMBSTONE) {
        carried[carriedCount++] = i;
      }
      ordinalCounts[i] = ordinalCount;
      total += ordinalCount;
      fewest = Math.min(fewest, ordinalCount);
    }
    leastValue = fewest;
    valueTotal = total;
    leastOrdinal = Math.min(least, most);
    mostOrdinal = most;
  }

  /**
   * Put the ordinals of a plain posting at {@code to} and return their number; 0 for another value.
   */
  private int readPlainPosting(final int value, final int length, final int to) {
    if (length < HOTLeafBody.POSTING_HEADER_BYTES + Long.BYTES || source[value] != HOTLeafBody.POSTING_TAG) {
      return 0;
    }
    final int ordinalCount = Byte.toUnsignedInt(source[value + 1]);
    if (ordinalCount > HOTLeafBody.MAX_POSTING_COUNT
        || length != HOTLeafBody.POSTING_HEADER_BYTES + ordinalCount * Long.BYTES) {
      return 0;
    }
    long previous = -1;
    int at = value + HOTLeafBody.POSTING_HEADER_BYTES;
    for (int i = 0; i < ordinalCount; i++, at += Long.BYTES) {
      final long ordinal = (long) LONG_BE.get(source, at);
      if (ordinal <= previous || ordinal > HOTLeafBody.MAX_ORDINAL) {
        return 0;
      }
      ordinals[to + i] = (char) ordinal;
      previous = ordinal;
    }
    return ordinalCount;
  }

  // ------------------------------------------------------------------ output

  /** Write the forms byte and both sections of the prepared leaf. */
  public void write(final BytesOut<?> sink) {
    final int keyForm = bitKeys
        ? HOTLeafBody.KEY_BITS
        : HOTLeafBody.KEY_BYTES;
    final int valueForm = postings
        ? HOTLeafBody.VALUE_POSTINGS
        : HOTLeafBody.VALUE_OPAQUE;
    outputEnd = 0;
    putByte(keyForm | valueForm << HOTLeafBody.VALUE_FORM_SHIFT);
    if (bitKeys) {
      writeBitColumns(sink);
    } else {
      putShort(leastKey);
      putShort(keyTotal);
      writeSpans(sink, keyLengths, leastKey, keyTotal);
      writeRanges(sink, keys, keyLengths);
    }
    if (postings) {
      writePostings(sink);
    } else {
      reserve(sink, 2 * Short.BYTES);
      putShort(leastValue);
      putShort(valueTotal);
      writeSpans(sink, valueLengths, leastValue, valueTotal);
      writeRanges(sink, values, valueLengths);
    }
    flush(sink);
  }

  private void writeRanges(final BytesOut<?> sink, final int[] starts, final int[] lengths) {
    for (int i = 0; i < count; i++) {
      writeRange(sink, starts[i], lengths[i]);
    }
  }

  private void writeRange(final BytesOut<?> sink, final int start, final int length) {
    if (length > MAX_COLUMN_BYTES) {
      flush(sink);
      sink.write(source, start, length);
      return;
    }
    reserve(sink, length);
    System.arraycopy(source, start, output, outputEnd, length);
    outputEnd += length;
  }

  private void putByte(final int value) {
    output[outputEnd++] = (byte) value;
  }

  private void putShort(final int value) {
    SHORT_LE.set(output, outputEnd, (short) value);
    outputEnd += Short.BYTES;
  }

  /** Make room for {@code bytes} more bytes, at most one column. */
  private void reserve(final BytesOut<?> sink, final int bytes) {
    if (bytes > output.length - outputEnd) {
      flush(sink);
    }
  }

  private void flush(final BytesOut<?> sink) {
    sink.write(output, 0, outputEnd);
    outputEnd = 0;
  }

  private void writeBitColumns(final BytesOut<?> sink) {
    putByte(leastKey);
    putByte(longestKey);
    writeMask(stored);
    writeMask(constant);
    for (int i = 0; i < count; i++) {
      column[i] = keyLengths[i];
    }
    writeColumn(sink, count, leastKey, width(longestKey - leastKey));
    int bits = 0;
    for (int word = 0; word < words(); word++) {
      final int more = Long.bitCount(stored[word]);
      if (opensGroup[word]) {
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
    final long runs = stored[word];
    final long low = runs & ~(runs + (runs & -runs));
    final long high = runs ^ low;
    final int lowShift = Long.numberOfTrailingZeros(low);
    final int highShift = high == 0
        ? 0
        : Long.numberOfTrailingZeros(high) - Long.bitCount(low);
    final int entries = count;
    for (int i = 0, at = word * entries; i < entries; i++, at++) {
      final long key = keyWords[at];
      final long code = (key & high) >>> highShift | (key & low) >>> lowShift;
      column[i] = bits == 0
          ? code
          : column[i] << more | code;
    }
  }

  private void writeMask(final long[] mask) {
    for (int i = 0; i < longestKey; i++) {
      putByte((int) (mask[i >>> 3] >>> (Long.SIZE - Byte.SIZE - ((i & 7) << 3))));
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
      reserve(sink, BitUnpackSimd.packedBytes(length, width));
      outputEnd = BitUnpackSimd.pack(output, outputEnd, column, 0, length, base, width);
    }
  }

  private void writePostings(final BytesOut<?> sink) {
    final int ordinalWidth = width(mostOrdinal - leastOrdinal);
    reserve(sink, POSTING_SECTION_HEADER_BYTES);
    putByte(leastValue);
    putShort(valueTotal);
    putShort(leastOrdinal);
    putByte(ordinalWidth);
    putShort(carriedCount);
    writeSpans(sink, ordinalCounts, leastValue, valueTotal);
    for (int from = 0; from < valueTotal; from += MAX_ENTRIES) {
      final int run = Math.min(MAX_ENTRIES, valueTotal - from);
      for (int i = 0; i < run; i++) {
        column[i] = ordinals[from + i];
      }
      writeColumn(sink, run, leastOrdinal, ordinalWidth);
    }
    reserve(sink, 2 * Short.BYTES * carriedCount);
    for (int i = 0; i < carriedCount; i++) {
      putShort(carried[i]);
    }
    int carriedEnd = 0;
    for (int i = 0; i < carriedCount; i++) {
      carriedEnd += valueLengths[carried[i]];
      putShort(carriedEnd);
    }
    for (int i = 0; i < carriedCount; i++) {
      writeRange(sink, values[carried[i]], valueLengths[carried[i]]);
    }
  }
}
