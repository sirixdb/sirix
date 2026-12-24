package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.SegmentAccess;
import io.sirix.page.pax.BitUnpackSimd;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/**
 * The key section and the value section of a stored HOT leaf, read in place (FMT-227 to FMT-230).
 *
 * <p>
 * Loading reads the fixed-size start of both sections and nothing per entry. Each entry read is a
 * constant number of packed-column reads; its span is checked there. A value is handed out as a
 * <em>ref</em>, {@code (start << 32) | ordinary length}. Values stored as bytes are addressed in
 * the section region. A plain posting and its tombstone have no bytes of their own: their ref
 * carries {@link #POSTING_REF} and the first ordinal, and the accessors here answer for the
 * ordinary bytes it stands for.
 */
public final class HOTLeafBody {
  /** A leaf has at most 512 owners, each with an unsigned 16-bit sub-id namespace. */
  public static final int MAX_SIDE_REFERENCES =
      HOTLeafPage.MAX_ENTRIES * (HOTLeafPage.MAX_OVERFLOW_PAGE_REF_SUB_ID + 1);

  /** FMT-227: the key form is the low nibble of the forms byte, the value form the high one. */
  static final int KEY_BYTES = 0;
  static final int KEY_BITS = 1;
  static final int VALUE_OPAQUE = 0;
  static final int VALUE_POSTINGS = 1;
  static final int VALUE_FORM_SHIFT = 4;

  /** FMT-228: longest suffix in bit columns, and the words it is cut into. */
  static final int MAX_BIT_KEY_LENGTH = 64;
  private static final int MAX_WORDS = MAX_BIT_KEY_LENGTH / Long.BYTES;

  /** FMT-229: ordinals of one plain posting, its bytes in front of them, and the largest ordinal. */
  static final int MAX_POSTING_COUNT = 64;
  static final int POSTING_HEADER_BYTES = 2;
  static final int MAX_ORDINAL = 0xffff;
  static final int MAX_ORDINAL_WIDTH = 16;
  static final byte POSTING_TAG = 0;
  static final byte TOMBSTONE = (byte) 0xfe;
  static final int POSTING_SECTION_HEADER = 8;
  /** Marks a ref whose ordinary bytes are computed from the ordinal column. */
  private static final long POSTING_REF = 1L << 62;
  private static final int REF_START_MASK = 0x3fff_ffff;

  /**
   * Longs kept per word: its high run and its low run of stored bits, its constant bits, and where
   * its code is: from bit 32 on the bit position in the first entry, then the bits of the word, how
   * far its low and its high run lie above their code, and in the lowest bits the group's width.
   */
  private static final int WORD_LONGS = 4;
  private static final int WIDTH_BITS = 7;
  private static final int WIDTH_MASK = (1 << WIDTH_BITS) - 1;
  private static final int HIGH_SHIFT = WIDTH_BITS;
  private static final int LOW_SHIFT = HIGH_SHIFT + 6;
  private static final int WORD_BITS = LOW_SHIFT + 6;
  /** A value of at most this many bits lies in the word loaded from its first byte. */
  private static final int ONE_LOAD_BITS = Long.SIZE - Byte.SIZE + 1;
  /** A code group in one long: from bit 32 on its offset, then its width, first word and end word. */
  private static final int GROUP_WIDTH_SHIFT = 16;
  private static final int GROUP_FROM_SHIFT = 8;
  private static final int BYTE_MASK = 0xff;

  private static final VarHandle ARRAY_LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle ARRAY_SHORT_LE =
      MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfLong SEGMENT_LONG_BE =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  private static final long[] NO_LONGS = new long[0];

  // Borrowed selectors keep only a synchronous, thread-confined view. They clear the backing
  // before returning the copied result, so a query retains neither its bytes nor its allocator frame.
  @SuppressWarnings("java:S5164") // Backing references are cleared in selectBorrowed's finally block.
  private static final ThreadLocal<HOTLeafBody> BORROWED = ThreadLocal.withInitial(HOTLeafBody::new);

  // All offsets are relative to the first byte of the key section. Once published a body is
  // immutable.
  private @Nullable MemorySegment image;
  private byte @Nullable [] array;
  private long base;
  /** Last offset with eight bytes of the native image from it on, or negative for a heap image. */
  private int lastWord;
  private int count;
  private int size;

  // Key section. A suffix-bytes section has a span column and a pool, bit columns have words.
  private boolean bitKeys;
  private int leastKey;
  private int longestKey;
  private int keyTotal;
  private int keyColumn;
  private int keyPool;
  // Widths and small counts are bytes: every loaded leaf keeps one of these objects.
  private byte keyWidth;
  private byte words;
  private byte groups;
  /** {@link #WORD_LONGS} per word, and behind those of all words one long per group. */
  private long[] wordCodes = NO_LONGS;

  // Value section. Postings span ordinals, opaque values span bytes.
  private boolean postings;
  private int leastValue;
  private int valueTotal;
  private int valueColumn;
  private int valuePool;
  private int ordinalBase;
  private byte valueWidth;
  private byte ordinalWidth;
  private byte ordinalsPerWord;
  private int carried;
  private int carriedPool;

  private HOTLeafBody() {}

  public static long readPageKey(final BytesIn<?> source) {
    return readStopBit(source, 63, 1);
  }

  /** Read the optional trailer count and verify the byte span before allocating from it. */
  public static int readSideReferenceCount(final BytesIn<?> source) {
    final long count = readStopBit(source, 28, 0x0f);
    if (count > MAX_SIDE_REFERENCES) {
      throw new IllegalStateException("Invalid HOT leaf side-reference count " + count);
    }
    final long remaining = source.remaining();
    final long expected = count * (2 * Long.BYTES);
    if (remaining < expected) {
      throw new IndexOutOfBoundsException("Truncated HOT leaf side-reference trailer");
    }
    if (remaining > expected) {
      throw new IllegalStateException("Trailing HOT leaf bytes");
    }
    return (int) count;
  }

  private static long readStopBit(final BytesIn<?> source, final int lastShift, final int lastPayloadMask) {
    int next = source.readByte();
    if (next >= 0) {
      return next;
    }
    long result = next & 0x7f;
    for (int shift = 7; shift < lastShift; shift += 7) {
      next = source.readByte();
      if (next >= 0) {
        return result | (long) next << shift;
      }
      result |= (long) (next & 0x7f) << shift;
    }
    next = Byte.toUnsignedInt(source.readByte());
    if (next > lastPayloadMask) {
      throw new IllegalStateException("HOT leaf stop-bit integer exceeds its wire width");
    }
    return result | (long) next << lastShift;
  }

  /** The value form FMT-227 assigns to an index kind, or -1 for a kind that has no HOT leaves. */
  static int valueForm(final IndexType type) {
    return switch (type) {
      case PATH, CAS, NAME, VALIDTIME -> VALUE_POSTINGS;
      case PROJECTION, TEMPORAL_AGGREGATE, CHANGE_LOG -> VALUE_OPAQUE;
      default -> -1;
    };
  }

  /** Check the entry-count word's count before anything is sized by it. */
  public static int requireCount(final int count) {
    if (count > HOTLeafPage.MAX_ENTRIES) {
      throw malformed("entry count " + count);
    }
    return count;
  }

  /**
   * Consume the forms byte and both sections of a leaf with {@code count > 0} entries. Input owners
   * must keep these bytes intact while the view is live.
   */
  public static HOTLeafBody read(final BytesIn<?> source, final IndexType type, final int count) {
    final HOTLeafBody body = new HOTLeafBody();
    body.readSections(source, type, count);
    return body;
  }

  /** Copy the value of {@code key} out of a borrowed image, or return null when it holds none. */
  public static byte @Nullable [] selectBorrowed(final BytesIn<?> source, final IndexType type, final int count,
      final byte[] key, final int prefixLength, final boolean prefixMatches) {
    // Thread-confined and cleared below; a foreign source gets its own copied array in readSections.
    final HOTLeafBody body = BORROWED.get();
    try {
      body.readSections(source, type, count);
      final int index = prefixMatches
          ? body.find(key, prefixLength, key.length)
          : -1;
      return index < 0
          ? null
          : body.copyValue(body.valueRef(index));
    } finally {
      body.image = null;
      body.array = null;
    }
  }

  private void readSections(final BytesIn<?> source, final IndexType type, final int entries) {
    if (entries <= 0 || entries > HOTLeafPage.MAX_ENTRIES) {
      throw malformed("entry count " + entries);
    }
    if (source.remaining() == 0) {
      throw malformed("truncated forms");
    }
    final int forms = Byte.toUnsignedInt(source.readByte());
    final int keyForm = forms & (1 << VALUE_FORM_SHIFT) - 1;
    final int valueForm = forms >>> VALUE_FORM_SHIFT;
    if (keyForm > KEY_BITS || valueForm != valueForm(type)) {
      throw malformed("forms " + forms + " for index kind " + type);
    }
    final long start = source.position();
    final int available = (int) Math.min(source.remaining(), Integer.MAX_VALUE);
    image = null;
    array = null;
    base = start;
    if (source instanceof MemorySegmentBytesIn nativeSource) {
      image = nativeSource.getSource();
    } else if (source instanceof ByteArrayBytesIn arraySource) {
      array = arraySource.getSource();
    } else {
      array = new byte[available];
      base = 0;
      source.read(array);
    }
    bindImage();
    count = entries;
    bitKeys = keyForm == KEY_BITS;
    postings = valueForm == VALUE_POSTINGS;
    final int values = bitKeys
        ? readBitColumns(available)
        : readSuffixBytes(available);
    size = postings
        ? readPostings(values, available)
        : readOpaque(values, available);
    source.position(start + size);
  }

  private static void require(final int end, final int available) {
    // Every end is a sum of terms below 2^20, so it cannot overflow.
    if (end > available) {
      throw malformed("truncated section");
    }
  }

  private int readSuffixBytes(final int available) {
    require(2 * Short.BYTES, available);
    leastKey = u16(0);
    keyTotal = u16(Short.BYTES);
    keyColumn = 2 * Short.BYTES;
    keyWidth = (byte) spanWidth(leastKey, keyTotal);
    keyPool = keyColumn + BitUnpackSimd.packedBytes(count, keyWidth);
    require(keyPool + keyTotal, available);
    requireLastEnd(leastKey, keyTotal, keyColumn, keyWidth);
    return keyPool + keyTotal;
  }

  private int readBitColumns(final int available) {
    require(2, available);
    leastKey = unsignedByte(0);
    longestKey = unsignedByte(1);
    if (longestKey > MAX_BIT_KEY_LENGTH || leastKey > longestKey) {
      throw malformed("suffix lengths " + leastKey + " to " + longestKey);
    }
    keyColumn = 2 + 2 * longestKey;
    require(keyColumn, available);
    keyWidth = (byte) (Integer.SIZE - Integer.numberOfLeadingZeros(longestKey - leastKey));
    words = (byte) (longestKey + Long.BYTES - 1 >>> 3);
    if (wordCodes.length < (WORD_LONGS + 1) * words) {
      wordCodes = new long[(WORD_LONGS + 1) * words];
    }
    int column = keyColumn + BitUnpackSimd.packedBytes(count, keyWidth);
    groups = 0;
    for (int from = 0; from < words;) {
      int to = from;
      int bits = 0;
      do {
        final int at = 2 + to * Long.BYTES;
        final int length = Math.min(Long.BYTES, longestKey - to * Long.BYTES);
        final long stored = wordBE(at, length);
        final long constant = wordBE(at + longestKey, length);
        final int more = Long.bitCount(stored);
        if (bits + more > Long.SIZE) {
          break;
        }
        if ((stored & constant) != 0) {
          throw malformed("constant key bits");
        }
        readRuns(to, stored, constant, more);
        bits += more;
        to++;
      } while (to < words);
      int behind = bits;
      for (int word = from; word < to; word++) {
        final int at = WORD_LONGS * word + 3;
        behind -= wordBits(word);
        wordCodes[at] |= (long) (column * Byte.SIZE + behind) << Integer.SIZE | bits;
      }
      if (bits != 0) {
        wordCodes[WORD_LONGS * words + groups++] =
            (long) column << Integer.SIZE | bits << GROUP_WIDTH_SHIFT | from << GROUP_FROM_SHIFT | to;
        column += BitUnpackSimd.packedBytes(count, bits);
      }
      from = to;
    }
    require(column, available);
    return column;
  }

  /** Split the stored bits of a word into its runs, so that they are moved by shifts (FMT-228). */
  private void readRuns(final int word, final long stored, final long constant, final int bits) {
    final long firstBits = stored & ~(stored << 1);
    if (Long.bitCount(firstBits) > 2) {
      throw malformed("more than two runs of stored key bits");
    }
    final int lowStart = Long.numberOfTrailingZeros(stored);
    // The run that starts at the lowest stored bit: adding that bit carries through the run.
    final long low = stored & ~(stored + (stored & -stored));
    final long high = stored ^ low;
    final int highShift = high == 0
        ? 0
        : Long.numberOfTrailingZeros(high) - Long.bitCount(low);
    final int at = WORD_LONGS * word;
    wordCodes[at] = high;
    wordCodes[at + 1] = low;
    wordCodes[at + 2] = constant;
    wordCodes[at + 3] = bits << WORD_BITS | (lowStart & Long.SIZE - 1) << LOW_SHIFT | highShift << HIGH_SHIFT;
  }

  private long group(final int group) {
    return wordCodes[WORD_LONGS * words + group];
  }

  private static int groupWidth(final long group) {
    return (int) group >>> GROUP_WIDTH_SHIFT;
  }

  /** Bit position of the group's code in the first entry. */
  private static int groupBits(final long group) {
    return (int) (group >>> Integer.SIZE) * Byte.SIZE;
  }

  /** Stored bits of a word. */
  private int wordBits(final int word) {
    return (int) wordCodes[WORD_LONGS * word + 3] >>> WORD_BITS;
  }

  private int readOpaque(final int from, final int available) {
    require(from + 2 * Short.BYTES, available);
    leastValue = u16(from);
    valueTotal = u16(from + Short.BYTES);
    valueColumn = from + 2 * Short.BYTES;
    valueWidth = (byte) spanWidth(leastValue, valueTotal);
    valuePool = valueColumn + BitUnpackSimd.packedBytes(count, valueWidth);
    require(valuePool + valueTotal, available);
    requireLastEnd(leastValue, valueTotal, valueColumn, valueWidth);
    return valuePool + valueTotal;
  }

  private int readPostings(final int from, final int available) {
    require(from + POSTING_SECTION_HEADER, available);
    leastValue = unsignedByte(from);
    valueTotal = u16(from + 1);
    ordinalBase = u16(from + 3);
    final int ordinalBits = unsignedByte(from + 5);
    carried = u16(from + 6);
    if (ordinalBits > MAX_ORDINAL_WIDTH || carried > count) {
      throw malformed("ordinal width " + ordinalBits + " or carried count " + carried);
    }
    ordinalWidth = (byte) ordinalBits;
    ordinalsPerWord = (byte) (ordinalBits == 0
        ? MAX_POSTING_COUNT
        : ONE_LOAD_BITS / ordinalBits);
    valueColumn = from + POSTING_SECTION_HEADER;
    valueWidth = (byte) spanWidth(leastValue, valueTotal);
    valuePool = valueColumn + BitUnpackSimd.packedBytes(count, valueWidth);
    final int carriedIndexes = valuePool + BitUnpackSimd.packedBytes(valueTotal, ordinalBits);
    final int carriedEnds = carriedIndexes + carried * Short.BYTES;
    carriedPool = carriedEnds + carried * Short.BYTES;
    require(carriedPool, available);
    requireLastEnd(leastValue, valueTotal, valueColumn, valueWidth);
    if (carried == 0) {
      return carriedPool;
    }
    if (u16(carriedEnds - Short.BYTES) >= count) {
      throw malformed("carried entry");
    }
    final int end = carriedPool + u16(carriedPool - Short.BYTES);
    require(end, available);
    return end;
  }

  /** Bytes of both sections. */
  public int byteSize() {
    return size;
  }

  /**
   * Bytes the entries take in ordinary slots, at most: exact unless bit columns hold suffixes of
   * different lengths. Decisions by size use this, so that they do not depend on the stored form.
   */
  public int ordinaryBytes() {
    final int keys = bitKeys
        ? count * longestKey
        : keyTotal;
    final int values = postings
        ? count * POSTING_HEADER_BYTES + valueTotal * Long.BYTES + size - carriedPool
        : valueTotal;
    return Math.min(HOTLeafPage.DEFAULT_SIZE, count * 2 * Short.BYTES + keys + values);
  }

  /** Conservative heap bytes of this object and its arrays. */
  long heapBytes() {
    return 192L + (long) wordCodes.length * Long.BYTES;
  }

  /** Rebase an unpublished view to memory its leaf can retain. */
  public HOTLeafBody retainIn(final MemorySegment destination) {
    copyRange(0, destination, 0, size);
    image = destination;
    array = null;
    base = 0;
    bindImage();
    return this;
  }

  private void bindImage() {
    final MemorySegment nativeImage = image;
    lastWord = nativeImage == null
        ? -1
        : (int) Math.min(nativeImage.byteSize() - base - Long.BYTES, Integer.MAX_VALUE);
  }

  /** The bytes of both sections; refs without {@link #POSTING_REF} address them. */
  public MemorySegment region() {
    return image.asSlice(base, size);
  }

  /** Whether the suffixes are stored as bytes, where a routing index of few entries saves work. */
  boolean hasSuffixBytes() {
    return !bitKeys;
  }

  // ------------------------------------------------------------------ span columns

  private int spanWidth(final int least, final int total) {
    final int spread = total - count * least;
    if (spread < 0) {
      throw malformed("total length " + total);
    }
    return Integer.SIZE - Integer.numberOfLeadingZeros(spread);
  }

  private void requireLastEnd(final int least, final int total, final int column, final int width) {
    if (width != 0 && count * least + smallAt(column, width, count - 1) != total) {
      throw malformed("last end");
    }
  }

  /**
   * Begin and length of entry {@code index}, as {@code (begin << 32) | length}. Two neighbouring
   * residuals of at most 16 bits always lie in one word.
   */
  private long span(final int index, final int least, final int total, final int column, final int width) {
    if (width == 0) {
      return (long) (index * least) << Integer.SIZE | least;
    }
    final long mask = (1L << width) - 1L;
    int begin = 0;
    final int end;
    if (index == 0) {
      end = least + (int) (wordLE(column) & mask);
    } else {
      final int bit = (index - 1) * width;
      final long word = wordLE(column + (bit >>> 3)) >>> (bit & 7);
      begin = index * least + (int) (word & mask);
      end = (index + 1) * least + (int) (word >>> width & mask);
    }
    if (begin > end || end > total) {
      throw malformed("span of entry " + index);
    }
    return (long) begin << Integer.SIZE | end - begin;
  }

  /** Value {@code index} of a column of 1 to 16 bits, which always lies in one word. */
  private int smallAt(final int column, final int width, final int index) {
    final int bit = index * width;
    return (int) (wordLE(column + (bit >>> 3)) >>> (bit & 7)) & (1 << width) - 1;
  }

  // ------------------------------------------------------------------ keys

  public int keyTailLength(final int index) {
    if (!bitKeys) {
      return (int) span(index, leastKey, keyTotal, keyColumn, keyWidth);
    }
    if (keyWidth == 0) {
      return longestKey;
    }
    final int length = leastKey + smallAt(keyColumn, keyWidth, index);
    if (length > longestKey) {
      throw malformed("suffix length " + length);
    }
    return length;
  }

  /**
   * Length up to which a key tail can be compared: its own, or that of the longest tail when shorter
   * ones are continued by zeros. Zeros keep the order, and equal bytes are decided by the length.
   */
  int comparableTailLength(final int index) {
    return bitKeys
        ? longestKey
        : (int) span(index, leastKey, keyTotal, keyColumn, keyWidth);
  }

  /** Common length of every key tail, or -1. */
  int uniformSuffixLength() {
    return keyWidth == 0
        ? leastKey
        : -1;
  }

  /** Eight key bytes from {@code word * 8} on, continued by zeros behind the key. */
  private long bitWord(final int index, final int word) {
    final int at = WORD_LONGS * word;
    final long place = wordCodes[at + 3];
    final int bits = (int) place >>> WORD_BITS;
    if (bits == 0) {
      return wordCodes[at + 2];
    }
    // Bits of the group in front of the word leave through the masks. A shift uses six bits only.
    final long code = codeAt((int) (place >>> Integer.SIZE) + index * ((int) place & WIDTH_MASK), bits);
    return code << (int) (place >>> HIGH_SHIFT) & wordCodes[at]
        | code << (int) (place >>> LOW_SHIFT) & wordCodes[at + 1] | wordCodes[at + 2];
  }

  /** {@code bits} bits at a bit position of the key section; other bits may follow above them. */
  private long codeAt(final int position, final int bits) {
    final int shift = position & 7;
    final long code = wordLE(position >>> 3) >>> shift;
    return bits <= ONE_LOAD_BITS || bits <= Long.SIZE - shift
        ? code
        : code | wordLE((position >>> 3) + Long.BYTES) << Long.SIZE - shift;
  }

  /** The stored bits of a key word side by side: the code of the word. */
  private long pack(final long key, final int word) {
    final int at = WORD_LONGS * word;
    final long place = wordCodes[at + 3];
    return (key & wordCodes[at]) >>> (int) (place >>> HIGH_SHIFT)
        | (key & wordCodes[at + 1]) >>> (int) (place >>> LOW_SHIFT);
  }

  /** High-aligned bytes of a key tail, padding only beyond the end of the key. */
  public long keyTailWord(final int index, final int pos) {
    if (!bitKeys) {
      final long span = span(index, leastKey, keyTotal, keyColumn, keyWidth);
      return wordBE(keyPool + (int) (span >>> Integer.SIZE) + pos, (int) span - pos);
    }
    final int word = pos >>> 3;
    if (word >= words) {
      return 0;
    }
    final int shift = (pos & 7) << 3;
    final long high = bitWord(index, word);
    return shift == 0
        ? high
        : high << shift | (word + 1 < words
            ? bitWord(index, word + 1) >>> (Long.SIZE - shift)
            : 0);
  }

  /** One key-tail byte; zero behind the end of the key. */
  int keyTailByte(final int index, final int pos) {
    return (int) (keyTailWord(index, pos) >>> (Long.SIZE - Byte.SIZE));
  }

  /** Big-endian int of four key-tail bytes starting at {@code pos}; the caller checks the range. */
  public int keyTailInt(final int index, final int pos) {
    final int inWord = pos & 7;
    if (bitKeys && inWord <= Integer.BYTES) {
      return (int) (bitWord(index, pos >>> 3) >>> Integer.SIZE - inWord * Byte.SIZE);
    }
    return (int) (keyTailWord(index, pos) >>> Integer.SIZE);
  }

  /** Length of the shortest key tail. */
  int leastTailLength() {
    return leastKey;
  }

  /** First bit in which two key tails differ, or -1; a tail that ends first differs at its end. */
  int differingBit(final int left, final int right) {
    final int a = keyTailLength(left);
    final int b = keyTailLength(right);
    final int end = Math.min(a, b);
    for (int pos = 0; pos < end; pos += Long.BYTES) {
      final long difference = keyTailWord(left, pos) ^ keyTailWord(right, pos);
      if (difference != 0) {
        return Math.min(end * Byte.SIZE, pos * Byte.SIZE + Long.numberOfLeadingZeros(difference));
      }
    }
    return a == b
        ? -1
        : end * Byte.SIZE;
  }

  /** Copy a key tail behind {@code at} of a heap key. */
  void copyKeyTail(final int index, final int length, final byte[] destination, final int at) {
    if (!bitKeys) {
      final int from = keyPool + (int) (span(index, leastKey, keyTotal, keyColumn, keyWidth) >>> Integer.SIZE);
      if (array == null) {
        MemorySegment.copy(image, ValueLayout.JAVA_BYTE, base + from, destination, at, length);
      } else {
        System.arraycopy(array, (int) base + from, destination, at, length);
      }
      return;
    }
    int pos = 0;
    for (; pos <= length - Long.BYTES; pos += Long.BYTES) {
      ARRAY_LONG_BE.set(destination, at + pos, bitWord(index, pos >>> 3));
    }
    if (pos < length) {
      long word = bitWord(index, pos >>> 3);
      for (; pos < length; pos++) {
        destination[at + pos] = (byte) (word >>> (Long.SIZE - Byte.SIZE));
        word <<= Byte.SIZE;
      }
    }
  }

  /** Copy a key tail into the ordinary slots of a leaf. */
  void copyKeyTail(final int index, final int length, final MemorySegment destination, final long at) {
    if (!bitKeys) {
      copyRange(keyPool + (int) (span(index, leastKey, keyTotal, keyColumn, keyWidth) >>> Integer.SIZE), destination,
          at, length);
      return;
    }
    int pos = 0;
    for (; pos <= length - Long.BYTES; pos += Long.BYTES) {
      destination.set(SEGMENT_LONG_BE, at + pos, bitWord(index, pos >>> 3));
    }
    if (pos < length) {
      long word = bitWord(index, pos >>> 3);
      for (; pos < length; pos++) {
        destination.set(ValueLayout.JAVA_BYTE, at + pos, (byte) (word >>> (Long.SIZE - Byte.SIZE)));
        word <<= Byte.SIZE;
      }
    }
  }

  /** Compare the first {@code length} bytes of a key tail; the caller checked the tail's length. */
  int compareKeyTail(final int index, final byte[] key, final int keyStart, final int length) {
    if (!bitKeys) {
      return compareRange(keyPool + (int) (span(index, leastKey, keyTotal, keyColumn, keyWidth) >>> Integer.SIZE), key,
          keyStart, length);
    }
    if (length <= 0) {
      return 0;
    }
    // The first word decides most comparisons; the loop behind it stays out of the caller's code.
    final int comparison = compareWord(index, 0, key, keyStart, length);
    return comparison != 0 || length <= Long.BYTES
        ? comparison
        : compareNextWords(index, key, keyStart, length);
  }

  private int compareNextWords(final int index, final byte[] key, final int keyStart, final int length) {
    int comparison = 0;
    for (int word = 1; comparison == 0 && word << 3 < length; word++) {
      comparison = compareWord(index, word, key, keyStart, length);
    }
    return comparison;
  }

  private int compareWord(final int index, final int word, final byte[] key, final int keyStart, final int length) {
    final int pos = word << 3;
    final int behind = Math.max(0, pos + Long.BYTES - length) << 3;
    return Long.compareUnsigned(bitWord(index, word) >>> behind,
        probeWord(key, keyStart + pos, length - pos) >>> behind);
  }

  private int compareRange(final int sourceStart, final byte[] key, final int keyStart, final int length) {
    int i = 0;
    for (; i <= length - Long.BYTES; i += Long.BYTES) {
      HOTLeafPage.countSuffixProbe();
      final long actual = longBE(sourceStart + i);
      final long expected = (long) ARRAY_LONG_BE.get(key, keyStart + i);
      if (actual != expected) {
        return Long.compareUnsigned(actual, expected);
      }
    }
    if (i < length) {
      HOTLeafPage.countSuffixProbe();
      return Long.compareUnsigned(wordBE(sourceStart + i, length - i), probeWord(key, keyStart + i, length - i));
    }
    return 0;
  }

  /** Up to eight bytes of a key from {@code from}, of which {@code left} belong to it. */
  static long probeWord(final byte[] key, final int from, final int left) {
    if (left <= 0) {
      return 0;
    }
    if (from <= key.length - Long.BYTES) {
      final long word = (long) ARRAY_LONG_BE.get(key, from);
      return left >= Long.BYTES
          ? word
          : word & -1L << (Long.BYTES - left) * Byte.SIZE;
    }
    if (key.length >= Long.BYTES) {
      // The last eight bytes of the array, moved up; what follows the key is cut off.
      final long word = (long) ARRAY_LONG_BE.get(key, key.length - Long.BYTES) << (from + Long.BYTES - key.length << 3);
      return word & -1L << (Long.BYTES - left) * Byte.SIZE;
    }
    long word = 0;
    for (int i = 0; i < left; i++) {
      word |= (key[from + i] & 0xffL) << (Long.SIZE - Byte.SIZE - (i << 3));
    }
    return word;
  }

  /** Index of the key {@code key[0..keyLength)}, or {@code -(insertion point) - 1}. */
  int find(final byte[] key, final int prefixLength, final int keyLength) {
    return bitKeys
        ? findBits(key, prefixLength, keyLength - prefixLength)
        : findBytes(key, prefixLength, keyLength - prefixLength);
  }

  private int findBytes(final byte[] key, final int prefixLength, final int wanted) {
    int low = 0;
    int high = count;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      final long span = span(middle, leastKey, keyTotal, keyColumn, keyWidth);
      final int length = (int) span;
      int comparison =
          compareRange(keyPool + (int) (span >>> Integer.SIZE), key, prefixLength, Math.min(wanted, length));
      if (comparison == 0) {
        comparison = length - wanted;
      }
      if (comparison < 0) {
        low = middle + 1;
      } else if (comparison > 0) {
        high = middle;
      } else {
        return middle;
      }
    }
    return -low - 1;
  }

  /**
   * FMT-228 search. The probe is reduced to its codes once; each step compares one code of the leaf.
   * A probe that differs from the constant bits is in no entry: its bits behind the first such
   * position are set to all ones or all zeros, which places it behind or in front of every key that
   * agrees with it so far, and {@code tie} decides an equal code.
   */
  private int findBits(final byte[] key, final int from, final int wanted) {
    final int own = Math.min(wanted, longestKey);
    final int firstEnd = groups == 0
        ? 0
        : (int) group(0) & BYTE_MASK;
    int differing = words;
    long fixed = 0;
    int tie = 0;
    long code = 0;
    for (int word = 0; word < words; word++) {
      long probe = probeWord(key, from + (word << 3), own - (word << 3));
      final int at = WORD_LONGS * word;
      final long difference = (probe ^ wordCodes[at + 2]) & ~(wordCodes[at] | wordCodes[at + 1]);
      if (difference != 0) {
        final long bit = Long.highestOneBit(difference);
        if ((probe & bit) != 0) {
          probe |= bit - 1;
          tie = -1;
        } else {
          probe &= -bit;
          tie = 1;
        }
        differing = word;
        fixed = probe;
      }
      if (word < firstEnd) {
        code = join(code, probe, word);
      }
      if (tie != 0) {
        break;
      }
    }
    for (int word = differing + 1; word < firstEnd; word++) {
      code = join(code, tie >> 31, word);
    }
    return searchCodes(code, key, from, wanted, differing, fixed, tie);
  }

  /** Append the code of a key word to those in front of it. */
  private long join(final long code, final long key, final int word) {
    final int bits = wordBits(word);
    return bits == Long.SIZE
        ? key
        : code << bits | pack(key, word);
  }

  /** Binary search for the first group's {@code code}; the other groups decide between equal ones. */
  private int searchCodes(final long code, final byte[] key, final int from, final int wanted, final int differing,
      final long fixed, final int tie) {
    final long first = groups == 0
        ? 0
        : group(0);
    final int column = groupBits(first);
    final int width = groupWidth(first);
    final long mask = BitUnpackSimd.maskFor(width);
    int low = 0;
    int high = count;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      HOTLeafPage.countSuffixProbe();
      int comparison = width == 0
          ? 0
          : Long.compareUnsigned(codeAt(column + middle * width, width) & mask, code);
      if (comparison == 0) {
        comparison = compareRest(middle, key, from, wanted, differing, fixed, tie);
      }
      if (comparison < 0) {
        low = middle + 1;
      } else if (comparison > 0) {
        high = middle;
      } else {
        return middle;
      }
    }
    return -low - 1;
  }

  /** Compare an entry whose first code equals the probe's: its other codes, then its length. */
  private int compareRest(final int index, final byte[] key, final int from, final int wanted, final int differing,
      final long fixed, final int tie) {
    for (int next = 1; next < groups; next++) {
      final long group = group(next);
      final int width = groupWidth(group);
      final long stored = codeAt(groupBits(group) + index * width, width) & BitUnpackSimd.maskFor(width);
      long code = 0;
      for (int word = (int) group >>> GROUP_FROM_SHIFT & BYTE_MASK, to = (int) group & BYTE_MASK; word < to; word++) {
        final long probe;
        if (word < differing) {
          probe = probeWord(key, from + (word << 3), Math.min(wanted, longestKey) - (word << 3));
        } else {
          // Behind the difference: all ones for a probe above its neighbours, else all zeros.
          probe = word == differing
              ? fixed
              : tie >> 31;
        }
        code = join(code, probe, word);
      }
      final int comparison = Long.compareUnsigned(stored, code);
      if (comparison != 0) {
        return comparison;
      }
    }
    return tie != 0
        ? tie
        : keyTailLength(index) - wanted;
  }

  // ------------------------------------------------------------------ values

  static boolean isPostingRef(final long ref) {
    return (ref & POSTING_REF) != 0;
  }

  /** Ref of entry {@code index}; its low word is the ordinary length. */
  public long valueRef(final int index) {
    final long span = span(index, leastValue, valueTotal, valueColumn, valueWidth);
    if (!postings) {
      return span + ((long) valuePool << Integer.SIZE);
    }
    final int ordinals = (int) span;
    if (ordinals == 0) {
      return carriedRef(index);
    }
    if (ordinals > MAX_POSTING_COUNT) {
      throw malformed("posting of " + ordinals + " ordinals");
    }
    return POSTING_REF | span & (long) REF_START_MASK << Integer.SIZE | POSTING_HEADER_BYTES + ordinals * Long.BYTES;
  }

  /** An entry without ordinals: a value carried as bytes when it is listed, else the tombstone. */
  private long carriedRef(final int index) {
    final int carriedEnds = carriedPool - carried * Short.BYTES;
    final int carriedIndexes = carriedEnds - carried * Short.BYTES;
    int low = 0;
    int high = carried - 1;
    while (low <= high) {
      final int middle = (low + high) >>> 1;
      final int entry = u16(carriedIndexes + middle * Short.BYTES);
      if (entry < index) {
        low = middle + 1;
      } else if (entry > index) {
        high = middle - 1;
      } else {
        final int begin = middle == 0
            ? 0
            : u16(carriedEnds + (middle - 1) * Short.BYTES);
        final int end = u16(carriedEnds + middle * Short.BYTES);
        if (begin > end || end > size - carriedPool) {
          throw malformed("carried value of entry " + index);
        }
        return (long) (carriedPool + begin) << Integer.SIZE | end - begin;
      }
    }
    return POSTING_REF | 1;
  }

  /** Ordinal {@code position} of the plain posting {@code ref}; the caller stays below its count. */
  int ordinal(final long ref, final int position) {
    final int ordinal = ordinalBase + (ordinalWidth == 0
        ? 0
        : smallAt(valuePool, ordinalWidth, ((int) (ref >>> Integer.SIZE) & REF_START_MASK) + position));
    if (ordinal > MAX_ORDINAL) {
      throw malformed("ordinal " + ordinal);
    }
    return ordinal;
  }

  /** Decode a whole posting, see {@link HOTLeafPage#readPostingOrdinals}. */
  int readOrdinals(final long ref, final long high, final long[] target, final int at, final int ordinals) {
    final int width = ordinalWidth;
    final int least = ordinalBase;
    final int mask = (1 << width) - 1;
    final int perWord = ordinalsPerWord;
    int bit = ((int) (ref >>> Integer.SIZE) & REF_START_MASK) * width;
    int previous = -1;
    int i = 0;
    while (i < ordinals) {
      long word = width == 0
          ? 0
          : wordLE(valuePool + (bit >>> 3)) >>> (bit & 7);
      final int end = Math.min(i + perWord, ordinals);
      bit += perWord * width;
      for (; i < end; i++) {
        final int ordinal = least + ((int) word & mask);
        if (ordinal <= previous) {
          return i;
        }
        target[at + i] = high | ordinal;
        previous = ordinal;
        word >>>= width;
      }
    }
    if (previous > MAX_ORDINAL) {
      throw malformed("ordinal " + previous);
    }
    return ordinals;
  }

  /** Ordinals of the plain posting {@code ref}; zero for the tombstone. */
  static int ordinalCount(final long ref) {
    return (int) ref >>> 3;
  }

  /** Byte {@code offset} of the ordinary value a posting ref stands for; the caller checks it. */
  byte postingByte(final long ref, final int offset) {
    if (offset < POSTING_HEADER_BYTES) {
      if ((int) ref == 1) {
        return TOMBSTONE;
      }
      return offset == 0
          ? POSTING_TAG
          : (byte) ordinalCount(ref);
    }
    final int at = offset - POSTING_HEADER_BYTES;
    // An ordinal is a big-endian long of which only the last two bytes can be set.
    final int shift = Long.BYTES - 1 - (at & 7) << 3;
    return shift > Byte.SIZE
        ? 0
        : (byte) (ordinal(ref, at >>> 3) >>> shift);
  }

  /** Big-endian long at {@code offset} of the ordinary value a posting ref stands for. */
  long postingLongBE(final long ref, final int offset) {
    final int at = offset - POSTING_HEADER_BYTES;
    if (at >= 0 && (at & 7) == 0) {
      return ordinal(ref, at >>> 3);
    }
    long word = 0;
    for (int i = 0; i < Long.BYTES; i++) {
      word = word << Byte.SIZE | postingByte(ref, offset + i) & 0xffL;
    }
    return word;
  }

  /** Copy a range of the ordinary value a posting ref stands for. */
  void copyPosting(final long ref, final int offset, final byte[] destination, final int at, final int length) {
    int i = 0;
    while (i < length) {
      final int pos = offset + i;
      if (pos >= POSTING_HEADER_BYTES && (pos - POSTING_HEADER_BYTES & 7) == 0 && length - i >= Long.BYTES) {
        ARRAY_LONG_BE.set(destination, at + i, (long) ordinal(ref, pos - POSTING_HEADER_BYTES >>> 3));
        i += Long.BYTES;
      } else {
        destination[at + i++] = postingByte(ref, pos);
      }
    }
  }

  /** Copy the whole ordinary value a posting ref stands for. */
  void copyPosting(final long ref, final MemorySegment destination, final long at) {
    destination.set(ValueLayout.JAVA_BYTE, at, postingByte(ref, 0));
    if ((int) ref == 1) {
      return;
    }
    final int ordinals = ordinalCount(ref);
    destination.set(ValueLayout.JAVA_BYTE, at + 1, (byte) ordinals);
    for (int i = 0; i < ordinals; i++) {
      destination.set(SEGMENT_LONG_BE, at + POSTING_HEADER_BYTES + (long) i * Long.BYTES, ordinal(ref, i));
    }
  }

  /** The ordinary value of {@code ref} as an array of its own. */
  byte[] copyValue(final long ref) {
    final int length = (int) ref;
    if (isPostingRef(ref)) {
      final byte[] result = new byte[length];
      copyPosting(ref, 0, result, 0, length);
      return result;
    }
    final long from = base + (ref >>> Integer.SIZE);
    if (array != null) {
      return Arrays.copyOfRange(array, (int) from, (int) from + length);
    }
    final byte[] result = new byte[length];
    MemorySegment.copy(image, ValueLayout.JAVA_BYTE, from, result, 0, length);
    return result;
  }

  // ------------------------------------------------------------------ bytes

  /**
   * Eight little-endian bytes. Every read of a cached leaf comes through here, and small compiled
   * code is what lets the JIT inline it, so heap images and the end of the image are out of line.
   */
  private long wordLE(final int at) {
    return at <= lastWord
        ? SegmentAccess.getLongLE(image, base + at)
        : otherWordLE(at);
  }

  private long otherWordLE(final int at) {
    return array == null
        ? BitUnpackSimd.readWordSafe(image, base + at)
        : BitUnpackSimd.readWordSafe(array, (int) base + at);
  }

  private void copyRange(final int start, final MemorySegment to, final long offset, final int length) {
    if (array == null) {
      MemorySegment.copy(image, base + start, to, offset, length);
    } else {
      MemorySegment.copy(array, (int) base + start, to, ValueLayout.JAVA_BYTE, offset, length);
    }
  }

  private int u16(final int at) {
    return Short.toUnsignedInt(array == null
        ? SegmentAccess.getShortLE(image, base + at)
        : (short) ARRAY_SHORT_LE.get(array, (int) base + at));
  }

  private int unsignedByte(final int at) {
    return Byte.toUnsignedInt(array == null
        ? SegmentAccess.getByte(image, base + at)
        : array[(int) base + at]);
  }

  private long longBE(final int at) {
    return array == null
        ? SegmentAccess.getLongBE(image, base + at)
        : (long) ARRAY_LONG_BE.get(array, (int) base + at);
  }

  /** Up to eight big-endian bytes, high-aligned; {@code length} of them exist. */
  private long wordBE(final int at, final int length) {
    if (length >= Long.BYTES) {
      return longBE(at);
    }
    return length <= 0
        ? 0
        : Long.reverseBytes(wordLE(at)) & -1L << (Long.BYTES - length) * Byte.SIZE;
  }

  private static IllegalStateException malformed(final String description) {
    return new IllegalStateException("Invalid HOT leaf: " + description);
  }
}
