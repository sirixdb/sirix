package io.sirix.index.hot;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import io.sirix.index.hot.page.HOTLeafPage;

/**
 * The stored form of a posting chunk of more than 64 keys (FMT-290): ascending numbers of 16 bits as
 * packed gaps in blocks, or as a bitmap up to its last key where that is shorter.
 *
 * <pre>
 * gaps:   [01][count - 1: u16][last key: u16][first key: u16, offset: u16]...[block]...
 * block:  [count - 1: u8][width: u8][least gap: varint][(gap - least) in width bits]...
 * bitmap: [02][count - 1: u16][up to 8192 bytes, the last one with a key]
 * </pre>
 *
 * Numbers are little-endian, bits are taken from the lowest. The offset of a block counts from the
 * start of the directory, so that the first one gives the number of blocks. A change recodes the
 * block it falls into and copies the others; a test of one key reads one block. No method allocates.
 */
public final class PackedGaps {

  /** Tag of a list of packed gaps. */
  public static final byte GAPS_FORMAT = 0x01;
  /** Tag of a bitmap. */
  public static final byte BITMAP_FORMAT = 0x02;

  /** The most keys of a block. */
  static final int MAX_BLOCK = 256;
  /** The keys of a block that a writer fills, and what is left of a block that it cuts. */
  static final int BLOCK = 128;
  private static final int KEYS = 1 << 16;
  private static final int HEAD = 5;
  private static final int ENTRY = 4;
  private static final int BITMAP_HEAD = 3;
  /** The words of a bitmap that are read at a time. */
  private static final int PART_WORDS = MAX_BLOCK / Long.SIZE;
  /** The length of the longest bitmap and the greatest one of a stored list. */
  public static final int MAX_LENGTH = BITMAP_HEAD + KEYS / Byte.SIZE;
  /** What a writer needs: a changed list that became too long, and the bitmap made from it. */
  public static final int BUFFER_LENGTH = 3 * MAX_LENGTH;
  private static final int MAX_GAP_BYTES = 3;
  /** What a list counts besides its keys. With it a list has 256 bytes, and so gets deltas, from 99 keys on. */
  private static final int WEIGHT_BYTES = 59;
  /** The bits that a load of eight bytes gives behind any bit of its first byte. */
  private static final int WORD_BITS = Long.SIZE - (Byte.SIZE - 1);

  private static final VarHandle SHORT = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  /** For each width the fields of a word at even places, and a 1 at the start of each of them. */
  private static final long[] EVEN_FIELDS = new long[Short.SIZE + 1];
  private static final long[] EVEN_ONES = new long[Short.SIZE + 1];
  /** For each width the fields of a word, by their lowest bit. */
  private static final long[] FIELD_ONES = new long[Short.SIZE + 1];

  static {
    for (int width = 1; width <= Short.SIZE; width++) {
      final int fields = WORD_BITS / width;
      for (int field = 0; field < fields; field++) {
        FIELD_ONES[width] |= 1L << field * width;
        if ((field & 1) == 0) {
          EVEN_ONES[width] |= 1L << field * width;
          EVEN_FIELDS[width] |= (1L << width) - 1 << field * width;
        }
      }
    }
  }

  private PackedGaps() {
    throw new AssertionError("no instances");
  }

  /** The bytes that {@link #write} needs for a number of keys. */
  public static int bufferLength(final int count) {
    return Math.min(HEAD + (count + BLOCK - 1) / BLOCK * (ENTRY + 2 + MAX_GAP_BYTES) + count * Short.BYTES,
        MAX_LENGTH + ENTRY + 2 + MAX_GAP_BYTES + BLOCK * Short.BYTES) + Long.BYTES;
  }

  /**
   * What a stored value of a posting index counts where its bytes decide how it is placed and whether its changes are
   * deltas. A long list counts as if it had two bytes for each key, whatever its gaps are. By its own bytes, which are a
   * half of that or less, a leaf would get more lists, and each change of one of them writes the others again.
   */
  static int weight(final byte[] value, final int length) {
    return length >= HEAD && isLong(value[0])
        ? weight(count(value, 0))
        : length;
  }

  /** The same of a value in a leaf. */
  static int weight(final HOTLeafPage leaf, final long ref) {
    final int length = HOTLeafPage.refLength(ref);
    return length >= HEAD && isLong(leaf.refByteAt(ref, 0))
        ? weight((leaf.refByteAt(ref, 1) & 0xFF | (leaf.refByteAt(ref, 2) & 0xFF) << Byte.SIZE) + 1)
        : length;
  }

  private static int weight(final int count) {
    return Math.min(WEIGHT_BYTES + count * Short.BYTES, MAX_LENGTH);
  }

  /**
   * The number of keys of a list that starts an array, compared with what its blocks or its bitmap say. No key is
   * decoded.
   */
  static int size(final byte[] list, final int length) {
    requireHead(list, 0, length);
    final int count = count(list, 0);
    int keys = 0;
    if (list[0] == BITMAP_FORMAT) {
      keys = bits(list, 0, length);
    } else {
      final int firstBlock = HEAD + u16(list, HEAD + 2);
      for (int entry = HEAD; entry < firstBlock; entry += ENTRY) {
        final int block = blockOf(list, HEAD, entry);
        if (block >= length) {
          throw malformed("a block begins behind its end");
        }
        keys += (list[block] & 0xFF) + 1;
      }
    }
    if (keys != count) {
      throw malformed("it has " + keys + " keys, not " + count);
    }
    return count;
  }

  /** The keys of a bitmap, which has to end with one. */
  private static int bits(final byte[] list, final int start, final int length) {
    requireLastKey(list, start + length);
    int keys = 0;
    final int words = words(length);
    for (int word = 0; word != words; word++) {
      keys += Long.bitCount(bitmapWord(list, start, length, word));
    }
    return keys;
  }

  /** The words of eight bytes that a bitmap of a length begins. */
  private static int words(final int length) {
    return (length - BITMAP_HEAD + Long.BYTES - 1) / Long.BYTES;
  }

  /** A word of a bitmap. Bytes behind its end have no keys. */
  private static long bitmapWord(final byte[] list, final int start, final int length, final int word) {
    final int position = start + BITMAP_HEAD + word * Long.BYTES;
    final int end = start + length;
    if (position <= end - Long.BYTES) {
      return (long) LONG.get(list, position);
    }
    long bits = 0;
    for (int at = end - 1; at >= position; at--) {
      bits = bits << Byte.SIZE | list[at] & 0xFF;
    }
    return bits;
  }

  /** The length of a bitmap that ends with a key. */
  private static int bitmapLength(final int last) {
    return BITMAP_HEAD + (last >>> 3) + 1;
  }

  private static void requireLastKey(final byte[] list, final int end) {
    if (list[end - 1] == 0) {
      throw malformed("its bitmap ends without a key");
    }
  }

  /** The parts in which a list that starts an array can be read: its blocks, or its bitmap by 256 places. */
  static int parts(final byte[] list, final int length) {
    requireHead(list, 0, length);
    return list[0] == BITMAP_FORMAT
        ? (words(length) + PART_WORDS - 1) / PART_WORDS
        : u16(list, HEAD + 2) / ENTRY;
  }

  /** The least key that a part can have. */
  static int firstOf(final byte[] list, final int part) {
    return list[0] == BITMAP_FORMAT
        ? part * MAX_BLOCK
        : u16(list, HEAD + part * ENTRY);
  }

  /**
   * Refuses a part that does not follow on the one before, or the end of a list that does not fit to its parts. Who
   * reads all parts in order and asks this for each of them and once behind the last one has checked what {@link #read}
   * checks.
   *
   * @param part the part, or the number of parts for the end
   * @param read the keys of all parts before
   * @param before the last key before, -1 if there is none
   */
  static void requireNext(final byte[] list, final int length, final int part, final int read, final int before) {
    final int count = count(list, 0);
    if (list[0] == BITMAP_FORMAT) {
      if (part == parts(list, length)) {
        requireLastKey(list, length);
        if (read != count) {
          throw malformed("its bitmap has " + read + " keys, not " + count);
        }
      }
      return;
    }
    final int entry = HEAD + part * ENTRY;
    final int firstBlock = HEAD + u16(list, HEAD + 2);
    final int position = part == 0
        ? firstBlock
        : blockEnd(list, HEAD + u16(list, entry - ENTRY + 2));
    if (entry < firstBlock) {
      requireEntry(list, HEAD, entry, position, before);
    } else {
      requireEnd(list, 0, read, count, before, position, length);
    }
  }

  /** Reads the keys of one part behind a place of an array with {@link #MAX_BLOCK} free, and returns how many. */
  static int readPart(final byte[] list, final int length, final int part, final char[] target, final int from) {
    if (list[0] == BITMAP_FORMAT) {
      int keys = 0;
      for (int word = part * PART_WORDS; word < Math.min((part + 1) * PART_WORDS, words(length)); word++) {
        for (long bits = bitmapWord(list, 0, length, word); bits != 0; bits &= bits - 1) {
          target[from + keys++] = (char) ((word << 6) + Long.numberOfTrailingZeros(bits));
        }
      }
      return keys;
    }
    final int entry = HEAD + part * ENTRY;
    final int block = blockOf(list, HEAD, entry);
    requireBlock(list, block, length);
    readBlock(list, block, length, u16(list, entry), target, from);
    return (list[block] & 0xFF) + 1;
  }

  /**
   * Goes through the blocks of packed gaps and compares their keys with others as they come out of the packed bits, so
   * that only one of two lists is written out.
   */
  static final class Walk {
    private byte[] list;
    private int lastWord;
    private int part;
    /** The block: where its bits begin, its gaps, the width of their numbers and the least gap. */
    private int bits;
    private int gaps;
    private int width;
    private int least;
    /** How many gaps were passed, and the key behind them. */
    private int passed;
    private int key;
    /** The place among the other keys. */
    int at;

    /** Begin a list of packed gaps that starts an array. */
    void start(final byte[] gapsList, final int length) {
      requireHead(gapsList, 0, length);
      list = gapsList;
      lastWord = length - Long.BYTES;
      part = -1;
      at = 0;
    }

    /** Go to the next block, and leave out those that end below a key. Returns false if there is none. */
    boolean nextBlock(final int from) {
      final byte[] stored = list;
      final int blocks = u16(stored, HEAD + 2) / ENTRY;
      int next = part + 1;
      while (next + 1 < blocks && firstOf(stored, next + 1) <= from) {
        next++;
      }
      if (next >= blocks) {
        return false;
      }
      final int entry = HEAD + next * ENTRY;
      final int block = blockOf(stored, HEAD, entry);
      requireBlock(stored, block, lastWord + Long.BYTES);
      part = next;
      gaps = stored[block] & 0xFF;
      width = stored[block + 1];
      least = gap(stored, block + 2);
      bits = block + 2 + gapBytes(least);
      passed = 0;
      key = u16(stored, entry);
      return true;
    }

    /** The key that was reached. */
    int key() {
      return key;
    }

    /**
     * Go on to the next key that the block has in common with others.
     *
     * @param keys the others, ascending, from {@link #at} on; the place behind them must be free
     * @param count where they end
     * @return true if there is one: it is at {@link #at}. False if the others are used up, and {@code at} is
     *         {@code count}, or else the block
     */
    boolean meets(final char[] keys, final int count) {
      // Ends the search for the next key without a look at the number of keys.
      keys[count] = KEYS - 1;
      int reached = key;
      int place = at;
      while (keys[place] < reached) {
        place++;
      }
      at = place;
      if (place == count || keys[place] == reached) {
        return place < count;
      }
      final byte[] stored = list;
      final int bitsOfNumber = width;
      final int mask = (1 << bitsOfNumber) - 1;
      final int inWord = bitsOfNumber == 0
          ? MAX_BLOCK
          : WORD_BITS / bitsOfNumber;
      final int step = least;
      int index = passed;
      while (index < gaps) {
        final int before = reached;
        long word = word(stored, bits, index * bitsOfNumber, lastWord);
        final int until = Math.min(gaps, index + inWord);
        for (int gap = index; gap < until; gap++) {
          reached += step + ((int) word & mask);
          word >>>= bitsOfNumber;
          // Cut to 16 bits, so that a damaged gap cannot lead behind the last of the other keys.
          final int wanted = (char) reached;
          while (keys[place] < wanted) {
            place++;
          }
          if (keys[place] == wanted && place < count) {
            requireKey(reached);
            passed = gap + 1;
            key = reached;
            at = place;
            return true;
          }
        }
        requireKey(reached);
        if (place == count) {
          // Other keys that follow can lie between the last ones that were passed.
          passed = index;
          key = before;
          at = count;
          return false;
        }
        index = until;
      }
      passed = index;
      key = reached;
      at = place;
      return false;
    }
  }

  private static void requireKey(final int key) {
    if (key >= KEYS) {
      throw malformed("key " + key + " is above " + (KEYS - 1));
    }
  }

  /** Whether a payload with this tag is a long list. */
  public static boolean isLong(final byte tag) {
    return tag == GAPS_FORMAT || tag == BITMAP_FORMAT;
  }

  /** The number of keys of a stored list. */
  public static int count(final byte[] list, final int start) {
    return u16(list, start + 1) + 1;
  }

  /** The greatest key of a stored list. */
  public static int last(final byte[] list, final int start, final int length) {
    if (list[start] == GAPS_FORMAT) {
      return u16(list, start + 3);
    }
    requireLastKey(list, start + length);
    return (length - BITMAP_HEAD) * Byte.SIZE - 1
        - (Integer.numberOfLeadingZeros(list[start + length - 1] & 0xFF) - (Integer.SIZE - Byte.SIZE));
  }

  /**
   * Store ascending keys.
   *
   * @param keys the keys
   * @param from the first one
   * @param count how many, at least 1
   * @param target receives the list; {@link #bufferLength} bytes behind {@code start} must be free
   * @param start where the list begins
   * @return the length of the list
   */
  public static int write(final char[] keys, final int from, final int count, final byte[] target, final int start) {
    final int blocks = (count + BLOCK - 1) / BLOCK;
    final int directory = start + HEAD;
    final int longest = bitmapLength(keys[from + count - 1]);
    int position = directory + blocks * ENTRY;
    for (int block = 0; block < blocks; block++) {
      if (position - start > longest) {
        return writeBitmap(keys, from, count, target, start);
      }
      final int first = from + block * BLOCK;
      entry(target, directory + block * ENTRY, keys[first], position - directory);
      position = writeBlock(keys, first, Math.min(BLOCK, from + count - first), target, position);
    }
    if (position - start > longest) {
      return writeBitmap(keys, from, count, target, start);
    }
    head(target, start, GAPS_FORMAT, count);
    SHORT.set(target, start + 3, (short) keys[from + count - 1]);
    return position - start;
  }

  private static int writeBitmap(final char[] keys, final int from, final int count, final byte[] target,
      final int start) {
    final int length = bitmapLength(keys[from + count - 1]);
    Arrays.fill(target, start + BITMAP_HEAD, start + length, (byte) 0);
    head(target, start, BITMAP_FORMAT, count);
    for (int index = from; index < from + count; index++) {
      target[start + BITMAP_HEAD + (keys[index] >>> 3)] |= (byte) (1 << (keys[index] & 7));
    }
    return length;
  }

  /** Writes one block and returns its end. The eight bytes behind it may be overwritten. */
  private static int writeBlock(final char[] keys, final int from, final int count, final byte[] target,
      final int start) {
    final int gaps = count - 1;
    int least = gaps == 0
        ? 0
        : KEYS;
    int greatest = 0;
    for (int index = from; index < from + gaps; index++) {
      final int gap = keys[index + 1] - keys[index];
      least = Math.min(least, gap);
      greatest = Math.max(greatest, gap);
    }
    final int width = Integer.SIZE - Integer.numberOfLeadingZeros(greatest - least);
    target[start] = (byte) gaps;
    target[start + 1] = (byte) width;
    int position = start + 2;
    int rest = least;
    for (; rest > 0x7F; rest >>>= 7) {
      target[position++] = (byte) (rest | 0x80);
    }
    target[position++] = (byte) rest;
    if (width != 0) {
      long bits = 0;
      int filled = 0;
      int at = position;
      for (int index = from; index < from + gaps; index++) {
        final long gap = keys[index + 1] - keys[index] - least;
        bits |= gap << filled;
        filled += width;
        if (filled >= Long.SIZE) {
          LONG.set(target, at, bits);
          at += Long.BYTES;
          filled -= Long.SIZE;
          bits = gap >>> (width - filled);
        }
      }
      LONG.set(target, at, bits);
    }
    return position + bytes(gaps, width);
  }

  /**
   * Read all keys.
   *
   * @param list holds the list
   * @param start where it begins
   * @param length its length
   * @param target receives the keys behind {@code from}
   * @param from where the first key goes
   * @return the number of keys
   * @throws IllegalArgumentException if the list contradicts itself
   */
  public static int read(final byte[] list, final int start, final int length, final char[] target, final int from) {
    requireHead(list, start, length);
    final int count = count(list, start);
    if (list[start] == BITMAP_FORMAT) {
      readBitmap(list, start, length, count, target, from);
      return count;
    }
    final int directory = start + HEAD;
    final int end = start + length;
    final int firstBlock = directory + u16(list, directory + 2);
    int position = firstBlock;
    int read = 0;
    int before = -1;
    for (int entry = directory; entry < firstBlock; entry += ENTRY) {
      final int first = u16(list, entry);
      requireBlock(list, position, end);
      final int keys = (list[position] & 0xFF) + 1;
      requireEntry(list, directory, entry, position, before);
      if (read + keys > count) {
        throw malformed("its blocks hold more than " + count + " keys");
      }
      before = readBlock(list, position, end, first, target, from + read);
      read += keys;
      position = blockEnd(list, position);
    }
    requireEnd(list, start, read, count, before, position, end);
    return count;
  }

  /** Reads the keys of a block and returns the last one. */
  private static int readBlock(final byte[] list, final int block, final int end, final int first, final char[] target,
      final int from) {
    final int gaps = list[block] & 0xFF;
    final int width = list[block + 1];
    final int least = gap(list, block + 2);
    int key = first;
    target[from] = (char) key;
    if (width == 0) {
      for (int index = 1; index <= gaps; index++) {
        key += least;
        target[from + index] = (char) key;
      }
    } else {
      final int bits = block + 2 + gapBytes(least);
      final int mask = (1 << width) - 1;
      final int inWord = WORD_BITS / width;
      final int lastWord = end - Long.BYTES;
      int bit = 0;
      for (int index = from + 1; index <= from + gaps; bit += inWord * width) {
        long word = word(list, bits, bit, lastWord);
        for (final int until = Math.min(from + gaps, index + inWord - 1); index <= until; index++) {
          key += least + ((int) word & mask);
          word >>>= width;
          target[index] = (char) key;
        }
      }
    }
    requireKey(key);
    return key;
  }

  private static void readBitmap(final byte[] list, final int start, final int length, final int count,
      final char[] target, final int from) {
    requireLastKey(list, start + length);
    int next = from;
    final int words = words(length);
    for (int word = 0; word != words; word++) {
      long bits = bitmapWord(list, start, length, word);
      if (Long.bitCount(bits) > from + count - next) {
        next = -1;
        break;
      }
      for (; bits != 0; bits &= bits - 1) {
        target[next++] = (char) ((word << 6) + Long.numberOfTrailingZeros(bits));
      }
    }
    if (next != from + count) {
      throw malformed("its bitmap does not have " + count + " keys");
    }
  }

  /**
   * Compare all parts of a list with each other, as {@link #read} does.
   *
   * @param list holds the list
   * @param start where it begins
   * @param length its length
   * @param scratch for the keys of one block, {@link #MAX_BLOCK} of them
   * @throws IllegalArgumentException if the list contradicts itself
   */
  static void requireWhole(final byte[] list, final int start, final int length, final char[] scratch) {
    requireHead(list, start, length);
    final int count = count(list, start);
    if (list[start] == BITMAP_FORMAT) {
      final int keys = bits(list, start, length);
      if (keys != count) {
        throw malformed("its bitmap has " + keys + " keys, not " + count);
      }
      return;
    }
    final int directory = start + HEAD;
    final int end = start + length;
    final int firstBlock = directory + u16(list, directory + 2);
    int position = firstBlock;
    int read = 0;
    int before = -1;
    for (int entry = directory; entry < firstBlock; entry += ENTRY) {
      requireBlock(list, position, end);
      requireEntry(list, directory, entry, position, before);
      before = readBlock(list, position, end, u16(list, entry), scratch, 0);
      read += (list[position] & 0xFF) + 1;
      position = blockEnd(list, position);
    }
    requireEnd(list, start, read, count, before, position, end);
  }

  /** Refuses a list whose head and directory contradict each other. No block is read. */
  static void requireDirectory(final byte[] list, final int start, final int length) {
    requireHead(list, start, length);
    if (list[start] == BITMAP_FORMAT) {
      return;
    }
    final int directory = start + HEAD;
    final int firstBlock = directory + u16(list, directory + 2);
    int first = u16(list, directory);
    int offset = u16(list, directory + 2);
    for (int entry = directory + ENTRY; entry < firstBlock; entry += ENTRY) {
      final int nextFirst = u16(list, entry);
      final int nextOffset = u16(list, entry + 2);
      if (nextFirst <= first || nextOffset <= offset) {
        throw malformed("directory entry " + (entry - directory) / ENTRY + " is not behind the one before");
      }
      first = nextFirst;
      offset = nextOffset;
    }
    if (first > u16(list, start + 3) || offset >= length - HEAD) {
      throw malformed("its last block begins behind its end");
    }
  }

  private static void requireEntry(final byte[] list, final int directory, final int entry, final int block,
      final int before) {
    if (u16(list, entry) <= before || directory + u16(list, entry + 2) != block) {
      throw malformed("the directory contradicts block " + (entry - directory) / ENTRY);
    }
  }

  private static void requireEnd(final byte[] list, final int start, final int read, final int count, final int last,
      final int position, final int end) {
    if (read != count || position != end || last != u16(list, start + 3)) {
      throw malformed("its blocks hold " + read + " keys up to " + last + " in " + (position - start) + " bytes");
    }
  }

  /**
   * Whether a list has a key. It reads the directory and one block.
   *
   * @param list holds the list
   * @param start where it begins
   * @param length its length
   * @param key the key, 0 to 65,535
   * @return true if the key is in the list
   * @throws IllegalArgumentException if what was read contradicts itself
   */
  public static boolean contains(final byte[] list, final int start, final int length, final int key) {
    requireHead(list, start, length);
    if (list[start] == BITMAP_FORMAT) {
      return bitmapLength(key) <= length && (list[start + BITMAP_HEAD + (key >>> 3)] >>> (key & 7) & 1) != 0;
    }
    final int directory = start + HEAD;
    final int entry = entryOf(list, directory, key);
    int at = u16(list, entry);
    if (at >= key) {
      return at == key;
    }
    final int end = start + length;
    final int block = blockOf(list, directory, entry);
    requireBlock(list, block, end);
    final int gaps = list[block] & 0xFF;
    final int width = list[block + 1];
    final int least = gap(list, block + 2);
    if (width == 0) {
      return at + least * gaps >= key && (key - at) % least == 0;
    }
    final int bits = block + 2 + gapBytes(least);
    final int mask = (1 << width) - 1;
    final int lastWord = end - Long.BYTES;
    final int inWord = WORD_BITS / width;
    for (int left = gaps, bit = 0; left != 0;) {
      final long word = word(list, bits, bit, lastWord);
      final int here = Math.min(inWord, left);
      // All gaps of a word at once: only the word that goes past the key is looked at gap by gap.
      final int sum = least * here + sum(word & (1L << here * width) - 1, width);
      if (at + sum >= key) {
        return reaches(word, at, key, least, width, mask);
      }
      at += sum;
      left -= here;
      bit += here * width;
    }
    return false;
  }

  /** The sum of the fields of a word, which has nothing behind them. */
  private static int sum(final long word, final int width) {
    // From a width of 4 on two fields have room for the sum of a word.
    if (width >>> 2 != 0) {
      // Each field is added to its neighbour, and the product has the sum of all pairs in the place of the last one.
      final long pairs = (word & EVEN_FIELDS[width]) + (word >>> width & EVEN_FIELDS[width]);
      final long ones = EVEN_ONES[width];
      return (int) (pairs * ones >>> Long.SIZE - 1 - Long.numberOfLeadingZeros(ones) & (1L << 2 * width) - 1);
    }
    int sum = 0;
    for (int bit = 0; bit < width; bit++) {
      sum += Long.bitCount(word >>> bit & FIELD_ONES[width]) << bit;
    }
    return sum;
  }

  /** Whether a key is one of those that the gaps of a word lead to. The last of them is not below it. */
  private static boolean reaches(final long word, final int before, final int key, final int least, final int width,
      final int mask) {
    int at = before;
    for (long rest = word; at < key; rest >>>= width) {
      at += least + ((int) rest & mask);
    }
    return at == key;
  }

  /**
   * Add and remove keys. Only the blocks that the changes fall into are decoded; the bytes of the others
   * are copied.
   *
   * @param list holds the list
   * @param start where it begins
   * @param length its length
   * @param changes the changed keys, strictly ascending
   * @param removals for each of them whether it is removed; removing an absent key and adding a present
   *        one changes nothing
   * @param changed the number of changes, at most {@link #MAX_CHANGES}
   * @param target receives the new list at its start; {@link #BUFFER_LENGTH} bytes, not the array of the
   *        list
   * @param scratch for keys, {@link #SCRATCH_LENGTH} of them
   * @return the length of the new list, or -1 if it has no more than {@code shortest} keys and was not
   *         written
   * @throws IllegalArgumentException if what was read contradicts itself
   */
  public static int change(final byte[] list, final int start, final int length, final char[] changes,
      final boolean[] removals, final int changed, final byte[] target, final char[] scratch, final int shortest) {
    requireHead(list, start, length);
    return list[start] == BITMAP_FORMAT
        ? changeBitmap(list, start, length, changes, removals, changed, target, scratch, shortest)
        : changeGaps(list, start, length, changes, removals, changed, target, scratch, shortest);
  }

  /**
   * The most changes that {@link #change} takes. With so few a list grows by less than 4,000 bytes, and
   * {@link #BUFFER_LENGTH} bytes have room for it and for the bitmap that it may become.
   */
  public static final int MAX_CHANGES = 64;

  /** The keys that {@link #change} holds at a time: those of a bitmap that becomes packed gaps again. */
  public static final int SCRATCH_LENGTH = KEYS / Byte.SIZE;

  private static int changeGaps(final byte[] list, final int start, final int length, final char[] changes,
      final boolean[] removals, final int changed, final byte[] target, final char[] scratch, final int shortest) {
    final int directory = start + HEAD;
    final int end = start + length;
    final int directoryBytes = u16(list, directory + 2);
    final int lastEntry = directory + directoryBytes - ENTRY;
    // The blocks go behind the largest directory there can be and move to the right place at the end.
    final int newBlocks = HEAD + directoryBytes + (changed + 1) * ENTRY;
    int position = newBlocks;
    int newEntry = HEAD;
    int count = count(list, start);
    int last = u16(list, start + 3);
    int held = 0;
    int change = 0;
    // Each block begins where the one before ends, so that no more is written than the list has.
    int block = directory + directoryBytes;
    for (int entry = directory; entry <= lastEntry;) {
      if (directory + u16(list, entry + 2) != block) {
        throw malformed("the directory contradicts block " + (entry - directory) / ENTRY);
      }
      final int nextFirst = entry == lastEntry
          ? KEYS
          : u16(list, entry + ENTRY);
      if (held == 0 && (change == changed || changes[change] >= nextFirst)) {
        // Blocks without a change, up to the next one with a change.
        final int until = change == changed
            ? lastEntry + ENTRY
            : entryOf(list, directory, changes[change]);
        final int next = change == changed
            ? end
            : directory + u16(list, until + 2);
        if (next <= block || next > end) {
          throw malformed("blocks from " + (block - directory) + " to " + (next - directory));
        }
        System.arraycopy(list, block, target, position, next - block);
        for (; entry < until; entry += ENTRY, newEntry += ENTRY) {
          entry(target, newEntry, u16(list, entry), position - newBlocks + directory + u16(list, entry + 2) - block);
        }
        position += next - block;
        block = next;
        continue;
      }
      requireBlock(list, block, end);
      final int keys = (list[block] & 0xFF) + 1;
      int toChange = change;
      while (toChange < changed && changes[toChange] < nextFirst) {
        toChange++;
      }
      final int next = blockEnd(list, block);
      if (held == 0) {
        System.arraycopy(list, block, target, position, next - block);
        final int more = splice(target, position, u16(list, entry), changes, removals, change, toChange);
        // REPACK is less than any number of keys. One comparison, because the first small block of a list that shrinks
        // would else be a case that the compiler left out, and it would compile this whole method again.
        final int fewest = entry == lastEntry
            ? 1
            : BLOCK / 2;
        if (keys + more >= fewest) {
          entry(target, newEntry, u16(list, entry), position - newBlocks);
          newEntry += ENTRY;
          if (entry == lastEntry) {
            last = lastOf(target, position, u16(list, entry));
          }
          position = blockEnd(target, position);
          count += more;
          change = toChange;
          entry += ENTRY;
          block = next;
          continue;
        }
      }
      // Behind the place where the merged keys go, so that merging from the front never meets them.
      final int unchanged = held + MAX_CHANGES;
      readBlock(list, block, end, u16(list, entry), scratch, unchanged);
      final int merged = merge(scratch, held, unchanged, keys, changes, removals, change, toChange);
      count += merged - held - keys;
      change = toChange;
      held = merged;
      entry += ENTRY;
      block = next;
      if (held < BLOCK / 2 && entry <= lastEntry) {
        continue;
      }
      int from = 0;
      while (from < held) {
        final int cut = held - from > MAX_BLOCK
            ? BLOCK
            : held - from;
        entry(target, newEntry, scratch[from], position - newBlocks);
        newEntry += ENTRY;
        position = writeBlock(scratch, from, cut, target, position);
        from += cut;
      }
      if (entry > lastEntry) {
        last = held == 0
            ? -1
            : scratch[held - 1];
      }
      held = 0;
    }
    if (block != end) {
      throw malformed((end - block) + " bytes behind its last block");
    }
    if (count <= shortest) {
      return -1;
    }
    if (last == -1) {
      // Nothing is left of the last block.
      final int lastBlock = newEntry - ENTRY;
      last = readBlock(target, newBlocks + u16(target, lastBlock + 2), position, u16(target, lastBlock), scratch, 0);
    }
    return finish(target, newEntry, newBlocks, position - newBlocks, count, last, scratch);
  }

  /** What {@link #splice} returns where a block has to be packed again. */
  private static final int REPACK = -KEYS;

  /**
   * Change a block where it lies. A key that is added cuts a gap in two, and one that is removed joins two gaps; only
   * the bits behind it move. That needs no key of the block, but the block must end as if it was packed again: its new
   * gaps go into its width, and it still has one that needs the width and one that is the least.
   *
   * @param target holds the block, with two bytes free behind it for each change and sixteen more
   * @return by how many keys the block grew, or {@link #REPACK}; the block is then no more to be used
   */
  private static int splice(final byte[] target, final int block, final int first, final char[] changes,
      final boolean[] removals, final int from, final int to) {
    final int width = target[block + 1];
    final int least = gap(target, block + 2);
    if (width == 0) {
      return REPACK;
    }
    final int bits = block + 2 + gapBytes(least);
    final int before = target[block] & 0xFF;
    int gaps = before;
    for (int change = from; change < to; change++) {
      gaps = spliceOne(target, bits, gaps, width, least, first, changes[change], removals[change]);
      if (gaps == -1) {
        return REPACK;
      }
    }
    if (gaps == 0 || gaps >= MAX_BLOCK || !isTight(target, bits, gaps, width)) {
      return REPACK;
    }
    target[block] = (byte) gaps;
    return gaps - before;
  }

  /**
   * Whether the least gap of a block is right and its width at most one bit more than its numbers need; a width of 1
   * is right only if a number needs it. Without this, a gap that two joined ones left behind would keep the block
   * wide for good. One bit to spare saves packing it again each time that such a gap comes and goes.
   */
  private static boolean isTight(final byte[] block, final int bits, final int gaps, final int width) {
    final int inWord = WORD_BITS / width;
    boolean least = false;
    boolean wide = false;
    for (int index = 0; index < gaps && !(least && wide); index += inWord) {
      final int bit = index * width;
      final long word = (long) LONG.get(block, bits + (bit >>> 3)) >>> (bit & 7);
      final long lowest = FIELD_ONES[width] & (1L << Math.min(inWord, gaps - index) * width) - 1;
      final long highest = lowest << width - 1;
      // With a width of 1 the second mask has no bit that the first one lacks.
      wide |= (word & (highest | highest >>> 1)) != 0;
      // Taking 1 from each number borrows from its highest bit only where the number, or one before it, was 0.
      least |= (word - lowest & ~word & highest) != 0;
    }
    return least & wide;
  }

  /** Adds or removes one key and returns the number of gaps then, or -1 if the block has to be packed again. */
  private static int spliceOne(final byte[] target, final int bits, final int gaps, final int width, final int least,
      final int first, final int key, final boolean remove) {
    if (key <= first) {
      return key == first != remove
          ? gaps
          : -1;
    }
    final int mask = (1 << width) - 1;
    final int inWord = WORD_BITS / width;
    int at = first;
    int index = 0;
    while (index < gaps) {
      final int here = Math.min(inWord, gaps - index);
      final int bit = index * width;
      long word = (long) LONG.get(target, bits + (bit >>> 3)) >>> (bit & 7);
      final int sum = least * here + sum(word & (1L << here * width) - 1, width);
      if (at + sum < key) {
        at += sum;
        index += here;
        continue;
      }
      int gap = least + ((int) word & mask);
      while (at + gap < key) {
        at += gap;
        index++;
        word >>>= width;
        gap = least + ((int) word & mask);
      }
      final int behind = at + gap - key;
      if (remove) {
        return behind != 0
            ? gaps
            : join(target, bits, gaps, width, least, index);
      }
      return behind == 0
          ? gaps
          : cut(target, bits, gaps, width, index, key - at - least, behind - least);
    }
    // The key is behind the last one.
    return remove
        ? gaps
        : cut(target, bits, gaps, width, gaps, key - at - least, 0);
  }

  /** Puts two numbers in the place of one, or behind the last one the first of them alone. */
  private static int cut(final byte[] target, final int bits, final int gaps, final int width, final int index,
      final int number, final int next) {
    if (number < 0 || next < 0 || (number | next) >>> width != 0) {
      return -1;
    }
    final int end = bits + bytes(gaps + 1, width);
    final int bit = index * width;
    final int in = bit & 7;
    int position = bits + (bit >>> 3);
    long old = (long) LONG.get(target, position);
    LONG.set(target, position, old & (1L << in) - 1 | (number | (long) next << width) << in
        | old >>> in + width << in + 2 * width);
    for (position += Long.BYTES; position < end; position += Long.BYTES) {
      final long carried = old >>> Long.SIZE - width;
      old = (long) LONG.get(target, position);
      LONG.set(target, position, old << width | carried);
    }
    clearBehind(target, end, (gaps + 1) * width);
    return gaps + 1;
  }

  /** Puts one number in the place of two, or takes away the last one. */
  private static int join(final byte[] target, final int bits, final int gaps, final int width, final int least,
      final int index) {
    final int end = bits + bytes(gaps - 1, width);
    if (index < gaps - 1) {
      final int mask = (1 << width) - 1;
      final int bit = index * width;
      final int in = bit & 7;
      int position = bits + (bit >>> 3);
      long old = (long) LONG.get(target, position);
      final int number = ((int) (old >>> in) & mask) + ((int) (old >>> in + width) & mask) + least;
      if (number > mask) {
        return -1;
      }
      long next = (long) LONG.get(target, position + Long.BYTES);
      LONG.set(target, position, old & (1L << in) - 1 | (long) number << in
          | (old >>> width | next << Long.SIZE - width) >>> in + width << in + width);
      for (position += Long.BYTES; position < end; position += Long.BYTES) {
        old = next;
        next = (long) LONG.get(target, position + Long.BYTES);
        LONG.set(target, position, old >>> width | next << Long.SIZE - width);
      }
    }
    clearBehind(target, end, (gaps - 1) * width);
    return gaps - 1;
  }

  /** Sets the bits of the last byte that no number uses to 0. */
  private static void clearBehind(final byte[] target, final int end, final int used) {
    if ((used & 7) != 0) {
      target[end - 1] &= (byte) ((1 << (used & 7)) - 1);
    }
  }

  /** The last key of a block that {@link #splice} has changed. */
  private static int lastOf(final byte[] target, final int block, final int first) {
    final int gaps = target[block] & 0xFF;
    final int width = target[block + 1];
    final int least = gap(target, block + 2);
    final int bits = block + 2 + gapBytes(least);
    final int inWord = WORD_BITS / width;
    int last = first + least * gaps;
    int bit = 0;
    for (int left = gaps; left != 0;) {
      final int here = Math.min(inWord, left);
      last += sum((long) LONG.get(target, bits + (bit >>> 3)) >>> (bit & 7) & (1L << here * width) - 1, width);
      left -= here;
      bit += here * width;
    }
    return last;
  }

  /** Closes the gap between the directory and the blocks, or turns a list that is too long into a bitmap. */
  private static int finish(final byte[] target, final int directoryEnd, final int blocks, final int blockBytes,
      final int count, final int last, final char[] scratch) {
    final int directoryBytes = directoryEnd - HEAD;
    for (int entry = HEAD; entry != directoryEnd; entry += ENTRY) {
      SHORT.set(target, entry + 2, (short) (u16(target, entry + 2) + directoryBytes));
    }
    System.arraycopy(target, blocks, target, directoryEnd, blockBytes);
    head(target, 0, GAPS_FORMAT, count);
    SHORT.set(target, 3, (short) last);
    final int length = directoryEnd + blockBytes;
    return length <= bitmapLength(last)
        ? length
        : toBitmap(target, length, last, scratch);
  }

  /** Turns a list into a bitmap, which is put together behind it in the same array. */
  private static int toBitmap(final byte[] target, final int length, final int last, final char[] scratch) {
    final int count = count(target, 0);
    final int bitmap = bitmapLength(last);
    Arrays.fill(target, length, length + bitmap, (byte) 0);
    final int directoryEnd = HEAD + u16(target, HEAD + 2);
    for (int entry = HEAD; entry < directoryEnd; entry += ENTRY) {
      final int block = HEAD + u16(target, entry + 2);
      readBlock(target, block, length, u16(target, entry), scratch, 0);
      for (int index = target[block] & 0xFF; index >= 0; index--) {
        target[length + BITMAP_HEAD + (scratch[index] >>> 3)] |= (byte) (1 << (scratch[index] & 7));
      }
    }
    head(target, length, BITMAP_FORMAT, count);
    System.arraycopy(target, length, target, 0, bitmap);
    return bitmap;
  }

  /** A bitmap stays one until less than one place in eight has a key. Packed gaps are then the shorter form. */
  private static int changeBitmap(final byte[] list, final int start, final int length, final char[] changes,
      final boolean[] removals, final int changed, final byte[] target, final char[] scratch, final int shortest) {
    requireLastKey(list, start + length);
    System.arraycopy(list, start, target, 0, length);
    int end = length;
    int count = count(list, start);
    for (int index = 0; index < changed; index++) {
      final int key = changes[index];
      final boolean removal = removals[index];
      final int at = BITMAP_HEAD + (key >>> 3);
      if (at >= end) {
        if (removal) {
          continue;
        }
        Arrays.fill(target, end, at + 1, (byte) 0);
        end = at + 1;
      }
      final int bit = 1 << (key & 7);
      if ((target[at] & bit) != 0 == removal) {
        target[at] ^= (byte) bit;
        count += removal
            ? -1
            : 1;
      }
    }
    if (count <= shortest) {
      return -1;
    }
    while (target[end - 1] == 0) {
      if (--end == BITMAP_HEAD) {
        throw malformed("a bitmap without keys");
      }
    }
    head(target, 0, BITMAP_FORMAT, count);
    if (count >= end - BITMAP_HEAD) {
      return end;
    }
    readBitmap(target, 0, end, count, scratch, 0);
    return write(scratch, 0, count, target, 0);
  }

  /**
   * Merge changes into the keys {@code [unchanged, unchanged + count)} of an array, to the place behind
   * {@code target}. There are as many free places in between as changes, so nothing unread is written
   * over.
   *
   * @return the end of the merged keys
   */
  static int merge(final char[] keys, final int target, final int unchanged, final int count,
      final char[] changes, final boolean[] removals, final int from, final int to) {
    int next = target;
    int read = unchanged;
    final int end = unchanged + count;
    for (int change = from; change < to; change++) {
      final char key = changes[change];
      int run = read;
      while (run < end && keys[run] < key) {
        run++;
      }
      System.arraycopy(keys, read, keys, next, run - read);
      next += run - read;
      read = run;
      if (read < end && keys[read] == key) {
        read++;
      }
      if (!removals[change]) {
        keys[next++] = key;
      }
    }
    System.arraycopy(keys, read, keys, next, end - read);
    return next + end - read;
  }

  /** The directory entry of the block a key belongs to: the last one that does not begin behind it. */
  private static int entryOf(final byte[] list, final int directory, final int key) {
    int low = 0;
    int high = u16(list, directory + 2) / ENTRY - 1;
    while (low < high) {
      final int middle = (low + high + 1) >>> 1;
      if (u16(list, directory + middle * ENTRY) <= key) {
        low = middle;
      } else {
        high = middle - 1;
      }
    }
    return directory + low * ENTRY;
  }

  /** Where the block of a directory entry begins: behind the directory. */
  private static int blockOf(final byte[] list, final int directory, final int entry) {
    final int offset = u16(list, entry + 2);
    if (offset < u16(list, directory + 2)) {
      throw malformed("block " + (entry - directory) / ENTRY + " begins in the directory");
    }
    return directory + offset;
  }

  /** At least {@link #WORD_BITS} packed bits from a bit on, or all there are. The load never leaves the list. */
  private static long word(final byte[] list, final int bits, final int bit, final int lastWord) {
    final int position = bits + (bit >>> 3);
    final int from = Math.min(position, lastWord);
    return (long) LONG.get(list, from) >>> (((position - from) << 3) + (bit & 7));
  }

  /** Refuses a list whose parts do not fit into its length. */
  private static void requireHead(final byte[] list, final int start, final int length) {
    if (length > 0 && list[start] == BITMAP_FORMAT) {
      if (length <= BITMAP_HEAD || length > MAX_LENGTH) {
        throw malformed("a bitmap of " + length + " bytes");
      }
      return;
    }
    if (length < HEAD + ENTRY + 3 || length > MAX_LENGTH || list[start] != GAPS_FORMAT) {
      throw malformed("a head of " + length + " bytes");
    }
    final int blocks = u16(list, start + HEAD + 2);
    if (blocks == 0 || blocks % ENTRY != 0 || HEAD + blocks + 3 > length) {
      throw malformed("a directory of " + blocks + " bytes in " + length);
    }
  }

  /** Refuses a block that does not end in its list. */
  private static void requireBlock(final byte[] list, final int block, final int end) {
    if (block + 3 > end) {
      throw malformed("a block begins " + (end - block) + " bytes before the end");
    }
    final int gaps = list[block] & 0xFF;
    final int width = list[block + 1];
    if (width < 0 || width > Short.SIZE || !hasGap(list, block + 2, end)) {
      throw malformed("a block of " + gaps + " gaps with width " + width);
    }
    final int least = gap(list, block + 2);
    if ((least == 0) != (gaps == 0) || blockEnd(list, block) > end) {
      throw malformed("a block of " + gaps + " gaps of at least " + least + " with width " + width + " ends behind it");
    }
  }

  /** Whether the least gap of a block is whole and in its shortest form. One above 65,535 leads behind the last key. */
  private static boolean hasGap(final byte[] list, final int position, final int end) {
    if (list[position] >= 0) {
      return true;
    }
    if (position + 1 >= end) {
      return false;
    }
    return list[position + 1] >= 0
        ? list[position + 1] != 0
        : position + 2 < end && list[position + 2] > 0;
  }

  private static int blockEnd(final byte[] list, final int block) {
    return block + 2 + gapBytes(gap(list, block + 2)) + bytes(list[block] & 0xFF, list[block + 1]);
  }

  /** The bytes of packed numbers. */
  private static int bytes(final int numbers, final int width) {
    return (numbers * width + 7) >>> 3;
  }

  private static int gap(final byte[] list, final int position) {
    final int low = list[position];
    if (low >= 0) {
      return low;
    }
    final int middle = list[position + 1];
    if ((middle & 0x80) == 0) {
      return low & 0x7F | middle << 7;
    }
    return low & 0x7F | (middle & 0x7F) << 7 | list[position + 2] << 14;
  }

  private static int gapBytes(final int gap) {
    return gap < 1 << 7
        ? 1
        : gap < 1 << 14
            ? 2
            : MAX_GAP_BYTES;
  }

  private static int u16(final byte[] list, final int position) {
    return (short) SHORT.get(list, position) & 0xFFFF;
  }

  private static void head(final byte[] target, final int start, final byte tag, final int count) {
    target[start] = tag;
    SHORT.set(target, start + 1, (short) (count - 1));
  }

  private static void entry(final byte[] target, final int position, final int first, final int offset) {
    SHORT.set(target, position, (short) first);
    SHORT.set(target, position + 2, (short) offset);
  }

  private static IllegalArgumentException malformed(final String what) {
    return new IllegalArgumentException("Malformed list of packed gaps: " + what);
  }
}
