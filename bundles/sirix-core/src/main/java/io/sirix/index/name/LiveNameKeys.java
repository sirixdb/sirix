package io.sirix.index.name;

import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

/**
 * The node keys of the live names of a dictionary as the name page stores them (FMT-291): ascending
 * numbers as packed gaps. An instance holds the stored bytes and never changes, so that a later
 * revision of the page takes it over as it is.
 *
 * <pre>
 * [number of keys: varint] and, if there is one, [first key: varint][block]...
 * block, of 128 gaps or the rest: [width: u8][least gap: varint][(gap - least) in width bits]
 * </pre>
 */
public final class LiveNameKeys {

  /** No live name. */
  public static final LiveNameKeys NONE = new LiveNameKeys(new byte[] {0});

  /** The gaps of a block; only the last one has less. */
  static final int BLOCK = 128;

  private static final int VARINT_BYTES = 9;
  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private final byte[] stored;

  private LiveNameKeys(final byte[] stored) {
    this.stored = stored;
  }

  /**
   * Keys in any order.
   *
   * @param keys the keys, each at least 0 and there once; the array is sorted
   * @return the keys in their stored form
   * @throws IllegalArgumentException if a key is negative or there twice
   */
  public static LiveNameKeys of(final long[] keys) {
    final int count = Objects.requireNonNull(keys).length;
    if (count == 0) {
      return NONE;
    }
    Arrays.sort(keys);
    if (keys[0] < 0) {
      throw new IllegalArgumentException("negative node key " + keys[0]);
    }
    final int gaps = count - 1;
    // The blocks are measured first: the widths follow from the greatest and the least gap.
    int length = varintBytes(count) + varintBytes(keys[0]);
    for (int from = 0; from < gaps; from += BLOCK) {
      final int inBlock = Math.min(BLOCK, gaps - from);
      final long least = leastGap(keys, from, inBlock);
      length += 1 + varintBytes(least) + packedBytes(inBlock, width(keys, from, inBlock, least));
    }
    final byte[] stored = new byte[length];
    int position = writeVarint(stored, 0, count);
    position = writeVarint(stored, position, keys[0]);
    for (int from = 0; from < gaps; from += BLOCK) {
      final int inBlock = Math.min(BLOCK, gaps - from);
      final long least = leastGap(keys, from, inBlock);
      final int width = width(keys, from, inBlock, least);
      stored[position++] = (byte) width;
      position = writeVarint(stored, position, least);
      if (width != 0) {
        for (int i = 0; i < inBlock; i++) {
          writePacked(stored, position, (long) i * width, keys[from + i + 1] - keys[from + i] - least, width);
        }
      }
      position += packedBytes(inBlock, width);
    }
    return new LiveNameKeys(stored);
  }

  /**
   * Keys from their stored form. All of it is compared with its length and with itself.
   *
   * @param stored the stored bytes, which are kept
   * @return the keys
   * @throws IllegalArgumentException if the bytes contradict themselves
   */
  public static LiveNameKeys read(final byte[] stored) {
    final LiveNameKeys keys = new LiveNameKeys(Objects.requireNonNull(stored));
    Cursor cursor = keys.cursor();
    if (!cursor.passesAllBlocks()) {
      cursor = keys.cursor();
      while (cursor.next()) {
        // The cursor refuses what contradicts itself.
      }
    }
    if (cursor.position != stored.length) {
      throw malformed((stored.length - cursor.position) + " bytes behind the last key");
    }
    return keys;
  }

  /** The keys of both lists. */
  public LiveNameKeys union(final LiveNameKeys other) {
    final LongOpenHashSet keys = new LongOpenHashSet((int) (count() + other.count()));
    for (final Cursor cursor = cursor(); cursor.next();) {
      keys.add(cursor.key);
    }
    for (final Cursor cursor = other.cursor(); cursor.next();) {
      keys.add(cursor.key);
    }
    return of(keys.toLongArray());
  }

  /** The stored bytes. A caller does not change them. */
  public byte[] stored() {
    return stored;
  }

  /** The number of keys. */
  public long count() {
    return new Cursor(stored).left;
  }

  /** A walk over the keys, from the least to the greatest. */
  public Cursor cursor() {
    return new Cursor(stored);
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof LiveNameKeys keys && Arrays.equals(stored, keys.stored);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(stored);
  }

  /** One walk over the keys. */
  public static final class Cursor {
    private final byte[] stored;
    private int position;
    /** Keys that were not delivered yet. */
    private long left;
    private boolean first = true;
    private long key;
    private int inBlock;
    private int index;
    private int width;
    private long least;
    private long mask;
    private int packed;
    /** The next packed gaps from the lowest bit on, how many of them, and where those behind them begin. */
    private long word;
    private int inWord;
    private int bit;

    private Cursor(final byte[] stored) {
      this.stored = stored;
      left = varint();
    }

    /**
     * Steps over all keys, and reads only the heads of their blocks. To read each key would double the cost of opening a
     * dictionary.
     *
     * @return false if the greatest gaps that the blocks can have lead out of the domain, so that only the keys can say
     *         whether the list is right
     */
    boolean passesAllBlocks() {
      if (next()) {
        long room = Long.MAX_VALUE - key;
        while (left > 0) {
          left--;
          block();
          left -= inBlock - 1;
          // Above the domain it is negative, which is more than any room.
          final long greatest = least + (1L << width) - 1;
          if (Long.compareUnsigned(greatest, room / inBlock) > 0) {
            return false;
          }
          room -= greatest * inBlock;
        }
      }
      return true;
    }

    /** Steps to the next key. */
    public boolean next() {
      if (left == 0) {
        return false;
      }
      left--;
      if (first) {
        first = false;
        key = varint();
        return true;
      }
      if (index == inBlock) {
        block();
      }
      long gap = least;
      if (width > 0) {
        if (inWord == 0) {
          word();
        }
        gap += word & mask;
        word >>>= width;
        inWord--;
      }
      index++;
      key += gap;
      // Each part is at least 0, so a sum that leaves the domain is negative.
      if ((gap | key) < 0) {
        throw malformed("a gap of " + gap + " in front of key " + key);
      }
      return true;
    }

    /** The key of the last step. */
    public long key() {
      return key;
    }

    private void block() {
      inBlock = (int) Math.min(BLOCK, left + 1);
      index = 0;
      if (position == stored.length) {
        throw malformed((left + 1) + " keys are missing");
      }
      width = stored[position++];
      least = varint();
      packed = position;
      bit = 0;
      inWord = 0;
      mask = (1L << width) - 1;
      if (least == 0) {
        throw malformed("a least gap of 0");
      }
      if (width < 0 || width >= Long.SIZE || packedBytes(inBlock, width) > stored.length - position) {
        throw malformed(inBlock + " gaps of width " + width + " in " + (stored.length - position) + " bytes");
      }
      position += packedBytes(inBlock, width);
    }

    private void word() {
      // The last eight bytes serve for the numbers at the end as well: bits behind them are never read.
      final int at = Math.min(packed + (bit >>> 3), stored.length - Long.BYTES);
      final int shift = bit - (at - packed) * Byte.SIZE;
      inWord = (Long.SIZE - shift) / width;
      if (inWord != 0 && stored.length / Long.BYTES != 0) {
        word = (long) LONG.get(stored, at) >>> shift;
      } else {
        // A number with bits in nine bytes, or a list that has less than eight.
        inWord = 1;
        word = readPacked(stored, packed + (bit >>> 3), bit & 7, width);
      }
      bit += inWord * width;
    }

    private long varint() {
      long value = 0;
      for (int shift = 0; shift < VARINT_BYTES * 7; shift += 7) {
        if (position == stored.length) {
          throw malformed("it ends in a number");
        }
        final byte next = stored[position++];
        value |= (long) (next & 0x7F) << shift;
        if (next >= 0) {
          if (next == 0 && shift > 0) {
            throw malformed("a number that is not in its shortest form");
          }
          return value;
        }
      }
      throw malformed("a number of more than " + VARINT_BYTES + " bytes");
    }
  }

  private static long leastGap(final long[] keys, final int from, final int count) {
    long least = Long.MAX_VALUE;
    for (int i = from; i < from + count; i++) {
      least = Math.min(least, keys[i + 1] - keys[i]);
    }
    if (least == 0) {
      throw new IllegalArgumentException("a node key is there twice");
    }
    return least;
  }

  private static int width(final long[] keys, final int from, final int count, final long least) {
    long all = 0;
    for (int i = from; i < from + count; i++) {
      all |= keys[i + 1] - keys[i] - least;
    }
    return Long.SIZE - Long.numberOfLeadingZeros(all);
  }

  private static int packedBytes(final int count, final int width) {
    return (count * width + 7) >>> 3;
  }

  /** Or a number into bits that are 0. */
  private static void writePacked(final byte[] target, final int start, final long bit, final long value,
      final int width) {
    long rest = value;
    int at = start + (int) (bit >>> 3);
    int shift = (int) bit & 7;
    for (int written = 0; written < width; written += Byte.SIZE - shift, shift = 0) {
      target[at++] |= (byte) (rest << shift);
      rest >>>= Byte.SIZE - shift;
    }
  }

  /** Reads up to 63 bits byte by byte. The bits above them are not defined. */
  private static long readPacked(final byte[] source, final int at, final int shift, final int width) {
    long value = (source[at] & 0xFFL) >>> shift;
    for (int read = Byte.SIZE - shift, next = at + 1; read < width; read += Byte.SIZE, next++) {
      value |= (source[next] & 0xFFL) << read;
    }
    return value;
  }

  private static int varintBytes(final long value) {
    return Math.max(1, (Long.SIZE - Long.numberOfLeadingZeros(value) + 6) / 7);
  }

  private static int writeVarint(final byte[] target, final int start, final long value) {
    int position = start;
    long rest = value;
    for (; rest > 0x7F; rest >>>= 7) {
      target[position++] = (byte) (rest | 0x80);
    }
    target[position++] = (byte) rest;
    return position;
  }

  private static IllegalArgumentException malformed(final String what) {
    return new IllegalArgumentException("Malformed list of live names: " + what);
  }
}
