/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.node.MemorySegmentBytesIn;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Posting lists that stand on overflow pages, in a form with packed steps: the numbers of nodes of one field rise by
 * the size of a record, so the steps between them are nearly equal. Each list is read back.
 *
 * <pre>
 * GapPostings &lt;overflow pages of GapCensus&gt;
 * </pre>
 *
 * A list is its count, its first number, the smallest step, and blocks of 128 steps, each with a width, the place of its
 * steps and its first number, so that a search goes to a block and adds up at most 128 steps.
 */
public final class GapPostings {

  private static final int ROARING = 0xFF;
  private static final int BLOCK = 128;
  private static final int COMPRESSED = 1;

  private GapPostings() {}

  public static void main(final String[] args) throws IOException {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: GapPostings <file with overflow pages>");
    }
    final long[] pages = new long[2];
    final long[] now = new long[2];
    final long[] stepped = new long[2];
    final long[] least = new long[2];
    final long[] numbers = new long[2];
    long others = 0;
    try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(Path.of(args[0])), 1 << 20))) {
      while (in.available() > 0) {
        final byte[] image = in.readNBytes(in.readInt());
        final int flags = image[2];
        final OverflowPage page = (OverflowPage) PageKind.deserializeOverflowPage(
            new MemorySegmentBytesIn(MemorySegment.ofArray(Arrays.copyOfRange(image, 1, image.length))), 0);
        final byte[] payload = page.getDataBytes();
        if ((payload[0] & 0xFF) != ROARING) {
          others += image.length;
          continue;
        }
        final long[] keys = NodeReferencesSerializer.deserialize(payload).getNodeKeys().toArray();
        final long[] lane = encode(keys);
        if (!Arrays.equals(decode(lane), keys)) {
          throw new IllegalStateException("a list gives other numbers");
        }
        final int form = flags & COMPRESSED;
        pages[form]++;
        now[form] += image.length;
        numbers[form] += keys.length;
        final long bytes = 8 + (lane[lane.length - 1] + 7 >>> 3);
        stepped[form] += bytes;
        least[form] += Math.min(bytes, image.length);
      }
    }
    System.out.println("lists\tpages\tnumbers\tbytes now\twith steps\tsmaller of both");
    for (int form = 0; form < 2; form++) {
      System.out.println((form == 0 ? "plain" : "compressed") + '\t' + pages[form] + '\t' + numbers[form] + '\t' + now[form]
          + '\t' + stepped[form] + '\t' + least[form]);
    }
    System.out.println("other overflow pages, bytes\t" + others);
  }

  private static void put(final long[] lane, final int[] at, final long value, final int width) {
    for (int i = 0; i < width; i++, at[0]++) {
      lane[at[0] >>> 6] |= (value >>> i & 1) << (at[0] & 63);
    }
  }

  private static long get(final long[] lane, final int[] at, final int width) {
    long value = 0;
    for (int i = 0; i < width; i++, at[0]++) {
      value |= (lane[at[0] >>> 6] >>> (at[0] & 63) & 1) << i;
    }
    return value;
  }

  private static int width(final long largest) {
    return Long.SIZE - Long.numberOfLeadingZeros(largest);
  }

  /** The last element has the bits that are used. */
  private static long[] encode(final long[] keys) {
    final long[] lane = new long[2 * keys.length + 8];
    final int[] at = {0};
    long step = Long.MAX_VALUE;
    for (int i = 1; i < keys.length; i++) {
      step = Math.min(step, keys[i] - keys[i - 1]);
    }
    if (keys.length == 1) {
      step = 0;
    }
    final int blocks = (keys.length + BLOCK - 1) / BLOCK;
    final int[] widths = new int[blocks];
    int places = 0;
    for (int block = 0; block < blocks; block++) {
      long largest = 0;
      for (int i = block * BLOCK + 1; i < Math.min(keys.length, (block + 1) * BLOCK); i++) {
        largest |= keys[i] - keys[i - 1] - step;
      }
      widths[block] = width(largest);
      places += widths[block] * BLOCK;
    }
    final int keyWidth = width(keys[keys.length - 1]);
    final int placeWidth = width(places);
    put(lane, at, keys.length, 32);
    put(lane, at, step, 32);
    put(lane, at, keyWidth, 8);
    put(lane, at, placeWidth, 8);
    int place = 0;
    for (int block = 0; block < blocks; block++) {
      put(lane, at, keys[block * BLOCK], keyWidth);
      put(lane, at, widths[block], 6);
      put(lane, at, place, placeWidth);
      place += widths[block] * BLOCK;
    }
    for (int block = 0; block < blocks; block++) {
      for (int i = block * BLOCK + 1; i < Math.min(keys.length, (block + 1) * BLOCK); i++) {
        put(lane, at, keys[i] - keys[i - 1] - step, widths[block]);
      }
    }
    lane[lane.length - 1] = at[0];
    return lane;
  }

  private static long[] decode(final long[] lane) {
    final int[] at = {0};
    final long[] keys = new long[(int) get(lane, at, 32)];
    final long step = get(lane, at, 32);
    final int keyWidth = (int) get(lane, at, 8);
    final int placeWidth = (int) get(lane, at, 8);
    final int blocks = (keys.length + BLOCK - 1) / BLOCK;
    final int[] widths = new int[blocks];
    for (int block = 0; block < blocks; block++) {
      keys[block * BLOCK] = get(lane, at, keyWidth);
      widths[block] = (int) get(lane, at, 6);
      get(lane, at, placeWidth);
    }
    for (int block = 0; block < blocks; block++) {
      for (int i = block * BLOCK + 1; i < Math.min(keys.length, (block + 1) * BLOCK); i++) {
        keys[i] = keys[i - 1] + step + get(lane, at, widths[block]);
      }
    }
    return keys;
  }
}
