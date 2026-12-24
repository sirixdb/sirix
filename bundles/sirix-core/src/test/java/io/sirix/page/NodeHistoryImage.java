/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import me.lemire.integercompression.differential.IntegratedIntCompressor;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SortedMap;

/**
 * The bytes of a node-history page, written from the table of FMT-241 with plain loops and none of
 * the engine's code. Tests change single fields of an image to break one rule at a time.
 */
final class NodeHistoryImage {

  /** What a page says of a removed node. */
  static final Object REMOVED = new Object();

  static final int SLOTS = 1024;

  static final int FLAG_REMOVED = 0x01;

  static final int FLAG_LONG_LISTS = 0x02;

  static final int FLAG_OVERFLOW = 0x04;

  int kind = 21;
  int version;
  int flags;
  long pageKey;
  long revision;
  long salt;
  final long[] runCounts = new long[4];
  long shortCount;
  long base;
  int firstWidth;
  long deltaCount;
  int deltaWidth;
  long longCount;
  int[] starts;

  /** The map of starts, for more than 128 runs. */
  byte[] startMap;

  int codeWidth;
  long[] codes;
  long[] firsts = {};
  int endWidth;
  long[] ends = {};
  long[] deltas = {};
  int[] longEnds = {};
  int[] longWords = {};
  long overflowCount;
  int[] overflowSlots = {};
  long[] overflowKeys = {};

  /** The 1-based number of the varint to write with one needless byte, or 0. */
  int paddedVarint;

  private int varints;

  /**
   * @param entries 1,024 entries: {@code null}, {@link #REMOVED} or an {@code int[]} of revisions
   * @param overflow the keys of the overflow pages by slot
   */
  static NodeHistoryImage of(final long pageKey, final int revision, final long salt, final Object[] entries,
      final SortedMap<Integer, Long> overflow) {
    final NodeHistoryImage image = new NodeHistoryImage();
    image.pageKey = pageKey;
    image.revision = revision;
    image.salt = salt;

    final List<Integer> starts = new ArrayList<>();
    final List<Object> says = new ArrayList<>();
    final List<int[]> shortLists = new ArrayList<>();
    final List<int[]> longLists = new ArrayList<>();
    Object before = null;
    boolean removed = false;
    for (int slot = 0; slot < SLOTS; slot++) {
      final Object entry = entries[slot];
      if (!same(before, entry)) {
        starts.add(slot);
        says.add(entry);
        image.runCounts[slot / 256]++;
        if (entry == REMOVED) {
          removed = true;
        } else if (entry instanceof int[] list) {
          final List<int[]> lists = list.length <= 10
              ? shortLists
              : longLists;
          if (indexOf(lists, list) < 0) {
            lists.add(list);
          }
        }
        before = entry;
      }
    }

    if (starts.size() > 128) {
      image.startMap = new byte[128];
      for (final int slot : starts) {
        image.startMap[slot / 8] |= (byte) (1 << slot % 8);
      }
    }
    image.starts = starts.stream().mapToInt(slot -> slot % 256).toArray();
    image.shortCount = shortLists.size();
    image.longCount = longLists.size();
    image.flags = (removed
        ? FLAG_REMOVED
        : 0)
        | (longLists.isEmpty()
            ? 0
            : FLAG_LONG_LISTS)
        | (overflow.isEmpty()
            ? 0
            : FLAG_OVERFLOW);
    final int lists = shortLists.size() + longLists.size();
    image.codeWidth = bits(removed
        ? lists + 1
        : lists);
    image.codes = new long[says.size()];
    for (int run = 0; run < image.codes.length; run++) {
      final Object entry = says.get(run);
      if (entry == REMOVED) {
        image.codes[run] = lists + 1;
      } else if (entry instanceof int[] list) {
        image.codes[run] = list.length <= 10
            ? indexOf(shortLists, list) + 1
            : shortLists.size() + indexOf(longLists, list) + 1;
      }
    }
    image.setShortLists(shortLists);
    image.setLongLists(longLists.stream().map(new IntegratedIntCompressor()::compress).toList());

    image.overflowCount = overflow.size();
    image.overflowSlots = overflow.keySet().stream().mapToInt(Integer::intValue).toArray();
    image.overflowKeys = overflow.values().stream().mapToLong(Long::longValue).toArray();
    return image;
  }

  private void setShortLists(final List<int[]> lists) {
    base = lists.stream().mapToLong(list -> list[0]).min().orElse(0);
    firsts = lists.stream().mapToLong(list -> list[0] - base).toArray();
    firstWidth = bits(Arrays.stream(firsts).max().orElse(0));
    ends = new long[lists.size() + 1];
    final List<Long> gaps = new ArrayList<>();
    for (int i = 0; i < lists.size(); i++) {
      final int[] list = lists.get(i);
      for (int k = 1; k < list.length; k++) {
        gaps.add((long) list[k] - list[k - 1] - 1);
      }
      ends[i + 1] = gaps.size();
    }
    deltas = gaps.stream().mapToLong(Long::longValue).toArray();
    deltaCount = deltas.length;
    deltaWidth = bits(Arrays.stream(deltas).max().orElse(0));
    endWidth = bits(deltaCount);
  }

  void setLongLists(final List<int[]> words) {
    longEnds = new int[words.size()];
    int end = 0;
    final List<Integer> all = new ArrayList<>();
    for (int i = 0; i < longEnds.length; i++) {
      end += words.get(i).length;
      longEnds[i] = end;
      for (final int word : words.get(i)) {
        all.add(word);
      }
    }
    longWords = all.stream().mapToInt(Integer::intValue).toArray();
  }

  static boolean same(final Object left, final Object right) {
    return left instanceof int[] a && right instanceof int[] b
        ? Arrays.equals(a, b)
        : left == right;
  }

  private static int indexOf(final List<int[]> lists, final int[] list) {
    for (int i = 0; i < lists.size(); i++) {
      if (Arrays.equals(lists.get(i), list)) {
        return i;
      }
    }
    return -1;
  }

  static int bits(final long value) {
    return value == 0
        ? 0
        : Long.toBinaryString(value).length();
  }

  byte[] bytes() {
    varints = 0;
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(kind);
    out.write(version);
    out.write(flags);
    varint(out, pageKey);
    varint(out, revision);
    littleEndian(out, salt, 8);
    for (final long count : runCounts) {
      varint(out, count);
    }
    varint(out, shortCount);
    if (shortCount > 0) {
      varint(out, base);
      out.write(firstWidth);
      varint(out, deltaCount);
      if (deltaCount > 0) {
        out.write(deltaWidth);
      }
    }
    if ((flags & FLAG_LONG_LISTS) != 0) {
      varint(out, longCount);
    }
    lane(out, codes, codeWidth);
    lane(out, firsts, firstWidth);
    if (deltaCount > 0) {
      lane(out, ends, endWidth);
      lane(out, deltas, deltaWidth);
    }
    if (startMap != null) {
      out.writeBytes(startMap);
    } else {
      for (final int start : starts) {
        out.write(start);
      }
    }
    if ((flags & FLAG_LONG_LISTS) != 0) {
      for (final int end : longEnds) {
        littleEndian(out, end, 4);
      }
      for (final int word : longWords) {
        littleEndian(out, word, 4);
      }
    }
    if ((flags & FLAG_OVERFLOW) != 0) {
      varint(out, overflowCount);
      for (final int slot : overflowSlots) {
        littleEndian(out, slot, 2);
      }
      for (final long key : overflowKeys) {
        littleEndian(out, key, 8);
      }
    }
    return out.toByteArray();
  }

  private static void littleEndian(final ByteArrayOutputStream out, final long value, final int bytes) {
    for (int i = 0; i < bytes; i++) {
      out.write((int) (value >>> 8 * i));
    }
  }

  private void varint(final ByteArrayOutputStream out, final long value) {
    long rest = value;
    while (rest >>> 7 != 0) {
      out.write((int) (rest & 0x7F) | 0x80);
      rest >>>= 7;
    }
    if (++varints == paddedVarint) {
      out.write((int) rest | 0x80);
      out.write(0);
    } else {
      out.write((int) rest);
    }
  }

  private static void lane(final ByteArrayOutputStream out, final long[] values, final int width) {
    final byte[] lane = new byte[(values.length * width + 7) / 8];
    for (int i = 0; i < values.length; i++) {
      for (int bit = 0; bit < width; bit++) {
        if ((values[i] >>> bit & 1) != 0) {
          lane[(i * width + bit) / 8] |= (byte) (1 << (i * width + bit) % 8);
        }
      }
    }
    out.writeBytes(lane);
  }
}
