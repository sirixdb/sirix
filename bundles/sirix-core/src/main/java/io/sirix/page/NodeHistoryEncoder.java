/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.api.StorageEngineReader;
import io.sirix.node.BytesOut;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import io.sirix.node.Utils;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.settings.Constants;

import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.ints.IntArrays;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Map;

/**
 * Collects what 1,024 slots say about the history of their nodes and encodes it as the runs and
 * lists of FMT-241. It has two users: writing a page, and merging the fragments of a page on a
 * read. The scratch arrays live with the thread, so neither allocates per slot or per list.
 */
final class NodeHistoryEncoder {

  private static final ThreadLocal<NodeHistoryEncoder> SCRATCH = ThreadLocal.withInitial(NodeHistoryEncoder::new);

  /** What a slot says, when it is not the number of a list. */
  private static final int NOTHING = 0;
  private static final int REMOVED = -1;
  private static final int OVERFLOW = -2;

  private static final int INITIAL_INTEGERS = 4 * 1024;
  private static final int INITIAL_LANE_BYTES = 16 * 1024;

  /** The deltas of 1,024 short lists. */
  private static final int MAX_DELTAS = PageLayout.SLOT_COUNT * (NodeHistoryLanes.MAX_SHORT_REVISIONS - 1);

  /** Twice the largest number of lists. */
  /** Up to so many lists are compared one by one, which costs less than a hash of the new list. */
  private static final int MAX_LISTS_TO_COMPARE = 8;
  private static final int TABLE_BITS = 11;
  private static final int TABLE_SIZE = 1 << TABLE_BITS;

  /** 2^64 divided by the golden ratio: the high bits of a product depend on every bit in front. */
  private static final long HASH_FACTOR = 0x9E37_79B9_7F4A_7C15L;

  private static final byte REVISIONS_KIND = NodeKind.REVISION_REFERENCES_NODE.getId();
  private static final byte REMOVED_KIND = NodeKind.DELETE.getId();

  private final int[] says = new int[PageLayout.SLOT_COUNT];
  /** The slots that say a list or "removed". */
  private final long[] inline = new long[PageLayout.BITMAP_WORDS];
  /** How many slots say that they have an overflow page. */
  private int overflows;

  /** The integers of all lists: revisions of the short ones, words of the long ones. */
  private int[] integers = new int[INITIAL_INTEGERS];
  private int lists;
  /** List i, from 1, has the integers from end i - 1 to end i. */
  private final int[] listEnds = new int[PageLayout.SLOT_COUNT + 2];
  /** The bytes of the long lists, which stay packed: list i has those from end i - 1 to end i. */
  private byte[] packed = new byte[INITIAL_LANE_BYTES];
  private final int[] packedEnds = new int[PageLayout.SLOT_COUNT + 2];
  /** Open addressing over the content of the lists; 0 is a free place. */
  private final int[] table = new int[TABLE_SIZE];
  /** The lists that are in {@link #table}: 1 to this one. */
  private int hashed;

  private final NodeHistoryLanes lanes = new NodeHistoryLanes();
  /**
   * While collecting, the number of each list of the page that is added; while encoding, the place of
   * each list in the order of first use.
   */
  private final int[] numberOf = new int[PageLayout.SLOT_COUNT + 2];
  private final int[] inOrder = new int[PageLayout.SLOT_COUNT + 2];

  /** The values to pack, per run and per list. */
  private final long[] codes = new long[PageLayout.SLOT_COUNT];
  private final long[] firsts = new long[PageLayout.SLOT_COUNT];
  private final long[] ends = new long[PageLayout.SLOT_COUNT + 1];
  private final long[] deltas = new long[MAX_DELTAS];
  private final int[] starts = new int[PageLayout.SLOT_COUNT];
  private byte[] encoded = new byte[INITIAL_LANE_BYTES];

  private NodeHistoryEncoder() {}

  /** The calling thread's encoder, without entries. */
  static NodeHistoryEncoder begin() {
    final NodeHistoryEncoder encoder = SCRATCH.get();
    Arrays.fill(encoder.says, NOTHING);
    Arrays.fill(encoder.inline, 0L);
    encoder.overflows = 0;
    Arrays.fill(encoder.table, 0);
    encoder.lists = 0;
    encoder.hashed = 0;
    return encoder;
  }

  // -------------------------------------------------------------------------------------------
  // Collecting
  // -------------------------------------------------------------------------------------------

  /** Take what {@code page} says of every slot that has no entry yet. */
  void add(final KeyValueLeafPage page) {
    final MemorySegment frame = page.getSlottedPage();
    if (page.holdsNodeHistoryRuns()) {
      addRuns(frame);
    } else {
      addSlots(page, frame);
    }
    final Map<Long, PageReference> references = page.getReferencesMap();
    if (!references.isEmpty()) {
      for (final Long key : references.keySet()) {
        final int slot = StorageEngineReader.recordPageOffset(key);
        if (says[slot] == NOTHING) {
          says[slot] = OVERFLOW;
          overflows++;
        }
      }
    }
  }

  private void addRuns(final MemorySegment frame) {
    final long shape = NodeHistoryFrame.shape(frame);
    final int allLists = NodeHistoryFrame.shortLists(shape) + NodeHistoryFrame.longLists(frame);
    Arrays.fill(numberOf, 0, allLists + 1, NOTHING);
    // The lists of one page differ, so its lists are compared with those of the pages before it only.
    final int listsBefore = lists;
    if (listsBefore > MAX_LISTS_TO_COMPARE) {
      hashLists();
    }
    int run = 0;
    int from = 0;
    int code = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      for (long starts = NodeHistoryFrame.startWord(frame, word); starts != 0; starts &= starts - 1) {
        final int slot = (word << 6) + Long.numberOfTrailingZeros(starts);
        addRun(frame, shape, from, slot, code, allLists, listsBefore);
        from = slot;
        code = NodeHistoryFrame.code(frame, shape, run++);
      }
    }
    addRun(frame, shape, from, PageLayout.SLOT_COUNT, code, allLists, listsBefore);
  }

  /** A list is taken over only for a slot that still needs it, so there are never more than slots. */
  private void addRun(final MemorySegment frame, final long shape, final int from, final int to, final int code,
      final int allLists, final int listsBefore) {
    if (code == 0) {
      return;
    }
    int entry = code > allLists
        ? REMOVED
        : numberOf[code];
    for (int slot = from; slot < to; slot++) {
      if (says[slot] == NOTHING) {
        if (entry == NOTHING) {
          entry = code <= NodeHistoryFrame.shortLists(shape)
              ? internShort(frame, shape, code, listsBefore)
              : internLong(frame, code - NodeHistoryFrame.shortLists(shape) - 1, listsBefore);
          numberOf[code] = entry;
        }
        says[slot] = entry;
        inline[slot >>> 6] |= 1L << (slot & 63);
      }
    }
  }

  private void addSlots(final KeyValueLeafPage page, final MemorySegment frame) {
    hashLists();
    int previous = NOTHING;
    int other = NOTHING;
    for (int wordIndex = 0; wordIndex < PageLayout.BITMAP_WORDS; wordIndex++) {
      long word = PageLayout.getBitmapWord(frame, wordIndex) & ~inline[wordIndex];
      while (word != 0) {
        final int slot = (wordIndex << 6) + Long.numberOfTrailingZeros(word);
        word &= word - 1;
        if (says[slot] == NOTHING) {
          final int entry = addRecordImage(page, frame, slot, previous, other);
          if (entry != previous) {
            other = previous;
            previous = entry;
          }
          says[slot] = entry;
          inline[wordIndex] |= 1L << (slot & 63);
        }
      }
    }
  }

  /**
   * @param previous what the slot in front says; neighbours often say the same
   * @param other what was said before that; in a list of like records every second node often says it
   * @return what the record image of {@code slot} says
   */
  private int addRecordImage(final KeyValueLeafPage page, final MemorySegment frame, final int slot, final int previous,
      final int other) {
    final long at = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, slot));
    final int length = PageLayout.getRecordOnlyLength(frame, slot);
    final byte kind = frame.get(ValueLayout.JAVA_BYTE, at);
    if (kind == REMOVED_KIND && length == 1) {
      return REMOVED;
    }
    if (kind != REVISIONS_KIND) {
      throw new IllegalStateException("Slot " + slot + " of page " + page.getPageKey() + " holds a record of kind "
          + kind + " and " + length + " bytes; a node-history page holds revision lists");
    }
    final boolean longList = frame.get(ValueLayout.JAVA_BYTE, at + 1) != 0;
    final long from = at + NodeHistoryFrame.REVISIONS_IMAGE_HEADER;
    final int bytes = length - NodeHistoryFrame.REVISIONS_IMAGE_HEADER;
    if (previous > 0 && equalsList(previous, frame, from, bytes, longList)) {
      return previous;
    }
    if (other > 0 && equalsList(other, frame, from, bytes, longList)) {
      return other;
    }
    // The list is compared where it is and copied only when it is new to the page.
    int place = longList
        ? placeOfLong(frame, from, bytes)
        : placeOfShort(frame, from, bytes / Integer.BYTES);
    while (table[place] != 0) {
      if (equalsList(table[place], frame, from, bytes, longList)) {
        return table[place];
      }
      place = place + 1 & TABLE_SIZE - 1;
    }
    table[place] = longList
        ? copyLong(frame, from, bytes)
        : copyShort(frame, from, bytes / Integer.BYTES);
    hashed = lists;
    return lists;
  }

  private int copyShort(final MemorySegment frame, final long from, final int count) {
    final int to = listEnds[lists];
    integers = IntArrays.grow(integers, to + count, to);
    MemorySegment.copy(frame, LE.INT, from, integers, to, count);
    return newList(to + count, packedEnds[lists]);
  }

  private int copyLong(final MemorySegment frame, final long from, final int bytes) {
    final int to = packedEnds[lists];
    packed = ByteArrays.grow(packed, to + bytes, to);
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, from, packed, to, bytes);
    return newList(listEnds[lists], to + bytes);
  }

  private int newList(final int listEnd, final int packedEnd) {
    final int list = ++lists;
    listEnds[list] = listEnd;
    packedEnds[list] = packedEnd;
    return list;
  }

  private boolean isLong(final int list) {
    return packedEnds[list] != packedEnds[list - 1];
  }

  /**
   * The number of a short list of a page of runs; it can only equal one of the first
   * {@code listsBefore}.
   */
  private int internShort(final MemorySegment frame, final long shape, final int code, final int listsBefore) {
    final int from = listEnds[lists];
    integers = IntArrays.grow(integers, from + NodeHistoryLanes.MAX_SHORT_REVISIONS, from);
    final int to = from + NodeHistoryFrame.copyShortList(frame, shape, code, integers, from);
    if (listsBefore <= MAX_LISTS_TO_COMPARE) {
      for (int list = 1; list <= listsBefore; list++) {
        if (equalsWaiting(list, from, to)) {
          return list;
        }
      }
    } else {
      for (int place = placeOfShort(from, to); table[place] != 0; place = place + 1 & TABLE_SIZE - 1) {
        if (equalsWaiting(table[place], from, to)) {
          return table[place];
        }
      }
    }
    return newList(to, packedEnds[lists]);
  }

  /** The integers of a short list against those that wait behind the last list. */
  private boolean equalsWaiting(final int list, final int from, final int to) {
    return !isLong(list) && Arrays.equals(integers, listEnds[list - 1], listEnds[list], integers, from, to);
  }

  /** As {@link #internShort} for the long list with this number in its page. */
  private int internLong(final MemorySegment frame, final int longList, final int listsBefore) {
    final long range = NodeHistoryFrame.longListRange(frame, longList);
    final long from = range & 0xFFFF_FFFFL;
    final int bytes = NodeHistoryFrame.rangeLength(range);
    if (listsBefore <= MAX_LISTS_TO_COMPARE) {
      for (int list = 1; list <= listsBefore; list++) {
        if (equalsList(list, frame, from, bytes, true)) {
          return list;
        }
      }
    } else {
      for (int place = placeOfLong(frame, from, bytes); table[place] != 0; place = place + 1 & TABLE_SIZE - 1) {
        if (equalsList(table[place], frame, from, bytes, true)) {
          return table[place];
        }
      }
    }
    return copyLong(frame, from, bytes);
  }

  /** Put the lists into the table that are not in it yet. */
  private void hashLists() {
    final MemorySegment allPacked = MemorySegment.ofArray(packed);
    while (hashed < lists) {
      final int list = ++hashed;
      int place = isLong(list)
          ? placeOfLong(allPacked, packedEnds[list - 1], packedEnds[list] - packedEnds[list - 1])
          : placeOfShort(listEnds[list - 1], listEnds[list]);
      while (table[place] != 0) {
        place = place + 1 & TABLE_SIZE - 1;
      }
      table[place] = list;
    }
  }

  /** Where the search for the list of these integers starts in the table. */
  private int placeOfShort(final int from, final int to) {
    long hash = to - from;
    for (int i = from; i < to; i++) {
      hash = (hash + integers[i]) * HASH_FACTOR;
    }
    return (int) (hash >>> Long.SIZE - TABLE_BITS);
  }

  private static int placeOfShort(final MemorySegment frame, final long from, final int count) {
    long hash = count;
    for (int i = 0; i < count; i++) {
      hash = (hash + frame.get(LE.INT, from + (long) i * Integer.BYTES)) * HASH_FACTOR;
    }
    return (int) (hash >>> Long.SIZE - TABLE_BITS);
  }

  /** The same for the bytes of a long list, of which there are at least three. */
  private static int placeOfLong(final MemorySegment source, final long from, final int bytes) {
    long hash = bytes;
    int at = 0;
    for (; at <= bytes - Integer.BYTES; at += Integer.BYTES) {
      hash = (hash + source.get(LE.INT, from + at)) * HASH_FACTOR;
    }
    for (; at < bytes; at++) {
      hash = (hash + source.get(ValueLayout.JAVA_BYTE, from + at)) * HASH_FACTOR;
    }
    return (int) (hash >>> Long.SIZE - TABLE_BITS);
  }

  /** Whether a list has the content that {@code frame} holds from {@code at} on. */
  private boolean equalsList(final int list, final MemorySegment frame, final long at, final int bytes,
      final boolean longList) {
    if (longList) {
      final int from = packedEnds[list - 1];
      if (packedEnds[list] - from != bytes) {
        return false;
      }
      for (int i = 0; i < bytes; i++) {
        if (packed[from + i] != frame.get(ValueLayout.JAVA_BYTE, at + i)) {
          return false;
        }
      }
      return true;
    }
    final int from = listEnds[list - 1];
    if ((listEnds[list] - from) * Integer.BYTES != bytes) {
      return false;
    }
    for (int i = 0; i < listEnds[list] - from; i++) {
      if (integers[from + i] != frame.get(LE.INT, at + (long) i * Integer.BYTES)) {
        return false;
      }
    }
    return true;
  }

  // -------------------------------------------------------------------------------------------
  // Encoding
  // -------------------------------------------------------------------------------------------

  /** Write the page image; {@code references} holds the overflow page of every slot that has one. */
  void write(final BytesOut<?> sink, final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references) {
    encodeShape();
    encodeLanes();
    int flags = 0;
    if (lanes.removed) {
      flags |= NodeHistoryFrame.FLAG_REMOVED;
    }
    if (lanes.longLists > 0) {
      flags |= NodeHistoryFrame.FLAG_LONG_LISTS;
    }
    if (overflows > 0) {
      flags |= NodeHistoryFrame.FLAG_OVERFLOW;
    }

    sink.writeByte(PageKind.NODE_HISTORY_PAGE.getID());
    PageKind.writeVersionAndFlags(sink, (byte) flags);
    Utils.putVarLong(sink, pageKey);
    Utils.putVarLong(sink, revision);
    sink.writeLong(salt);
    for (final int count : lanes.runCounts) {
      Utils.putVarLong(sink, count);
    }
    Utils.putVarLong(sink, lanes.shortLists);
    if (lanes.shortLists > 0) {
      Utils.putVarLong(sink, lanes.base);
      sink.writeByte((byte) lanes.firstWidth);
      Utils.putVarLong(sink, lanes.deltas);
      if (lanes.deltas > 0) {
        sink.writeByte((byte) lanes.deltaWidth);
      }
    }
    if (lanes.longLists > 0) {
      Utils.putVarLong(sink, lanes.longLists);
      Utils.putVarLong(sink, lanes.longBytes);
    }
    sink.write(encoded, 0, lanes.length);
    if (overflows > 0) {
      Utils.putVarLong(sink, overflows);
      for (int slot = 0; slot < says.length; slot++) {
        if (says[slot] == OVERFLOW) {
          sink.writeShort((short) slot);
        }
      }
      for (int slot = 0; slot < says.length; slot++) {
        if (says[slot] == OVERFLOW) {
          sink.writeLong(references.get((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot).getKey());
        }
      }
    }
  }

  /** Whether slot {@code slot} was taken from an overflow page. */
  boolean isOverflow(final int slot) {
    return says[slot] == OVERFLOW;
  }

  /** Lay the entries out and return the lanes; {@link #setLanes} encodes them. */
  NodeHistoryLanes shape() {
    encodeShape();
    return lanes;
  }

  /** Encode what {@link #shape} laid out into its frame, with the maps in front of the lanes. */
  void fill(final MemorySegment frame) {
    encodeLanes();
    NodeHistoryFrame.setLanes(frame, encoded, lanes.length);
    NodeHistoryFrame.setMaps(frame, starts, lanes.runs, inline);
  }

  /** Find the runs, number the lists in the order of their first use, and take their widths. */
  private void encodeShape() {
    Arrays.fill(lanes.runCounts, 0);
    Arrays.fill(numberOf, 0, lists + 1, 0);
    lanes.removed = false;
    int shortLists = 0;
    int longLists = 0;
    int run = 0;
    int before = NOTHING;
    long carry = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      // A run starts at a slot that says something or behind one.
      long candidates = inline[word] | inline[word] << 1 | carry;
      carry = inline[word] >>> 63;
      for (; candidates != 0; candidates &= candidates - 1) {
        final int slot = (word << 6) + Long.numberOfTrailingZeros(candidates);
        final int entry = says[slot] == OVERFLOW
            ? NOTHING
            : says[slot];
        if (entry == before) {
          continue;
        }
        before = entry;
        starts[run] = slot;
        lanes.runCounts[slot / NodeHistoryLanes.QUARTER_SLOTS]++;
        codes[run++] = entry;
        if (entry == REMOVED) {
          lanes.removed = true;
        } else if (entry != NOTHING && numberOf[entry] == 0) {
          numberOf[entry] = isLong(entry)
              ? ++longLists
              : ++shortLists;
        }
      }
    }
    lanes.shortLists = shortLists;
    lanes.longLists = longLists;

    int longBytes = 0;
    for (int list = 1; list <= lists; list++) {
      if (isLong(list)) {
        numberOf[list] += shortLists;
        longBytes += packedEnds[list] - packedEnds[list - 1];
      }
      inOrder[numberOf[list]] = list;
    }
    lanes.longBytes = longBytes;
    for (int i = 0; i < run; i++) {
      final int entry = (int) codes[i];
      codes[i] = entry == REMOVED
          ? shortLists + longLists + 1
          : entry == NOTHING
              ? 0
              : numberOf[entry];
    }
    encodeShortLists();
    lanes.layOut();
  }

  private void encodeShortLists() {
    int base = Integer.MAX_VALUE;
    int largestFirst = 0;
    int largestDelta = 0;
    int delta = 0;
    for (int number = 1; number <= lanes.shortLists; number++) {
      final int list = inOrder[number];
      int at = listEnds[list - 1];
      int revision = integers[at];
      firsts[number - 1] = revision;
      base = Math.min(base, revision);
      largestFirst = Math.max(largestFirst, revision);
      while (++at < listEnds[list]) {
        final int gap = integers[at] - revision - 1;
        largestDelta = Math.max(largestDelta, gap);
        deltas[delta++] = gap;
        revision = integers[at];
      }
      ends[number] = delta;
    }
    lanes.base = lanes.shortLists == 0
        ? 0
        : base;
    lanes.firstWidth = NodeHistoryLanes.bits(largestFirst - lanes.base);
    lanes.deltas = delta;
    lanes.deltaWidth = NodeHistoryLanes.bits(largestDelta);
  }

  private void encodeLanes() {
    encoded = ByteArrays.ensureCapacity(encoded, lanes.length, 0);
    BitUnpackSimd.pack(encoded, 0, codes, 0, lanes.runs, 0, lanes.codeWidth);
    BitUnpackSimd.pack(encoded, lanes.firstsAt, firsts, 0, lanes.shortLists, lanes.base, lanes.firstWidth);
    BitUnpackSimd.pack(encoded, lanes.endsAt, ends, 0, lanes.shortLists + 1, 0, lanes.endWidth);
    BitUnpackSimd.pack(encoded, lanes.deltasAt, deltas, 0, lanes.deltas, 0, lanes.deltaWidth);
    encodeStarts();
    if (lanes.longLists > 0) {
      encodeLongLists();
    }
  }

  private void encodeLongLists() {
    int end = 0;
    ends[0] = 0;
    for (int i = 1; i <= lanes.longLists; i++) {
      final int list = inOrder[lanes.shortLists + i];
      final int bytes = packedEnds[list] - packedEnds[list - 1];
      System.arraycopy(packed, packedEnds[list - 1], encoded, lanes.longBytesAt + end, bytes);
      end += bytes;
      ends[i] = end;
    }
    BitUnpackSimd.pack(encoded, lanes.longEndsAt, ends, 0, lanes.longLists + 1, 0, lanes.longEndWidth);
  }

  private void encodeStarts() {
    final int at = lanes.startsAt;
    if (!lanes.hasStartMap()) {
      for (int run = 0; run < lanes.runs; run++) {
        encoded[at + run] = (byte) starts[run];
      }
      return;
    }
    Arrays.fill(encoded, at, at + NodeHistoryLanes.MAX_LISTED_STARTS, (byte) 0);
    for (int run = 0; run < lanes.runs; run++) {
      encoded[at + (starts[run] >>> 3)] |= (byte) (1 << (starts[run] & 7));
    }
  }
}
