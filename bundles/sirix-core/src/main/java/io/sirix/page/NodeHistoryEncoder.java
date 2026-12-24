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

  /** Scratch above these sizes is dropped after use; ordinary pages stay far below. */
  private static final int RETAINED_INTEGERS = 4 * 1024;
  private static final int RETAINED_LANE_BYTES = 16 * 1024;

  /** Twice the largest number of lists, a power of two. */
  private static final int TABLE_SIZE = 2 * PageLayout.SLOT_COUNT;

  private static final byte REVISIONS_KIND = NodeKind.REVISION_REFERENCES_NODE.getId();
  private static final byte REMOVED_KIND = NodeKind.DELETE.getId();

  private final int[] says = new int[PageLayout.SLOT_COUNT];

  /** The integers of all lists: revisions of the short ones, words of the long ones. */
  private int[] integers = new int[RETAINED_INTEGERS];
  private int lists;
  /** List i, from 1, has the integers from end i - 1 to end i. */
  private final int[] listEnds = new int[PageLayout.SLOT_COUNT + 2];
  private final boolean[] isLong = new boolean[PageLayout.SLOT_COUNT + 2];
  /** Open addressing over the content of the lists; 0 is a free place. */
  private final int[] table = new int[TABLE_SIZE];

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
  private long[] deltas = new long[RETAINED_INTEGERS];
  private final int[] starts = new int[PageLayout.SLOT_COUNT];
  private byte[] encoded = new byte[RETAINED_LANE_BYTES];

  private NodeHistoryEncoder() {}

  /** The calling thread's encoder, without entries. */
  static NodeHistoryEncoder begin() {
    final NodeHistoryEncoder encoder = SCRATCH.get();
    Arrays.fill(encoder.says, NOTHING);
    Arrays.fill(encoder.table, 0);
    encoder.lists = 0;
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
        }
      }
    }
  }

  private void addRuns(final MemorySegment frame) {
    final int allLists = NodeHistoryFrame.shortLists(frame) + NodeHistoryFrame.longLists(frame);
    Arrays.fill(numberOf, 0, allLists + 1, NOTHING);
    int run = 0;
    int from = 0;
    int code = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      for (long starts = NodeHistoryFrame.startWord(frame, word); starts != 0; starts &= starts - 1) {
        final int slot = (word << 6) + Long.numberOfTrailingZeros(starts);
        addRun(frame, from, slot, code, allLists);
        from = slot;
        code = NodeHistoryFrame.code(frame, run++);
      }
    }
    addRun(frame, from, PageLayout.SLOT_COUNT, code, allLists);
  }

  /** A list is taken over only for a slot that still needs it, so there are never more than slots. */
  private void addRun(final MemorySegment frame, final int from, final int to, final int code, final int allLists) {
    if (code == 0) {
      return;
    }
    int entry = code > allLists
        ? REMOVED
        : numberOf[code];
    for (int slot = from; slot < to; slot++) {
      if (says[slot] == NOTHING) {
        if (entry == NOTHING) {
          reserve(NodeHistoryFrame.MAX_LONG_LIST_WORDS);
          final int count = NodeHistoryFrame.copyList(frame, code, integers, listEnds[lists]);
          entry = intern(count, code > NodeHistoryFrame.shortLists(frame), NOTHING);
          numberOf[code] = entry;
        }
        says[slot] = entry;
      }
    }
  }

  private void addSlots(final KeyValueLeafPage page, final MemorySegment frame) {
    int previous = NOTHING;
    for (int wordIndex = 0; wordIndex < PageLayout.BITMAP_WORDS; wordIndex++) {
      long word = PageLayout.getBitmapWord(frame, wordIndex);
      while (word != 0) {
        final int slot = (wordIndex << 6) + Long.numberOfTrailingZeros(word);
        word &= word - 1;
        final int length = PageLayout.getRecordOnlyLength(frame, slot);
        // A slot of length 0 holds the DeweyID of a record in an overflow page.
        if (length > 0 && says[slot] == NOTHING) {
          final long at = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, slot));
          previous = addRecordImage(page, frame, at, length, slot, previous);
          says[slot] = previous;
        }
      }
    }
  }

  /** @return what the record image says */
  private int addRecordImage(final KeyValueLeafPage page, final MemorySegment frame, final long at, final int length,
      final int slot, final int previous) {
    final byte kind = frame.get(ValueLayout.JAVA_BYTE, at);
    if (kind == REMOVED_KIND && length == 1) {
      return REMOVED;
    }
    if (kind != REVISIONS_KIND || length < NodeHistoryFrame.REVISIONS_IMAGE_HEADER) {
      throw new IllegalStateException("Slot " + slot + " of page " + page.getPageKey() + " holds a record of kind "
          + kind + " and " + length + " bytes; a node-history page holds revision lists");
    }
    final int count = (length - NodeHistoryFrame.REVISIONS_IMAGE_HEADER) / Integer.BYTES;
    reserve(count);
    MemorySegment.copy(frame, LE.INT, at + NodeHistoryFrame.REVISIONS_IMAGE_HEADER, integers, listEnds[lists], count);
    return intern(count, frame.get(ValueLayout.JAVA_BYTE, at + 1) != 0, previous);
  }

  private void reserve(final int count) {
    final int needed = listEnds[lists] + count;
    if (needed > integers.length) {
      integers = Arrays.copyOf(integers, Math.max(needed, 2 * integers.length));
    }
  }

  /**
   * The number of the list whose {@code count} integers wait behind the last list.
   *
   * @param guess a list it is likely to equal, or no list
   */
  private int intern(final int count, final boolean longList, final int guess) {
    final int from = listEnds[lists];
    final int to = from + count;
    if (guess > 0 && equalsList(guess, from, to, longList)) {
      return guess;
    }
    int hash = count;
    for (int i = from; i < to; i++) {
      hash = 31 * hash + integers[i];
    }
    int place = (hash * 0x9E3779B9 >>> 16) & TABLE_SIZE - 1;
    while (table[place] != 0) {
      if (equalsList(table[place], from, to, longList)) {
        return table[place];
      }
      place = place + 1 & TABLE_SIZE - 1;
    }
    final int list = ++lists;
    listEnds[list] = to;
    isLong[list] = longList;
    table[place] = list;
    return list;
  }

  private boolean equalsList(final int list, final int from, final int to, final boolean longList) {
    return isLong[list] == longList && Arrays.equals(integers, listEnds[list - 1], listEnds[list], integers, from, to);
  }

  // -------------------------------------------------------------------------------------------
  // Encoding
  // -------------------------------------------------------------------------------------------

  /** Write the page image; {@code references} holds the overflow page of every slot that has one. */
  void write(final BytesOut<?> sink, final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references) {
    encodeShape();
    encodeLanes();
    int overflows = 0;
    for (final int entry : says) {
      if (entry == OVERFLOW) {
        overflows++;
      }
    }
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
    dropOversizedScratch();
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

  /** Encode the lanes that {@link #shape} laid out into their frame. */
  void setLanes(final MemorySegment frame) {
    encodeLanes();
    NodeHistoryFrame.setLanes(frame, encoded, lanes.length);
    dropOversizedScratch();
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
    for (int slot = 0; slot < says.length; slot++) {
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
        numberOf[entry] = isLong[entry]
            ? ++longLists
            : ++shortLists;
      }
    }
    lanes.shortLists = shortLists;
    lanes.longLists = longLists;

    int longWords = 0;
    for (int list = 1; list <= lists; list++) {
      if (isLong[list]) {
        numberOf[list] += shortLists;
        longWords += listEnds[list] - listEnds[list - 1];
      }
      inOrder[numberOf[list]] = list;
    }
    lanes.longWords = longWords;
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
    if (deltas.length < listEnds[lists]) {
      deltas = new long[integers.length];
    }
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
    if (encoded.length < lanes.length) {
      encoded = new byte[lanes.length];
    }
    BitUnpackSimd.pack(encoded, 0, codes, 0, lanes.runs, 0, lanes.codeWidth);
    BitUnpackSimd.pack(encoded, lanes.firstsAt, firsts, 0, lanes.shortLists, lanes.base, lanes.firstWidth);
    BitUnpackSimd.pack(encoded, lanes.endsAt, ends, 0, lanes.shortLists + 1, 0, lanes.endWidth);
    BitUnpackSimd.pack(encoded, lanes.deltasAt, deltas, 0, lanes.deltas, 0, lanes.deltaWidth);
    encodeStarts();
    final MemorySegment target = MemorySegment.ofArray(encoded);
    int words = 0;
    for (int i = 0; i < lanes.longLists; i++) {
      final int list = inOrder[lanes.shortLists + 1 + i];
      final int count = listEnds[list] - listEnds[list - 1];
      MemorySegment.copy(integers, listEnds[list - 1], target, LE.INT, lanes.longWordsAt + (long) words * Integer.BYTES,
          count);
      words += count;
      target.set(LE.INT, lanes.longEndsAt + (long) i * Integer.BYTES, words);
    }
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

  private void dropOversizedScratch() {
    if (integers.length > RETAINED_INTEGERS) {
      integers = new int[RETAINED_INTEGERS];
      deltas = new long[RETAINED_INTEGERS];
    }
    if (encoded.length > RETAINED_LANE_BYTES) {
      encoded = new byte[RETAINED_LANE_BYTES];
    }
  }
}
