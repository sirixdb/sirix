/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.api.StorageEngineReader;
import io.sirix.node.BytesOut;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionListCodec;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.Utils;
import io.sirix.page.pax.HeapBits;
import io.sirix.settings.Constants;

import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.ints.IntArrays;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Collects what 1,024 slots say about the history of their nodes and encodes it as the runs and
 * lists of FMT-241. It has two users: writing a page, and merging the fragments of a page on a
 * read. The scratch arrays live with the thread, so neither allocates per slot or per list.
 */
final class NodeHistoryEncoder {

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<NodeHistoryEncoder> SCRATCH = ThreadLocal.withInitial(NodeHistoryEncoder::new);

  /** What a slot says, when it is not the number of a list. */
  private static final int NOTHING = 0;
  private static final int REMOVED = -1;
  private static final int OVERFLOW = -2;

  /** The form of a list, when it is not the number of the common list of a joined one. */
  private static final int LONG = 0;
  private static final int SHORT = -1;

  private static final int INITIAL_INTEGERS = 4 * 1024;
  private static final int INITIAL_LANE_BYTES = 16 * 1024;

  /** The deltas of 1,024 short lists. */
  private static final int MAX_DELTAS = PageLayout.SLOT_COUNT * (NodeHistoryLanes.MAX_SHORT_REVISIONS - 1);

  /** Up to so many lists are compared one by one, which costs less than a hash of the new list. */
  private static final int MAX_LISTS_TO_COMPARE = 8;
  /** The table has room for twice the largest number of lists. */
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

  /** The revisions of the short lists. */
  private int[] integers = new int[INITIAL_INTEGERS];
  private int lists;
  /** List i, from 1, has the integers from end i - 1 to end i; a long one has none. */
  private final int[] listEnds = new int[PageLayout.SLOT_COUNT + 2];
  /** The bytes of the long lists, which stay packed, and of the own parts of the joined ones. */
  private byte[] packed = new byte[INITIAL_LANE_BYTES];
  private int packedEnd;
  /** Where the bytes of each list start, and how many it has: none if it is short. */
  private final int[] packedAt = new int[PageLayout.SLOT_COUNT + 2];
  private final int[] packedBytes = new int[PageLayout.SLOT_COUNT + 2];
  /** The common list, from 1, that each joined list shares; 0 for every other list (FMT-244). */
  private final int[] commonOf = new int[PageLayout.SLOT_COUNT + 2];
  /** The common lists: number i, from 1, has the bytes from end i - 1 to end i. */
  private int commons;
  private byte[] commonPacked = {};
  private final int[] commonEnds = new int[PageLayout.SLOT_COUNT + 2];
  /** Open addressing over the content of the lists; 0 is a free place. */
  private final int[] table = new int[TABLE_SIZE];
  /** The lists that are in {@link #table}: 1 to this one. */
  private int hashed;
  /** How often a list of a page under modification was looked for in {@link #table}. */
  private int searches;

  private final NodeHistoryLanes lanes = new NodeHistoryLanes();
  private final NodeHistoryJoiner joiner = new NodeHistoryJoiner();
  /**
   * While collecting, the number of each list of the page that is added; while encoding, the place of
   * each list in the order of first use.
   */
  private final int[] numberOf = new int[PageLayout.SLOT_COUNT + 2];
  /** The number here of each common list of the page being added, by its number there, from 0. */
  private final int[] commonNumberOf = new int[PageLayout.SLOT_COUNT];
  private final int[] inOrder = new int[PageLayout.SLOT_COUNT + 2];
  /**
   * The number of each common list on the page, and the common lists in the order of these numbers.
   */
  private int[] commonNumbers = {};
  private int[] commonsInOrder = {};

  /** The values to pack, per run and per list. */
  private final long[] codes = new long[PageLayout.SLOT_COUNT];
  private final long[] firsts = new long[PageLayout.SLOT_COUNT];
  private final long[] ends = new long[2 * PageLayout.SLOT_COUNT + 1];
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
    if (encoder.commons != 0) {
      Arrays.fill(encoder.commonOf, 0, encoder.lists + 1, 0);
      encoder.commons = 0;
    }
    encoder.lists = 0;
    encoder.packedEnd = 0;
    encoder.hashed = 0;
    encoder.searches = 0;
    return encoder;
  }

  // -------------------------------------------------------------------------------------------
  // Collecting
  // -------------------------------------------------------------------------------------------

  /**
   * Take what {@code page} says of every slot that has no entry yet. A page under modification is
   * written alone, so it comes first; fragments that merge are encoded.
   */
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
    final int allLists =
        NodeHistoryFrame.shortLists(shape) + NodeHistoryFrame.longLists(frame) + NodeHistoryFrame.joinedLists(frame);
    Arrays.fill(numberOf, 0, allLists + 1, NOTHING);
    Arrays.fill(commonNumberOf, 0, NodeHistoryFrame.commonLists(frame), 0);
    // The lists of one page differ, so its lists are compared with those of the pages before it only.
    final int listsBefore = lists;
    if (listsBefore > MAX_LISTS_TO_COMPARE) {
      hashLists();
    }
    int run = 0;
    int from = 0;
    int code = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      for (long startBits = NodeHistoryFrame.startWord(frame, word); startBits != 0; startBits &= startBits - 1) {
        final int slot = (word << 6) + Long.numberOfTrailingZeros(startBits);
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
              : internPacked(frame, code - NodeHistoryFrame.shortLists(shape) - 1, listsBefore);
          numberOf[code] = entry;
        }
        says[slot] = entry;
        inline[slot >>> 6] |= 1L << (slot & 63);
      }
    }
  }

  private void addSlots(final KeyValueLeafPage page, final MemorySegment frame) {
    final boolean labels = PageLayout.areDeweyIDsStored(frame);
    int previous = NOTHING;
    int other = NOTHING;
    for (int wordIndex = 0; wordIndex < PageLayout.BITMAP_WORDS; wordIndex++) {
      long word = PageLayout.getBitmapWord(frame, wordIndex);
      inline[wordIndex] = word;
      while (word != 0) {
        final int slot = (wordIndex << 6) + Long.numberOfTrailingZeros(word);
        word &= word - 1;
        final long stored = PageLayout.getDirEntry(frame, slot);
        final int entry = addRecordImage(page, frame, slot, PageLayout.dirEntryHeapOffset(stored), labels
            ? PageLayout.getRecordOnlyLength(frame, slot)
            : PageLayout.dirEntryDataLength(stored), previous, other);
        if (entry != previous) {
          other = previous;
          previous = entry;
        }
        says[slot] = entry;
      }
    }
  }

  /**
   * @param length the bytes of the record image, without a label
   * @param previous what the slot in front says; neighbours often say the same
   * @param other what was said before that; in a list of like records every second node often says it
   * @return what the record image of {@code slot} says
   */
  private int addRecordImage(final KeyValueLeafPage page, final MemorySegment frame, final int slot, final int heapOffset,
      final int length, final int previous, final int other) {
    final long at = PageLayout.heapAbsoluteOffset(heapOffset);
    final byte kind = frame.get(ValueLayout.JAVA_BYTE, at);
    if (kind == REMOVED_KIND && length == 1) {
      return REMOVED;
    }
    if (kind != REVISIONS_KIND) {
      throw new IllegalStateException("Slot " + slot + " of page " + page.getPageKey() + " holds a record of kind "
          + kind + " and " + length + " bytes; a node-history page holds revision lists");
    }
    final byte form = frame.get(ValueLayout.JAVA_BYTE, at + 1);
    final long from = at + NodeHistoryFrame.REVISIONS_IMAGE_HEADER;
    final int bytes = length - NodeHistoryFrame.REVISIONS_IMAGE_HEADER;
    if (form == RevisionReferencesNode.JOINED_FORM) {
      final int ownBytes = frame.get(LE.SHORT, from);
      final long ownAt = from + Short.BYTES;
      final int common = internCommon(frame, ownAt + ownBytes, bytes - Short.BYTES - ownBytes);
      return addList(frame, ownAt, ownBytes, common, previous, other);
    }
    return addList(frame, from, bytes, form == 0
        ? SHORT
        : LONG, previous, other);
  }

  /** The number of a list of a working page, which is new to the page or not. */
  private int addList(final MemorySegment frame, final long from, final int bytes, final int form, final int previous,
      final int other) {
    if (previous > 0 && equalsList(previous, frame, from, bytes, form)) {
      return previous;
    }
    if (other > 0 && equalsList(other, frame, from, bytes, form)) {
      return other;
    }
    // The list is compared where it is and copied only when it is new to the page.
    searches++;
    int place = placeOf(frame, from, bytes);
    while (table[place] != 0) {
      if (equalsList(table[place], frame, from, bytes, form)) {
        return table[place];
      }
      place = place + 1 & TABLE_SIZE - 1;
    }
    table[place] = form == SHORT
        ? copyShort(frame, from, bytes / Integer.BYTES)
        : copyLong(frame, from, bytes, form);
    return lists;
  }

  /** The work of a commit beside the comparison of neighbours: a budget test counts it. */
  int searches() {
    return searches;
  }

  private int copyShort(final MemorySegment frame, final long from, final int count) {
    final int to = listEnds[lists];
    integers = IntArrays.grow(integers, to + count, to);
    MemorySegment.copy(frame, LE.INT, from, integers, to, count);
    return newList(to + count, 0);
  }

  /** @param form {@link #LONG}, or the common list of which these bytes are an own part */
  private int copyLong(final MemorySegment frame, final long from, final int bytes, final int form) {
    final int to = packedEnd;
    packed = ByteArrays.grow(packed, to + bytes + RevisionListCodec.SLACK, to);
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, from, packed, to, bytes);
    final int list = newList(listEnds[lists], bytes);
    if (form != LONG) {
      commonOf[list] = form;
    }
    return list;
  }

  private int newList(final int listEnd, final int bytes) {
    final int list = ++lists;
    listEnds[list] = listEnd;
    packedAt[list] = packedEnd;
    packedBytes[list] = bytes;
    packedEnd += bytes;
    return list;
  }

  /** Whether the list is packed: a long list, or a joined one. */
  private boolean isLong(final int list) {
    return packedBytes[list] != 0;
  }

  /** The number, from 1, of the common list with these bytes; a page has few of them. */
  private int internCommon(final MemorySegment frame, final long from, final int bytes) {
    for (int common = 1; common <= commons; common++) {
      if (commonEnds[common] - commonEnds[common - 1] == bytes
          && MemorySegment.mismatch(MemorySegment.ofArray(commonPacked), commonEnds[common - 1], commonEnds[common],
              frame, from, from + bytes) < 0) {
        return common;
      }
    }
    final int to = commonEnds[commons];
    commonPacked = ByteArrays.grow(commonPacked, to + bytes + RevisionListCodec.SLACK, to);
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, from, commonPacked, to, bytes);
    commonEnds[++commons] = to + bytes;
    return commons;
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
      for (int place = placeOf(integers, from, to); table[place] != 0; place = place + 1 & TABLE_SIZE - 1) {
        if (equalsWaiting(table[place], from, to)) {
          return table[place];
        }
      }
    }
    return newList(to, 0);
  }

  /** The integers of a short list against those that wait behind the last list. */
  private boolean equalsWaiting(final int list, final int from, final int to) {
    return !isLong(list) && Arrays.equals(integers, listEnds[list - 1], listEnds[list], integers, from, to);
  }

  /** As {@link #internShort} for the long list, or behind these the joined one, with this number. */
  private int internPacked(final MemorySegment frame, final int longList, final int listsBefore) {
    final int joined = longList - NodeHistoryFrame.longLists(frame);
    int form = LONG;
    if (joined >= 0) {
      final int number = NodeHistoryFrame.commonNumber(frame, joined);
      form = commonNumberOf[number];
      if (form == 0) {
        final long common = NodeHistoryFrame.commonListRange(frame, joined);
        form = internCommon(frame, common & 0xFFFF_FFFFL, NodeHistoryFrame.rangeLength(common));
        commonNumberOf[number] = form;
      }
    }
    final long range = NodeHistoryFrame.longListRange(frame, longList);
    final long from = range & 0xFFFF_FFFFL;
    final int bytes = NodeHistoryFrame.rangeLength(range);
    if (listsBefore <= MAX_LISTS_TO_COMPARE) {
      for (int list = 1; list <= listsBefore; list++) {
        if (equalsList(list, frame, from, bytes, form)) {
          return list;
        }
      }
    } else {
      for (int place = placeOf(frame, from, bytes); table[place] != 0; place = place + 1 & TABLE_SIZE - 1) {
        if (equalsList(table[place], frame, from, bytes, form)) {
          return table[place];
        }
      }
    }
    return copyLong(frame, from, bytes, form);
  }

  /** Put the lists into the table that are not in it yet. */
  private void hashLists() {
    final MemorySegment allPacked = MemorySegment.ofArray(packed);
    while (hashed < lists) {
      final int list = ++hashed;
      int place = isLong(list)
          ? placeOf(allPacked, packedAt[list], packedBytes[list])
          : placeOf(integers, listEnds[list - 1], listEnds[list]);
      while (table[place] != 0) {
        place = place + 1 & TABLE_SIZE - 1;
      }
      table[place] = list;
    }
  }

  /** Where the search for the list of these integers starts in the table. */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  static int placeOf(final int[] integers, final int from, final int to) {
    long hash = to - from;
    for (int i = from; i < to; i++) {
      hash = (hash + integers[i]) * HASH_FACTOR;
    }
    return (int) (hash >>> Long.SIZE - TABLE_BITS);
  }

  /**
   * The same for the bytes of a list. One encode looks for a short list by its integers or by its
   * bytes, never by both, so the two need not agree.
   */
  static int placeOf(final MemorySegment source, final long from, final int bytes) {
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
      final int form) {
    if (form != SHORT) {
      final int from = packedAt[list];
      if (packedBytes[list] != bytes || commonOf[list] != form) {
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
  // Joining (FMT-244)
  // -------------------------------------------------------------------------------------------

  /** How many long lists the page has that are not joined. */
  int longLists() {
    return lanes.longLists;
  }

  /** The bytes of all long lists of a page without joined lists. */
  int longBytes() {
    return lanes.longBytes;
  }

  /** How many lists the last write decoded to join lists: a budget test counts them. */
  int decodedToJoin() {
    return joiner.decoded();
  }

  /** The long list with this number, from 0 on, in the order of first use. */
  int longList(final int number) {
    return inOrder[lanes.shortLists + 1 + number];
  }

  byte[] packed() {
    return packed;
  }

  int packedAt(final int list) {
    return packedAt[list];
  }

  int packedBytes(final int list) {
    return packedBytes[list];
  }

  int commons() {
    return commons;
  }

  byte[] commonPacked() {
    return commonPacked;
  }

  int commonAt(final int common) {
    return commonEnds[common - 1];
  }

  int commonBytes(final int common) {
    return commonEnds[common] - commonEnds[common - 1];
  }

  /**
   * Count the slots that say each list.
   *
   * @param slotsOf takes the counts by the number of the list
   * @return the bytes of the record images in all slots
   */
  int countSlots(final int[] slotsOf) {
    Arrays.fill(slotsOf, 0, lists + 1, 0);
    int bytes = 0;
    for (final int entry : says) {
      if (entry > 0) {
        slotsOf[entry]++;
        bytes += NodeHistoryFrame.REVISIONS_IMAGE_HEADER + packedBytes[entry]
            + (listEnds[entry] - listEnds[entry - 1]) * Integer.BYTES;
        if (commonOf[entry] != 0) {
          bytes += Short.BYTES + commonBytes(commonOf[entry]);
        }
      }
    }
    return bytes;
  }

  /** Count the lists that join each common list, by its number. */
  void countJoined(final int[] uses) {
    for (int list = 1; list <= lists; list++) {
      uses[commonOf[list]]++;
    }
  }

  /** Add a common list, which gets the number {@link #commons}. */
  void addCommon(final byte[] bytes, final int length) {
    final int to = commonEnds[commons];
    commonPacked = ByteArrays.grow(commonPacked, to + length + RevisionListCodec.SLACK, to);
    System.arraycopy(bytes, 0, commonPacked, to, length);
    commonEnds[++commons] = to + length;
  }

  /** Let a long list be its own part, which has fewer bytes than it, and a common list. */
  void join(final int list, final byte[] own, final int from, final int length, final int common) {
    System.arraycopy(own, from, packed, packedAt[list], length);
    packedBytes[list] = length;
    commonOf[list] = common;
  }

  // -------------------------------------------------------------------------------------------
  // Encoding
  // -------------------------------------------------------------------------------------------

  /** Write the page image; {@code references} holds the overflow page of every slot that has one. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  void write(final BytesOut<?> sink, final long pageKey, final int revision, final long salt,
      final Map<Long, PageReference> references, final long @Nullable [] olderFragmentChecksums) {
    encodeShape();
    if (joiner.join(this)) {
      encodeShape();
    }
    encodeLanes();
    int flags = OlderFragmentChecksums.flag(olderFragmentChecksums);
    if (lanes.removed) {
      flags |= NodeHistoryFrame.FLAG_REMOVED;
    }
    if (lanes.packedLists() > 0) {
      flags |= NodeHistoryFrame.FLAG_LONG_LISTS;
    }
    if (lanes.joinedLists > 0) {
      flags |= NodeHistoryFrame.FLAG_JOINED_LISTS;
    }
    if (overflows > 0) {
      flags |= NodeHistoryFrame.FLAG_OVERFLOW;
    }

    sink.writeByte(PageKind.NODE_HISTORY_PAGE.getID());
    PageKind.writeVersionAndFlags(sink, (byte) flags);
    OlderFragmentChecksums.write(sink, olderFragmentChecksums);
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
    if (lanes.packedLists() > 0) {
      Utils.putVarLong(sink, lanes.longLists);
      Utils.putVarLong(sink, lanes.longBytes);
    }
    if (lanes.joinedLists > 0) {
      Utils.putVarLong(sink, lanes.joinedLists);
      Utils.putVarLong(sink, lanes.commonLists);
    }
    sink.write(encoded, 0, lanes.length);
    if (overflows > 0) {
      Utils.putVarLong(sink, overflows);
      long frameBits = 0;
      boolean hasHash = false;
      for (final Long key : references.keySet()) {
        if (says[StorageEngineReader.recordPageOffset(key)] == OVERFLOW) {
          final PageReference reference = references.get(key);
          frameBits |= OverflowReferences.frameNumber(reference.getKey());
          hasHash |= reference.hasHash();
        }
      }
      final int form = hasHash
          ? SerializationType.HASH_FORM_CRC32C
          : SerializationType.HASH_FORM_NONE;
      final int width = OverflowReferences.keyWidth(frameBits);
      sink.writeByte((byte) form);
      sink.writeByte((byte) width);
      for (int slot = 0; slot < says.length; slot++) {
        if (says[slot] == OVERFLOW) {
          sink.writeShort((short) slot);
        }
      }
      for (int slot = 0; slot < says.length; slot++) {
        if (says[slot] == OVERFLOW) {
          OverflowReferences.writeKey(sink, width,
              references.get((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot).getKey());
        }
      }
      for (int slot = 0; slot < says.length; slot++) {
        if (says[slot] == OVERFLOW) {
          OverflowReferences.writeHash(sink, form,
              references.get((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot));
        }
      }
    }
  }

  /** Whether slot {@code slot} was taken from an overflow page. */
  boolean isOverflow(final int slot) {
    return says[slot] == OVERFLOW;
  }

  /** Lay the entries out and return the lanes, for {@link #encodeLanes} and then {@link #fill}. */
  NodeHistoryLanes shape() {
    encodeShape();
    return lanes;
  }

  /** Copy the encoded lanes into their frame, and derive the maps in front of them. */
  void fill(final MemorySegment frame) {
    NodeHistoryFrame.setLanes(frame, encoded, lanes.length);
    NodeHistoryFrame.setMaps(frame, starts, lanes.runs, inline);
  }

  /** Find the runs, number the lists in the order of their first use, and take their widths. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void encodeShape() {
    Arrays.fill(lanes.runCounts, 0);
    Arrays.fill(numberOf, 0, lists + 1, 0);
    lanes.removed = false;
    int shortLists = 0;
    int longLists = 0;
    int joinedLists = 0;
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
          numberOf[entry] = !isLong(entry)
              ? ++shortLists
              : commonOf[entry] == 0
                  ? ++longLists
                  : ++joinedLists;
        }
      }
    }
    lanes.shortLists = shortLists;
    lanes.longLists = longLists;
    lanes.joinedLists = joinedLists;

    int longBytes = 0;
    for (int list = 1; list <= lists; list++) {
      if (isLong(list)) {
        numberOf[list] += commonOf[list] == 0
            ? shortLists
            : shortLists + longLists;
        longBytes += packedBytes[list];
      }
      inOrder[numberOf[list]] = list;
    }
    lanes.longBytes = longBytes + numberCommonLists();
    for (int i = 0; i < run; i++) {
      final int entry = (int) codes[i];
      codes[i] = entry == REMOVED
          ? shortLists + longLists + joinedLists + 1
          : entry == NOTHING
              ? 0
              : numberOf[entry];
    }
    encodeShortLists();
    lanes.layOut();
  }

  /**
   * Number the common lists in the order in which the joined lists first use them.
   *
   * @return the bytes of all of them
   */
  private int numberCommonLists() {
    lanes.commonLists = 0;
    if (lanes.joinedLists == 0) {
      return 0;
    }
    commonNumbers = IntArrays.ensureCapacity(commonNumbers, commons + 1, 0);
    commonsInOrder = IntArrays.ensureCapacity(commonsInOrder, commons, 0);
    Arrays.fill(commonNumbers, 0, commons + 1, -1);
    int bytes = 0;
    for (int joined = 1; joined <= lanes.joinedLists; joined++) {
      final int common = commonOf[inOrder[lanes.shortLists + lanes.longLists + joined]];
      if (commonNumbers[common] < 0) {
        commonNumbers[common] = lanes.commonLists;
        commonsInOrder[lanes.commonLists++] = common;
        bytes += commonEnds[common] - commonEnds[common - 1];
      }
    }
    return bytes;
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

  /** Encode what {@link #shape} laid out. */
  void encodeLanes() {
    encoded = ByteArrays.ensureCapacity(encoded, lanes.length, 0);
    HeapBits.pack(encoded, 0, codes, 0, lanes.runs, 0, lanes.codeWidth);
    HeapBits.pack(encoded, lanes.firstsAt, firsts, 0, lanes.shortLists, lanes.base, lanes.firstWidth);
    HeapBits.pack(encoded, lanes.endsAt, ends, 0, lanes.shortLists + 1, 0, lanes.endWidth);
    HeapBits.pack(encoded, lanes.deltasAt, deltas, 0, lanes.deltas, 0, lanes.deltaWidth);
    encodeStarts();
    if (lanes.packedLists() > 0) {
      encodeLongLists();
    }
  }

  private void encodeLongLists() {
    int end = 0;
    ends[0] = 0;
    final int slotLists = lanes.longLists + lanes.joinedLists;
    for (int i = 1; i <= slotLists; i++) {
      final int list = inOrder[lanes.shortLists + i];
      System.arraycopy(packed, packedAt[list], encoded, lanes.longBytesAt + end, packedBytes[list]);
      end += packedBytes[list];
      ends[i] = end;
    }
    for (int i = 0; i < lanes.commonLists; i++) {
      final int from = commonEnds[commonsInOrder[i] - 1];
      final int bytes = commonEnds[commonsInOrder[i]] - from;
      System.arraycopy(commonPacked, from, encoded, lanes.longBytesAt + end, bytes);
      end += bytes;
      ends[slotLists + 1 + i] = end;
    }
    HeapBits.pack(encoded, lanes.longEndsAt, ends, 0, lanes.packedLists() + 1, 0, lanes.longEndWidth);
    if (lanes.commonNumberWidth != 0) {
      encodeCommonNumbers();
    }
  }

  private void encodeCommonNumbers() {
    for (int joined = 0; joined < lanes.joinedLists; joined++) {
      ends[joined] = commonNumbers[commonOf[inOrder[lanes.shortLists + lanes.longLists + 1 + joined]]];
    }
    HeapBits.pack(encoded, lanes.commonNumbersAt, ends, 0, lanes.joinedLists, 0, lanes.commonNumberWidth);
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
