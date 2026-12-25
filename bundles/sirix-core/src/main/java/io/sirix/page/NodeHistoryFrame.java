/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.BytesIn;
import io.sirix.node.DeletedNode;
import io.sirix.node.LE;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.delegates.NodeDelegate;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.DeweyIdSerializer;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A node-history page in memory (FMT-243): the ordinary page header and slot bitmap, a map of the
 * slots at which a run starts, a directory, and the lanes of FMT-241 as they are stored. A lookup
 * counts the starts up to its slot and decodes one list; nothing is expanded and nothing searched,
 * so its cost does not grow with the runs of the page.
 *
 * <pre>
 *   0  page header (32), slot bitmap (128), preservation bitmap (128, always zero)
 * 288  offsets of the long ends and the long words, 2 x i32
 * 320  start map, 1,024 bits
 * 448  directory: base, widths and the number of short lists in one word
 * 456             offsets of firsts, ends and deltas, 3 x i32
 * 468             runs in front of each word of the start map, 16 x u16
 * 500  lanes, then at least eight bytes that a decode may read and ignores
 * </pre>
 *
 * The directory and the first lane, the codes, share a cache line, so that a lookup in a page of
 * few runs reads three lines.
 */
final class NodeHistoryFrame {

  private static final int LONG_ENDS_AT = PageLayout.DIR_OFF;
  private static final int LONG_WORDS_AT = LONG_ENDS_AT + Integer.BYTES;


  private static final int RUN_STARTS = 320;
  private static final int SHAPE = RUN_STARTS + PageLayout.BITMAP_WORDS * Long.BYTES;
  private static final int FIRSTS_AT = SHAPE + Long.BYTES;
  private static final int ENDS_AT = FIRSTS_AT + Integer.BYTES;
  private static final int DELTAS_AT = ENDS_AT + Integer.BYTES;
  private static final int RUNS_BEFORE = DELTAS_AT + Integer.BYTES;

  /** Where the lanes start, with the codes. */
  static final int LANES = RUNS_BEFORE + PageLayout.BITMAP_WORDS * Short.BYTES;

  /** Bytes behind the lanes, so that a decode may load a whole word at the last value. */
  private static final int SLACK = Long.BYTES;

  /** The lanes of the largest page that has a frame. */
  static final int MAX_LANE_BYTES = KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY - LANES - SLACK;

  private static final int CODE_WIDTH_SHIFT = 32;
  private static final int FIRST_WIDTH_SHIFT = 36;
  private static final int END_WIDTH_SHIFT = 41;
  private static final int DELTA_WIDTH_SHIFT = 45;
  private static final int SHORT_LISTS_SHIFT = 50;

  private static final byte REVISIONS_KIND = NodeKind.REVISION_REFERENCES_NODE.getId();
  private static final byte REMOVED_KIND = NodeKind.DELETE.getId();

  /** Kind, compression flag and length in front of the revisions of a record image of kind 35. */
  static final int REVISIONS_IMAGE_HEADER = 1 + 1 + Integer.BYTES;

  /** Words of the longest list a page may hold: its record image is within the inline limit. */
  static final int MAX_LONG_LIST_WORDS = (PageConstants.MAX_RECORD_SIZE - REVISIONS_IMAGE_HEADER) / Integer.BYTES;

  /**
   * No word of the integer encoding of record kind 35 stands for more revisions than this: 32 values
   * per block at one quarter of a word of header each.
   */
  private static final int MAX_REVISIONS_PER_WORD = 128;

  private NodeHistoryFrame() {}

  // -------------------------------------------------------------------------------------------
  // Lookup
  // -------------------------------------------------------------------------------------------

  /** What the page says of {@code slot}: a list, a removed node, or {@code null} for no entry. */
  static @Nullable DataRecord lookup(final MemorySegment frame, final long nodeKey, final int slot,
      final ResourceConfiguration resourceConfig) {
    final long shape = frame.get(LE.LONG, SHAPE);
    final int code = codeOf(frame, shape, slot);
    if (code == 0) {
      return null;
    }
    if (code <= shortLists(shape)) {
      return new RevisionReferencesNode(nodeKey, shortList(frame, shape, code - 1));
    }
    return longListOrRemoved(frame, shape, nodeKey, code, resourceConfig);
  }

  /** The code of the run that holds {@code slot}, 0 when no run starts at or before it. */
  private static int codeOf(final MemorySegment frame, final long shape, final int slot) {
    final int word = slot >>> 6;
    final long startsUpToSlot = frame.get(LE.LONG, RUN_STARTS + (long) word * Long.BYTES) << ~slot;
    final int runs =
        (frame.get(LE.SHORT, RUNS_BEFORE + (long) word * Short.BYTES) & 0xFFFF) + Long.bitCount(startsUpToSlot);
    return runs == 0
        ? 0
        : (int) value(frame, LANES, (int) (shape >>> CODE_WIDTH_SHIFT) & 0xF, runs - 1);
  }

  private static int[] shortList(final MemorySegment frame, final long shape, final int list) {
    final long range = deltasOf(frame, shape, list);
    final int[] revisions = new int[deltaCount(range) + 1];
    copyShortList(frame, shape, list, range, revisions, 0);
    return revisions;
  }

  /** The deltas of a short list: the first in the low half, the end in the high half. */
  private static long deltasOf(final MemorySegment frame, final long shape, final int list) {
    final int endWidth = (int) (shape >>> END_WIDTH_SHIFT) & 0xF;
    if (endWidth == 0) {
      return 0;
    }
    final int bit = list * endWidth;
    // Two ends of at most 14 bits each, in one load.
    final long ends = frame.get(LE.LONG, frame.get(LE.INT, ENDS_AT) + (long) (bit >>> 3)) >>> (bit & 7);
    final long endMask = (1L << endWidth) - 1;
    return ends & endMask | (ends >>> endWidth & endMask) << Integer.SIZE;
  }

  private static int deltaCount(final long range) {
    return (int) (range >>> Integer.SIZE) - (int) range;
  }

  private static void copyShortList(final MemorySegment frame, final long shape, final int list, final long range,
      final int[] target, final int offset) {
    int revision = firstRevision(frame, shape, list);
    target[offset] = revision;
    int delta = (int) range;
    final int end = (int) (range >>> Integer.SIZE);
    if (delta < end) {
      final int deltaWidth = (int) (shape >>> DELTA_WIDTH_SHIFT) & 0x1F;
      final long deltaMask = (1L << deltaWidth) - 1;
      final int deltasAt = frame.get(LE.INT, DELTAS_AT);
      int at = offset;
      do {
        revision += (int) BitUnpackSimd.decodeOneLoad(frame, deltasAt, deltaWidth, deltaMask, delta) + 1;
        target[++at] = revision;
      } while (++delta < end);
    }
  }

  private static DataRecord longListOrRemoved(final MemorySegment frame, final long shape, final long nodeKey,
      final int code, final ResourceConfiguration resourceConfig) {
    final int list = code - shortLists(shape) - 1;
    if (list == longLists(frame)) {
      return new DeletedNode(new NodeDelegate(nodeKey, 0, resourceConfig.nodeHashFunction, 0, 0, (SirixDeweyID) null));
    }
    final int[] words = new int[longListWords(frame, list)];
    copyLongList(frame, list, words, 0);
    int[] revisions = null;
    RuntimeException cause = null;
    try {
      revisions = DeweyIdSerializer.INTEGRATED_INT_COMPRESSOR.uncompress(words);
    } catch (final RuntimeException e) {
      cause = e;
    }
    if (revisions == null || revisions.length != words[0] || !isHistory(revisions)) {
      throw new SirixIOException(damage(nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT,
          "the revisions of node " + nodeKey + " do not decode to " + words[0] + " ascending revisions"), cause);
    }
    return new RevisionReferencesNode(nodeKey, revisions);
  }

  /** Whether the decoded revisions of a long list ascend strictly from 0 or more. */
  static boolean isHistory(final int[] revisions) {
    int previous = -1;
    for (final int revision : revisions) {
      if (revision <= previous) {
        return false;
      }
      previous = revision;
    }
    return true;
  }

  // -------------------------------------------------------------------------------------------
  // Entries for a page under modification and for a merge
  // -------------------------------------------------------------------------------------------

  /** The base, the widths and the number of short lists, for the methods that take them. */
  static long shape(final MemorySegment frame) {
    return frame.get(LE.LONG, SHAPE);
  }

  /**
   * Write the record image in which a slotted page holds the entry with this code.
   *
   * @param shape {@link #shape} of the frame
   * @return its bytes, negative with nothing written when {@code target} ends in front of its end
   */
  static int writeRecordImage(final MemorySegment frame, final long shape, final int code, final MemorySegment target,
      final int at) {
    final int longList = code - shortLists(shape) - 1;
    if (longList >= 0) {
      return writeLongImage(frame, longList, target, at);
    }
    final long range = deltasOf(frame, shape, code - 1);
    final int count = deltaCount(range) + 1;
    final int length = REVISIONS_IMAGE_HEADER + count * Integer.BYTES;
    if (at + length > target.byteSize()) {
      return -length;
    }
    target.set(LE.SHORT, at, REVISIONS_KIND); // and 0 behind it: not compressed
    target.set(LE.INT, at + 2, count);
    int revision = firstRevision(frame, shape, code - 1);
    int to = at + REVISIONS_IMAGE_HEADER;
    target.set(LE.INT, to, revision);
    if (count > 1) {
      final int deltaWidth = (int) (shape >>> DELTA_WIDTH_SHIFT) & 0x1F;
      final long deltaMask = (1L << deltaWidth) - 1;
      final int deltasAt = frame.get(LE.INT, DELTAS_AT);
      final int end = (int) (range >>> Integer.SIZE);
      for (int delta = (int) range; delta < end; delta++) {
        revision += (int) BitUnpackSimd.decodeOneLoad(frame, deltasAt, deltaWidth, deltaMask, delta) + 1;
        to += Integer.BYTES;
        target.set(LE.INT, to, revision);
      }
    }
    return length;
  }

  private static int writeLongImage(final MemorySegment frame, final int longList, final MemorySegment target,
      final int at) {
    final boolean removed = longList == longLists(frame);
    final int words = removed
        ? 0
        : longListWords(frame, longList);
    final int length = removed
        ? 1
        : REVISIONS_IMAGE_HEADER + words * Integer.BYTES;
    if (at + length > target.byteSize()) {
      return -length;
    }
    if (removed) {
      target.set(ValueLayout.JAVA_BYTE, at, REMOVED_KIND);
      return length;
    }
    target.set(ValueLayout.JAVA_BYTE, at, REVISIONS_KIND);
    target.set(ValueLayout.JAVA_BYTE, at + 1, (byte) 1);
    target.set(LE.INT, at + 2, words);
    final long from = longEnd(frame, frame.get(LE.INT, LONG_ENDS_AT), longList - 1);
    MemorySegment.copy(frame, frame.get(LE.INT, LONG_WORDS_AT) + from * Integer.BYTES, target,
        at + REVISIONS_IMAGE_HEADER, (long) words * Integer.BYTES);
    return length;
  }

  private static int firstRevision(final MemorySegment frame, final long shape, final int list) {
    return (int) shape
        + (int) value(frame, frame.get(LE.INT, FIRSTS_AT), (int) (shape >>> FIRST_WIDTH_SHIFT) & 0x1F, list);
  }

  /**
   * Copy the integers of the list with this code: the revisions of a short one, the words of a long
   * one.
   *
   * @param target room for {@link #MAX_LONG_LIST_WORDS} integers from {@code offset} on
   * @return how many
   */
  static int copyList(final MemorySegment frame, final int code, final int[] target, final int offset) {
    final long shape = frame.get(LE.LONG, SHAPE);
    final int shortLists = shortLists(shape);
    if (code > shortLists) {
      return copyLongList(frame, code - shortLists - 1, target, offset);
    }
    final long range = deltasOf(frame, shape, code - 1);
    copyShortList(frame, shape, code - 1, range, target, offset);
    return deltaCount(range) + 1;
  }

  private static int longListWords(final MemorySegment frame, final int list) {
    final long longEndsAt = frame.get(LE.INT, LONG_ENDS_AT);
    return longEnd(frame, longEndsAt, list) - longEnd(frame, longEndsAt, list - 1);
  }

  private static int copyLongList(final MemorySegment frame, final int list, final int[] target, final int offset) {
    final int words = longListWords(frame, list);
    final long from = longEnd(frame, frame.get(LE.INT, LONG_ENDS_AT), list - 1);
    MemorySegment.copy(frame, LE.INT, frame.get(LE.INT, LONG_WORDS_AT) + from * Integer.BYTES, target, offset, words);
    return words;
  }

  private static int longEnd(final MemorySegment frame, final long longEndsAt, final int list) {
    return list < 0
        ? 0
        : frame.get(LE.INT, longEndsAt + (long) list * Integer.BYTES);
  }

  /** The slots of one word of the start map at which a run starts. */
  static long startWord(final MemorySegment frame, final int word) {
    return frame.get(LE.LONG, RUN_STARTS + (long) word * Long.BYTES);
  }

  static int code(final MemorySegment frame, final long shape, final int run) {
    return (int) value(frame, LANES, (int) (shape >>> CODE_WIDTH_SHIFT) & 0xF, run);
  }

  static int shortLists(final MemorySegment frame) {
    return shortLists(frame.get(LE.LONG, SHAPE));
  }

  static int longLists(final MemorySegment frame) {
    return (frame.get(LE.INT, LONG_WORDS_AT) - frame.get(LE.INT, LONG_ENDS_AT)) / Integer.BYTES;
  }

  private static int shortLists(final long shape) {
    return (int) (shape >>> SHORT_LISTS_SHIFT);
  }

  private static long value(final MemorySegment frame, final int laneAt, final int width, final int index) {
    return BitUnpackSimd.decodeOneLoad(frame, laneAt, width, (1L << width) - 1, index);
  }

  // -------------------------------------------------------------------------------------------
  // Building a frame
  // -------------------------------------------------------------------------------------------

  /**
   * Allocate a frame for the lanes and fill everything in front of them but the slot bitmap and the
   * start map.
   */
  static MemorySegment allocate(final MemorySegmentAllocator allocator, final NodeHistoryLanes lanes,
      final long pageKey, final int revision, final boolean areDeweyIDsStored, final long salt) {
    final MemorySegment frame = allocator.allocate((long) LANES + lanes.length + SLACK);
    frame.asSlice(0, LANES).fill((byte) 0);
    PageLayout.setRecordPageKey(frame, pageKey);
    PageLayout.setRevision(frame, revision);
    PageLayout.setIndexType(frame, IndexType.RECORD_TO_REVISIONS.getID());
    PageLayout.setFlags(frame, (byte) (areDeweyIDsStored
        ? PageLayout.FLAG_DEWEY_IDS_STORED
        : 0));
    PageLayout.setHeapEnd(frame, lanes.length);
    PageLayout.setHeapUsed(frame, lanes.length);
    frame.set(LE.LONG, PageLayout.OFF_SALT, salt);

    frame.set(LE.LONG, SHAPE,
        lanes.base | (long) lanes.codeWidth << CODE_WIDTH_SHIFT | (long) lanes.firstWidth << FIRST_WIDTH_SHIFT
            | (long) lanes.endWidth << END_WIDTH_SHIFT | (long) lanes.deltaWidth << DELTA_WIDTH_SHIFT
            | (long) lanes.shortLists << SHORT_LISTS_SHIFT);
    frame.set(LE.INT, FIRSTS_AT, LANES + lanes.firstsAt);
    frame.set(LE.INT, ENDS_AT, LANES + lanes.endsAt);
    frame.set(LE.INT, DELTAS_AT, LANES + lanes.deltasAt);
    frame.set(LE.INT, LONG_ENDS_AT, LANES + lanes.longEndsAt);
    frame.set(LE.INT, LONG_WORDS_AT, LANES + lanes.longWordsAt);
    return frame;
  }

  /** A frame of its own with the same entries, for a page that is read for {@code revision}. */
  static MemorySegment copy(final MemorySegment frame, final int revision) {
    final long used = (long) LANES + PageLayout.getHeapEnd(frame) + SLACK;
    final MemorySegment copy = Allocators.getInstance().allocate(used);
    MemorySegment.copy(frame, 0, copy, 0, used);
    PageLayout.setRevision(copy, revision);
    copy.set(LE.LONG, PageLayout.OFF_SALT, 0L);
    return copy;
  }

  /** Copy encoded lanes into a frame that {@link #allocate} made for them. */
  static void setLanes(final MemorySegment frame, final byte[] encoded, final int length) {
    MemorySegment.copy(encoded, 0, frame, ValueLayout.JAVA_BYTE, LANES, length);
  }

  /**
   * Fill the maps of a frame that an encoder made: the starts of its runs, the runs in front of each
   * word, and the slots with an entry. {@link #checkRunsAndMarkSlots} derives them for an image.
   */
  static void setMaps(final MemorySegment frame, final int[] starts, final int runs, final long[] slots) {
    int run = 0;
    int populated = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      frame.set(LE.SHORT, RUNS_BEFORE + (long) word * Short.BYTES, (short) run);
      long map = 0;
      while (run < runs && starts[run] >>> 6 == word) {
        map |= 1L << starts[run++];
      }
      frame.set(LE.LONG, RUN_STARTS + (long) word * Long.BYTES, map);
      PageLayout.setBitmapWord(frame, word, slots[word]);
      populated += Long.bitCount(slots[word]);
    }
    PageLayout.setPopulatedCount(frame, populated);
  }

  /**
   * Check the runs (FMT-242, rules 2 to 4), map their starts and mark the slots that have an entry.
   *
   * @return the first rule that is broken, or {@code null}
   */
  static @Nullable String checkRunsAndMarkSlots(final MemorySegment frame, final NodeHistoryLanes lanes) {
    final String brokenStarts = lanes.hasStartMap()
        ? takeStartMap(frame, lanes)
        : mapListedStarts(frame, lanes);
    if (brokenStarts != null) {
      return brokenStarts;
    }
    final int shortLists = lanes.shortLists;
    final int lists = shortLists + lanes.longLists;
    final int largestCode = lanes.largestCode();
    int usedShort = 0;
    int usedLong = shortLists;
    boolean removed = false;
    int previousCode = 0;
    int previousSlot = 0;
    int populated = 0;
    int run = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      frame.set(LE.SHORT, RUNS_BEFORE + (long) word * Short.BYTES, (short) run);
      for (long starts = startWord(frame, word); starts != 0; starts &= starts - 1) {
        final int slot = (word << 6) + Long.numberOfTrailingZeros(starts);
        final int code = (int) value(frame, LANES, lanes.codeWidth, run++);
        if (code == previousCode) {
          return "two neighbouring runs say the same";
        }
        if (code > largestCode) {
          return "a run has code " + code + ", the largest is " + largestCode;
        }
        if (code > lists) {
          removed = true;
        } else if (code > shortLists) {
          if (code > usedLong + 1) {
            return "its long lists are not in the order of their use";
          }
          usedLong = Math.max(usedLong, code);
        } else {
          if (code > usedShort + 1) {
            return "its short lists are not in the order of their use";
          }
          usedShort = Math.max(usedShort, code);
        }
        if (previousCode != 0) {
          markSlots(frame, previousSlot, slot);
          populated += slot - previousSlot;
        }
        previousCode = code;
        previousSlot = slot;
      }
    }
    if (previousCode != 0) {
      markSlots(frame, previousSlot, PageLayout.SLOT_COUNT);
      populated += PageLayout.SLOT_COUNT - previousSlot;
    }
    if (usedShort != shortLists || usedLong != lists || removed != lanes.removed) {
      return "it holds a list or a flag that no run uses";
    }
    PageLayout.setPopulatedCount(frame, populated);
    return null;
  }

  private static @Nullable String mapListedStarts(final MemorySegment frame, final NodeHistoryLanes lanes) {
    long at = LANES + lanes.startsAt;
    for (int quarter = 0; quarter < NodeHistoryLanes.QUARTERS; quarter++) {
      final long quarterMap = RUN_STARTS + (long) quarter * NodeHistoryLanes.QUARTER_SLOTS / Byte.SIZE;
      int previousStart = -1;
      for (final long end = at + lanes.runCounts[quarter]; at < end; at++) {
        final int start = frame.get(ValueLayout.JAVA_BYTE, at) & 0xFF;
        if (start <= previousStart) {
          return "the starts of its runs do not ascend";
        }
        previousStart = start;
        final long word = quarterMap + (start >>> 6) * Long.BYTES;
        frame.set(LE.LONG, word, frame.get(LE.LONG, word) | 1L << start);
      }
    }
    return null;
  }

  private static @Nullable String takeStartMap(final MemorySegment frame, final NodeHistoryLanes lanes) {
    MemorySegment.copy(frame, LANES + lanes.startsAt, frame, RUN_STARTS, NodeHistoryLanes.MAX_LISTED_STARTS);
    int word = 0;
    for (int quarter = 0; quarter < NodeHistoryLanes.QUARTERS; quarter++) {
      int runs = 0;
      for (final int end = word + NodeHistoryLanes.QUARTER_SLOTS / Long.SIZE; word < end; word++) {
        runs += Long.bitCount(startWord(frame, word));
      }
      if (runs != lanes.runCounts[quarter]) {
        return "a quarter of its start map has " + runs + " runs, its count says " + lanes.runCounts[quarter];
      }
    }
    return null;
  }

  private static void markSlots(final MemorySegment frame, final int from, final int to) {
    final int lastWord = (to - 1) >>> 6;
    for (int word = from >>> 6; word <= lastWord; word++) {
      final int first = Math.max(from - (word << 6), 0);
      final int count = Math.min(to - (word << 6), Long.SIZE) - first;
      PageLayout.setBitmapWord(frame, word, PageLayout.getBitmapWord(frame, word) | -1L >>> Long.SIZE - count << first);
    }
  }

  // -------------------------------------------------------------------------------------------
  // Reading a page image
  // -------------------------------------------------------------------------------------------

  static final byte FLAG_REMOVED = 0x01;
  static final byte FLAG_LONG_LISTS = 0x02;
  static final byte FLAG_OVERFLOW = 0x04;
  static final byte ALLOWED_FLAGS = FLAG_REMOVED | FLAG_LONG_LISTS | FLAG_OVERFLOW;

  /** Read a page image from behind its flags and check it (FMT-242). */
  static KeyValueLeafPage read(final ResourceConfiguration resourceConfig, final BytesIn<?> source, final byte flags) {
    final long pageKey = readVarint(source, -1, "page key", (1L << 53) - 1);
    final int revision = (int) readVarint(source, pageKey, "revision", Integer.MAX_VALUE);
    requireRemaining(source, pageKey, Long.BYTES);
    final long salt = source.readLong();
    final NodeHistoryLanes lanes = readShape(source, pageKey, flags);

    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final MemorySegment frame = allocate(allocator, lanes, pageKey, revision, resourceConfig.areDeweyIDsStored, salt);
    try {
      copyLanes(source, frame, lanes.length);
      requireIntact(pageKey, checkRunsAndMarkSlots(frame, lanes));
      requireIntact(pageKey, checkShortLists(frame, lanes));
      requireIntact(pageKey, checkLongLists(frame, lanes));
      final Map<Long, PageReference> references = new ConcurrentHashMap<>();
      if ((flags & FLAG_OVERFLOW) != 0) {
        readOverflowReferences(source, pageKey, frame, references);
      }
      if (source.remaining() != 0) {
        throw new SirixIOException(damage(pageKey, source.remaining() + " bytes follow its last field"));
      }
      return KeyValueLeafPage.ofNodeHistory(pageKey, revision, resourceConfig, references, frame);
    } catch (final RuntimeException | Error failure) {
      allocator.release(frame);
      throw failure;
    }
  }

  /** Read the counts and widths; every one is checked before the next field is read. */
  private static NodeHistoryLanes readShape(final BytesIn<?> source, final long pageKey, final byte flags) {
    final NodeHistoryLanes lanes = new NodeHistoryLanes();
    lanes.removed = (flags & FLAG_REMOVED) != 0;
    int runs = 0;
    for (int quarter = 0; quarter < NodeHistoryLanes.QUARTERS; quarter++) {
      lanes.runCounts[quarter] = (int) readVarint(source, pageKey, "run count", NodeHistoryLanes.QUARTER_SLOTS);
      runs += lanes.runCounts[quarter];
    }
    lanes.shortLists = (int) readVarint(source, pageKey, "number of short lists", runs);
    if (lanes.shortLists > 0) {
      lanes.base = (int) readVarint(source, pageKey, "base", Integer.MAX_VALUE);
      lanes.firstWidth = readWidth(source, pageKey);
      lanes.deltas = (int) readVarint(source, pageKey, "number of deltas",
          (long) lanes.shortLists * (NodeHistoryLanes.MAX_SHORT_REVISIONS - 1));
      if (lanes.deltas > 0) {
        lanes.deltaWidth = readWidth(source, pageKey);
      }
    }
    if ((flags & FLAG_LONG_LISTS) != 0) {
      lanes.longLists = (int) readVarint(source, pageKey, "number of long lists", runs);
      if (lanes.longLists == 0) {
        throw new SirixIOException(damage(pageKey, "its flags announce long lists, it has none"));
      }
    }
    lanes.layOut();
    requireRemaining(source, pageKey, lanes.length);
    if (lanes.longLists > 0) {
      final long position = source.position();
      source.position(position + lanes.longWordsAt - Integer.BYTES);
      lanes.longWords = source.readInt();
      final long available = source.remaining() / Integer.BYTES;
      source.position(position);
      if (lanes.longWords < 1 || lanes.longWords > available) {
        throw new SirixIOException(
            damage(pageKey, "its long lists have " + lanes.longWords + " words, " + available + " remain"));
      }
      lanes.layOut();
    }
    if (lanes.length > MAX_LANE_BYTES) {
      throw new SirixIOException(
          damage(pageKey, "its lanes have " + lanes.length + " bytes, the largest frame holds " + MAX_LANE_BYTES));
    }
    return lanes;
  }

  private static void copyLanes(final BytesIn<?> source, final MemorySegment frame, final int length) {
    if (source instanceof final MemorySegmentBytesIn segment) {
      MemorySegment.copy(segment.getSource(), segment.position(), frame, LANES, length);
      segment.skip(length);
    } else {
      final byte[] encoded = new byte[length];
      source.read(encoded);
      setLanes(frame, encoded, length);
    }
  }

  /** Rules 5 and 6: widths and base are the smallest, unused bits are zero, the lists are lists. */
  private static @Nullable String checkShortLists(final MemorySegment frame, final NodeHistoryLanes lanes) {
    final int shortLists = lanes.shortLists;
    final int firstsAt = LANES + lanes.firstsAt;
    final int endsAt = LANES + lanes.endsAt;
    final int deltasAt = LANES + lanes.deltasAt;
    if (hasUnusedBits(frame, LANES, lanes.runs, lanes.codeWidth)
        || hasUnusedBits(frame, firstsAt, shortLists, lanes.firstWidth)
        || hasUnusedBits(frame, endsAt, shortLists + 1, lanes.endWidth)
        || hasUnusedBits(frame, deltasAt, lanes.deltas, lanes.deltaWidth)) {
      return "a bit behind the last value of a lane is set";
    }
    if (shortLists == 0) {
      return null;
    }
    if (value(frame, endsAt, lanes.endWidth, 0) != 0) {
      return "the first of its short lists does not start at delta 0";
    }
    final long deltaMask = (1L << lanes.deltaWidth) - 1;
    int smallestFirst = Integer.MAX_VALUE;
    int allFirsts = 0;
    int allDeltas = 0;
    int delta = 0;
    for (int list = 0; list < shortLists; list++) {
      final int first = (int) value(frame, firstsAt, lanes.firstWidth, list);
      smallestFirst = Math.min(smallestFirst, first);
      allFirsts |= first;
      final int end = (int) value(frame, endsAt, lanes.endWidth, list + 1);
      if (end < delta || end - delta >= NodeHistoryLanes.MAX_SHORT_REVISIONS || end > lanes.deltas) {
        return "a short list has " + (end - delta + 1L) + " revisions";
      }
      long last = (long) lanes.base + first;
      for (; delta < end; delta++) {
        final int gap = (int) BitUnpackSimd.decodeOneLoad(frame, deltasAt, lanes.deltaWidth, deltaMask, delta);
        allDeltas |= gap;
        last += gap + 1L;
      }
      if (last > Integer.MAX_VALUE) {
        return "a short list reaches revision " + last;
      }
    }
    if (delta != lanes.deltas) {
      return "its short lists use " + delta + " of " + lanes.deltas + " deltas";
    }
    if (smallestFirst != 0 || NodeHistoryLanes.bits(allFirsts) != lanes.firstWidth
        || NodeHistoryLanes.bits(allDeltas) != lanes.deltaWidth) {
      return "its base or a width is not the smallest";
    }
    return null;
  }

  private static boolean hasUnusedBits(final MemorySegment frame, final int laneAt, final int values, final int width) {
    final int bits = values * width;
    return (bits & 7) != 0 && (frame.get(ValueLayout.JAVA_BYTE, laneAt + (bits >>> 3)) & 0xFF) >>> (bits & 7) != 0;
  }

  /** Rule 7. The revisions themselves are checked by the lookup that decodes them. */
  private static @Nullable String checkLongLists(final MemorySegment frame, final NodeHistoryLanes lanes) {
    final long longEndsAt = LANES + lanes.longEndsAt;
    final long longWordsAt = LANES + lanes.longWordsAt;
    int from = 0;
    for (int list = 0; list < lanes.longLists; list++) {
      final int end = longEnd(frame, longEndsAt, list);
      // The last end is the number of words, so an end beyond them makes a later one descend.
      if (end <= from || end > lanes.longWords) {
        return "the ends of its long lists do not ascend";
      }
      final int words = end - from;
      if (words > MAX_LONG_LIST_WORDS) {
        return "a long list has " + words + " words, the limit is " + MAX_LONG_LIST_WORDS;
      }
      final int revisions = frame.get(LE.INT, longWordsAt + (long) from * Integer.BYTES);
      if (revisions <= NodeHistoryLanes.MAX_SHORT_REVISIONS || revisions > words * MAX_REVISIONS_PER_WORD) {
        return "a long list has " + revisions + " revisions in " + words + " words";
      }
      from = end;
    }
    return null;
  }

  private static void readOverflowReferences(final BytesIn<?> source, final long pageKey, final MemorySegment frame,
      final Map<Long, PageReference> references) {
    final int count = (int) readVarint(source, pageKey, "number of overflow pages", PageLayout.SLOT_COUNT);
    if (count == 0) {
      throw new SirixIOException(damage(pageKey, "its flags announce overflow pages, it has none"));
    }
    requireRemaining(source, pageKey, count * (Short.BYTES + Long.BYTES));
    final long slotsAt = source.position();
    final long keysAt = slotsAt + (long) count * Short.BYTES;
    int previous = -1;
    for (int i = 0; i < count; i++) {
      source.position(slotsAt + (long) i * Short.BYTES);
      final int slot = source.readShort() & 0xFFFF;
      if (slot <= previous || slot >= PageLayout.SLOT_COUNT || PageLayout.isSlotPopulated(frame, slot)) {
        throw new SirixIOException(damage(pageKey, "slot " + slot + " cannot have an overflow page"));
      }
      previous = slot;
      source.position(keysAt + (long) i * Long.BYTES);
      references.put((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot,
          new PageReference().setKey(source.readLong()));
    }
  }

  private static int readWidth(final BytesIn<?> source, final long pageKey) {
    requireRemaining(source, pageKey, 1);
    final int width = source.readByte() & 0xFF;
    if (width >= Integer.SIZE) {
      throw new SirixIOException(damage(pageKey, "a lane has width " + width));
    }
    return width;
  }

  private static long readVarint(final BytesIn<?> source, final long pageKey, final String field, final long limit) {
    long value = 0;
    int shift = 0;
    long next;
    do {
      requireRemaining(source, pageKey, 1);
      next = source.readByte();
      value |= (next & 0x7F) << shift;
      shift += 7;
    } while (next < 0 && shift < Long.SIZE - 1);
    if (next < 0 || next == 0 && shift > 7) {
      throw new SirixIOException(damage(pageKey, "its " + field + " is not a varint of minimal length"));
    }
    if (value > limit) {
      throw new SirixIOException(damage(pageKey, "its " + field + " is " + value + ", the limit is " + limit));
    }
    return value;
  }

  private static void requireRemaining(final BytesIn<?> source, final long pageKey, final int bytes) {
    if (source.remaining() < bytes) {
      throw new SirixIOException(
          damage(pageKey, "it needs " + bytes + " more bytes, " + source.remaining() + " remain"));
    }
  }

  private static void requireIntact(final long pageKey, final @Nullable String brokenRule) {
    if (brokenRule != null) {
      throw new SirixIOException(damage(pageKey, brokenRule));
    }
  }

  private static String damage(final long pageKey, final String what) {
    return "Damaged node-history page " + (pageKey < 0
        ? "without a page key"
        : pageKey) + ": " + what;
  }
}
