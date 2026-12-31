/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.NodeKind;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.FsstSymbolTableNode;
import io.sirix.node.LE;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;
import static io.sirix.page.NodeHistoryImage.REMOVED;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.assertEntriesMove;
import static io.sirix.page.NodeHistoryPageFixture.assertHeader;
import static io.sirix.page.NodeHistoryPageFixture.assertSays;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.readFromArray;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-241 and the reading half of FMT-243: the bytes of a node-history page and what they say. */
@Verifies("FMT-241")
@Verifies("FMT-243")
final class NodeHistoryPageConformanceTest {

  private static final SortedMap<Integer, Long> NO_OVERFLOW = new TreeMap<>();

  private static int[] list(final int... revisions) {
    return revisions;
  }

  /** {@code count} revisions from {@code first} on, each {@code gap} after its predecessor. */
  private static int[] ascending(final int first, final int count, final int gap) {
    final int[] list = new int[count];
    for (int i = 0; i < count; i++) {
      list[i] = first + i * gap;
    }
    return list;
  }

  /** Write the entries, compare with the specified bytes, read them back and compare the answers. */
  private static byte[] assertRoundTrip(final long pageKey, final int revision, final Object[] entries) {
    final byte[] expected = NodeHistoryImage.of(pageKey, revision, 0, entries, NO_OVERFLOW).bytes();
    for (final boolean descending : new boolean[] {false, true}) {
      final KeyValueLeafPage page = workingPage(UNSALTED, pageKey, revision, entries, descending);
      try {
        assertEquals(HexFormat.of().formatHex(expected), HexFormat.of().formatHex(write(UNSALTED, page)));
      } finally {
        page.close();
      }
    }
    for (final KeyValueLeafPage read : List.of(read(UNSALTED, expected), readFromArray(UNSALTED, expected))) {
      try {
        assertEquals(pageKey, read.getPageKey());
        assertTrue(read.holdsNodeHistoryRuns());
        assertSays(entries, read);
      } finally {
        read.close();
      }
    }
    return expected;
  }

  // -------------------------------------------------------------------------------------------
  // Frozen bytes, written by hand from the table of FMT-241
  // -------------------------------------------------------------------------------------------

  private static final String EMPTY = "15 00 00" // page kind 21, version 0, no flags
      + "00 01" // page key 0, revision 1
      + "0000000000000000" // no salt
      + "00 00 00 00" // no runs
      + "00"; // no short lists

  private static final String ONE_RUN = "15 00 00" + "05 ac02" // page key 5, revision 300
      + "0000000000000000" + "01 00 00 00" // one run, starting in the first quarter
      + "01 07 00 00" // one list; base 7, width 0, no deltas
      + "01" // code 1 in one bit
      + "00"; // the run starts at slot 0

  /**
   * Slots 0 and 1 [3], 2 [3, 5, 6], 3 nothing, 255 and 256 removed, 257 [1 to 11], 1000 to 1023 [3].
   */
  private static final String EVERY_SECTION = "15 00 07" // removed runs, long lists, overflow pages
      + "01 0b" // page key 1, revision 11
      + "0807060504030201" // salt
      + "04 02 00 01" // runs per quarter: 0 2 3 255 | 257 258 | none | 1000
      + "02 03 00 02 01" // two short lists; base 3, width 0; two deltas of width 1
      + "01 03" // one long list of 3 bytes
      // codes 1 2 0 4 3 0 1 in 3 bits: 001 010 000 100 011 000 001 from the lowest bit
      + "113804"
      // firsts: width 0, no byte; ends 0 0 2 in 2 bits: 00 00 10
      + "20"
      // deltas 5-3-1=1, 6-5-1=0 in 1 bit
      + "01" + "00 02 03 ff 01 02 e8" // starts
      + "0c" // long ends 0 3 in 2 bits: 11 00
      + "0b 01 00" // 11 revisions from 1 on, one block of width 0
      + "02 04 02 0500 e703" // overflow pages of slots 5 and 999, with checksums
      + "0008 0100" + "01020304 fffffffe";

  private static String hex(final String spaced) {
    return spaced.replace(" ", "");
  }

  @Test
  void bytesOfAnEmptyPageArePinned() {
    final KeyValueLeafPage page = workingPage(UNSALTED, 0, 1);
    try {
      assertEquals(hex(EMPTY), HexFormat.of().formatHex(write(UNSALTED, page)));
    } finally {
      page.close();
    }
    final KeyValueLeafPage read = read(UNSALTED, HexFormat.of().parseHex(hex(EMPTY)));
    try {
      assertSays(new Object[SLOTS], read);
    } finally {
      read.close();
    }
  }

  @Test
  void bytesOfAFullPageOfOneRunArePinned() {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, list(7));
    assertEquals(hex(ONE_RUN), HexFormat.of().formatHex(assertRoundTrip(5, 300, entries)));
  }

  @Test
  void bytesOfAPageWithEverySectionArePinned() {
    final Object[] entries = new Object[SLOTS];
    entries[0] = entries[1] = list(3);
    entries[2] = list(3, 5, 6);
    entries[255] = entries[256] = REMOVED;
    entries[257] = ascending(1, 11, 1);
    Arrays.fill(entries, 1000, SLOTS, list(3));
    final byte[] image = HexFormat.of().parseHex(hex(EVERY_SECTION));
    final KeyValueLeafPage read = read(UNSALTED, image);
    try {
      assertSays(entries, read);
      assertEquals(2, read.getReferencesMap().size());
      assertEquals(0x4000, read.getPageReference(SLOTS + 5).getKey());
      assertEquals(8, read.getPageReference(SLOTS + 999).getKey());
      assertTrue(read.getPageReference(SLOTS + 5).hasHash());
      assertEquals(0x01020304L, read.getPageReference(SLOTS + 5).getHashAsLong());
      assertEquals(0xFFFF_FFFEL, read.getPageReference(SLOTS + 999).getHashAsLong());
    } finally {
      read.close();
    }
  }

  private static Object[] alternating(final int runs) {
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < runs; slot++) {
      entries[slot] = list(1 + (slot & 1));
    }
    Arrays.fill(entries, runs, SLOTS, entries[runs - 1]);
    return entries;
  }

  @Test
  void bytesOfPagesOnBothSidesOfTheStartMapArePinned() {
    final String header = "15 00 00" + "00 02" + "0000000000000000";
    final String lists = "02 01 01 00"; // two short lists; base 1, width 1, no deltas
    final StringBuilder starts = new StringBuilder();
    for (int run = 0; run < 128; run++) {
      starts.append("%02x".formatted(run));
    }
    // Codes 1 2 1 2 in 2 bits: 01 10 01 10; firsts 0 1 in 1 bit.
    assertEquals(hex(header + "8001 00 00 00" + lists + "99".repeat(32) + "02" + starts),
        HexFormat.of().formatHex(assertRoundTrip(0, 2, alternating(128))));
    assertEquals(hex(
        header + "8101 00 00 00" + lists + "99".repeat(32) + "01" + "02" + "ff".repeat(16) + "01" + "00".repeat(111)),
        HexFormat.of().formatHex(assertRoundTrip(0, 2, alternating(129))));
    assertEquals(hex(header + "8002 8002 8002 8002" + lists + "99".repeat(256) + "02" + "ff".repeat(128)),
        HexFormat.of().formatHex(assertRoundTrip(0, 2, alternating(SLOTS))));
  }

  // -------------------------------------------------------------------------------------------
  // Round trips
  // -------------------------------------------------------------------------------------------

  @Test
  void everyWidthOfFirstsAndDeltasRoundTrips() {
    for (int width = 0; width <= 31; width++) {
      final int widest = (int) ((1L << width) - 1);
      final Object[] entries = new Object[SLOTS];
      entries[3] = list(0);
      entries[4] = list(widest);
      entries[700] = list(widest / 2 + 1);
      assertRoundTrip(9, Integer.MAX_VALUE, entries);

      // A gap of 2^(width - 1) needs `width` bits once one is taken off.
      final int gap = width == 0
          ? 1
          : (1 << width - 1) + 1;
      final Object[] gaps = new Object[SLOTS];
      gaps[0] = list(0, gap);
      gaps[511] = list(0, 1, 1 + gap);
      gaps[512] = list(2, 3);
      final byte[] image = assertRoundTrip(9, Integer.MAX_VALUE, gaps);
      assertEquals(width, NodeHistoryImage.of(9, 0, 0, gaps, NO_OVERFLOW).deltaWidth);
      assertTrue(image.length < 80, "width " + width + " takes " + image.length + " bytes");
    }
  }

  @Test
  void smallestAndLargestRevisionsRoundTrip() {
    final Object[] entries = new Object[SLOTS];
    entries[0] = list(0);
    entries[1] = list(Integer.MAX_VALUE);
    entries[2] = list(0, Integer.MAX_VALUE);
    entries[3] = list(0, 1, 2, 3, 4, 5, 6, 7, 8, Integer.MAX_VALUE);
    entries[SLOTS - 1] = list(Integer.MAX_VALUE - 1, Integer.MAX_VALUE);
    assertRoundTrip((1L << 53) - 1, Integer.MAX_VALUE, entries);
  }

  @Test
  void runsOfOneSlotRoundTrip() {
    final Object[] twoLists = new Object[SLOTS];
    final Object[] distinct = new Object[SLOTS];
    final Object[] everyOther = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      twoLists[slot] = list(slot % 2 + 1);
      distinct[slot] = ascending(slot, 10, slot + 1);
      if (slot % 2 == 1) {
        everyOther[slot] = slot % 4 == 1
            ? REMOVED
            : list(1, 2);
      }
    }
    assertRoundTrip(1, 20, twoLists);
    assertRoundTrip(1, 20, distinct);
    assertRoundTrip(1, 20, everyOther);
  }

  @Test
  void oneEntryInAnySlotIsFoundThereAndNowhereElse() {
    for (final int slot : new int[] {0, 1, 63, 64, 255, 256, 257, 511, 512, 767, 768, 1022, 1023}) {
      for (final Object entry : new Object[] {REMOVED, list(4), list(4, 9), ascending(1, 40, 3)}) {
        final Object[] entries = new Object[SLOTS];
        entries[slot] = entry;
        assertRoundTrip(2, 200, entries);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {10, 11, 12, 31, 32, 33, 64, 127, 128, 129, 200, 256, 257, 1000, 3000})
  void listsOnBothSidesOfTheShortLimitRoundTrip(final int length) {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, 10, 300, ascending(1, length, 1));
    entries[301] = ascending(5, length, 2);
    entries[302] = list(5);
    assertRoundTrip(3, 20_000, entries);
  }

  /** The inline limit stays where the slotted page has it: 1,023 bytes of record image. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aListBeyondTheInlineLimitGoesToAnOverflowPage(final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("node-history").useDeweyIDs(deweyIds).saltRecordPages(false).build();
    // Two varints of 2 bytes, twelve full blocks of 81 and one of 41.
    final int[] fits = wide(401);
    final int[] tooLarge = wide(402);
    assertEquals(Constants.MAX_RECORD_SIZE - 6, NodeHistoryImage.packed(fits).length, "fixture: the longest list");
    assertTrue(NodeHistoryImage.packed(tooLarge).length > Constants.MAX_RECORD_SIZE - 6, "fixture: one too long");
    assertRoundTrip(1, 7, entriesOf(fits));

    final Object[] entries = entriesOf(tooLarge);
    entries[901] = list(1, 2);
    final KeyValueLeafPage page = workingPage(config, 1, 7, entries, false);
    try {
      write(config, page);
      final Map<Long, PageReference> references = page.getReferencesMap();
      assertEquals(1, references.size());
      references.get(SLOTS + 900L).setKey(4712);

      final SortedMap<Integer, Long> overflow = new TreeMap<>(Map.of(900, 4712L));
      entries[900] = null;
      final byte[] image = write(config, page);
      assertArrayEquals(NodeHistoryImage.of(1, 7, 0, entries, overflow).bytes(), image,
          "the page is written again once the overflow page has its key");
      final KeyValueLeafPage read = read(config, image);
      try {
        assertSays(entries, read);
        assertEquals(4712, read.getPageReference(SLOTS + 900L).getKey());
      } finally {
        read.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  void theChecksumsOfOverflowPagesAreWrittenBehindTheirKeys() {
    final int[] tooLarge = wide(402);
    final Object[] entries = entriesOf(tooLarge);
    entries[901] = tooLarge;
    final KeyValueLeafPage page = workingPage(UNSALTED, 1, 7, entries, false);
    try {
      write(UNSALTED, page); // moves both lists to overflow pages, which are not written yet
      page.getReferencesMap().get(SLOTS + 900L).setKey(4712);
      page.getReferencesMap().get(SLOTS + 900L).setOverflowHash(0x01020304L);
      page.getReferencesMap().get(SLOTS + 901L).setKey(4720);
      assertThrows(IllegalStateException.class, () -> write(UNSALTED, page), "only one of two has a checksum");
      page.getReferencesMap().get(SLOTS + 901L).setOverflowHash(0L);
      final NodeHistoryImage expected =
          NodeHistoryImage.of(1, 7, 0, new Object[SLOTS], new TreeMap<>(Map.of(900, 4712L, 901, 4720L)));
      expected.overflowForm = 4;
      expected.overflowHashes = new long[] {0x01020304L, 0};
      assertArrayEquals(expected.bytes(), write(UNSALTED, page));
    } finally {
      page.close();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  void frameNumberWidthIsTheSmallestForEveryBoundary(final int width) {
    final long smallest = 1L << ((width - 1) * 8);
    final long largest = width == 8
        ? Long.MAX_VALUE / 8
        : (1L << (width * 8)) - 1;
    for (final long number : new long[] {smallest, largest}) {
      final long key = number * 8;
      try (KeyValueLeafPage page = workingPage(UNSALTED, 1, 7)) {
        page.setPageReference(SLOTS + 5L, new PageReference().setKey(8));
        page.setPageReference(SLOTS + 900L, new PageReference().setKey(key));
        final NodeHistoryImage expected =
            NodeHistoryImage.of(1, 7, 0, new Object[SLOTS], new TreeMap<>(Map.of(5, 8L, 900, key)));
        assertEquals(width, expected.overflowWidth);
        final byte[] image = write(UNSALTED, page);
        assertArrayEquals(expected.bytes(), image);
        for (final KeyValueLeafPage read : List.of(read(UNSALTED, image), readFromArray(UNSALTED, image))) {
          try (read) {
            assertEquals(8, read.getPageReference(SLOTS + 5L).getKey());
            assertEquals(key, read.getPageReference(SLOTS + 900L).getKey());
          }
        }
      }
    }
  }

  private static Object[] entriesOf(final int[] list) {
    final Object[] entries = new Object[SLOTS];
    entries[900] = list;
    return entries;
  }

  private static int[] wide(final int length) {
    return NodeHistoryPageFixture.wide(200, length);
  }

  @Test
  void aLaterEntryReplacesAnEarlierOne() {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, list(1));
    final KeyValueLeafPage page = workingPage(UNSALTED, 0, 3, entries, false);
    try {
      page.setRecord(NodeHistoryPageFixture.record(17, list(1, 3)));
      page.setRecord(NodeHistoryPageFixture.record(18, REMOVED));
      entries[17] = list(1, 3);
      entries[18] = REMOVED;
      assertArrayEquals(NodeHistoryImage.of(0, 3, 0, entries, NO_OVERFLOW).bytes(), write(UNSALTED, page));
    } finally {
      page.close();
    }
  }

  // -------------------------------------------------------------------------------------------
  // Salt
  // -------------------------------------------------------------------------------------------

  @Test
  @Verifies("FMT-206")
  void aSaltedPageCarriesANonzeroSaltThatSurvivesReading() {
    final ResourceConfiguration salted = ResourceConfiguration.newBuilder("salted").saltRecordPages(true).build();
    final Object[] entries = new Object[SLOTS];
    entries[8] = list(2);
    final KeyValueLeafPage page = workingPage(salted, 0, 2, entries, false);
    try {
      final byte[] image = write(salted, page);
      long salt = 0;
      for (int i = 7; i >= 0; i--) {
        salt = salt << 8 | image[5 + i] & 0xFF;
      }
      assertNotEquals(0, salt);
      assertArrayEquals(NodeHistoryImage.of(0, 2, salt, entries, NO_OVERFLOW).bytes(), image);
      final KeyValueLeafPage read = read(salted, image);
      try {
        assertEquals(salt, PageLayout.saltForWrite(read.getSlottedPage(), true));
        assertArrayEquals(image, write(salted, read), "a page that was read writes the same image");
      } finally {
        read.close();
      }
    } finally {
      page.close();
    }
  }

  // -------------------------------------------------------------------------------------------
  // What a writer refuses
  // -------------------------------------------------------------------------------------------

  @Test
  void aListThatIsNoHistoryIsNotWritten() {
    for (final int[] list : new int[][] {{}, {3, 3}, {3, 2}, {-1}, {-1, 2}, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 11},
        {-5, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}}) {
      final Object[] entries = new Object[SLOTS];
      entries[1] = list(1);
      entries[2] = list;
      final KeyValueLeafPage page = workingPage(UNSALTED, 0, 3, entries, false);
      try {
        assertThrows(IllegalStateException.class, () -> write(UNSALTED, page), Arrays.toString(list));
      } finally {
        page.close();
      }
    }
  }

  @Test
  void aRecordOfAnotherKindIsNotWritten() {
    final KeyValueLeafPage page = workingPage(UNSALTED, 0, 3);
    try {
      page.setRecord(new FsstSymbolTableNode(4, new byte[] {1, 2, 3}));
      assertThrows(IllegalStateException.class, () -> write(UNSALTED, page));
    } finally {
      page.close();
    }
  }

  @Test
  void aPageThatWasReadIsNotModified() {
    final Object[] entries = new Object[SLOTS];
    entries[8] = list(2);
    final KeyValueLeafPage read = read(UNSALTED, NodeHistoryImage.of(0, 2, 0, entries, NO_OVERFLOW).bytes());
    try {
      final var recordValue = NodeHistoryPageFixture.record(9, list(2));
      assertThrows(IllegalStateException.class, () -> read.setRecord(recordValue));
      assertSays(entries, read);
      assertNull(read.getRecord(9));
    } finally {
      read.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aReadPageAndAMergedPageHaveTheHeaderOfARecordPage(final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("node-history").useDeweyIDs(deweyIds).saltRecordPages(true).build();
    final Object[] older = new Object[SLOTS];
    older[3] = list(1);
    older[4] = older[900] = list(1, 2);
    older[1023] = list(2);
    final Object[] newer = new Object[SLOTS];
    newer[4] = REMOVED;
    newer[5] = list(3);
    final Object[] merged = older.clone();
    merged[4] = newer[4];
    merged[5] = newer[5];
    final KeyValueLeafPage first = written(config, 6, 2, older);
    final KeyValueLeafPage second = written(config, 6, 3, newer);
    final KeyValueLeafPage alone = KeyValueLeafPage.mergeNodeHistory(List.of(second), 9);
    final KeyValueLeafPage both = KeyValueLeafPage.mergeNodeHistory(List.of(second, first), 9);
    try {
      assertHeader(config, 2, first);
      assertHeader(config, 3, second);
      assertHeader(config, 9, alone);
      assertHeader(config, 9, both);
      assertSays(older, first);
      assertSays(newer, second);
      assertSays(newer, alone);
      assertSays(merged, both);
      assertNotEquals(0, saltOf(second));
      assertEquals(0, saltOf(alone), "a merged page is no stored page");
      assertEquals(0, saltOf(both));
    } finally {
      List.of(first, second, alone, both).forEach(KeyValueLeafPage::close);
    }
  }

  private static long saltOf(final KeyValueLeafPage page) {
    return page.getSlottedPage().get(LE.LONG, PageLayout.OFF_SALT);
  }

  private static KeyValueLeafPage written(final ResourceConfiguration config, final long pageKey, final int revision,
      final Object[] entries) {
    final KeyValueLeafPage page = workingPage(config, pageKey, revision, entries, false);
    try {
      return read(config, write(config, page));
    } finally {
      page.close();
    }
  }

  @Test
  void anEncodingIsKeptOnceEveryOverflowPageHasItsKey() {
    final ResourceConfiguration salted = ResourceConfiguration.newBuilder("salted").saltRecordPages(true).build();
    final int[] tooLarge = wide(402);
    final Object[] entries = entriesOf(tooLarge);
    entries[901] = list(1, 2);
    final KeyValueLeafPage page = workingPage(salted, 1, 7, entries, false);
    try {
      write(salted, page);
      assertNull(page.getCompressedSegment(), "the overflow page has no key yet, so these bytes are not final");
      final long salt = saltOf(page);
      assertNotEquals(0, salt);

      page.getReferencesMap().get(SLOTS + 900L).setKey(4712);
      final byte[] image = write(salted, page);
      assertNotNull(page.getCompressedSegment(), "the final bytes are kept for the write that follows");
      entries[900] = null;
      final SortedMap<Integer, Long> overflow = new TreeMap<>(Map.of(900, 4712L));
      assertArrayEquals(NodeHistoryImage.of(1, 7, salt, entries, overflow).bytes(), image,
          "the page keeps the salt it drew first");
      assertArrayEquals(image, write(salted, page));
    } finally {
      page.close();
    }
  }

  @Test
  void bothPageKindsOfARecordPageWriteNodeHistoryAsRuns() {
    final Object[] entries = entriesOf(list(1, 2));
    final KeyValueLeafPage page = workingPage(UNSALTED, 1, 7, entries, false);
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      PageKind.NODE_HISTORY_PAGE.serializePage(UNSALTED, sink, page, SerializationType.DATA);
      assertArrayEquals(NodeHistoryImage.of(1, 7, 0, entries, NO_OVERFLOW).bytes(), sink.toByteArray());
    } finally {
      page.close();
    }
  }

  /** A mark that asks for a slot of an older page is no entry of this one. */
  @Test
  void aSlotMarkedForPreservationIsNotWrittenAsAnEntry() {
    final Object[] entries = entriesOf(list(1, 2));
    final KeyValueLeafPage page = workingPage(UNSALTED, 1, 7, entries, false);
    try {
      page.markSlotForPreservation(7);
      assertArrayEquals(NodeHistoryImage.of(1, 7, 0, entries, NO_OVERFLOW).bytes(), write(UNSALTED, page));
    } finally {
      page.close();
    }
  }

  /** The first page that a thread writes or merges may be a large one. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aThreadWritesAndMergesALargePageFirst(final boolean longLists) throws Exception {
    final Object[] entries = longLists
        ? largeLists(100, 200)
        : new Object[SLOTS];
    for (int slot = 0; !longLists && slot < SLOTS; slot++) {
      entries[slot] = ascending(slot, 10, 1 + slot);
    }
    final byte[] expected = NodeHistoryImage.of(1, 7, 0, entries, NO_OVERFLOW).bytes();
    final KeyValueLeafPage page = workingPage(UNSALTED, 1, 7, entries, false);
    final KeyValueLeafPage newer = read(UNSALTED, NodeHistoryImage.of(1, 8, 0, new Object[SLOTS], NO_OVERFLOW).bytes());
    final KeyValueLeafPage older = read(UNSALTED, expected);
    try {
      assertArrayEquals(expected, inNewThread(() -> write(UNSALTED, page)));
      final KeyValueLeafPage merged = inNewThread(() -> KeyValueLeafPage.mergeNodeHistory(List.of(newer, older), 8));
      try {
        assertSays(entries, merged);
      } finally {
        merged.close();
      }
    } finally {
      List.of(page, newer, older).forEach(KeyValueLeafPage::close);
    }
  }

  private static <T> T inNewThread(final Callable<T> work) throws Exception {
    final FutureTask<T> task = new FutureTask<>(work);
    Thread.ofPlatform().start(task);
    return task.get();
  }

  /** Lists of about 1,000 bytes, no two alike. */
  private static Object[] largeLists(final int from, final int count) {
    final Object[] entries = new Object[SLOTS];
    for (int slot = from; slot < from + count; slot++) {
      final int[] list = wide(395);
      for (int i = 0; i < list.length; i++) {
        list[i] += slot;
      }
      entries[slot] = list;
    }
    return entries;
  }

  /**
   * Two fragments whose lanes exceed the largest frame together: the slotted page they merge into
   * keeps every entry, inline or in an overflow page, however little room is left when it is full.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aMergeBeyondTheLargestFrameKeepsEveryEntry(final boolean deweyIds) {
    final long pageKey = 5_000;
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("node-history").useDeweyIDs(deweyIds).saltRecordPages(false).build();
    final Object[] older = largeLists(400, 200);
    older[5] = list(1, 2);
    final Object[] newer = largeLists(100, 200);
    newer[6] = list(3, 4);
    final KeyValueLeafPage olderPage =
        read(config, NodeHistoryImage.of(pageKey, 7, 0, older, new TreeMap<>(Map.of(6, 96L))).bytes());
    final Object[] expected = older.clone();
    System.arraycopy(newer, 100, expected, 100, 200);
    expected[6] = newer[6];
    expected[5] = null;
    try {
      // The first list shifts what follows by some bytes, the removals by single ones.
      for (int length = 11; length < 320; length++) {
        for (int removed = 0; removed < 4; removed++) {
          newer[10] = expected[10] = wide(length);
          for (int i = 0; i < 4; i++) {
            newer[i] = expected[i] = i < removed
                ? REMOVED
                : null;
          }
          final KeyValueLeafPage newerPage =
              read(config, NodeHistoryImage.of(pageKey, 8, 0, newer, new TreeMap<>(Map.of(5, 104L))).bytes());
          final KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(List.of(newerPage, olderPage), 9);
          newerPage.close();
          try {
            assertFalse(merged.holdsNodeHistoryRuns(), "fixture: the lanes exceed the largest frame");
            assertEquals(104, merged.getPageReference(pageKey * SLOTS + 5).getKey(), "the newer overflow page wins");
            assertSlottedPageSays(config, expected, merged);
          } finally {
            merged.close();
          }
        }
      }
    } finally {
      olderPage.close();
    }
  }

  private static void assertSlottedPageSays(final ResourceConfiguration config, final Object[] entries,
      final KeyValueLeafPage page) {
    int spilled = 0;
    for (int slot = 0; slot < SLOTS; slot++) {
      if (entries[slot] == null) {
        continue;
      }
      final long key = page.getPageKey() * SLOTS + slot;
      final PageReference reference = page.getPageReference(key);
      final MemorySegment image;
      if (reference == null) {
        image = page.getSlot(slot);
      } else {
        spilled++;
        image = ((OverflowPage) reference.getPage()).getData();
      }
      final DataRecord said = config.recordPersister.deserialize(new MemorySegmentBytesIn(image), key, null, config);
      assertEquals(key, said.getNodeKey());
      if (entries[slot] == REMOVED) {
        assertEquals(NodeKind.DELETE, said.getKind(), "slot " + slot);
      } else {
        assertArrayEquals((int[]) entries[slot],
            assertInstanceOf(RevisionReferencesNode.class, said, "slot " + slot).getRevisions(), "slot " + slot);
      }
    }
    assertTrue(spilled > 0, "fixture: entries go to overflow pages");
  }

  /** Different lists, short and long ones in turn, some of which begin like another. */
  private static int[] distinctList(final int number) {
    return number % 2 == 0
        ? ascending(number / 8, 1 + number / 2 % 4 * 3, 5)
        : ascending(number / 8, 11 + number / 2 % 4 * 9, 5);
  }

  /** Fragments that say the same of different nodes: the merged page has every distinct list once. */
  @ParameterizedTest
  @CsvSource({"1, 0", "1, 1", "2, 0", "2, 1", "7, 0", "7, 1", "8, 0", "8, 1", "9, 0", "9, 1", "10, 0", "300, 0"})
  void aMergedPageHoldsEachListOnce(final int lists, final int first) {
    final Object[][] fragments = new Object[3][SLOTS];
    final Object[] expected = new Object[SLOTS];
    for (int i = 0; i < lists; i++) {
      expected[i] = fragments[2][i] = distinctList(first + i);
      expected[350 + i] = fragments[1][350 + i] = distinctList(first + lists - 1 - i);
      expected[700 + i] = fragments[0][700 + i] = distinctList(first + lists / 2 + i);
    }
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (final Object[] fragment : fragments) {
      pages.add(written(UNSALTED, 5, 7, fragment));
    }
    final KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(pages, 9);
    final KeyValueLeafPage whole = read(UNSALTED, NodeHistoryImage.of(5, 9, 0, expected, NO_OVERFLOW).bytes());
    try {
      assertSays(expected, merged);
      final long used = NodeHistoryFrame.LANES + PageLayout.getHeapEnd(whole.getSlottedPage());
      assertEquals(-1, whole.getSlottedPage().asSlice(0, used).mismatch(merged.getSlottedPage().asSlice(0, used)));
    } finally {
      pages.forEach(KeyValueLeafPage::close);
      whole.close();
      merged.close();
    }
  }

  /**
   * What a page under modification says is not all in its slots yet, so it is no fragment to merge.
   */
  @Test
  void aPageUnderModificationIsNotMerged() {
    final Object[] entries = new Object[SLOTS];
    entries[7] = list(1, 2);
    final KeyValueLeafPage working = workingPage(UNSALTED, 5, 7, entries, false);
    final KeyValueLeafPage encoded = written(UNSALTED, 5, 7, entries);
    try {
      final var listValue = List.of(working);
      assertThrows(IllegalArgumentException.class, () -> KeyValueLeafPage.mergeNodeHistory(listValue, 9));
      final var listValueValue = List.of(encoded, working);
      assertThrows(IllegalArgumentException.class, () -> KeyValueLeafPage.mergeNodeHistory(listValueValue, 9));
    } finally {
      working.close();
      encoded.close();
    }
  }

  /**
   * The search for a list starts where few others start: 1,024 lists in a table of 2,048 places. Were
   * the places not spread, an encode would compare each list with hundreds of others.
   */
  @Test
  void differentListsAreLookedForInDifferentPlaces() {
    // Short lists by their integers and by their bytes, and long ones.
    final BitSet[] places = {new BitSet(), new BitSet(), new BitSet()};
    for (int i = 0; i < SLOTS; i++) {
      // Lists that begin alike.
      final int[] list = {5, 6, 7 + i};
      places[0].set(NodeHistoryEncoder.placeOf(list, 0, list.length));
      places[1].set(NodeHistoryEncoder.placeOf(MemorySegment.ofArray(list), 0, 4 * list.length));
      final byte[] packed = NodeHistoryImage.packed(ascending(5, 12 + i % 4, 1 + i));
      places[2].set(NodeHistoryEncoder.placeOf(MemorySegment.ofArray(packed), 0, packed.length));
    }
    for (final BitSet hit : places) {
      // At random 806 places would be hit.
      assertTrue(hit.cardinality() > 700, "the lists start in " + hit.cardinality() + " places");
    }
  }

  /** Entries of every kind in runs of up to {@code longest} slots, over the borders of words. */
  private static Object[] mixedRuns(final int first, final int longest) {
    final Object[] entries = new Object[SLOTS];
    int slot = first;
    for (int run = first; slot < SLOTS; run++) {
      final Object entry = switch (run % 7) {
        case 0 -> null;
        case 1 -> REMOVED;
        default -> distinctList(run % 40);
      };
      for (int i = 0; i <= run * 31 % longest && slot < SLOTS; i++) {
        entries[slot++] = entry;
      }
    }
    return entries;
  }

  /** Every way in which runs, the slots asked for and the entries that are there can meet. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void entriesMoveFromAReadPageIntoAWorkingPage(final boolean deweyIds) {
    final Object[] none = new Object[SLOTS];
    final Object[] oneRun = new Object[SLOTS];
    Arrays.fill(oneRun, list(4, 9));
    final Object[] single = new Object[SLOTS];
    single[0] = list(1);
    single[63] = REMOVED;
    single[64] = ascending(3, 40, 7);
    single[1023] = list(2, 3);
    final List<Object[]> pages =
        List.of(none, oneRun, single, alternating(SLOTS), mixedRuns(5, 1), mixedRuns(0, 9), mixedRuns(70, 200));
    final long[] all = new long[SLOTS / Long.SIZE];
    Arrays.fill(all, -1L);
    final long[] some = new long[SLOTS / Long.SIZE];
    for (int word = 0; word < some.length; word++) {
      some[word] = switch (word % 4) {
        case 0 -> 0x5555_5555_5555_5555L;
        case 1 -> 0L;
        case 2 -> -1L;
        default -> 0x8000_00FF_FF00_0001L;
      };
    }
    for (final Object[] entries : pages) {
      for (final Object[] before : pages) {
        assertEntriesMove(deweyIds, entries, before, all, 64);
        assertEntriesMove(deweyIds, entries, before, some, 1023);
        assertEntriesMove(deweyIds, entries, before, new long[SLOTS / Long.SIZE], 0);
      }
    }
  }

  /** What a newer fragment says stays, also inside a run of which a part goes to overflow pages. */
  @Test
  void aNewerEntryInARunThatSpillsStays() {
    final Object[][] fragments = new Object[2][SLOTS];
    final Object[] expected = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      final int[] list = wide(395);
      for (int i = 0; i < list.length; i++) {
        list[i] += slot / 3;
      }
      expected[slot] = fragments[slot / 512][slot] = list;
      if (slot >= 512 && slot % 3 == 1) {
        expected[slot] = fragments[0][slot] = list(slot, slot + 5_000);
      }
    }
    final KeyValueLeafPage newer = read(UNSALTED, NodeHistoryImage.of(5, 8, 0, fragments[0], NO_OVERFLOW).bytes());
    final KeyValueLeafPage older = read(UNSALTED, NodeHistoryImage.of(5, 7, 0, fragments[1], NO_OVERFLOW).bytes());
    final KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(List.of(newer, older), 9);
    try {
      assertSlottedPageSays(UNSALTED, expected, merged);
      assertFalse(merged.getReferencesMap().isEmpty(), "the merged page has room for every list");
    } finally {
      List.of(newer, older, merged).forEach(KeyValueLeafPage::close);
    }
  }

  /** Of a run for which the largest frame has room in part, only the rest goes to overflow pages. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void aRunThatFitsInPartSpillsTheRest(final int listsInFront) {
    final Object[][] fragments = new Object[2][SLOTS];
    final Object[] expected = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      // First single lists, then runs of three.
      final int number = slot < listsInFront
          ? slot
          : (slot - listsInFront) / 3 + listsInFront;
      final int[] list = wide(395);
      for (int i = 0; i < list.length; i++) {
        list[i] += number;
      }
      expected[slot] = fragments[slot / 512][slot] = list;
    }
    final KeyValueLeafPage newer = read(UNSALTED, NodeHistoryImage.of(5, 8, 0, fragments[0], NO_OVERFLOW).bytes());
    final KeyValueLeafPage older = read(UNSALTED, NodeHistoryImage.of(5, 7, 0, fragments[1], NO_OVERFLOW).bytes());
    final KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(List.of(newer, older), 9);
    try {
      assertSlottedPageSays(UNSALTED, expected, merged);
      final MemorySegment frame = merged.getSlottedPage();
      final int room =
          KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY - PageLayout.HEAP_START - PageLayout.getHeapEnd(frame);
      assertTrue(room < PageLayout.getDirDataLength(frame, 0),
          "a list went to an overflow page, but " + room + " bytes are left");
    } finally {
      List.of(newer, older, merged).forEach(KeyValueLeafPage::close);
    }
  }

  /**
   * The working page grows while the entries move into it, wherever the end of its memory falls in
   * the image of a list.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWorkingPageGrowsForEntriesThatMove(final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final long pageKey = 3;
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      // About 20 KB in long lists, then 46 KB in lists of ten: together more than 64 KB.
      entries[slot] = NodeHistoryPageFixture.wide(slot, slot < 20
          ? 390
          : 10);
    }
    // The image of a list of ten has 46 bytes: each growth moves the end by two or three of them.
    for (int length = 300; length < 330; length++) {
      entries[0] = NodeHistoryPageFixture.wide(0, length);
      final KeyValueLeafPage page = read(config, NodeHistoryImage.of(pageKey, 12, 0, entries, NO_OVERFLOW).bytes());
      final KeyValueLeafPage working = workingPage(config, pageKey, 12);
      try {
        final long before = working.getSlottedPage().byteSize();
        working.copyNodeHistoryRuns(page, page.getSlotBitmap());
        assertTrue(working.getSlottedPage().byteSize() > before, "fixture: the page grows");
        for (int slot = 0; slot < SLOTS; slot++) {
          assertArrayEquals((int[]) entries[slot],
              assertInstanceOf(RevisionReferencesNode.class,
                  config.recordPersister.deserialize(new MemorySegmentBytesIn(working.getSlot(slot)),
                      pageKey * SLOTS + slot, null, config)).getRevisions(),
              "slot " + slot);
        }
      } finally {
        working.close();
        page.close();
      }
    }
  }

  /** Lanes whose end meets the end of the memory frame are still read whole. */
  @Test
  void aPageThatFillsItsFrameIsReadAndCopied() {
    final int frame = 4096;
    int full = 0;
    for (int step = 0; step < 512; step++) {
      final Object[] entries = new Object[SLOTS];
      for (int slot = 0; slot < 3; slot++) {
        entries[slot] = wide(390 - slot);
      }
      // The fourth list grows by two or three bytes, the runs behind it by one or two.
      entries[3] = wide(40 + step / 2);
      for (int slot = 0; slot < step % 2 + 1; slot++) {
        entries[10 + slot] = list(1 + slot);
      }
      final KeyValueLeafPage page = read(UNSALTED, NodeHistoryImage.of(1, 7, 0, entries, NO_OVERFLOW).bytes());
      final KeyValueLeafPage copy = KeyValueLeafPage.mergeNodeHistory(List.of(page), 7);
      try {
        final int room = frame - NodeHistoryFrame.LANES - PageLayout.getHeapUsed(page.getSlottedPage());
        if (room >= 0 && room < Long.BYTES) {
          full++;
        }
        assertSays(entries, page);
        assertSays(entries, copy);
      } finally {
        page.close();
        copy.close();
      }
    }
    assertTrue(full > 0, "fixture: some page ends within a word of the end of its frame");
  }

  @Test
  void aCopyOfAReadPageSaysTheSame() {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, 100, 900, list(2, 4));
    entries[901] = ascending(1, 30, 2);
    final KeyValueLeafPage read = read(UNSALTED, NodeHistoryImage.of(6, 60, 0, entries, NO_OVERFLOW).bytes());
    final KeyValueLeafPage copy = read.deepCopy();
    read.close();
    try {
      assertTrue(copy.holdsNodeHistoryRuns());
      assertSays(entries, copy);
    } finally {
      copy.close();
    }
  }

  @Test
  void aWorkingPageHoldsNoRuns() {
    final KeyValueLeafPage page = workingPage(UNSALTED, 0, 3);
    try {
      assertFalse(page.holdsNodeHistoryRuns());
    } finally {
      page.close();
    }
  }

  /** Node history in the slotted form, which it had before it became runs, is damage. */
  @Test
  @Verifies("FMT-404")
  void nodeHistoryInTheSlottedFormIsRefused() {
    final byte[] documents = slottedImage(IndexType.DOCUMENT);
    final byte[] summary = slottedImage(IndexType.PATH_SUMMARY);
    final int indexTypeAt = Arrays.mismatch(documents, summary);
    assertEquals(IndexType.PATH_SUMMARY.getID(), summary[indexTypeAt], "fixture");
    read(UNSALTED, summary).close();
    summary[indexTypeAt] = IndexType.RECORD_TO_REVISIONS.getID();
    assertThrows(SirixIOException.class, () -> read(UNSALTED, summary));
  }

  private static byte[] slottedImage(final IndexType indexType) {
    final KeyValueLeafPage page = new KeyValueLeafPage(0, indexType, UNSALTED, 1, null, null, false);
    try {
      page.setRecord(NodeHistoryPageFixture.record(5, list(1)));
      return write(UNSALTED, page);
    } finally {
      page.close();
    }
  }

  /**
   * Work budget: a commit writes every slot of a page it changed. Neighbours mostly say the same, or
   * the same in turns, and then their list is looked for among all lists of the page only once.
   */
  @Test
  void aListThatNeighboursRepeatIsLookedForOnce() {
    final int[][] lists = {{1, 5}, IntStream.range(3, 40).map(i -> i * i).toArray(), {1, 7}};
    for (int different = 1; different <= 3; different++) {
      final Object[] entries = new Object[SLOTS];
      for (int slot = 0; slot < SLOTS; slot++) {
        entries[slot] = lists[slot % different];
      }
      final KeyValueLeafPage working = workingPage(UNSALTED, 3, 2_000, entries, false);
      try {
        write(UNSALTED, working); // which puts the records into their slots
        final NodeHistoryEncoder encoder = NodeHistoryEncoder.begin();
        encoder.add(working);
        assertEquals(different < 3
            ? different
            : SLOTS, encoder.searches(), different + " lists in turns");
      } finally {
        working.close();
      }
    }
  }
}
