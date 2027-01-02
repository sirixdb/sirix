/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * FMT-265 and FMT-272: a transaction that changes a row page takes its rows as slots into the page it
 * changes, each byte for byte as it was before the page was encoded, and the row page stays as it is.
 */
@Verifies("FMT-265")
@Verifies("FMT-272")
final class RowCopyConformanceTest {

  private static final int WORDS = PageLayout.BITMAP_WORDS;

  private static KeyValueLeafPage empty(final long pageKey, final int revision) {
    return new KeyValueLeafPage(pageKey, IndexType.DOCUMENT, RowPageFixture.CONFIG, revision, null, null, false);
  }

  private static KeyValueLeafPage rows(final KeyValueLeafPage slotted) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
        RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
    assertTrue(page.holdsRowsAlone());
    return page;
  }

  private static boolean has(final long[] bitmap, final int slot) {
    return (bitmap[slot >>> 6] >>> slot & 1) != 0;
  }

  /** The slots of {@code expected} that {@code wanted} names, and no others from {@code from}. */
  private static void assertSlots(final KeyValueLeafPage expected, final long[] wanted, final KeyValueLeafPage actual) {
    int count = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (!has(wanted, slot) || !expected.hasSlot(slot)) {
        assertFalse(actual.hasSlot(slot), "slot " + slot);
        continue;
      }
      count++;
      assertArrayEquals(expected.getSlotAsByteArray(slot), actual.getSlotAsByteArray(slot), "slot " + slot);
      assertEquals(expected.getSlotNodeKindId(slot), actual.getSlotNodeKindId(slot), "kind of slot " + slot);
      final long key = (expected.getPageKey() << 10) + slot;
      assertSame(expected.isFusedOverflowDescriptor(slot), actual.isFusedOverflowDescriptor(slot));
      if (expected.isFusedOverflowDescriptor(slot)) {
        assertEquals(expected.getPageReference(key).getKey(), actual.getPageReference(key).getKey());
      }
    }
    assertEquals(count, actual.populatedSlotCount());
    assertEquals(count, actual.getCachedPopulatedCount());
  }

  @Test
  void aCopyHasTheWantedRecordsAsTheyWereAndNoOthers() {
    for (int seed = 1; seed <= 60; seed++) {
      final Random random = new Random(seed);
      final long pageKey = (long) seed - 1;
      final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, seed, RowPageFixture.random(random, pageKey));
      final KeyValueLeafPage rows = rows(slotted);
      final long[] wanted = new long[WORDS];
      final long[] others = new long[WORDS];
      for (int word = 0; word < WORDS; word++) {
        wanted[word] = random.nextLong();
        others[word] = ~wanted[word];
      }
      final long[] slots = new long[WORDS];
      rows.addRowSlotsTo(slots);
      for (int word = 0; word < WORDS; word++) {
        wanted[word] &= slots[word];
        others[word] &= slots[word];
      }
      final KeyValueLeafPage target = empty(pageKey, seed + 1);
      assertTrue(target.copyRows(rows, wanted));
      assertSlots(slotted, wanted, target);
      for (final long key : target.getReferencesMap().keySet()) {
        assertTrue(has(wanted, (int) (key & 1_023)), "the page names an overflow page for slot " + (key & 1_023));
      }
      // The others behind them, in a page that has a heap already.
      assertTrue(target.copyRows(rows, others));
      final long[] all = new long[WORDS];
      Arrays.fill(all, -1L);
      assertSlots(slotted, all, target);
      assertArrayEquals(slotted.populatedSlots(), rows.populatedSlots());
      assertTrue(rows.holdsRowsAlone(), "the row page has got a slotted form");
      target.close();
      rows.close();
      slotted.close();
    }
  }

  /** A page may have a record beside its frame and name no overflow page. The row takes the place of that record, too. */
  @Test
  void aRowTakesThePlaceOfARecordBesideTheFrame() {
    final KeyValueLeafPage slotted = RowPageFixture.page(2, 1, RowPageFixture.random(new Random(5), 2));
    final KeyValueLeafPage rows = rows(slotted);
    final long[] slots = new long[WORDS];
    rows.addRowSlotsTo(slots);
    final int[] covered = Arrays.stream(slotted.populatedSlots())
                                .filter(slot -> has(slots, slot) && slotted.getPageReference((2L << 10) + slot) == null)
                                .toArray();
    final int replaced = covered[0];
    final int kept = covered[covered.length - 1];
    final KeyValueLeafPage target = empty(2, 2);
    for (final int slot : new int[] {replaced, kept}) {
      // The record of another node: whoever finds it in place of the row reads a wrong one.
      final byte[] other = slotted.getSlotAsByteArray(covered[1]);
      target.publishSideSlot(slot,
          target.prepareSideSlot(slotted.getSlotNodeKindId(covered[1]), MemorySegment.ofArray(other), other.length));
    }
    assertTrue(target.getReferencesMap().isEmpty());
    final long[] wanted = new long[WORDS];
    wanted[replaced >>> 6] |= 1L << replaced;
    assertTrue(target.copyRows(rows, wanted));
    assertFalse(target.hasSideSlot(replaced));
    assertTrue(target.hasSideSlot(kept));
    assertEquals(1, target.getSideSlotCount());
    assertArrayEquals(slotted.getSlotAsByteArray(replaced), target.getSlotAsByteArray(replaced));
    assertEquals(slotted.getSlotNodeKindId(replaced), target.getSlotNodeKindId(replaced));
    target.close();
    rows.close();
    slotted.close();
  }

  @Test
  void aCopyCanBeWrittenAndReadAgain() {
    final Random random = new Random(3);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 4, RowPageFixture.random(random, 0));
    final KeyValueLeafPage rows = rows(slotted);
    final long[] all = new long[WORDS];
    rows.addRowSlotsTo(all);
    final KeyValueLeafPage target = empty(0, 5);
    assertTrue(target.copyRows(rows, all));
    final KeyValueLeafPage again = rows(target);
    final long[] slots = new long[WORDS];
    again.addRowSlotsTo(slots);
    assertArrayEquals(all, slots);
    assertSlots(slotted, all, again);
    again.close();
    target.close();
    rows.close();
    slotted.close();
  }

  /** A transaction that has flushed a page reads it back and puts it over what is older. */
  @Test
  void whatAPageHasInTheWantedSlotsIsReplaced() {
    for (int seed = 1; seed <= 60; seed++) {
      final Random random = new Random(seed);
      final KeyValueLeafPage older = RowPageFixture.page(7, 1, RowPageFixture.random(random, 7));
      final KeyValueLeafPage newer = RowPageFixture.page(7, 2, RowPageFixture.random(random, 7));
      final KeyValueLeafPage olderRows = rows(older);
      final KeyValueLeafPage newerRows = rows(newer);
      final KeyValueLeafPage oneByOne = empty(7, 3);
      final KeyValueLeafPage target = empty(7, 3);
      for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
        oneByOne.markSlotForPreservation(slot);
        target.markSlotForPreservation(slot);
      }
      assertArrayEquals(new int[0], target.populatedSlots(), "a slot that is only kept has no record");
      for (final KeyValueLeafPage page : List.of(older, newer)) {
        for (final int slot : page.populatedSlots()) {
          oneByOne.copySlotFromPage(page, slot);
        }
      }
      final long[] slots = new long[WORDS];
      olderRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(olderRows, slots));
      Arrays.fill(slots, 0);
      newerRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(newerRows, slots));
      final long[] all = new long[WORDS];
      Arrays.fill(all, -1L);
      assertSlots(oneByOne, all, target);
      assertEquals(oneByOne.getReferencesMap().keySet(), target.getReferencesMap().keySet());
      assertArrayEquals(oneByOne.getPreservationBitmap(), target.getPreservationBitmap());
      assertEquals(PageLayout.getHeapUsed(oneByOne.getSlottedPage()), PageLayout.getHeapUsed(target.getSlottedPage()));
      for (final KeyValueLeafPage page : List.of(oneByOne, target, olderRows, newerRows, older, newer)) {
        page.close();
      }
    }
  }

  /** A page may have been stored, and have columns, before it takes rows. What is stored next has these too. */
  @Test
  void aPageThatWasStoredIsStoredAgainWithWhatItTook() {
    for (int seed = 1; seed <= 20; seed++) {
      final KeyValueLeafPage first = RowPageFixture.page(3, 1, RowPageFixture.random(new Random(seed), 3));
      final KeyValueLeafPage second = RowPageFixture.page(3, 2, RowPageFixture.random(new Random(100L + seed), 3));
      final KeyValueLeafPage firstRows = rows(first);
      final KeyValueLeafPage secondRows = rows(second);
      final KeyValueLeafPage target = empty(3, 3);
      final long[] slots = new long[WORDS];
      firstRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(firstRows, slots));
      assertSameSlots(target, stored(target));
      Arrays.fill(slots, 0);
      secondRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(secondRows, slots));
      final KeyValueLeafPage fresh = empty(3, 3);
      for (final int slot : target.populatedSlots()) {
        fresh.copySlotFromPage(target, slot);
      }
      final KeyValueLeafPage again = stored(target);
      assertSameSlots(target, again);
      final KeyValueLeafPage expected = stored(fresh);
      again.ensureRegionsFor(-1);
      expected.ensureRegionsFor(-1);
      requireSameColumns(expected, again);
      for (final KeyValueLeafPage page : List.of(expected, again, fresh, target, secondRows, firstRows, second, first)) {
        page.close();
      }
    }
  }

  /** A page that comes from the store with its columns takes rows: the columns that it had are of no use then. */
  @Test
  void aPageThatWasReadIsStoredAgainWithWhatItTook() {
    for (int seed = 1; seed <= 20; seed++) {
      final KeyValueLeafPage first = RowPageFixture.page(3, 1, RowPageFixture.random(new Random(seed), 3));
      final KeyValueLeafPage second = RowPageFixture.page(3, 2, RowPageFixture.random(new Random(100L + seed), 3));
      final KeyValueLeafPage secondRows = rows(second);
      final KeyValueLeafPage target = stored(first);
      target.ensureRegionsFor(-1);
      final long[] slots = new long[WORDS];
      secondRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(secondRows, slots));
      final KeyValueLeafPage fresh = empty(3, 3);
      for (final int slot : target.populatedSlots()) {
        fresh.copySlotFromPage(target, slot);
      }
      // A scan of the page in memory asks for the columns, too.
      target.ensureRegionsFor(-1);
      fresh.ensureRegionsFor(-1);
      requireSameColumns(fresh, target);
      final KeyValueLeafPage again = stored(target);
      final KeyValueLeafPage expected = stored(fresh);
      again.ensureRegionsFor(-1);
      expected.ensureRegionsFor(-1);
      requireSameColumns(expected, again);
      for (final KeyValueLeafPage page : List.of(expected, again, fresh, target, secondRows, second, first)) {
        page.close();
      }
    }
  }

  /** The page that takes rows can be a page of rows itself; its own ones become slots before. */
  @Test
  void aPageOfRowsTakesRows() {
    for (int seed = 1; seed <= 20; seed++) {
      final KeyValueLeafPage older = RowPageFixture.page(7, 1, RowPageFixture.random(new Random(seed), 7));
      final KeyValueLeafPage newer = RowPageFixture.page(7, 2, RowPageFixture.random(new Random(200L + seed), 7));
      final KeyValueLeafPage newerRows = rows(newer);
      final KeyValueLeafPage target = rows(older);
      final KeyValueLeafPage oneByOne = empty(7, 3);
      for (final KeyValueLeafPage page : List.of(older, newer)) {
        for (final int slot : page.populatedSlots()) {
          oneByOne.copySlotFromPage(page, slot);
        }
      }
      final long[] slots = new long[WORDS];
      newerRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(newerRows, slots));
      assertFalse(target.holdsRowsAlone());
      assertFalse(newer.holdsRowsAlone());
      assertSameSlots(oneByOne, target);
      for (final KeyValueLeafPage page : List.of(oneByOne, target, newerRows, newer, older)) {
        page.close();
      }
    }
  }

  private static void requireSameColumns(final KeyValueLeafPage expected, final KeyValueLeafPage actual) {
    for (byte kind = 0; kind < RegionTable.KIND_COUNT; kind++) {
      assertArrayEquals(bytes(expected.regionPayload(kind)), bytes(actual.regionPayload(kind)), "region " + kind);
    }
  }

  private static byte @Nullable [] bytes(final @Nullable MemorySegment region) {
    return region == null
        ? null
        : region.toArray(ValueLayout.JAVA_BYTE);
  }

  private static void assertSameSlots(final KeyValueLeafPage expected, final KeyValueLeafPage actual) {
    assertArrayEquals(expected.populatedSlots(), actual.populatedSlots());
    for (final int slot : expected.populatedSlots()) {
      assertArrayEquals(expected.getSlotAsByteArray(slot), actual.getSlotAsByteArray(slot), "slot " + slot);
    }
  }

  /** Store a page in the slotted form and read it. */
  private static KeyValueLeafPage stored(final KeyValueLeafPage page) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    PageKind.KEYVALUELEAFPAGE.serializePage(RowPageFixture.CONFIG, sink, page, SerializationType.DATA);
    final BytesIn<?> image = Bytes.wrapForRead(sink.toByteArray());
    assertEquals(PageKind.KEYVALUELEAFPAGE.getID(), image.readByte());
    return (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePage(RowPageFixture.CONFIG, image,
        SerializationType.DATA);
  }

  /**
   * The record of a value with an overflow page is beside the frame if this is full. A row for its slot replaces it
   * there too.
   */
  @Test
  void aRecordBesideAFullFrameIsReplaced() {
    final KeyValueLeafPage large = texts(0, 276);
    final KeyValueLeafPage target = empty(0, 2);
    for (final int slot : large.populatedSlots()) {
      target.copySlotFromPage(large, slot);
    }
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 400; slot < PageLayout.SLOT_COUNT; slot++) {
      records.add(field(slot, new byte[] {2}));
    }
    final KeyValueLeafPage descriptors = RowPageFixture.page(0, 1, records);
    int beside = -1;
    for (int slot = 400; slot < PageLayout.SLOT_COUNT && beside < 0; slot++) {
      target.copySlotFromPage(descriptors, slot);
      if (target.hasSideSlot(slot)) {
        beside = slot;
      }
    }
    assertTrue(beside >= 0, "every record fits into the frame");
    // Room for the row: a shorter record for one of the long ones.
    final KeyValueLeafPage shorter = RowPageFixture.page(0, 1, List.of(field(0, RowRecordFixture.text("y"))));
    target.copySlotFromPage(shorter, 0);
    target.compactForFinalEncoding();
    assertTrue(target.hasSideSlot(beside));
    final KeyValueLeafPage small =
        RowPageFixture.page(0, 1, List.of(field(beside, RowRecordFixture.text("x"))));
    final KeyValueLeafPage smallRows = rows(small);
    final long[] slots = new long[WORDS];
    smallRows.addRowSlotsTo(slots);
    assertTrue(target.copyRows(smallRows, slots), "no room for one record");
    assertFalse(target.hasSideSlot(beside));
    assertArrayEquals(small.getSlotAsByteArray(beside), target.getSlotAsByteArray(beside));
    assertNull(target.getPageReference(beside));
    for (final KeyValueLeafPage page : List.of(smallRows, small, shorter, target, descriptors, large)) {
      page.close();
    }
  }

  private static RowRecordFixture field(final int slot, final byte[] value) {
    return new RowRecordFixture(slot, 50, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, value);
  }

  /** Pages of texts of 1,000 letters fill a frame before they have 1,024 records. */
  @Test
  void aPageWithoutRoomTakesNothing() {
    final KeyValueLeafPage first = texts(0, 200);
    final KeyValueLeafPage second = texts(300, 200);
    final KeyValueLeafPage firstRows = rows(first);
    final KeyValueLeafPage secondRows = rows(second);
    final KeyValueLeafPage target = empty(0, 2);
    final long[] slots = new long[WORDS];
    firstRows.addRowSlotsTo(slots);
    assertTrue(target.copyRows(firstRows, slots));
    final long[] more = new long[WORDS];
    secondRows.addRowSlotsTo(more);
    assertFalse(target.copyRows(secondRows, more));
    assertSlots(first, slots, target);
    // Fewer of them fit.
    final long[] some = new long[WORDS];
    some[300 >>> 6] = more[300 >>> 6];
    assertTrue(target.copyRows(secondRows, some));
    assertArrayEquals(second.getSlotAsByteArray(301), target.getSlotAsByteArray(301));
    for (final KeyValueLeafPage page : List.of(target, secondRows, firstRows, second, first)) {
      page.close();
    }
  }

  /** Fragments whose records do not fit into one page together: the page that a change starts from has all of them, those without room in pages of their own. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void rowsWithoutRoomInTheFrameAreTakenToo(final VersioningType versioning) {
    final KeyValueLeafPage older = texts(300, 200);
    final KeyValueLeafPage newer = texts(0, 200);
    final KeyValueLeafPage olderRows = rows(older);
    final KeyValueLeafPage newerRows = rows(newer);
    final ResourceSession<?, ?> session = mock(ResourceSession.class);
    when(session.getResourceConfig()).thenReturn(RowPageFixture.CONFIG);
    final StorageEngineReader reader = mock(StorageEngineReader.class);
    doReturn(session).when(reader).getResourceSession();
    when(reader.getRevisionNumber()).thenReturn(3);
    when(reader.getUberPage()).thenReturn(new UberPage(3));
    final PageContainer container = versioning.combineRecordPagesForModification(List.of(newerRows, olderRows), 2, reader,
        new PageReference().setKey(99), mock(TransactionIntentLog.class));
    final KeyValueLeafPage merged = (KeyValueLeafPage) container.getComplete();
    int behind = 0;
    for (final KeyValueLeafPage fragment : List.of(newer, older)) {
      for (final int slot : fragment.populatedSlots()) {
        if (merged.hasSlot(slot)) {
          assertArrayEquals(fragment.getSlotAsByteArray(slot), merged.getSlotAsByteArray(slot), "slot " + slot);
          assertEquals(fragment.getSlotNodeKindId(slot), merged.getSlotNodeKindId(slot), "kind of slot " + slot);
        } else {
          final OverflowPage record = (OverflowPage) merged.getPageReference(slot).getPage();
          assertTrue(new String(record.getDataBytes(), StandardCharsets.ISO_8859_1).contains(textOf(slot)), "slot " + slot);
          behind++;
        }
      }
    }
    assertEquals(400, merged.populatedSlotCount() + behind);
    assertTrue(behind > 0, "all of them have room");
    for (final KeyValueLeafPage page : List.of((KeyValueLeafPage) container.getModified(), merged, olderRows, newerRows, older, newer)) {
      page.close();
    }
  }

  /** Rows that fill a frame to its last byte have room in it: in the first one, and in the largest that there is. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rowsThatFillAFrameToItsLastByteHaveRoom(final boolean largest) {
    final int capacity = largest
        ? KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY
        : PageLayout.INITIAL_PAGE_SIZE;
    final int one = texts(0, 1).getSlotAsByteArray(0).length;
    final int room = capacity - PageLayout.HEAP_START;
    // The last two records share what is left, so that none is too large for a page.
    final int count = room / one - 1;
    final KeyValueLeafPage first = texts(0, count);
    final int left = room - PageLayout.getHeapEnd(first.getSlottedPage());
    final int half = left / 2;
    for (int more = 0; more <= 1; more++) {
      final KeyValueLeafPage last = RowPageFixture.page(0, 1,
          List.of(ofBytes(900, half), ofBytes(901, left - half + more)));
      assertEquals(left + more, PageLayout.getHeapEnd(last.getSlottedPage()));
      final KeyValueLeafPage firstRows = rows(first);
      final KeyValueLeafPage lastRows = rows(last);
      final KeyValueLeafPage target = empty(0, 2);
      final long[] slots = new long[WORDS];
      firstRows.addRowSlotsTo(slots);
      assertTrue(target.copyRows(firstRows, slots));
      Arrays.fill(slots, 0);
      lastRows.addRowSlotsTo(slots);
      assertEquals(more == 0 || !largest, target.copyRows(lastRows, slots));
      assertEquals(more == 0 || largest
          ? capacity
          : 2 * capacity, target.getSlottedPage().byteSize());
      assertEquals(more == 0 || !largest, target.hasSlot(901));
      assertArrayEquals(first.getSlotAsByteArray(count - 1), target.getSlotAsByteArray(count - 1));
      for (final KeyValueLeafPage page : List.of(target, lastRows, firstRows, last)) {
        page.close();
      }
    }
    first.close();
  }

  private static RowRecordFixture ofBytes(final int slot, final int bytes) {
    int letters = bytes - 40;
    while (true) {
      final RowRecordFixture fixture = new RowRecordFixture(slot, 30, new long[] {5_000, -1, -1, -1, -1}, 0, 0, -1, -1,
          -1, 1, RowRecordFixture.text("z".repeat(letters)));
      final int size = fixture.image(0).length;
      if (size == bytes) {
        return fixture;
      }
      letters += bytes - size;
    }
  }

  private static String textOf(final int slot) {
    return String.valueOf((char) ('a' + slot % 26)).repeat(900);
  }

  private static KeyValueLeafPage texts(final int from, final int count) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = from; slot < from + count; slot++) {
      records.add(new RowRecordFixture(slot, 30, new long[] {5_000, -1, -1, -1, -1}, 0, 0, -1, -1, -1, 1,
          RowRecordFixture.text(textOf(slot))));
    }
    return RowPageFixture.page(0, 1, records);
  }

  @Test
  void aWrongPageIsRefused() {
    final KeyValueLeafPage slotted = texts(0, 3);
    final KeyValueLeafPage rows = rows(slotted);
    final long[] slots = new long[WORDS];
    rows.addRowSlotsTo(slots);
    final KeyValueLeafPage other = empty(1, 2);
    assertThrows(IllegalArgumentException.class, () -> other.copyRows(rows, slots));
    final KeyValueLeafPage target = empty(0, 2);
    assertThrows(IllegalArgumentException.class, () -> target.copyRows(slotted, slots));
    assertTrue(target.copyRows(rows, slots));
    assertSlots(slotted, slots, target);
    for (final KeyValueLeafPage page : List.of(other, target, rows, slotted)) {
      page.close();
    }
  }
}
