/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rules 3, 5 and 6: the memory of an opened page and of a merged one, byte for byte as
 * docs/ROW_FORM_BUILD.md gives it, that all of it comes back, and the limits of a merge.
 */
@Isolated
@Verifies("FMT-272")
final class RowPageMemoryConformanceTest {

  private static final int CLASSES = FrameSlotAllocator.SIZE_CLASSES.length;

  private static int[] liveFrames() {
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    final int[] live = new int[CLASSES];
    for (int i = 0; i < CLASSES; i++) {
      live[i] = allocator.liveSlotCount(i);
    }
    return live;
  }

  private static int aligned(final int bytes) {
    return (bytes + 63) / 64 * 64;
  }

  /** The bytes of the table for rows of {@code width} slots, one behind the other from slot 0 on. */
  private static int tableBytes(final int rows, final int width, final int bodies, final int shapes,
      final int values) {
    final int slotsOfBlock = rows > 64
        ? 32
        : 64;
    final int[] starts = new int[1_024 / slotsOfBlock];
    for (int row = 0; row < rows; row++) {
      starts[row * width / slotsOfBlock]++;
    }
    final int crowded = Arrays.stream(starts).filter(count -> count > 5).map(count -> count + 1).sum();
    return 64 * starts.length + 128 * bodies + 16 * (shapes + 1) + 16 * values + 8 * crowded;
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 5, 6, 64, 65, 128, 170, 1_024})
  void theTableHasTheDocumentedSize(final int rows) {
    final int fields = Math.min(20, 1_024 / rows - 1);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(rows, fields), shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    final RowPage opened = page.rows();
    final int kinds = shapes.table().size();
    assertEquals(tableBytes(rows, fields + 1, 1, kinds, kinds * fields), opened.tableBytes());
    assertEquals(aligned(opened.bodyBytes(0)) + opened.tableBytes(), opened.usedBytes());
    page.close();
  }

  private static int bytesWithTexts(final List<List<byte @Nullable []>> columns, final IntConsumer body) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final int[] kinds = new int[columns.size()];
    Arrays.fill(kinds, PackedColumnFixture.TEXT);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, PackedColumnFixture.rows(kinds, columns), shapes), shapes.table());
    try {
      final RowPage opened = page.rows();
      body.accept(opened.bodyBytes(0));
      return opened.usedBytes() - opened.tableBytes();
    } finally {
      page.close();
    }
  }

  /** FMT-278: numbers are written out at the length of the longest one that the width allows, and a byte for the length. */
  @ParameterizedTest
  @CsvSource({"2, 1, 8, 1", "123456, 0, 1, 6", "1000, 1000, 64, 5", "-100, 1, 64, 4"})
  void aHeldPageHasNumbersAtTheLengthOfTheLongest(final long least, final long step, final int different,
      final int digits) {
    final String[] texts = new String[128];
    for (int i = 0; i < texts.length; i++) {
      texts[i] = Long.toString(least + i % different * step);
    }
    final int[] body = new int[1];
    final int used = bytesWithTexts(List.of(PackedColumnFixture.texts(texts)), bytes -> body[0] = bytes);
    assertEquals(aligned(body[0] + 2 * Long.BYTES + texts.length * (digits + 1)), used);
  }

  /** The largest code that the divisor leaves in the range of a number is no reason for more place. */
  @Test
  void aHeldPageHasTheLargestNumberOfADivisorAtItsLength() {
    final String[] texts = new String[128];
    for (int i = 0; i < texts.length; i++) {
      texts[i] = i == 0
          ? "0"
          : Long.toString((1L << 53) - i << 10);
    }
    final int[] body = new int[1];
    final int used = bytesWithTexts(List.of(PackedColumnFixture.texts(texts)), bytes -> body[0] = bytes);
    assertEquals(aligned(body[0] + 2 * Long.BYTES + texts.length * 20), used);
  }

  /** A thread opens page after page with the same arrays; a page has no place for what only the one before it had. */
  @Test
  void aHeldPageHasNoPlaceForAColumnOfThePageBefore() {
    final String[] texts = new String[128];
    for (int i = 0; i < texts.length; i++) {
      texts[i] = Integer.toString(1_000 + i);
    }
    final List<byte @Nullable []> column = PackedColumnFixture.texts(texts);
    final int used = bytesWithTexts(List.of(column), _ -> {});
    assertTrue(bytesWithTexts(List.of(column, column, column), _ -> {}) > used + texts.length);
    assertEquals(used, bytesWithTexts(List.of(column), _ -> {}));
  }

  /**
   * FMT-278: a page that is read for its numbers leaves the room for the texts of a packed column as it is, and one that is
   * read for one column of texts leaves that of the other.
   */
  @Test
  void theTextsOfAPackedColumnAreWrittenForWhoeverReadsThem() {
    final int rows = 128;
    final String[] letters = new String[rows];
    final String[] others = new String[rows];
    final List<byte @Nullable []> numbers = new ArrayList<>();
    for (int i = 0; i < rows; i++) {
      letters[i] = "id-" + Integer.toHexString(0x1000_0000 + i * 0x35_7913);
      others[i] = Integer.toString(100_000 + i * 37);
      numbers.add(RowRecordFixture.number(2, i * 11L));
    }
    final List<RowRecordFixture> records = PackedColumnFixture.rows(
        new int[] {PackedColumnFixture.TEXT, PackedColumnFixture.NUMBER, PackedColumnFixture.TEXT},
        List.of(PackedColumnFixture.texts(letters), numbers, PackedColumnFixture.texts(others)));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    try (page) {
      final RowPage opened = page.rows();
      final RowLanes lanes = RowLanes.ofField(2, -1);
      assertEquals(1, lanes.open(opened));
      final MemorySegment room =
          lanes.memory().asSlice(opened.bodyBytes(0),
          (long) opened.usedBytes() - opened.tableBytes() - opened.bodyBytes(0));
      assertTrue(room.byteSize() >= rows * (letters[0].length() + others[0].length()));
      room.fill((byte) 0x5A);
      final long[] found = new long[rows];
      lanes.lane(0, 0);
      lanes.numbers(0, found);
      assertEquals((rows - 1) * 11L, found[rows - 1]);
      assertEquals(0, written(room));

      final RowLanes ofLetters = RowLanes.ofField(1, -1);
      assertEquals(1, ofLetters.open(opened));
      ofLetters.lane(0, 0);
      ofLetters.ownTexts(0, found);
      for (int row = 0; row < rows; row++) {
        assertEquals(letters[row], new String(ofLetters.memory()
            .asSlice(found[row] & 0xFFFF_FFFFL, found[row] >>> 32)
            .toArray(ValueLayout.JAVA_BYTE), StandardCharsets.US_ASCII));
      }
      assertEquals(rows * letters[0].length(), written(room));
    }
  }

  private static int written(final MemorySegment room) {
    int written = 0;
    for (final byte one : room.toArray(ValueLayout.JAVA_BYTE)) {
      written += one == 0x5A
          ? 0
          : 1;
    }
    return written;
  }

  /** The place where the body is read to has room for half the body, the lanes and a byte for each slot. */
  @Test
  void aStoredBodyIsReadToAPlaceWithRoomForItsTable() {
    assertEquals(10_000 + 5_000 + 128 + 1_024, RowPageOpener.frameBytes(10_000));
  }

  /** A body with exactly the room for its table keeps its place, and its last bytes stay inside. */
  @ParameterizedTest
  @ValueSource(ints = {1, 40, 1_024})
  void aPlaceWithoutAByteToSpareIsEnough(final int rows) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(rows, Math.min(9, 1_024 / rows - 1));
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    final int used = page.rows().usedBytes();
    final int bodyBytes = page.rows().bodyBytes(0);
    final byte[] body = new byte[bodyBytes];
    page.rows().copyBody(0, body);
    page.close();
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment place = arena.allocate(used, 64);
      MemorySegment.copy(MemorySegment.ofArray(body), 0, place, 0, bodyBytes);
      final RowPage opened = RowPageOpener.current().open(place, bodyBytes, 0, shapes.table());
      assertEquals(used, opened.frameBytes(), "it took another place");
      final RowRecord reader = new RowRecord();
      for (final RowRecordFixture fixture : records) {
        RowPageReaderPropertyTest.requireRecord(opened, reader, fixture, 0);
      }
    }
  }

  /** 1,024 records that have nothing in common: each has a shape, and the table is larger than the body. */
  private static List<RowRecordFixture> strangers() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      records.add(new RowRecordFixture(slot, 51, new long[] {900_000 + slot, -1, -1, -1, -1}, 0, 0, slot, slot, -1, 1, null));
    }
    return records;
  }

  @Test
  void aPageWithAShapeForEachRecordIsRead() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, strangers(), shapes);
    assertEquals(1_024, shapes.table().size());
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
    final long before = page.getActualMemorySize();
    page.openRows(shapes.table());
    assertTrue(page.rows().usedBytes() > before, "the table was meant not to fit");
    final RowRecord reader = new RowRecord();
    for (final RowRecordFixture fixture : strangers()) {
      RowPageReaderPropertyTest.requireRecord(page.rows(), reader, fixture, 0);
    }
    page.close();
  }

  private static KeyValueLeafPage merged(final ShapeAppender shapes) {
    final KeyValueLeafPage slots = RowPageFixture.page(0, 3, List.of(RowRecordFixture.removed(1_000)));
    final KeyValueLeafPage rows = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(40, 9), shapes), shapes.table());
    final KeyValueLeafPage page = RowLeaf.merge(List.of(slots, rows), 3, shapes.table());
    slots.close();
    rows.close();
    assertNotNull(page.rows());
    assertNotNull(page.slottedRest());
    return page;
  }

  /** Closing a page gives back every frame, and before that the page says of which classes they are. */
  @Test
  void aClosedPageGivesBackTheFramesThatItNamed() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] small = RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(40, 9), shapes);
    final byte[] large = RowPageReaderConformanceTest.image(0, strangers(), shapes);
    final ShapeTable table = shapes.table();
    final List<Supplier<KeyValueLeafPage>> pages = List.of(() -> RowPageReaderPropertyTest.read(small),
        () -> RowPageReaderPropertyTest.read(large), () -> RowPageReaderPropertyTest.open(small, table),
        () -> RowPageReaderPropertyTest.open(large, table), () -> merged(new ShapeAppender(ShapeTable.EMPTY)), () -> {
          final KeyValueLeafPage expanded = RowPageReaderPropertyTest.open(large, table);
          expanded.getSlottedPage();
          return expanded;
        });
    for (int i = 0; i < pages.size(); i++) {
      final int[] before = liveFrames();
      final KeyValueLeafPage page = pages.get(i).get();
      final int[] open = liveFrames();
      assertFalse(Arrays.equals(before, open), "page " + i + " has no frame");
      for (int size = 0; size < CLASSES; size++) {
        assertEquals(open[size] > before[size], page.holdsFrameOfClass(size), "page " + i + ", class " + size);
      }
      page.close();
      assertArrayEquals(before, liveFrames(), "page " + i);
    }
  }

  /** The bytes of a page can end before the page does, or their storage can fail while they are taken over. */
  @Test
  void aPageWhoseBytesCannotBeReadGivesItsFrameBack() {
    final byte[] image = RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(40, 9),
        new ShapeAppender(ShapeTable.EMPTY));
    for (final Throwable failure : List.of(new IllegalStateException("the storage fails"), new OutOfMemoryError("no buffer"))) {
      final BytesIn<MemorySegment> source = new MemorySegmentBytesIn(MemorySegment.ofArray(image)) {
        @Override
        public void read(final MemorySegment target, final long offset, final int length) {
          if (failure instanceof final Error error) {
            throw error;
          }
          throw (RuntimeException) failure;
        }
      };
      source.readByte(); // the page kind
      final int[] before = liveFrames();
      assertSame(failure, assertThrows(Throwable.class, () -> RowPageImage.readPage(RowPageFixture.CONFIG, source)));
      assertArrayEquals(before, liveFrames());
    }
  }

  @Test
  void aMergeThatIsRefusedGivesItsFramesBack() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage slots = RowPageFixture.page(0, 3, List.of(RowRecordFixture.removed(1_000)));
    final KeyValueLeafPage foreign = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(4, RowPageReaderConformanceTest.objects(1, 2), shapes), shapes.table());
    final int[] before = liveFrames();
    final String message = String.valueOf(assertThrows(IllegalArgumentException.class,
        () -> RowLeaf.merge(List.of(slots, foreign), 3, shapes.table())).getMessage());
    assertEquals("Fragment 1 of page 0 is one of page 4", message);
    assertArrayEquals(before, liveFrames());
    slots.close();
    foreign.close();
  }

  /** The older fragment keeps 39 rows, each in one piece: more pieces would need a larger table. */
  @Test
  void aMergedPageHasTheDocumentedSize() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(40, 9);
    final KeyValueLeafPage old = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final KeyValueLeafPage newer = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, records.subList(0, 10), shapes), shapes.table());
    final KeyValueLeafPage page = RowLeaf.merge(List.of(newer, old), 2, shapes.table());
    final RowPage opened = page.rows();
    // One shape, but each of the two bodies has its own values for it.
    assertEquals(1, shapes.table().size());
    // It also says which shape of its body each of them is, two bytes each, in units of 16.
    assertEquals(tableBytes(40, 10, 2, 2, 18) + 16, opened.tableBytes());
    assertEquals(aligned(opened.bodyBytes(0)) + aligned(opened.bodyBytes(1)) + opened.tableBytes(), opened.usedBytes());
    assertEquals(400, opened.coveredSlots());
    page.close();
    old.close();
    newer.close();
  }

  /** Each fragment comes with the table of some revision; the merged page takes that of the reader. */
  @Test
  void aMergedPageKnowsTheShapesOfEveryFragment() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> first = RowPageReaderConformanceTest.objects(1, 3);
    final byte[] early = RowPageReaderConformanceTest.image(0, first, shapes);
    final ShapeTable shorter = shapes.table();
    final RowRecordFixture later = new RowRecordFixture(900, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 7, 7, -1, 1,
        null);
    final byte[] late = RowPageReaderConformanceTest.image(0, List.of(later), shapes);
    final KeyValueLeafPage one = RowPageReaderPropertyTest.open(early, shorter);
    final ShapeTable longer = shapes.table();
    final KeyValueLeafPage two = RowPageReaderPropertyTest.open(late, longer);
    assertTrue(shorter.size() < longer.size());
    for (final List<KeyValueLeafPage> order : List.of(List.of(one, two), List.of(two, one))) {
      final KeyValueLeafPage page = RowLeaf.merge(order, 2, longer);
      assertSame(longer, page.rows().shapes());
      final RowRecord reader = new RowRecord();
      RowPageReaderPropertyTest.requireRecord(page.rows(), reader, first.get(2), 0);
      RowPageReaderPropertyTest.requireRecord(page.rows(), reader, later, 0);
      page.close();
    }
    one.close();
    two.close();
  }

  /**
   * A cached fragment was opened by a reader of a history that a truncation has cut off since. Its table has as
   * many shapes as that of today or more, and only the first one is the same.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 3})
  void aFragmentFromTheCacheMayKnowShapesOfAnotherHistory(final int othersCutOff) {
    final ShapeAppender cutOff = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> first = RowPageReaderConformanceTest.objects(1, 3);
    final byte[] early = RowPageReaderConformanceTest.image(0, first, cutOff);
    for (int name = 0; name < othersCutOff; name++) {
      RowPageReaderConformanceTest.image(1_024L * name, List.of(field(100 + name, 100 + name)), cutOff);
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    RowPageReaderConformanceTest.image(0, first, shapes);
    final RowRecordFixture later = field(900, 7);
    final byte[] late = RowPageReaderConformanceTest.image(0, List.of(later), shapes);
    assertEquals(othersCutOff + 1, cutOff.table().size());
    final KeyValueLeafPage cached = RowPageReaderPropertyTest.open(early, cutOff.table());
    final KeyValueLeafPage newest = RowPageReaderPropertyTest.open(late, shapes.table());
    for (final List<KeyValueLeafPage> order : List.of(List.of(newest, cached), List.of(cached, newest))) {
      final KeyValueLeafPage page = RowLeaf.merge(order, 2, shapes.table());
      final RowRecord reader = new RowRecord();
      for (final RowRecordFixture fixture : first) {
        RowPageReaderPropertyTest.requireRecord(page.rows(), reader, fixture, 0);
      }
      RowPageReaderPropertyTest.requireRecord(page.rows(), reader, later, 0);
      page.close();
    }
    cached.close();
    newest.close();
  }

  private static RowRecordFixture field(final int slot, final int name) {
    return new RowRecordFixture(slot, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, name, name, -1, 1, null);
  }

  @Test
  void aFragmentWithAShapeThatTheReaderDoesNotKnowIsRefused() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] one = RowPageReaderConformanceTest.image(0, List.of(field(1, 1)), shapes);
    final ShapeTable shorter = shapes.table();
    final byte[] two = RowPageReaderConformanceTest.image(0, List.of(field(2, 2)), shapes);
    final KeyValueLeafPage known = RowPageReaderPropertyTest.open(one, shapes.table());
    final KeyValueLeafPage unknown = RowPageReaderPropertyTest.open(two, shapes.table());
    final int[] before = liveFrames();
    for (final ShapeTable table : List.of(shorter, ShapeTable.EMPTY)) {
      final String message = String.valueOf(assertThrows(SirixIOException.class,
          () -> RowLeaf.merge(List.of(known, unknown), 2, table)).getMessage());
      assertTrue(message.contains("page 0") && message.contains("it has a shape that the shape table does not have"),
          message);
    }
    assertArrayEquals(before, liveFrames());
    known.close();
    unknown.close();
  }

  /** The caller may name slots as live that no row covers. */
  @Test
  void aLiveSlotWithoutARowIsIgnored() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = List.of(RowRecordFixture.removed(1), RowRecordFixture.removed(70),
        RowRecordFixture.removed(1_022));
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final long[] live = new long[16];
    Arrays.fill(live, -1);
    final RowPage merged = RowPageOpener.current().merge(List.of(page.rows()), shapes.table(), live);
    assertNotNull(merged);
    assertEquals(3, merged.coveredSlots());
    for (int slot = 0; slot < 1_024; slot++) {
      assertEquals(slot == 1 || slot == 70 || slot == 1_022, merged.covers(slot));
    }
    merged.close();
    assertNull(RowPageOpener.current().merge(List.of(page.rows()), shapes.table(), new long[16]));
    page.close();
  }

  /** A page with texts from slot 5 on, whose body has more than {@code bytes - 64} and at most {@code bytes}. */
  private static KeyValueLeafPage pageOf(final int bytes, final ShapeAppender shapes) {
    final Random random = new Random(bytes);
    int left = bytes - bytes / 100 - 200;
    while (true) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int rest = left, slot = 5; rest > 0; rest -= 900, slot++) {
        final byte[] text = new byte[Math.min(rest, 900)];
        random.nextBytes(text);
        records.add(text(slot, text));
      }
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
          RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
      final int found = page.rows().bodyBytes(0);
      if (found > bytes - 64 && found <= bytes) {
        return page;
      }
      page.close();
      left += bytes - 20 - found;
    }
  }

  private static RowRecordFixture text(final int slot, final byte[] text) {
    return new RowRecordFixture(slot, 30, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1,
        RowRecordFixture.text(text));
  }

  /** The bodies of a merged page have at most 32 MB. */
  @Test
  void theLargestMergeIsMadeAndTheNextOneRefused() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final int bodyBytes = 1 << 16;
    final int pages = RowPageOpener.MAX_MERGED_BYTES / bodyBytes;
    final KeyValueLeafPage page = pageOf(bodyBytes, shapes);
    final List<RowPage> fragments = new ArrayList<>(Collections.nCopies(pages, page.rows()));
    // One slot may be live in one fragment only, but the size does not depend on that.
    final long[] live = new long[(pages + 1) * 16];
    for (int i = 0; i < pages; i++) {
      live[i * 16] = 1L << 5;
    }
    final RowPage largest = RowPageOpener.current().merge(fragments, shapes.table(), live);
    assertNotNull(largest);
    assertEquals(pages, largest.fragments());
    largest.close();
    final KeyValueLeafPage more = pageOf(400, shapes);
    fragments.add(more.rows());
    live[pages * 16] = 1L << 5;
    final int[] before = liveFrames();
    assertThrows(IllegalArgumentException.class, () -> RowPageOpener.current().merge(fragments, shapes.table(), live));
    assertArrayEquals(before, liveFrames());
    more.close();
    page.close();
  }

  /** 640 fragments with exactly the bytes that a merged row page may have. One more, and it is slotted. */
  @Test
  void aMergeWithExactlyTheBytesOfARowPageHasRows() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    // The table of such a page has 1,200 bytes, so its size is always 48 bytes more than whole lines.
    final int size = 819 * 64 + 48;
    final int rest = RowPageOpener.MAX_MERGED_BYTES - 639 * size;
    final KeyValueLeafPage many = pageOfTexts(size, shapes);
    final KeyValueLeafPage last = pageOfTexts(rest, shapes);
    final KeyValueLeafPage more = pageOfTexts(rest + 64, shapes);
    for (final KeyValueLeafPage oldest : List.of(last, more)) {
      final List<KeyValueLeafPage> fragments = new ArrayList<>(Collections.nCopies(639, many));
      fragments.add(oldest);
      final KeyValueLeafPage page = RowLeaf.merge(fragments, 9, shapes.table());
      assertEquals(oldest == last, page.holdsRows());
      assertArrayEquals(many.getSlotAsByteArray(5), page.getSlotAsByteArray(5));
      page.close();
    }
    many.close();
    last.close();
    more.close();
  }

  private static KeyValueLeafPage pageOfTexts(final int usedBytes, final ShapeAppender shapes) {
    for (int length = usedBytes - usedBytes / 100 - 1_600;; length += 32) {
      final Random random = new Random(length);
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int left = length, slot = 5; left > 0; left -= 900, slot += 16) {
        final byte[] text = new byte[Math.min(left, 900)];
        random.nextBytes(text);
        records.add(text(slot, text));
      }
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
          RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
      final int used = page.rows().usedBytes();
      if (used == usedBytes) {
        return page;
      }
      page.close();
      assertTrue(used < usedBytes, "no page has " + usedBytes + " bytes");
    }
  }

  /** A body takes its bytes rounded up to a whole line, also when it ends with one or a byte before or behind. */
  @Test
  void aBodyTakesWholeLines() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final boolean[] rests = new boolean[64];
    for (int length = 100; length < 164; length++) {
      final byte[] text = new byte[length];
      new Random(length).nextBytes(text);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
          RowPageReaderConformanceTest.image(0, List.of(text(5, text)), shapes), shapes.table());
      final int bodyBytes = page.rows().bodyBytes(0);
      rests[bodyBytes % 64] = true;
      assertEquals(aligned(bodyBytes) + page.rows().tableBytes(), page.rows().usedBytes(), "body of " + bodyBytes);
      page.close();
    }
    for (int rest = 0; rest < 64; rest++) {
      assertTrue(rests[rest], "no body of " + rest + " bytes in its last line");
    }
  }

  /** Fragments that are larger than one row page may be: the page has every record, in the slotted form. */
  @Test
  void aMergeOfMoreThanARowPageCanHaveKeepsEveryRecord() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<KeyValueLeafPage> fragments = new ArrayList<>();
    // Every text is small, but each of the 400 fragments has 95 kB of them for the same 100 slots.
    final byte[] text = new byte[950];
    new Random(1).nextBytes(text);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      final byte[] own = text.clone();
      own[0] = (byte) i;
      records.add(text(100 + i, own));
    }
    final KeyValueLeafPage many = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final KeyValueLeafPage first = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, List.of(text(7, text)), shapes), shapes.table());
    fragments.add(first);
    fragments.addAll(Collections.nCopies(400, many));
    final KeyValueLeafPage page = RowLeaf.merge(fragments, 9, shapes.table());
    assertFalse(page.holdsRows());
    assertEquals(101, page.size());
    assertArrayEquals(text(7, text).image(0), page.getSlotAsByteArray(7));
    for (final RowRecordFixture fixture : records) {
      assertArrayEquals(fixture.image(0), page.getSlotAsByteArray(fixture.slot()));
    }
    page.close();
    many.close();
    first.close();
  }

  /** The first page that a thread opens and gives the slotted form has a large body. */
  @Test
  void theFirstPageOfAThreadMayBeLarge() throws InterruptedException {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final Random random = new Random(5);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 150; slot++) {
      final byte[] text = new byte[950];
      random.nextBytes(text);
      records.add(text(slot, text));
    }
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
      for (final RowRecordFixture fixture : records) {
        assertArrayEquals(fixture.image(0), page.getSlotAsByteArray(fixture.slot()));
      }
      page.close();
    });
    thread.setUncaughtExceptionHandler((_, thrown) -> failure.set(thrown));
    thread.start();
    thread.join();
    assertNull(failure.get());
  }

  /** Slots of slotted fragments that have no room together in one frame are still there. */
  @Test
  void slotsThatDoNotFitIntoOneFrameAreKept() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage rows = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(1, 3), shapes), shapes.table());
    final Random random = new Random(3);
    final List<KeyValueLeafPage> fragments = new ArrayList<>(List.of(rows));
    final List<RowRecordFixture> all = new ArrayList<>();
    for (int fragment = 0; fragment < 3; fragment++) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int i = 0; i < 150; i++) {
        final byte[] text = new byte[1_000];
        random.nextBytes(text);
        records.add(text(100 + 150 * fragment + i, text));
      }
      all.addAll(records);
      fragments.add(RowPageFixture.page(0, 1, records));
    }
    final List<RowRecordFixture> small = new ArrayList<>();
    for (int slot = 600; slot < 1_000; slot++) {
      // A value, and a value that is in an overflow page while the record has to stay with the page.
      small.add(slot % 2 == 0
          ? new RowRecordFixture(slot, 48, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 3, 4, -1, 1, new byte[] {1})
          : new RowRecordFixture(slot, 50, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 3, 4, -1, 1, new byte[] {2, 0}));
    }
    all.addAll(small);
    fragments.add(RowPageFixture.page(0, 1, small));
    final KeyValueLeafPage page = RowLeaf.merge(fragments, 9, shapes.table());
    assertEquals(854, page.size());
    for (final RowRecordFixture fixture : small) {
      if (fixture.kind() == 50) {
        assertArrayEquals(fixture.image(0), page.getSlotAsByteArray(fixture.slot()), "slot " + fixture.slot());
        assertEquals(8L * fixture.slot() + 512, page.getPageReference(fixture.slot()).getKey());
      }
    }
    int inOverflowPages = 0;
    for (final RowRecordFixture fixture : all) {
      final byte[] slot = page.getSlotAsByteArray(fixture.slot());
      if (slot != null) {
        assertArrayEquals(fixture.image(0), slot);
      } else {
        final PageReference reference = page.getPageReference(fixture.slot());
        assertNotNull(reference, "slot " + fixture.slot() + " is lost");
        assertInstanceOf(OverflowPage.class, reference.getPage());
        inOverflowPages++;
      }
    }
    assertTrue(inOverflowPages > 100, "everything had room");
    page.close();
    fragments.forEach(KeyValueLeafPage::close);
  }
}
