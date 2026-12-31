/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.access.ResourceConfiguration;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-265, <i>a spilled page</i>, for single pages: a spilled image leaves the table as it is, and is the image that the
 * page would have had without the spill once it has the numbers of the table.
 */
@Verifies("FMT-265")
final class SpilledPageConformanceTest {

  private static final byte ROW_PAGE = PageKind.ROW_PAGE.getID();
  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  /** Without salts, which are random, images can be compared. */
  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("rows").saltRecordPages(false).build();

  private static byte[] written(final KeyValueLeafPage page, final @Nullable DocumentPageForms forms) {
    page.setCompressedSegment(null);
    page.setDocumentPageForms(forms);
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    PageKind.KEYVALUELEAFPAGE.serializePage(CONFIG, sink, page, SerializationType.DATA);
    final byte[] image = sink.toByteArray();
    assertEquals(image[0] == ROW_PAGE, page.isStoredAsRows());
    return image;
  }

  private static ShapeAppender table(final int shapes) {
    final ShapeAppender table = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < shapes; name++) {
      ShapeFixture.add(table, ShapeFixture.named(100_000 + name));
    }
    return table;
  }

  /** So many fields of one name, which says what shape they have. */
  private static KeyValueLeafPage objects(final long pageKey, final int name, final int count) {
    return objects(pageKey, name, count, 1);
  }

  private static KeyValueLeafPage objects(final long pageKey, final int firstName, final int count, final int names) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final int name = firstName + i % names;
      records.add(new RowRecordFixture(i, 50, new long[] {5_000, -1, -1, -1, -1}, 0, 0, name, name, -1, 1,
          RowRecordFixture.text("v" + i)));
    }
    return RowPageFixture.page(pageKey, 1, records);
  }

  /** Numbers of one, two and three bytes. The two sides know the shapes in other orders. */
  @ParameterizedTest
  @ValueSource(ints = {0, 5, 300, ShapeTable.MAX_SHAPES - 3_000})
  void aStoredImageIsTheOneWithoutTheSpill(final int shapesBefore) {
    final ShapeAppender table = table(shapesBefore);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final List<byte[]> images = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      final KeyValueLeafPage page = i % 3 == 0
          ? objects(i, i, 200)
          : RowPageFixture.page(i, i, RowPageFixture.random(new Random(i), i));
      final byte[] image = written(page, spill);
      if (image[0] == ROW_PAGE) {
        pages.add(page);
        images.add(image);
      } else {
        page.close();
      }
    }
    assertEquals(shapesBefore, table.table().size(), "a spilled page has added a shape");
    assertTrue(pages.size() >= 6, "only " + pages.size() + " row pages");
    boolean changed = false;
    // From the last to the first, so that the numbers of the table are others.
    for (int i = pages.size() - 1; i >= 0; i--) {
      final byte[] expected = RowPageRoundTrip.encode(CONFIG, pages.get(i), table);
      final byte[] image = images.get(i).clone();
      assertTrue(spill.store(MemorySegment.ofArray(image), table));
      assertArrayEquals(expected, image, "page " + i);
      changed |= !Arrays.equals(images.get(i), image);
      // The numbers that are known now are used for the next image of the page as well.
      final byte[] again = images.get(i).clone();
      assertTrue(spill.store(MemorySegment.ofArray(again), table));
      assertArrayEquals(expected, again);
    }
    assertTrue(changed, "both sides gave the same numbers");
    pages.forEach(KeyValueLeafPage::close);
  }

  @Test
  void anImageWithAShapeThatTheTableLacksStaysAsItIs() {
    final ShapeAppender table = table(3);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final KeyValueLeafPage other = objects(0, 7, 200);
    written(other, spill);
    final KeyValueLeafPage page = objects(1, 1, 200);
    final byte[] image = written(page, spill);
    assertEquals(ROW_PAGE, image[0]);
    final byte[] unchanged = image.clone();
    assertFalse(spill.store(MemorySegment.ofArray(image), table));
    assertArrayEquals(unchanged, image);
    assertEquals(3, table.table().size());
    // Another page adds it before the image is asked for the next time.
    final byte[] expected = RowPageRoundTrip.encode(CONFIG, page, table);
    assertTrue(spill.store(MemorySegment.ofArray(image), table));
    assertArrayEquals(expected, image);
    other.close();
    page.close();
  }

  /** The commit copies the pages of a spill file in any order. */
  @ParameterizedTest
  @ValueSource(longs = {0, 1, 2, 3, 4, 5, 6, 7})
  void theOrderInWhichPagesAreStoredDoesNotMatter(final long order) {
    final ShapeAppender table = table(4);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final List<byte[]> images = new ArrayList<>();
    for (int i = 0; i < 9; i++) {
      pages.add(objects(i, i + 1, 200));
      images.add(written(pages.get(i), spill));
    }
    final List<Integer> stored = new ArrayList<>(IntStream.range(0, 9).boxed().toList());
    if (order > 0) {
      Collections.shuffle(stored, new Random(order));
    }
    for (final int i : stored) {
      final byte[] expected = RowPageRoundTrip.encode(CONFIG, pages.get(i), table);
      assertTrue(spill.store(MemorySegment.ofArray(images.get(i)), table));
      assertArrayEquals(expected, images.get(i), "page " + i);
    }
    pages.forEach(KeyValueLeafPage::close);
  }

  @Test
  void aShapeThatTheTableHadBeforeKeepsItsNumber() {
    final ShapeAppender table = table(300);
    final KeyValueLeafPage page = objects(0, 1, 200);
    final byte[] expected = RowPageRoundTrip.encode(CONFIG, page, table);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final byte[] image = written(page, spill);
    assertArrayEquals(expected, image);
    assertTrue(spill.store(MemorySegment.ofArray(image), table));
    assertArrayEquals(expected, image);
    page.close();
  }

  /** What a spill file remembers has the size of its own shapes and not of all that the table had before. */
  @Test
  void theMemoryForTheNumbersDoesNotGrowWithTheTable() {
    final KeyValueLeafPage page = objects(0, 1, 200);
    final long[] allocated = new long[2];
    for (int warmUp = 0; warmUp < 3; warmUp++) {
      for (int large = 0; large < 2; large++) {
        final ShapeAppender table = table(large == 0
            ? 10
            : 30_000);
        final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
        final byte[] image = written(page, spill);
        RowPageRoundTrip.encode(CONFIG, page, table);
        final MemorySegment stored = MemorySegment.ofArray(image);
        final long before = THREADS.getCurrentThreadAllocatedBytes();
        assertTrue(spill.store(stored, table));
        allocated[large] = THREADS.getCurrentThreadAllocatedBytes() - before;
      }
    }
    assertEquals(allocated[0], allocated[1]);
    page.close();
  }

  /** A page whose rows are far below the limit has no slotted form made, whether its shapes are new or not. */
  @Test
  void aSpilledPageThatIsClearIsMadeInOneForm() {
    final ShapeAppender table = table(0);
    try (final ForcedForms _ = ForcedForms.counted()) {
      final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
      final long both = ForcedForms.bothForms();
      final long rows = ForcedForms.rowPages();
      for (int i = 0; i < 6; i++) {
        final KeyValueLeafPage page = regularObjects(1L + i);
        assertEquals(ROW_PAGE, written(page, spill)[0]);
        page.close();
      }
      assertEquals(6, ForcedForms.rowPages() - rows);
      assertEquals(0, ForcedForms.bothForms() - both);
    }
  }

  /** Objects with three fields, one after the other. */
  private static KeyValueLeafPage regularObjects(final long pageKey) {
    final Random random = new Random(pageKey);
    final List<RowRecordFixture> records = new ArrayList<>();
    final long first = pageKey << 10;
    for (int slot = 0; slot + 4 <= PageLayout.SLOT_COUNT; slot += 4) {
      final long object = first + slot;
      records.add(new RowRecordFixture(slot, 24, new long[] {first - 1, object - 4, object + 4, object + 1, object + 3},
          3, 3, 0, 0, -1, 1, null));
      for (int field = 1; field <= 3; field++) {
        final long[] links = {object, field == 1
            ? -1
            : object + field - 1, field == 3
                ? -1
                : object + field + 1, -1, -1};
        records.add(new RowRecordFixture(slot + field, field == 2
            ? 50
            : 49, links, 0, 0, field, field, -1, 1, field == 2
                ? RowRecordFixture.text(slot % 12 == 0
                    ? "open"
                    : "closed")
                : RowRecordFixture.number(3, random.nextInt(1_000_000))));
      }
    }
    return RowPageFixture.page(pageKey, 1, records);
  }

  /** FMT-265 lets a page have as many bytes as its slotted form, and one byte more is too much; spilled or not. */
  @Test
  void aSpilledPageAsLargeAsItsSlottedFormGetsTheRowForm() {
    int atTheLimit = 0;
    int above = 0;
    final ShapeAppender table = table(0);
    for (int count = 40; count <= 90; count++) {
      for (int alike = 0; alike <= count; alike++) {
        final KeyValueLeafPage page = texts(count, alike);
        final long saved = RowPageFixture.slottedCount(page, written(page, null).length)
            - RowPageRoundTrip.encode(CONFIG, page, table).length;
        if (saved == 0 || saved == -1) {
          final DocumentPageForms spill =
              new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
          assertEquals(saved == 0, written(page, spill)[0] == ROW_PAGE, count + " texts, alike " + alike);
          atTheLimit += saved == 0
              ? 1
              : 0;
          above += saved == 0
              ? 0
              : 1;
        }
        page.close();
      }
    }
    assertTrue(atTheLimit > 0 && above > 0, atTheLimit + " pages at the limit, " + above + " above it");
  }

  /** Texts that differ, of which some have the same front: the slotted form is smaller for these and rows for the others. */
  private static KeyValueLeafPage texts(final int count, final int alike) {
    final Random random = new Random(61L * count + alike);
    final byte[] front = new byte[40 + random.nextInt(30)];
    random.nextBytes(front);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final byte[] text = i < alike
          ? front.clone()
          : new byte[20 + random.nextInt(4)];
      if (i < alike) {
        text[text.length - 1] = (byte) i;
      } else {
        random.nextBytes(text);
      }
      records.add(new RowRecordFixture(i, 30, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1,
          RowRecordFixture.text(text)));
    }
    return RowPageFixture.page(0, 1, records);
  }

  /** The table itself would decline the page, and put what it would have saved on an account. */
  @Test
  void aSpilledPageDoesNotPayForItsShapesAndSavesNothingForOthers() {
    int declined = 0;
    for (int count = 10; count <= 400; count += 30) {
      final KeyValueLeafPage page = objects(0, 9, count, count);
      final ShapeAppender table = table(0);
      final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
      final byte[] spilled = written(page, spill);
      final ShapeAppender alone = table(0);
      final byte[] stored = written(page, new DocumentPageForms(() -> alone, new Guess()));
      if (stored[0] != ROW_PAGE && spilled[0] == ROW_PAGE) {
        declined++;
        // The page that was spilled before has left nothing that this one could use.
        assertArrayEquals(stored, written(page, new DocumentPageForms(() -> table, new Guess())));
      }
      if (stored[0] == ROW_PAGE) {
        assertEquals(ROW_PAGE, spilled[0], count + " records");
      }
      page.close();
    }
    assertTrue(declined > 0, "no page is declined only for its shapes");
  }

  @Test
  void aSpilledPageWithoutRoomForItsShapesIsAskedAgain() {
    final ShapeAppender table = table(ShapeTable.MAX_SHAPES - 1);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final KeyValueLeafPage first = objects(0, 1, 1);
    final KeyValueLeafPage second = objects(1, 2, 1);
    assertEquals(ROW_PAGE, written(first, spill)[0]);
    assertFalse(spill.hasRefusedPages());
    assertEquals(PageKind.KEYVALUELEAFPAGE.getID(), written(second, spill)[0]);
    assertTrue(spill.hasRefusedPages());
    // The first one is not stored in the end, so there is room.
    assertEquals(ROW_PAGE, written(second, new DocumentPageForms(() -> table, new Guess()))[0]);
    first.close();
    second.close();
  }

  @Test
  void onlyARowPageHasNumbers() {
    final ShapeAppender table = table(0);
    final DocumentPageForms spill = new DocumentPageForms(() -> table, new Guess()).ofSpilledPages(table.table());
    final KeyValueLeafPage page = objects(0, 1, 200);
    final byte[] slotted = written(page, null);
    assertThrows(IllegalArgumentException.class, () -> spill.store(MemorySegment.ofArray(slotted), table));
    page.close();
  }
}
