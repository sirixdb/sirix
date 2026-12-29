/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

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
