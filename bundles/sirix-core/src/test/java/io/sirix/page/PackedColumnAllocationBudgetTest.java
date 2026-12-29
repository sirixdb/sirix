/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-278 and FMT-271: a page whose text columns are packed in every form is written, given back and read into a buffer
 * without an allocation, a text that is asked for is the only object of its read, and opening the page allocates the
 * same whatever its texts are.
 */
@Isolated
@Verifies("FMT-278")
@Verifies("FMT-271")
final class PackedColumnAllocationBudgetTest {

  private static final int OPERATIONS = 200;
  private static final int TEXT = 50;
  private static final int NUMBER = 49;
  private static final int[] KINDS = {TEXT, TEXT, TEXT, TEXT, TEXT, NUMBER, NUMBER};
  private static final int LETTERS = 24;
  /** The head of an array and its length, and whole eight bytes. */
  private static final int ARRAY_BYTES = 16;
  /** What a second frame allocates for its view when the texts do not fit behind the body. */
  private static final int SECOND_FRAME = 200;

  private static List<RowRecordFixture> records(final int rows) {
    final Random random = new Random(5);
    final List<List<byte @Nullable []>> columns = new ArrayList<>();
    for (int column = 0; column < KINDS.length; column++) {
      columns.add(new ArrayList<>());
    }
    for (int row = 0; row < rows; row++) {
      final StringBuilder letters = new StringBuilder();
      while (letters.length() < LETTERS) {
        letters.append(Character.forDigit(random.nextInt(16), 16));
      }
      columns.get(0).addAll(PackedColumnFixture.texts(letters.toString()));
      columns.get(1).addAll(PackedColumnFixture.texts(row % 2 == 0
          ? "0f3a9c5e77b1d204c0ffee00"
          : "deadbeef0123456789abcdef"));
      columns.get(2).addAll(PackedColumnFixture.texts(Long.toString(random.nextLong())));
      columns.get(3).addAll(PackedColumnFixture.texts(row % 2 == 0
          ? "-4611686018427387904"
          : "9223372036854775807"));
      columns.get(4).addAll(PackedColumnFixture.texts(Long.toString(7_000_000_000L + 65_536L * random.nextInt(1 << 20))));
      columns.get(5).addAll(PackedColumnFixture.decimals(random.nextInt(1_000_000) + "." + (1 + random.nextInt(9))));
      columns.get(6).addAll(PackedColumnFixture.decimals(123_456_789L * (row % 6) + 1 + "." + (row % 6 + 1)));
    }
    return PackedColumnFixture.rows(KINDS, columns);
  }

  private static KeyValueLeafPage page(final int rows) {
    return RowPageFixture.page(0, 9, records(rows));
  }

  /** 127 rows of an object and seven fields fill the page to eight slots. */
  private static KeyValueLeafPage fullPage() {
    return page(127);
  }

  private static byte[] image(final KeyValueLeafPage slotted, final ShapeAppender shapes) {
    return RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
  }

  @Test
  void thePageHasEveryPackedForm() {
    final KeyValueLeafPage slotted = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final RowPageImage image = RowPageCheck.check(image(slotted, shapes), shapes.table());
    final List<String> packed = RowPageModel.read(Arrays.copyOf(image.body(), image.bodyBytes()), 0,
        ShapeFixture.shapes(shapes.table())).sections.stream()
                                                     .filter(section -> section.startsWith("numbers")
                                                         || section.startsWith("letters"))
                                                     .toList();
    assertEquals(List.of("letters", "letters in a dictionary", "numbers", "numbers in a dictionary",
        "numbers in a dictionary of decimals", "numbers of decimals"), packed);
    slotted.close();
  }

  @Test
  void writingThePageAllocatesNothing() throws Exception {
    final KeyValueLeafPage page = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 16);
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "writing packed columns",
        OPERATIONS, 3, (operations, plantedObjects) -> {
          long bytes = 0;
          for (int i = 0; i < operations; i++) {
            sink.clear();
            if (RowFormChoice.write(sink, RowPageFixture.CONFIG, page, 7, shapes, RowPageRoundTrip.ALWAYS) != null) {
              return -1;
            }
            bytes += sink.writePosition();
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return bytes;
        });
    assertEquals(sink.writePosition() * OPERATIONS, windows.results()[0]);
    page.close();
  }

  @Test
  void givingBackAllRecordsAllocatesNothing() throws Exception {
    final KeyValueLeafPage page = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final ShapeTable table = shapes.table();
    final byte[] stored = image(page, shapes);
    final ShapeTable full = shapes.table();
    assertTrue(full.size() > table.size());
    final RowPageImage image = RowPageCheck.check(stored, full);
    final byte[] record = new byte[2_048];
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "the records of packed columns", OPERATIONS, 3, (operations, plantedObjects) -> {
          long bytes = 0;
          for (int i = 0; i < operations; i++) {
            final RowPageDecoder decoder = image.decode(full);
            for (int next = 0; next < decoder.records(); next++) {
              bytes += decoder.writeRecord(next, record);
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return bytes;
        });
    long expected = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (PageLayout.isSlotPopulated(page.getSlottedPage(), slot)) {
        expected += PageLayout.getDirDataLength(page.getSlottedPage(), slot);
      }
    }
    assertEquals(expected * OPERATIONS, windows.results()[0]);
    page.close();
  }

  private static long read(final RowPage rows, final RowRecord record, final byte[][] texts) {
    long sum = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (record.moveTo(rows, slot) == TEXT) {
        final int length = rows.copyText(record.valueReference(), texts[0]);
        sum += length;
        // The array of the length of the text, so that all of it is compared.
        System.arraycopy(texts[0], 0, texts[length], 0, length);
        sum += rows.isText(record.valueReference(), texts[length])
            ? 1
            : 1_000_000;
      }
    }
    return sum;
  }

  @Test
  void readingAndComparingEveryTextAllocatesNothing() throws Exception {
    final KeyValueLeafPage slotted = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image(slotted, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord record = new RowRecord();
    final byte[][] texts = new byte[LETTERS + 1][];
    texts[0] = new byte[64];
    for (int length = 1; length < texts.length; length++) {
      texts[length] = new byte[length];
    }
    final long once = read(rows, record, texts);
    assertTrue(once < 1_000_000, "a text is not itself");
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "reading packed texts",
        OPERATIONS, 3, (operations, plantedObjects) -> {
          long sum = 0;
          for (int i = 0; i < operations; i++) {
            sum += read(rows, record, texts);
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return sum;
        });
    assertEquals(once * OPERATIONS, windows.results()[0]);
    page.close();
    slotted.close();
  }

  private static long leastBytes(final Runnable operation) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    // The least of many: what else a thread allocates now and then does not belong to the operation.
    for (int i = 0; i < 200; i++) {
      final long before = threads.getCurrentThreadAllocatedBytes();
      operation.run();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
    }
    return least;
  }

  @Test
  void aTextIsTheOnlyObjectOfItsRead() {
    final KeyValueLeafPage slotted = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image(slotted, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord record = new RowRecord();
    final long[] length = new long[1];
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (record.moveTo(rows, slot) == TEXT) {
        final long bytes = leastBytes(() -> length[0] = rows.text(record.valueReference()).length);
        assertEquals(ARRAY_BYTES + (length[0] + 7 & -8), bytes, "slot " + slot);
      }
    }
    page.close();
    slotted.close();
  }

  @Test
  void openingAPageAllocatesNothingForItsTexts() {
    long expected = -1;
    for (final int rows : new int[] {4, 16, 64, 127}) {
      final KeyValueLeafPage slotted = page(rows);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(slotted, shapes);
      final ShapeTable table = shapes.table();
      final long bytes = leastBytes(() -> RowPageReaderPropertyTest.open(image, table).close());
      if (expected < 0) {
        expected = bytes;
      }
      // 127 rows have 505 texts to write out, which would be 16 kB as arrays.
      assertTrue(bytes <= expected + SECOND_FRAME, rows + " rows allocate " + bytes + " bytes, 4 rows " + expected);
      slotted.close();
    }
  }
}
