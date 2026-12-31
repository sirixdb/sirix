/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-265: what the writer of a page does beside the choice of its form. It makes one form only when that is enough to
 * know the answer, keeps the salt of the page, and gives back all memory, whatever the answer is.
 */
@Isolated
@Verifies("FMT-265")
final class RowFormWriterConformanceTest {

  private static final ResourceConfiguration SALTED = ResourceConfiguration.newBuilder("salted").build();
  private static final long PAGE = 3;
  /** The kinds of the values of a page of objects with one field. */
  private static final int NUMBER = 49;
  private static final int TEXT = 50;

  /** What a sink has already. It is no part of the page, for its size either. */
  private static final byte[] FRONT = new byte[20_000];

  private boolean both;
  private boolean rows;
  private @Nullable String declined;

  @AfterEach
  void removeTheRule() {
    DocumentPageForms.ruleOfTests = null;
  }

  private void listen() {
    DocumentPageForms.ruleOfTests = new DocumentPageForms.Rule() {
      @Override
      public int form(final long pageKey, final int revision) {
        return 0;
      }

      @Override
      public void stored(final KeyValueLeafPage page, final boolean asRows, final @Nullable String why,
          final boolean inBothForms) {
        rows = asRows;
        declined = why;
        both = inBothForms;
      }
    };
  }

  /**
   * Objects with one field each, of the same value: rows save most of it. Or values in one object that repeat what stands
   * far in front of them, which the regions of the slotted form make small and the columns of rows do not.
   */
  private static KeyValueLeafPage values(final int kind, final boolean different) {
    final Random random = new Random(kind);
    final List<RowRecordFixture> records = new ArrayList<>();
    final long first = PAGE << 10;
    final long[] repeated = random.longs(40).toArray();
    final String front = random.ints(60, 33, 123).mapToObj(Character::toString).collect(Collectors.joining());
    for (int slot = 0; slot < 1_000; slot++) {
      final long key = first + slot;
      if (slot == 0 || !different && (slot & 1) == 0) {
        records.add(new RowRecordFixture(slot, 24, new long[] {1, key + 2, slot == 0
            ? -1
            : key - 2, key + 1, key + 1}, 1, 1, 0, 0, -1, 1, null));
        continue;
      }
      final byte[] value;
      if (kind == NUMBER) {
        value = RowRecordFixture.number(3, different
            ? repeated[slot % repeated.length]
            : 7);
      } else {
        value = RowRecordFixture.text(different
            ? front + slot
            : "a".repeat(60));
      }
      records.add(new RowRecordFixture(slot, kind, new long[] {different
          ? first
          : key - 1, -1, -1, -1, -1}, 0, 0, 7, 7, -1, 1, value));
    }
    return RowPageFixture.page(PAGE, 1, records);
  }

  private static DocumentPageForms forms(final KeyValueLeafPage page, final ShapeAppender shapes,
      final boolean rowsFirst) {
    final Guess guess = new Guess();
    guess.learn(page.getCachedPopulatedCount(), rowsFirst);
    return new DocumentPageForms(() -> shapes, guess);
  }

  private static byte[] write(final ResourceConfiguration config, final KeyValueLeafPage page, final boolean disposable) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    sink.write(FRONT);
    if (disposable) {
      PageKind.KEYVALUELEAFPAGE.serializeDisposablePage(config, sink, page, SerializationType.DATA);
    } else {
      PageKind.KEYVALUELEAFPAGE.serializePage(config, sink, page, SerializationType.DATA);
    }
    final byte[] all = sink.toByteArray();
    assertArrayEquals(FRONT, Arrays.copyOf(all, FRONT.length));
    return Arrays.copyOfRange(all, FRONT.length, all.length);
  }

  /** The regions of the slotted form say how many bytes the values need. If that is too much no row form is made. */
  @ParameterizedTest
  @ValueSource(ints = {NUMBER, TEXT})
  void aPageWhoseValuesAreTooLargeIsNotEncodedAsRows(final int kind) {
    listen();
    try (final KeyValueLeafPage page = values(kind, true)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), false));
      write(RowPageFixture.CONFIG, page, false);
      assertFalse(rows);
      assertNotNull(declined);
      assertFalse(both, "the row form was made to know it");
    }
  }

  /** The other way round: the slotted form is not finished once its least size is enough for the row form. */
  @ParameterizedTest
  @ValueSource(ints = {NUMBER, TEXT})
  void aPageOfEqualValuesIsNotEncodedInTheSlottedForm(final int kind) {
    listen();
    try (final KeyValueLeafPage page = values(kind, false)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), true));
      write(RowPageFixture.CONFIG, page, false);
      assertTrue(rows);
      assertFalse(both, "the slotted form was made to know it");
    }
  }

  /** An Integer or a Long, each with few different values, but far from those of the other type. */
  private static byte[] numberOfEitherType(final int number) {
    return RowRecordFixture.number(2 + number % 2, number % 2 * (1L << 61) + number % 7);
  }

  /**
   * The numbers of a path are a column for each type, and the least size of the row form is that of these columns. As one
   * column each number would need 62 bits, more than the slotted form has.
   */
  @Test
  void theNumbersOfAPathAreAColumnForEachType() {
    listen();
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_000; slot += 2) {
      final long key = (PAGE << 10) + slot;
      records.add(new RowRecordFixture(slot, 24, new long[] {1, key + 2, slot == 0
          ? -1
          : key - 2, key + 1, key + 1}, 1, 1, 0, 0, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, NUMBER, new long[] {key, -1, -1, -1, -1}, 0, 0, 7, 7, -1, 1,
          numberOfEitherType(slot / 2)));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(PAGE, 1, records)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), false));
      write(RowPageFixture.CONFIG, page, false);
      assertTrue(rows, declined);
    }
  }

  @Test
  void aPageCanHaveANumberInEverySlot() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      records.add(new RowRecordFixture(slot, NUMBER, new long[] {(PAGE << 10) - 1, -1, -1, -1, -1}, 0, 0, 7, 7, -1, 1,
          numberOfEitherType(slot)));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(PAGE, 1, records);
        final KeyValueLeafPage same = RowPageFixture.page(PAGE, 1, records)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), false));
      assertTrue(write(RowPageFixture.CONFIG, page, false).length <= slotted(same).length);
    }
  }

  private static byte[] slotted(final KeyValueLeafPage page) {
    PageKind.resetStickyCodecElectionForCurrentThread();
    return write(RowPageFixture.CONFIG, page, false);
  }

  private static KeyValueLeafPage pageWith(final long pageKey, final int references, final boolean checksums,
      final int older) {
    // A removed record is the same on every page.
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, 1, List.of(RowRecordFixture.removed(1)));
    for (int slot = 2; slot < 2 + references; slot++) {
      final PageReference reference = new PageReference().setKey(4_096L * slot);
      if (checksums) {
        reference.setOverflowHash(77L * slot);
      }
      page.setPageReference((pageKey << 10) + slot, reference);
    }
    if (older > 0) {
      page.setOlderFragmentChecksums(new Random(older).longs(older).toArray());
    }
    return page;
  }

  /**
   * The least size of the slotted form has everything of a page that is not in its body: each reference with its
   * checksum, the checksums of the older fragments, the page key. So it is as far from the image for every such page.
   */
  @Test
  void theLeastSizeOfTheSlottedFormGrowsWithTheImage() {
    for (final boolean checksums : new boolean[] {false, true}) {
      for (final int references : new int[] {0, 1, 2, 7, 500}) {
        for (final int older : new int[] {0, 1, 5}) {
          long left = -1;
          for (final long pageKey : new long[] {0, 1, 300, 1L << 30}) {
            try (final KeyValueLeafPage page = pageWith(pageKey, references, checksums, older)) {
              final long least = RowFormChoice.bytesWithoutBody(page, Integer.BYTES);
              final long image = slotted(page).length;
              final String where = "page " + pageKey + ", " + references + " references, checksums " + checksums + ", "
                  + older + " older fragments: " + least + " of " + image;
              // Beside the body of one record, slots of overflow pages have a bitmap.
              assertTrue(least <= image && image - least < 192, where);
              assertTrue(left < 0 || left == image - least, where);
              left = image - least;
              assertEquals(least + 1_000, RowFormChoice.bytesWithoutBody(page, Integer.BYTES + 1_000), where);
            }
          }
        }
      }
    }
  }

  /** The kind of a page in the file is no other way to write a page. */
  @Test
  void theKindOfARowPageWritesADocumentPage() {
    try (final KeyValueLeafPage page = values(TEXT, false)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), true));
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      PageKind.ROW_PAGE.serializePage(SALTED, sink, page, SerializationType.DATA);
      assertArrayEquals(rowImage(page, saltOf(page)), sink.toByteArray());
    }
  }

  /** The counters that a page keeps beside its header are those of the header. A page that is not sure of them is not stored. */
  @Test
  void aPageWhoseCountersDifferFromItsHeaderIsNotWritten() {
    try (final KeyValueLeafPage page = values(TEXT, true)) {
      final MemorySegment header = page.getSlottedPage();
      PageLayout.setHeapUsed(header, PageLayout.getHeapUsed(header) + 1);
      assertThrows(AssertionError.class, () -> write(RowPageFixture.CONFIG, page, false));
      PageLayout.setHeapUsed(header, PageLayout.getHeapUsed(header) - 1);
    }
  }

  private static long saltOf(final KeyValueLeafPage page) {
    return page.getSlottedPage().get(ValueLayout.JAVA_LONG_UNALIGNED, PageLayout.OFF_SALT);
  }

  private static byte[] rowImage(final KeyValueLeafPage page, final long salt) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    assertNull(RowFormChoice.write(sink, SALTED, page, salt, new ShapeAppender(ShapeTable.EMPTY),
        RowPageRoundTrip.ALWAYS, 0));
    return sink.toByteArray();
  }

  /** The page of a transaction keeps its salt, so that its image is the same each time. A copy to be dropped gets none. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRowPageHasASaltThatStaysWithAPageThatIsKept(final boolean disposable) {
    try (final KeyValueLeafPage page = values(TEXT, false)) {
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), true));
      assertEquals(0, saltOf(page));
      final byte[] image = write(SALTED, page, disposable);
      assertEquals(22, image[0]);
      final long salt = saltOf(page);
      final byte[] withoutSalt = rowImage(page, 0);
      assertEquals(withoutSalt.length + Long.BYTES, image.length, "a salt is in the image");
      if (disposable) {
        assertEquals(0, salt);
      } else {
        assertNotEquals(0, salt);
        assertArrayEquals(rowImage(page, salt), image);
      }
    }
  }

  /** The frames of all sizes and the scratch buffers that someone has. */
  private static long liveFrames() {
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    long live = allocator.scratchStats().totalLentBuffers();
    for (int i = 0; i < FrameSlotAllocator.SIZE_CLASSES.length; i++) {
      live += allocator.liveSlotCount(i);
    }
    return live;
  }

  /** Whatever the answer is and whichever form comes first, a page has the frames that it had, or its regions beside them. */
  @ParameterizedTest
  @CsvSource({"49, false, false", "49, false, true", "49, true, false", "49, true, true", "50, false, false",
      "50, false, true", "50, true, false", "50, true, true"})
  void theWriterKeepsNoFrame(final int kind, final boolean different, final boolean rowsFirst) {
    listen();
    long first = 0;
    for (int round = 0; round < 6; round++) {
      final KeyValueLeafPage page = values(kind, different);
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), rowsFirst));
      final long before = liveFrames();
      write(RowPageFixture.CONFIG, page, false);
      assertEquals(!different, rows);
      if (rows) {
        assertEquals(before, liveFrames(), "frames of regions that no page has");
      }
      assertEquals(!rows, page.getRegionTable() != null, "the regions of the slotted form are for who reads the page next");
      page.close();
      if (round == 1) {
        first = liveFrames();
      }
    }
    assertEquals(first, liveFrames(), "frames after the same page four times more");
  }

  /** A page that contradicts itself refuses the commit, and leaves nothing behind either. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRefusedPageLeavesNoFrame(final boolean rowsFirst) {
    long first = 0;
    for (int round = 0; round < 6; round++) {
      final KeyValueLeafPage page = values(TEXT, false);
      page.setDocumentPageForms(forms(page, new ShapeAppender(ShapeTable.EMPTY), rowsFirst));
      page.setPageReference(1, new PageReference().setKey(4_096));
      assertThrows(IllegalStateException.class, () -> write(RowPageFixture.CONFIG, page, false));
      page.close();
      if (round == 1) {
        first = liveFrames();
      }
    }
    assertEquals(first, liveFrames());
  }

  /** A thread has its scratch space for its whole life, but not the page it wrote last. */
  @Test
  void theWriterKeepsNoPage() throws InterruptedException {
    final WeakReference<ShapeAppender> shapes = writtenPage();
    for (int i = 0; i < 50 && shapes.get() != null; i++) {
      System.gc();
      Thread.sleep(10);
    }
    assertNull(shapes.get(), "the last page or its table is still held");
  }

  private static WeakReference<ShapeAppender> writtenPage() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage page = values(TEXT, false)) {
      page.setDocumentPageForms(forms(page, shapes, true));
      write(RowPageFixture.CONFIG, page, false);
    }
    return new WeakReference<>(shapes);
  }
}
