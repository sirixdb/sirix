/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265: which form a page gets, on both sides of every limit. */
@Verifies("FMT-265")
final class RowFormChoiceConformanceTest {

  private static final String NOT_EXACT = "a record is not in the form that the row form gives back";
  private static final String NO_ROW_FORM = "the resource or the index has no row form";

  private static RowRecordFixture field(final int slot, final long parent, final int kind, final byte[] value) {
    return new RowRecordFixture(slot, kind, new long[] {parent, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, value);
  }

  private static RowRecordFixture text(final byte[] value) {
    return field(5, 4, 50, value);
  }

  /** Ask for the row form; what a refusal leaves in the sink or in the shape table is a failure. */
  private static String choose(final ResourceConfiguration config, final KeyValueLeafPage page,
      final ShapeAppender shapes, final long slottedBytes) {
    final int known = shapes.table().size();
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    final String reason = RowFormChoice.write(sink, config, page, 0, shapes, slottedBytes);
    if (reason == null) {
      new RowPageRoundTrip().requireSame(page, sink.toByteArray(), shapes.table());
      return "row form";
    }
    assertEquals(0, sink.writePosition());
    assertEquals(known, shapes.table().size(), "a page in the slotted form added a shape");
    return reason;
  }

  private static String choose(final KeyValueLeafPage page) {
    try {
      return choose(RowPageFixture.CONFIG, page, new ShapeAppender(ShapeTable.EMPTY), RowPageRoundTrip.ALWAYS);
    } finally {
      page.close();
    }
  }

  private static String choose(final RowRecordFixture record) {
    return choose(RowPageFixture.page(0, 1, List.of(record)));
  }

  /** The page with the bytes of its one record as they are given. */
  private static KeyValueLeafPage raw(final byte[] image, final int slot, final int directoryKind) {
    final KeyValueLeafPage page =
        new KeyValueLeafPage(0, IndexType.DOCUMENT, RowPageFixture.CONFIG, 1, null, null);
    page.setSlotWithNodeKind(MemorySegment.ofArray(image), slot, directoryKind);
    return page;
  }

  @Test
  void aResourceWithHashesOrDeweyIdsAndAnotherIndexHaveNoRowForm() {
    final List<RowRecordFixture> records = List.of(text(RowRecordFixture.text("a")));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, records);
    assertEquals("row form", choose(RowPageFixture.CONFIG, page, shapes, RowPageRoundTrip.ALWAYS));
    assertEquals(NO_ROW_FORM, choose(ResourceConfiguration.newBuilder("rows").hashType(HashType.ROLLING).build(), page,
        shapes, RowPageRoundTrip.ALWAYS));
    assertEquals(NO_ROW_FORM, choose(ResourceConfiguration.newBuilder("rows").useDeweyIDs(true).build(), page, shapes,
        RowPageRoundTrip.ALWAYS));
    page.close();
    for (final IndexType index : IndexType.values()) {
      if (index != IndexType.DOCUMENT) {
        final KeyValueLeafPage other = new KeyValueLeafPage(0, index, RowPageFixture.CONFIG, 1, null, null);
        assertEquals(NO_ROW_FORM, choose(other), index::toString);
      }
    }
  }

  @Test
  void aPageWithoutARecordKeepsTheSlottedForm() {
    assertEquals("the page has no record", choose(RowPageFixture.page(0, 1, List.of())));
    assertEquals("row form", choose(RowRecordFixture.removed(9)));
  }

  static Stream<Arguments> limits() {
    final RowRecordFixture plain = text(RowRecordFixture.text("a"));
    final long firstKeyOfLast = ((1L << 53) - 1) << 10;
    return Stream.of(
        Arguments.of("the largest page key", RowPageFixture.page((1L << 53) - 1, 1,
            List.of(field(5, firstKeyOfLast + 4, 50, RowRecordFixture.text("a")))), "row form"),
        Arguments.of("the smallest link", RowPageFixture.page(0, 1, List.of(field(5, 0, 50, RowRecordFixture.text(
            "a")))), "row form"),
        Arguments.of("a link to key -2", RowPageFixture.page(0, 1, List.of(field(5, -2, 50, RowRecordFixture.text(
            "a")))), NOT_EXACT),
        Arguments.of("the largest inline text", RowPageFixture.page(0, 1,
            List.of(text(RowRecordFixture.text("x".repeat(1_000))))), "row form"),
        Arguments.of("a text compressed with FSST", raw(changed(plain, 1, 0), 5, 50), NOT_EXACT),
        Arguments.of("a record in the general form", raw(new byte[] {30, 2, 3, 0, 2, 4, 0, 4, 'z', 'z'}, 5, 0),
            NOT_EXACT),
        Arguments.of("an overflow text with a length",
            raw(text(new byte[] {2, 6}).image(0), 5, 50), NOT_EXACT),
        Arguments.of("an unknown kind", raw(new byte[] {54}, 5, 54), NOT_EXACT),
        Arguments.of("a kind of an XML node", raw(new byte[] {1}, 5, 1), NOT_EXACT),
        Arguments.of("the directory has another kind", raw(plain.image(0), 5, 48), NOT_EXACT));
  }

  /** The image of a record with a text, its payload flag changed. */
  private static byte[] changed(final RowRecordFixture record, final int flag, final int expected) {
    final byte[] image = record.image(0);
    final int at = image.length - 3;
    assertEquals(expected, image[at]);
    image[at] = (byte) flag;
    return image;
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("limits")
  void eachLimitHasTheFormThatTheTableSays(final String limit, final KeyValueLeafPage page, final String outcome) {
    assertEquals(outcome, choose(page), limit);
  }

  @Test
  void aNameOrPathKeyOutsideAnIntIsNotExact() {
    for (final int name : new int[] {Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE}) {
      assertEquals("row form", choose(new RowRecordFixture(5, 50, new long[] {4, -1, -1, -1, -1}, 0, 0, name,
          Math.max(0, name), -1, 1, RowRecordFixture.text("a"))));
    }
  }

  @Test
  void everyChangeOfARecordImageIsExactOrKeepsTheSlottedForm() {
    for (final RowRecordFixture record : List.of(text(RowRecordFixture.text("2024-01-01")),
        field(5, 4, 49, RowRecordFixture.number(2, 300)), field(5, 4, 48, new byte[] {1}),
        new RowRecordFixture(5, 25, new long[] {4, 9, -1, 6, 8}, 2, 3, 0, 1, -1, 1, null),
        new RowRecordFixture(5, 31, new long[] {-1, -1, -1, 6, 8}, 2, 3, 0, 0, -1, 1, null),
        new RowRecordFixture(5, 24, new long[] {Long.MAX_VALUE, Long.MAX_VALUE - 9, -1, 6, 8}, Long.MAX_VALUE, 1L << 62, 0,
            0, Integer.MIN_VALUE, Integer.MAX_VALUE, null),
        field(5, 4, 49, RowRecordFixture.number(3, Long.MIN_VALUE)), RowRecordFixture.removed(5))) {
      final byte[] image = record.image(0);
      int exact = 0;
      for (int at = 1; at < image.length; at++) {
        for (int change = 1; change < 256; change++) {
          final byte[] other = image.clone();
          other[at] ^= (byte) change;
          final KeyValueLeafPage page = raw(other, 5, record.kind());
          // choose() compares the record byte for byte with what comes back.
          final String outcome;
          try {
            outcome = choose(RowPageFixture.CONFIG, page, new ShapeAppender(ShapeTable.EMPTY), RowPageRoundTrip.ALWAYS);
          } catch (final IllegalStateException refusal) {
            assertTrue(String.valueOf(refusal.getMessage()).contains("in an overflow page"), refusal::getMessage);
            continue;
          } finally {
            page.close();
          }
          if (outcome.equals("row form")) {
            exact++;
          } else {
            assertEquals(NOT_EXACT, outcome);
          }
        }
      }
      assertTrue(image.length == 1 || (exact > 0 && exact < 255 * (image.length - 1)), record + ": " + exact);
      final int withoutLastField = image.length - Math.max(1, (70 - Long.numberOfLeadingZeros(record.descendants())) / 7);
      for (int length = 1; length < image.length; length++) {
        // Without its last field a container is one of a resource without descendant counts, and comes back so.
        assertEquals(length == withoutLastField && (record.kind() == 24 || record.kind() == 25)
            ? "row form"
            : NOT_EXACT, choose(raw(Arrays.copyOf(image, length), 5, record.kind())), record + " cut to " + length);
      }
      assertEquals(NOT_EXACT, choose(raw(Arrays.copyOf(image, image.length + 1), 5, record.kind() == 5
          ? 0
          : record.kind())), record + " with a byte more");
    }
  }

  @Test
  void theRowFormHasToSaveATenth() {
    assertTrue(RowFormChoice.isSmaller(90, 100));
    assertFalse(RowFormChoice.isSmaller(91, 100));
    assertTrue(RowFormChoice.isSmaller(89, 99));
    assertFalse(RowFormChoice.isSmaller(90, 99));
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    final ShapeAppender known = new ShapeAppender(ShapeTable.EMPTY);
    final long image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, page, known).length;
    final long shape = known.page().shapeBytes().length;
    final String declined = "the row form does not save a tenth";
    // The limit without new bytes in the shape table, and with those of the one shape.
    final long enough = (image * 10 + 8) / 9;
    assertEquals("row form", choose(RowPageFixture.CONFIG, page, known, enough));
    assertEquals(declined, choose(RowPageFixture.CONFIG, page, known, enough - 1));
    final long enoughForBoth = ((image + shape) * 10 + 8) / 9;
    assertTrue(enoughForBoth > enough);
    assertEquals(declined, choose(RowPageFixture.CONFIG, page, new ShapeAppender(ShapeTable.EMPTY), enoughForBoth - 1));
    assertEquals("row form", choose(RowPageFixture.CONFIG, page, new ShapeAppender(ShapeTable.EMPTY), enoughForBoth));
    page.close();
  }

  @Test
  void aFullShapeTableKeepsKnownShapesAndTakesNoOther() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage known = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    assertEquals("row form", choose(RowPageFixture.CONFIG, known, shapes, RowPageRoundTrip.ALWAYS));
    for (int name = 0; name < ShapeTable.MAX_SHAPES - 2; name++) {
      ShapeFixture.add(shapes, ShapeFixture.named(name));
    }
    // One is free, the page needs two: neither is added.
    final KeyValueLeafPage two = RowPageFixture.page(0, 1,
        List.of(field(5, 4, 48, new byte[] {1}), field(9, 8, 51, null)));
    assertEquals("the shape table is full", choose(RowPageFixture.CONFIG, two, shapes, RowPageRoundTrip.ALWAYS));
    final KeyValueLeafPage one = RowPageFixture.page(0, 1, List.of(field(5, 4, 48, new byte[] {1})));
    assertEquals("row form", choose(RowPageFixture.CONFIG, one, shapes, RowPageRoundTrip.ALWAYS));
    assertEquals(ShapeTable.MAX_SHAPES, shapes.table().size());
    assertEquals("the shape table is full", choose(RowPageFixture.CONFIG, two, shapes, RowPageRoundTrip.ALWAYS));
    assertEquals("row form", choose(RowPageFixture.CONFIG, known, shapes, RowPageRoundTrip.ALWAYS));
    known.close();
    one.close();
    two.close();
  }

  @Test
  void aValueInAnOverflowPageThatNobodyNamesRefusesTheCommit() {
    for (final RowRecordFixture record : List.of(text(new byte[] {2, 0}), field(5, 4, 49, new byte[] {0x7F}))) {
      assertEquals("row form", choose(record));
      final KeyValueLeafPage page = raw(record.image(0), 5, record.kind());
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      final String message = String.valueOf(assertThrows(IllegalStateException.class,
          () -> RowFormChoice.write(sink, RowPageFixture.CONFIG, page, 0, shapes, RowPageRoundTrip.ALWAYS))
              .getMessage());
      assertTrue(message.contains("slot 5 of page 0") && message.contains("the page names none"), message);
      assertEquals(0, sink.writePosition());
      assertEquals(0, shapes.table().size());
      page.close();
    }
  }

  @Test
  void aReferenceOfAnotherPageRefusesTheCommitAndOneBesideAValueKeepsTheSlottedForm() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    page.setPageReference(5, new PageReference().setKey(4_096));
    assertEquals("a record is complete and has an overflow page", choose(page));
    final KeyValueLeafPage wrong = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    wrong.setPageReference(1_029, new PageReference().setKey(4_096));
    assertThrows(IllegalStateException.class, () -> choose(wrong));
  }

  @Test
  void aReferenceWithoutARecordInItsSlotIsKept() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    page.setPageReference(7, new PageReference().setKey(4_096));
    assertEquals("row form", choose(page));
  }

  @Test
  void aRecordBesideTheHeapKeepsTheSlottedForm() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    page.setPageReference(7, new PageReference().setKey(4_096));
    final byte[] image = field(7, 4, 48, new byte[] {1}).image(0);
    page.publishSideSlot(7, page.prepareSideSlot(48, MemorySegment.ofArray(image), image.length));
    assertEquals("the page has records beside its heap, or its key is too large", choose(page));
  }

  /** A page of a store can have records that no reader has asked for, and that are not expanded yet. */
  @Test
  void aPageThatIsNotExpandedYetIsWrittenWhole() {
    final boolean enabled = ChunkedBodyConfig.setEnabledForTesting(true);
    final boolean poison = ChunkedBodyConfig.setPoisonForTesting(true);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      records.add(field(slot, 5_000, 50, RowRecordFixture.text("the text of the slot " + slot * 7_919L)));
    }
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, records);
    try {
      final BytesOut<?> stored = Bytes.elasticOffHeapByteBuffer();
      PageKind.KEYVALUELEAFPAGE.serializePage(RowPageFixture.CONFIG, stored, page, SerializationType.DATA);
      final BytesIn<?> image = Bytes.wrapForRead(stored.toByteArray());
      image.readByte();
      final KeyValueLeafPage lazy = (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePageLazily(
          RowPageFixture.CONFIG, image, SerializationType.DATA, null);
      try {
        assertFalse(lazy.isFullyMaterialized(), "the page is expanded, so this shows nothing");
        final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        assertNull(RowFormChoice.write(sink, RowPageFixture.CONFIG, lazy, 0, shapes, RowPageRoundTrip.ALWAYS));
        new RowPageRoundTrip().requireSame(page, sink.toByteArray(), shapes.table());
      } finally {
        lazy.close();
      }
    } finally {
      page.close();
      ChunkedBodyConfig.setEnabledForTesting(enabled);
      ChunkedBodyConfig.setPoisonForTesting(poison);
    }
  }
}
