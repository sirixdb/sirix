/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.RowRecordFixture.Xml;
import io.sirix.page.row.RowSizeBound;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import io.sirix.utils.FSSTCompressor;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265: which form a page gets, on both sides of every limit. */
@Verifies("FMT-265")
final class RowFormChoiceConformanceTest {

  private static final int SLOTTED_PAGE = 1;
  private static final int ROW_PAGE = 22;
  private static final String TOO_LARGE = "the row form takes more than the slotted one";
  private static final String NOT_EXACT = "a record is not in the form that the row form gives back";
  private static final String NO_ROW_FORM = "the index has no row form";
  private static final String NO_LABELS_OF_ROWS = "the page has labels that no row page has";

  private static RowRecordFixture field(final int slot, final long parent, final int kind, final byte[] value) {
    return new RowRecordFixture(slot, kind, new long[] {parent, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, value);
  }

  private static RowRecordFixture text(final byte[] value) {
    return field(5, 4, 50, value);
  }

  /** Ask for the row form; what a refusal leaves in the sink or in the shape table is a failure. */
  private static String choose(final KeyValueLeafPage page, final ShapeAppender shapes, final long slottedBytes) {
    final int known = shapes.table().size();
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    final String reason = RowFormChoice.write(sink, page, 0, shapes, slottedBytes, 0);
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
      return choose(page, new ShapeAppender(ShapeTable.EMPTY), RowPageRoundTrip.ALWAYS);
    } finally {
      page.close();
    }
  }

  private static String choose(final RowRecordFixture fixture) {
    return choose(RowPageFixture.page(0, 1, List.of(fixture)));
  }

  /** The page with the bytes of its one record as they are given. */
  private static KeyValueLeafPage raw(final byte[] image, final int slot, final int directoryKind) {
    final KeyValueLeafPage page =
        new KeyValueLeafPage(0, IndexType.DOCUMENT, RowPageFixture.CONFIG, 1, null, null);
    page.setSlotWithNodeKind(MemorySegment.ofArray(image), slot, directoryKind);
    return page;
  }

  @Test
  void aResourceWithHashesOrLabelsHasTheRowFormAndAnotherIndexHasNone() {
    final List<RowRecordFixture> records = List.of(text(RowRecordFixture.text("a")).withLabel(1, 17));
    for (final HashType hashes : HashType.values()) {
      for (final boolean labels : new boolean[] {false, true}) {
        final ResourceConfiguration config =
            ResourceConfiguration.newBuilder("rows").hashType(hashes).useDeweyIDs(labels).build();
        assertEquals("row form", choose(RowPageFixture.page(config, 0, 1, records)), hashes + ", " + labels);
      }
    }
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

  /**
   * A record that is only short because its text is compressed: the row form has the text as it was, and a reader has
   * to be able to give the record back in 1,023 bytes.
   */
  @Test
  void aCompressedTextHasTheRowFormUpTo1023BytesOfItsPlainRecord() {
    final List<byte[]> samples = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      samples.add(("the words of sample " + i + " are often the same words again").getBytes(StandardCharsets.UTF_8));
    }
    final byte[] symbols = FSSTCompressor.buildSymbolTable(samples);
    final String words = "the words are often the same words again ".repeat(30);
    int rows = 0;
    int slotted = 0;
    for (int length = 960; length <= 1_060; length++) {
      final byte[] bytes = words.substring(0, length).getBytes(StandardCharsets.UTF_8);
      final byte[] plain = text(RowRecordFixture.text(bytes)).image(0);
      final byte[] value = RowRecordFixture.text(FSSTCompressor.encode(bytes, FSSTCompressor.parseSymbolTable(symbols)));
      value[0] = 1;
      final KeyValueLeafPage page = raw(text(value).image(0), 5, 50);
      page.setFsstSymbolTable(symbols);
      page.setFsstSymbolTableId(1);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      final String reason = RowFormChoice.write(sink, page, 0, shapes, RowPageRoundTrip.ALWAYS, 0);
      page.close();
      if (plain.length > 1_023) {
        assertEquals(NOT_EXACT, reason, "length " + length);
        assertEquals(0, sink.writePosition());
        slotted++;
        continue;
      }
      assertNull(reason, "length " + length);
      final RowPageDecoder decoder =
          RowPageCheck.check(sink.toByteArray(), shapes.table()).decode(shapes.table());
      final byte[] recordBytes = new byte[2_048];
      assertEquals(1, decoder.records());
      assertArrayEquals(plain, Arrays.copyOf(recordBytes, decoder.writeRecord(0, recordBytes)), "length " + length);
      rows++;
    }
    assertTrue(rows > 20 && slotted > 20, rows + " and " + slotted);
  }

  /** Compressed and plain texts of one page, on a thread that has not made an image yet and so has no room for them. */
  @Test
  void allTextsOfAPageWithASymbolTableAreAsTheyWere() throws Exception {
    final List<byte[]> texts = new ArrayList<>();
    final Random random = new Random(5);
    for (int i = 0; i < 150; i++) {
      texts.add(("text " + i + " of a page has the same words as others").repeat(1 + random.nextInt(12))
                                                                       .getBytes(StandardCharsets.UTF_8));
    }
    final byte[] symbols = FSSTCompressor.buildSymbolTable(texts);
    final List<RowRecordFixture> stored = new ArrayList<>();
    final List<byte[]> plain = new ArrayList<>();
    for (int slot = 0; slot < texts.size(); slot++) {
      final long[] links = {5_000, -1, -1, -1, -1};
      final byte[] text = RowRecordFixture.text(texts.get(slot));
      plain.add(new RowRecordFixture(slot, 50, links, 0, 0, 1, 1, -1, 1, text).image(0));
      byte[] value = text;
      if (slot % 3 != 0) {
        value = RowRecordFixture.text(FSSTCompressor.encode(texts.get(slot), FSSTCompressor.parseSymbolTable(symbols)));
        value[0] = 1;
      }
      stored.add(new RowRecordFixture(slot, 50, links, 0, 0, 1, 1, -1, 1, value));
    }
    final List<byte[]> read = throughARowPage(stored, symbols);
    assertEquals(stored.size(), read.size());
    for (int slot = 0; slot < read.size(); slot++) {
      assertArrayEquals(plain.get(slot), read.get(slot), "slot " + slot);
    }
  }

  /**
   * The first page with a symbol table that a thread writes, with texts and then numbers of 40 bytes or times. The memory for
   * all of these bytes grows while the page is read, at another record of each page and at the last one, too.
   */
  @Test
  void theFirstPageWithASymbolTableOfAThreadIsAsItWas() throws InterruptedException {
    final byte[] text = "all texts of a page have the same words".getBytes(StandardCharsets.UTF_8);
    final byte[] symbols = FSSTCompressor.buildSymbolTable(Collections.nCopies(100, text));
    final byte[] compressed = RowRecordFixture.text(FSSTCompressor.encode(text, FSSTCompressor.parseSymbolTable(symbols)));
    compressed[0] = 1;
    for (int texts = 0; texts <= 6; texts++) {
      for (int others = texts == 0
          ? 1
          : 0; others <= 6; others++) {
        final List<RowRecordFixture> stored = new ArrayList<>();
        final List<RowRecordFixture> plain = new ArrayList<>();
        for (int slot = 0; slot < texts; slot++) {
          stored.add(value(slot, 50, compressed));
          plain.add(value(slot, 50, RowRecordFixture.text(text)));
        }
        final List<RowRecordFixture> numbers = new ArrayList<>();
        final List<RowRecordFixture> times = new ArrayList<>();
        for (int slot = texts; slot < texts + others; slot++) {
          final byte[] number = new byte[42];
          Arrays.fill(number, (byte) (slot + 1));
          number[0] = 4;
          number[1] = 40;
          numbers.add(value(slot, 49, number));
          times.add(value(slot, 50, RowRecordFixture.text("2023-02-28T19:59:" + (10 + slot) + ".999Z")));
        }
        requireSameOfANewThread(stored, plain, numbers, symbols);
        requireSameOfANewThread(stored, plain, times, symbols);
      }
    }
  }

  private static RowRecordFixture value(final int slot, final int kind, final byte[] value) {
    return new RowRecordFixture(slot, kind, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, value);
  }

  /**
   * @param stored the texts as the page has them
   * @param plain the same without compression
   * @param others what stands behind them, which is never compressed
   */
  private static void requireSameOfANewThread(final List<RowRecordFixture> stored, final List<RowRecordFixture> plain,
      final List<RowRecordFixture> others, final byte[] symbols) throws InterruptedException {
    final List<RowRecordFixture> records = new ArrayList<>(stored);
    records.addAll(others);
    final List<byte[]> read = new ArrayList<>();
    final Thread thread = new Thread(() -> read.addAll(throughARowPage(records, symbols)));
    thread.start();
    thread.join();
    final String page = stored.size() + " texts and " + others.size() + " others";
    assertEquals(records.size(), read.size(), () -> "not written: " + page);
    for (int slot = 0; slot < records.size(); slot++) {
      final RowRecordFixture expected = slot < plain.size()
          ? plain.get(slot)
          : records.get(slot);
      assertArrayEquals(expected.image(0), read.get(slot), "slot " + slot + " of " + page);
    }
  }

  private static List<byte[]> throughARowPage(final List<RowRecordFixture> stored, final byte[] symbols) {
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, stored)) {
      page.setFsstSymbolTable(symbols);
      page.setFsstSymbolTableId(1);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(page, shapes);
      final RowPageDecoder decoder = RowPageCheck.check(image, shapes.table()).decode(shapes.table());
      final List<byte[]> records = new ArrayList<>();
      for (int slot = 0; slot < decoder.records(); slot++) {
        final byte[] recordBytes = new byte[decoder.maxBytes(slot)];
        records.add(Arrays.copyOf(recordBytes, decoder.writeRecord(slot, recordBytes)));
      }
      return records;
    }
  }

  /** The image of a record with a text, its payload flag changed. */
  private static byte[] changed(final RowRecordFixture fixture, final int flag, final int expected) {
    final byte[] image = fixture.image(0);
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
      assertEquals("row form", choose(new RowRecordFixture(5, 2, new long[] {4, -1, -1, -1, -1}, 0, 0, name,
          Math.max(0, name), -1, 1, RowRecordFixture.text("a"), new Xml(name, name, new long[0], new long[0]), 0, null)));
    }
  }

  @Test
  void everyChangeOfARecordImageIsExactOrKeepsTheSlottedForm() {
    for (final RowRecordFixture fixture : List.of(text(RowRecordFixture.text("2024-01-01")),
        field(5, 4, 49, RowRecordFixture.number(2, 300)), field(5, 4, 48, new byte[] {1}),
        new RowRecordFixture(5, 25, new long[] {4, 9, -1, 6, 8}, 2, 3, 0, 1, -1, 1, null),
        new RowRecordFixture(5, 31, new long[] {-1, -1, -1, 6, 8}, 2, 3, 0, 0, -1, 1, null),
        new RowRecordFixture(5, 24, new long[] {Long.MAX_VALUE, Long.MAX_VALUE - 9, -1, 6, 8}, Long.MAX_VALUE, 1L << 62, 0,
            0, Integer.MIN_VALUE, Integer.MAX_VALUE, null),
        field(5, 4, 49, RowRecordFixture.number(3, Long.MIN_VALUE)), RowRecordFixture.removed(5),
        element(new Xml(3, 4, new long[] {6, 7}, new long[] {8, 300})), element(new Xml(-1, -1, new long[0], new long[0])),
        new RowRecordFixture(5, 2, new long[] {4, -1, -1, -1, -1}, 0, 0, Integer.MIN_VALUE, Integer.MAX_VALUE, -1, 1,
            RowRecordFixture.text("v"), new Xml(Integer.MAX_VALUE, Integer.MIN_VALUE, new long[0], new long[0]), 0, null),
        ofXml(2, -1, -1, RowRecordFixture.text("value")), ofXml(13, -1, -1, null), ofXml(7, 9, -1, RowRecordFixture.text("data")),
        new RowRecordFixture(5, 3, new long[] {4, 9, -1, -1, -1}, 0, 0, 0, 0, -1, 1, RowRecordFixture.text("text")),
        new RowRecordFixture(5, 8, new long[] {4, 9, -1, -1, -1}, 0, 0, 0, 0, -1, 1, RowRecordFixture.text("comment")),
        new RowRecordFixture(5, 9, new long[] {-1, -1, -1, 6, 8}, 2, 3, 0, 0, -1, 1, null))) {
      final byte[] image = fixture.image(0);
      int exact = 0;
      for (int at = 1; at < image.length; at++) {
        for (int change = 1; change < 256; change++) {
          final byte[] other = image.clone();
          other[at] ^= (byte) change;
          final KeyValueLeafPage page = raw(other, 5, fixture.kind());
          // choose() compares the record byte for byte with what comes back.
          final String outcome;
          try {
            outcome = choose(page, new ShapeAppender(ShapeTable.EMPTY), RowPageRoundTrip.ALWAYS);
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
      assertTrue(image.length == 1 || (exact > 0 && exact < 255 * (image.length - 1)), fixture + ": " + exact);
      final int withoutLastField = image.length - Math.max(1,
          (70 - Long.numberOfLeadingZeros(fixture.descendants())) / 7);
      for (int length = 0; length < image.length; length++) {
        assertNoByteBehindTheRecordIsRead(Arrays.copyOf(image, length), fixture.kind());
      }
      for (int length = 1; length < image.length; length++) {
        // Without its last field a container is one of a resource without descendant counts, and comes back so.
        assertEquals(length == withoutLastField && (fixture.kind() == 24 || fixture.kind() == 25)
            ? "row form"
            : NOT_EXACT, choose(raw(Arrays.copyOf(image, length), 5, fixture.kind())), fixture + " cut to " + length);
      }
      assertEquals(NOT_EXACT, choose(raw(Arrays.copyOf(image, image.length + 1), 5, fixture.kind() == 5
          ? 0
          : fixture.kind())), fixture + " with a byte more");
    }
  }

  private static RowRecordFixture element(final Xml xml) {
    return new RowRecordFixture(5, 1, new long[] {4, 9, -1, 6, 8}, 2, 3, 7, 1, -1, 1, null, xml, 0x0102_0304_0506_0708L, null);
  }

  private static RowRecordFixture ofXml(final int kind, final long right, final long left, final byte @Nullable [] value) {
    return new RowRecordFixture(5, kind, new long[] {4, right, left, -1, -1}, 0, 0, 7, 1, -1, 1, value,
        new Xml(3, 4, new long[0], new long[0]), 0, null);
  }

  /** The length of the digits of a large number is a varint of up to five bytes, which ends in the record. */
  @Test
  void aNumberWithALengthThatDoesNotEndHasNoRowForm() {
    for (final byte tag : new byte[] {4, 5}) {
      final byte[] behind = tag == 4
          ? new byte[] {7, 8, 9}
          : new byte[] {7, 8, 9, 2}; // and a scale
      for (int bytes = 1; bytes <= 7; bytes++) {
        final byte[] length = new byte[1 + bytes];
        Arrays.fill(length, 2, length.length, (byte) 0x80);
        length[0] = tag;
        length[1] = (byte) 0x83;
        final byte[] open = field(5, 4, 49, length).image(0);
        assertNoByteBehindTheRecordIsRead(open, 49);
        assertEquals(NOT_EXACT, choose(raw(open, 5, 49)), "tag " + tag + ", a length of " + bytes + " bytes without an end");
        length[bytes] &= 0x7F;
        final byte[] number = Arrays.copyOf(length, length.length + behind.length);
        System.arraycopy(behind, 0, number, length.length, behind.length);
        assertEquals(bytes <= 5
            ? "row form"
            : NOT_EXACT, choose(raw(field(5, 4, 49, number).image(0), 5, 49)), "tag " + tag + ", a length of " + bytes + " bytes");
      }
    }
  }

  /** An encoder keeps its arrays, so a page with fewer removed markers finds those of the page before behind its own. */
  @Test
  void theMarkersOfThePageBeforeAreNotTaken() {
    final RowPageRoundTrip pages = new RowPageRoundTrip();
    for (final int markers : new int[] {1_024, 10, 5, 4, 1}) {
      final KeyValueLeafPage page =
          RowPageFixture.page(0, 1, IntStream.range(0, markers).mapToObj(RowRecordFixture::removed).toList());
      try (page) {
        pages.require(page, 1_000);
      }
    }
    assertEquals(5, pages.pages);
  }

  /** An encoder keeps the fields of the records it has read, and a record without a byte has no fields. */
  @Test
  void aRecordWithoutAByteDoesNotComeBackAsTheOneOfThePageBefore() {
    for (final RowRecordFixture fixture : List.of(text(RowRecordFixture.text("before")), RowRecordFixture.removed(5),
        element(new Xml(3, 4, new long[] {6, 7}, new long[] {8, 300})))) {
      try (final KeyValueLeafPage page = raw(fixture.image(0), 5, fixture.kind() == 5
          ? 0
          : fixture.kind())) {
        final MemorySegment slotted = page.getSlottedPage();
        assertNull(RowPageEncoder.current().encode(slotted, 0), fixture::toString);
        PageLayout.setDirEntry(slotted, 5, 0, 0, PageLayout.getDirNodeKindId(slotted, 5));
        assertEquals(NOT_EXACT, RowPageEncoder.current().encode(slotted, 0), fixture::toString);
      }
    }
  }

  /** The page ends in its record, so that a read behind it is an access outside the page or its copy. */
  private static void assertNoByteBehindTheRecordIsRead(final byte[] image, final int kind) {
    final KeyValueLeafPage page = raw(new byte[] {(byte) kind}, 5, kind);
    final MemorySegment slotted = page.getSlottedPage();
    final long start = PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(PageLayout.getDirEntry(slotted, 5)));
    final byte[] ending = new byte[(int) start + image.length];
    MemorySegment.copy(slotted, 0, MemorySegment.ofArray(ending), 0, start);
    System.arraycopy(image, 0, ending, (int) start, image.length);
    page.close();
    PageLayout.setDirEntry(MemorySegment.ofArray(ending), 5, 0, image.length, kind);
    PageLayout.setHeapEnd(MemorySegment.ofArray(ending), image.length);
    // A new thread has a new encoder, and its copy of the page ends in the record as well.
    final String reason =
        CompletableFuture.supplyAsync(() -> String.valueOf(RowPageEncoder.current().encode(MemorySegment.ofArray(ending), 0)),
            task -> new Thread(task).start()).join();
    if (image.length > 0) {
      assertTrue(reason.equals("null") || reason.equals(NOT_EXACT), reason);
    } else {
      assertEquals(NOT_EXACT, reason, "a record without a byte");
    }
  }

  @Test
  void theRowFormMayTakeAsMuchAsTheSlottedForm() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    final ShapeAppender known = new ShapeAppender(ShapeTable.EMPTY);
    final long image = RowPageRoundTrip.encode(page, known).length;
    final long shape = known.page().shapeBytes().length;
    // The limit without new bytes in the shape table, and with those of the one shape.
    final long enough = image;
    assertEquals("row form", choose(page, known, enough));
    assertEquals(TOO_LARGE, choose(page, known, enough - 1));
    final long enoughForBoth = image + shape;
    assertEquals(TOO_LARGE, choose(page, new ShapeAppender(ShapeTable.EMPTY), enoughForBoth - 1));
    assertEquals("row form", choose(page, new ShapeAppender(ShapeTable.EMPTY), enoughForBoth));
    page.close();
  }

  /** The slotted form counts for its image or for what stands beside its body and a quarter of a byte for each record. */
  @Test
  void theSlottedFormCountsForTheLargerOfItsTwoSizes() {
    for (final int count : new int[] {1, 3, 4, 7, 8, 1_024}) {
      final List<RowRecordFixture> records = IntStream.range(0, count).mapToObj(slot -> field(slot, 5_000, 48,
          new byte[] {1})).toList();
      try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        final long image = RowPageRoundTrip.encode(page, shapes).length;
        for (final long[] sizes : new long[][] {{image, -1_000}, {0, image - count / 4}, {image, image - count / 4}}) {
          assertNull(write(page, shapes, sizes[0], sizes[1]), count + " records");
          assertEquals(TOO_LARGE, write(page, shapes, sizes[0] - 1, sizes[1] - 1), count + " records");
        }
      }
    }
  }

  private static String write(final KeyValueLeafPage page, final ShapeAppender shapes, final long slottedBytes,
      final long knownBytes) {
    return RowFormChoice.write(Bytes.elasticOffHeapByteBuffer(), page, 0, shapes, slottedBytes,
        knownBytes);
  }

  /** The bytes that a slotted form is known to have are enough from exactly those of the row page on. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theAnswerIsCertainAsSoonAsTheKnownPartIsAsLarge(final boolean spilled) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage page = pageOf(text(RowRecordFixture.text("a text")))) {
      final long image = RowPageRoundTrip.encode(page, shapes).length;
      final DocumentPageForms forms = new DocumentPageForms(() -> shapes, new Guess());
      page.setDocumentPageForms(spilled
          ? forms.ofSpilledPages(shapes.table())
          : forms);
      final long regions = image - RowFormChoice.bytesWithoutBody(page, 0);
      final RowFormChoice choice = RowFormChoice.begin(page, false);
      assertNotNull(choice);
      try {
        assertFalse(choice.isCertain(regions - 1));
        assertTrue(choice.isCertain(regions));
      } finally {
        choice.release();
      }
    }
  }

  /** FMT-265: the slotted form counts for no less than what it has without its body, regions included, however small its image is. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theRegionsCountWhereTheImageIsSmaller(final boolean enough) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage page = pageOf(text(RowRecordFixture.text("a longer text".repeat(40))))) {
      final long image = RowPageRoundTrip.encode(page, shapes).length;
      page.setDocumentPageForms(new DocumentPageForms(() -> shapes, new Guess()));
      final long regions = image - RowFormChoice.bytesWithoutBody(page, 0);
      assertTrue(regions > 0, "regions of " + regions + " bytes");
      final RowFormChoice choice = RowFormChoice.begin(page, false);
      assertNotNull(choice);
      try {
        assertEquals(enough, choice.takesRows(1, enough
            ? regions
            : regions - 1));
      } finally {
        choice.release();
      }
    }
  }

  /** A page has to pay for the shapes that the table does not have, but not one that is spilled (FMT-265). */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theAnswerIsCertainOnlyIfTheNewShapesArePaidFor(final boolean spilled) {
    try (final KeyValueLeafPage page = pageOf(text(RowRecordFixture.text("a text")))) {
      final ShapeAppender own = new ShapeAppender(ShapeTable.EMPTY);
      final long image = RowPageRoundTrip.encode(page, own).length;
      final long regions = image + (spilled
          ? 0
          : own.page().shapeBytes().length) - RowFormChoice.bytesWithoutBody(page, 0);
      final DocumentPageForms forms = new DocumentPageForms(() -> new ShapeAppender(ShapeTable.EMPTY), new Guess());
      page.setDocumentPageForms(spilled
          ? forms.ofSpilledPages(ShapeTable.EMPTY)
          : forms);
      final RowFormChoice choice = RowFormChoice.begin(page, false);
      assertNotNull(choice);
      try {
        assertFalse(choice.isCertain(regions - 1));
        assertTrue(choice.isCertain(regions));
      } finally {
        choice.release();
      }
    }
  }

  /** A thread has one choice for all of its pages. What the slotted form told of one page is not true of the next. */
  @Test
  void theLeastSizeOfThePageBeforeIsNotUsed() {
    final Guess guess = new Guess();
    final DocumentPageForms forms = new DocumentPageForms(() -> new ShapeAppender(ShapeTable.EMPTY), guess);
    final Random random = new Random(3);
    final long[] numbers = random.longs(1_000).toArray();
    final int[] paths = new int[1_000];
    Arrays.fill(paths, 1);
    final byte[] tags = new byte[1_000];
    Arrays.fill(tags, (byte) 3);
    try (final KeyValueLeafPage large = pageOf(text(RowRecordFixture.text("a text")));
        final KeyValueLeafPage small = pageOf(text(RowRecordFixture.text("a text")))) {
      large.setDocumentPageForms(forms);
      small.setDocumentPageForms(forms);
      guess.learn(1, false);
      final RowFormChoice first = RowFormChoice.begin(large, false);
      assertNotNull(first);
      final RowSizeBound bound = first.bound();
      assertNotNull(bound);
      bound.addNumbers(numbers, paths, tags, numbers.length);
      assertFalse(first.takesRows(1_000, 0), "the numbers alone have 8,000 bytes");
      first.release();
      guess.learn(1, true);
      final RowFormChoice second = RowFormChoice.begin(small, false);
      assertNotNull(second);
      assertNull(second.bound());
      assertTrue(second.takesRows(1_000, 0));
      second.release();
    }
  }

  /** The histories and the tests of damaged pages need a store with pages of the form that they ask for. */
  @Test
  void aTestCanGiveAPageEitherForm() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage page = longRows(1, 200, 0);
        final KeyValueLeafPage small = pageOf(text(RowRecordFixture.text("a")))) {
      final long slotted = ForcedForms.slottedPages();
      try (final ForcedForms _ = ForcedForms.slotted()) {
        assertEquals(PageKind.KEYVALUELEAFPAGE.getID(), written(page, shapes, true)[0]);
      }
      assertEquals(slotted + 1, ForcedForms.slottedPages());
      final long rows = ForcedForms.rowPages();
      try (final ForcedForms _ = ForcedForms.rows()) {
        assertEquals(PageKind.ROW_PAGE.getID(), written(small, shapes, false)[0]);
      }
      assertEquals(rows + 1, ForcedForms.rowPages());
      final byte[] damaged = {PageKind.ROW_PAGE.getID(), 7};
      try (final ForcedForms _ = ForcedForms.on(new ForcedForms.Choice() {
        @Override
        public boolean takesRows(final long pageKey, final int revision) {
          return true;
        }

        @Override
        public byte[] image(final long pageKey, final int revision, final byte[] image, final ShapeTable table) {
          return damaged;
        }
      })) {
        assertArrayEquals(damaged, written(small, shapes, false));
      }
    }
  }

  /** Declined pages put what they would have saved on the accounts of their shapes (FMT-265). */
  @Test
  void aShapeIsStoredWithTheFirstPageThatEndsPayingForIt() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    final ShapeAppender one = new ShapeAppender(ShapeTable.EMPTY);
    final long image = RowPageRoundTrip.encode(page, one).length;
    final int shape = one.page().shapeBytes().length;
    for (int saved = 1; saved <= shape; saved++) {
      final long slotted = image + saved;
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      // A page that is too large without its shapes pays nothing, however often it comes.
      for (int time = 0; time < 100; time++) {
        assertEquals(TOO_LARGE, choose(page, shapes, image - time % 2));
      }
      for (int time = 1; time < Math.ceilDiv(shape, saved); time++) {
        assertEquals(TOO_LARGE, choose(page, shapes, slotted), saved + ", time " + time);
      }
      assertEquals("row form", choose(page, shapes, slotted), "saves " + saved);
    }
    page.close();
  }

  /** Two shapes of one page share what it saves, and each keeps its part for other pages. */
  @Test
  void whatAPageSavesIsDividedAmongItsShapes() {
    final RowRecordFixture first = text(RowRecordFixture.text("a"));
    final RowRecordFixture second = field(9, 8, 49, RowRecordFixture.number(2, 300));
    final List<List<RowRecordFixture>> records = List.of(List.of(first, second), List.of(first), List.of(second));
    final long[] image = new long[3];
    final int[] shape = new int[3];
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (int page = 0; page < 3; page++) {
      pages.add(RowPageFixture.page(0, 1, records.get(page)));
      final ShapeAppender own = new ShapeAppender(ShapeTable.EMPTY);
      image[page] = RowPageRoundTrip.encode(pages.get(page), own).length;
      shape[page] = own.page().shapeBytes().length;
    }
    assertEquals(shape[0], shape[1] + shape[2]);
    final int saved = shape[0] / 2;
    for (int page = 1; page < 3; page++) {
      final int left = shape[page] - Math.ceilDiv(saved * shape[page], shape[0]);
      for (int spent = left - 1; spent <= left; spent++) {
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        assertEquals(TOO_LARGE, choose(pages.get(0), shapes,
            image[0] + saved));
        assertEquals(spent < left
            ? TOO_LARGE
            : "row form", choose(pages.get(page), shapes,
                image[page] + spent), "shape " + page + ", " + spent + " of " + left);
      }
    }
    pages.forEach(KeyValueLeafPage::close);
  }

  /** Ten rows with 105 fields on a page: no page pays for its shapes alone, and all together do. */
  @Test
  void pagesOfLongRowsGetTheRowForm() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    int slotted = 0;
    for (int number = 0; number < 1_000; number++) {
      final KeyValueLeafPage page = longRows(number, 106, 0);
      if (!choose(page, shapes, 4_300).equals("row form")) {
        slotted++;
      }
      page.close();
    }
    assertTrue(slotted > 0 && slotted < 150, slotted + " of 1,000 pages keep the slotted form");
  }

  @Test
  void aStoreWithoutARepeatedShapeGetsNone() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    for (int number = 0; number < 500; number++) {
      final KeyValueLeafPage page = longRows(number, 106, 1_024);
      assertEquals(TOO_LARGE, choose(page, shapes, 5_000), "page " + number);
      page.close();
    }
    assertFalse(shapes.hasNewShapes());
  }

  /** A full page out of a list of objects with numbers, which starts and ends inside an object. */
  private static KeyValueLeafPage longRows(final int number, final int records, final int newPathsPerPage) {
    final List<RowRecordFixture> page = new ArrayList<>();
    final long first = (long) number << 10;
    for (int slot = 0; slot < 1_024; slot++) {
      final long key = first + slot;
      final int field = (int) (key % records);
      final long object = key - field;
      final int path = field + number * newPathsPerPage;
      page.add(field == 0
          ? new RowRecordFixture(slot, 25, new long[] {1_000_000_000, key + records, Math.max(-1, key - records), key + 1,
              key + (long) records - 1}, (long) records - 1, records - 1, 0, 1_000_000, 0, 1, null)
          : new RowRecordFixture(slot, 49, new long[] {object, field == records - 1
              ? -1
              : key + 1, field == 1
                  ? -1
                  : key - 1, -1, -1}, 0, 0, path, path, 0, 1, RowRecordFixture.number(2, field)));
    }
    return RowPageFixture.page(number, 1, page);
  }

  @Test
  void aFullShapeTableKeepsKnownShapesAndTakesNoOther() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage known = RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a"))));
    assertEquals("row form", choose(known, shapes, RowPageRoundTrip.ALWAYS));
    for (int name = 0; name < ShapeTable.MAX_SHAPES - 2; name++) {
      ShapeFixture.add(shapes, ShapeFixture.named(name));
    }
    // One is free, the page needs two: neither is added.
    final KeyValueLeafPage two = RowPageFixture.page(0, 1,
        List.of(field(5, 4, 48, new byte[] {1}), field(9, 8, 51, null)));
    assertEquals("the shape table is full", choose(two, shapes, RowPageRoundTrip.ALWAYS));
    final KeyValueLeafPage one = RowPageFixture.page(0, 1, List.of(field(5, 4, 48, new byte[] {1})));
    assertEquals("row form", choose(one, shapes, RowPageRoundTrip.ALWAYS));
    assertEquals(ShapeTable.MAX_SHAPES, shapes.table().size());
    assertEquals("the shape table is full", choose(two, shapes, RowPageRoundTrip.ALWAYS));
    assertEquals("row form", choose(known, shapes, RowPageRoundTrip.ALWAYS));
    known.close();
    one.close();
    two.close();
  }

  @Test
  void aValueInAnOverflowPageThatNobodyNamesRefusesTheCommit() {
    for (final RowRecordFixture fixture : List.of(text(new byte[] {2, 0}), field(5, 4, 49, new byte[] {0x7F}))) {
      assertEquals("row form", choose(fixture));
      final KeyValueLeafPage page = raw(fixture.image(0), 5, fixture.kind());
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      final String message = String.valueOf(assertThrows(IllegalStateException.class,
          () -> RowFormChoice.write(sink, page, 0, shapes, RowPageRoundTrip.ALWAYS, 0))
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
    assertEquals("the page has records beside its heap", choose(page));
  }

  @Test
  void aPageKeyBehindTheLastOneKeepsTheSlottedForm() {
    for (final long behind : new long[] {0, 1}) {
      final long pageKey = RowPageImage.MAX_PAGE_KEY + behind;
      final KeyValueLeafPage page = RowPageFixture.page(pageKey, 1, List.of(
          new RowRecordFixture(5, 24, new long[] {-1, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null)));
      assertEquals(behind == 0
          ? "row form"
          : "the key of the page is too large", choose(page));
    }
  }

  /** FMT-265: the label of a record in an overflow page goes beside the rows, if a row has a label too and a row page has its divisions. */
  @Test
  void aLabelBesideTheHeapGoesBesideTheRows() {
    final RowRecordFixture labelled = text(RowRecordFixture.text("a")).withLabel(17, 33);
    final RowRecordFixture without = RowRecordFixture.removed(5);
    for (final RowRecordFixture fixture : List.of(labelled, without)) {
      final boolean hasLabel = fixture == labelled;
      for (final int division : new int[] {270_549_118, 270_549_119}) {
        final KeyValueLeafPage page = RowPageFixture.page(RowPageFixture.LABELLED, 0, 1, List.of(fixture));
        RowPageFixture.addRecordInOverflowPage(page, 7, 4_096, new int[] {17, division});
        assertEquals(hasLabel && division == 270_549_118
            ? "row form"
            : NO_LABELS_OF_ROWS, choose(page));
      }
    }
  }

  /**
   * FMT-265: on a page with labels every record has one, the document root and removed markers aside, which have none. It is
   * the same whether the record starts a row or is in the row of the record in front of it.
   */
  @ParameterizedTest
  @CsvSource(textBlock = """
      the document root has a label       | 0
      a removed marker in front has one   | 1
      a record that starts a row has none | 2
      a record in a row has none          | 3
      a removed marker behind has one     | 4
      all is as it has to be              | -1
      """, delimiter = '|')
  void everyRecordButTheDocumentRootAndRemovedMarkersHasALabel(final String what, final int wrong) {
    final List<RowRecordFixture> records = new ArrayList<>(List.of(
        new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 2, 2}, 1, 2, 0, 0, -1, 1, null),
        RowRecordFixture.removed(1),
        new RowRecordFixture(2, 24, new long[] {0, -1, -1, 3, 3}, 1, 1, 0, 0, -1, 1, null).withLabel(17),
        field(3, 2, 50, RowRecordFixture.text("a")).withLabel(17, 17),
        RowRecordFixture.removed(4)));
    if (wrong >= 0) {
      final RowRecordFixture record = records.get(wrong);
      records.set(wrong, record.label() == null
          ? record.withLabel(17, 33)
          : record.withLabel((int[]) null));
    }
    assertEquals(wrong < 0
        ? "row form"
        : NO_LABELS_OF_ROWS, choose(RowPageFixture.page(RowPageFixture.LABELLED, 0, 1, records)), what);
  }

  /** FMT-265: a label whose bytes are not the encoding of its divisions, here one that ends inside a division. */
  @ParameterizedTest
  @ValueSource(strings = {"80", "1280", "12c001", "12e00102", "12f0010203"})
  void aLabelThatEndsInsideADivisionKeepsTheSlottedForm(final String label) {
    final byte[] bytes = HexFormat.of().parseHex(label);
    for (final boolean inARow : new boolean[] {false, true}) {
      final KeyValueLeafPage page = RowPageFixture.page(RowPageFixture.LABELLED, 0, 1, inARow
          ? List.of(new RowRecordFixture(4, 24, new long[] {0, -1, -1, 5, 5}, 1, 1, 0, 0, -1, 1, null).withLabel(17))
          : List.of());
      final byte[] image = text(RowRecordFixture.text("a")).image(0);
      final long at = page.prepareHeapForDirectWrite(image.length, bytes.length);
      MemorySegment.copy(image, 0, page.getSlottedPage(), ValueLayout.JAVA_BYTE, at, image.length);
      page.completeDirectWrite(50, 5, 5, image.length, bytes);
      assertEquals(NO_LABELS_OF_ROWS, choose(page), label + ", " + inARow);
    }
  }

  /**
   * A page whose labels have nothing in common in front has the bytes of each of them, here 200 KB. The thread has written no
   * larger page before.
   */
  @Test
  void aPageThatIsNearlyAllLabelsHasTheRowForm() throws InterruptedException {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      final int first = slot;
      records.add(field(slot, 5_000 + slot, 50, RowRecordFixture.text("a")).withLabel(
          IntStream.range(0, 200).map(place -> place == 0
              ? first
              : 17).toArray()));
    }
    final List<String> chosen = new ArrayList<>();
    final Thread thread = new Thread(() -> chosen.add(choose(RowPageFixture.page(0, 1, records))));
    thread.start();
    thread.join();
    assertEquals(List.of("row form"), chosen);
  }

  /** FMT-265, the limit of a body: 1,000 labels beside the rows count for it with all their bytes, also on a thread that wrote no page before. */
  @ParameterizedTest
  @CsvSource({"200, row form", "300, the row form is larger than a page may be",
      "1000, the row form is larger than a page may be"})
  void theLabelsBesideTheRowsCountForTheLimitOfTheBody(final int divisions, final String form) throws Exception {
    final KeyValueLeafPage page =
        RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a")).withLabel(17, 33)));
    final int[] label = new int[divisions];
    Arrays.fill(label, 17);
    for (int slot = 10; slot < 1_010; slot++) {
      RowPageFixture.addRecordInOverflowPage(page, slot, 4_096, label);
    }
    final FutureTask<String> choice = new FutureTask<>(() -> choose(page));
    Thread.ofPlatform().start(choice);
    assertEquals(form, choice.get());
  }

  /** FMT-265: the elements of a page with rows have at most 8,000 namespaces and attributes together. */
  @ParameterizedTest
  @CsvSource({"80, row form", "81, 'a record is not in the form that the row form gives back'"})
  void moreThan8000NamespacesAndAttributesKeepTheSlottedForm(final int keysOfTheLast, final String form) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 100; slot++) {
      final long first = slot + 1L;
      final int keys = slot == 99
          ? keysOfTheLast
          : 80;
      records.add(new RowRecordFixture(slot, 1, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null,
          new RowRecordFixture.Xml(-1, -1, LongStream.range(first, first + 30).toArray(),
              LongStream.range(first + 30, first + keys).toArray()), 0, null));
    }
    assertEquals(form, choose(RowPageFixture.page(0, 1, records)));
  }

  @Test
  void aLabelBesideTheHeapWithoutAnOverflowPageRefusesTheCommit() {
    final KeyValueLeafPage page =
        RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a")).withLabel(17, 33)));
    RowPageFixture.addRecordInOverflowPage(page, 7, 4_096, new int[] {17, 49});
    page.getReferencesMap().clear();
    assertTrue(assertThrows(IllegalStateException.class, () -> choose(page)).getMessage().contains("Slot 7 of page 0"));
  }

  /** What stands beside the heap is a label only if its last two bytes are the number of those in front. */
  @Test
  void anImageBesideTheHeapThatIsMoreThanALabelKeepsTheSlottedForm() {
    for (final byte[] image : new byte[][] {{18, 34, 1, 0}, {18, 34, 3, 0}, {0, 0}, {18, 34, 2, 1}, {0}}) {
      final KeyValueLeafPage page =
          RowPageFixture.page(0, 1, List.of(text(RowRecordFixture.text("a")).withLabel(17, 33)));
      page.setPageReference(7, new PageReference().setKey(4_096));
      page.publishSideSlot(7, page.prepareSideSlot(0, MemorySegment.ofArray(image), image.length));
      assertEquals("the page has records beside its heap", choose(page));
    }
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
        assertNull(RowFormChoice.write(sink, lazy, 0, shapes, RowPageRoundTrip.ALWAYS, 0));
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

  /** The image that the way of all writers gives, and not the plain one: whichever form is made first. */
  private static byte[] written(final KeyValueLeafPage page, final ShapeAppender shapes, final boolean rowsFirst) {
    final Guess guess = new Guess();
    guess.learn(page.getCachedPopulatedCount(), rowsFirst);
    page.setCompressedSegment(null);
    page.setDocumentPageForms(new DocumentPageForms(() -> shapes, guess));
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    PageKind.KEYVALUELEAFPAGE.serializePage(RowPageFixture.CONFIG, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static KeyValueLeafPage pageOf(final RowRecordFixture... records) {
    return RowPageFixture.page(0, 1, List.of(records));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWriterWithAFullShapeTableKeepsKnownShapesAndTakesNoOther(final boolean rowsFirst) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage known = pageOf(text(RowRecordFixture.text("a")));
        final KeyValueLeafPage other = pageOf(field(5, 4, 48, new byte[] {1}))) {
      assertEquals(ROW_PAGE, written(known, shapes, rowsFirst)[0]);
      for (int name = 0; name < ShapeTable.MAX_SHAPES - 1; name++) {
        ShapeFixture.add(shapes, ShapeFixture.named(name));
      }
      final byte[] slotted = written(other, shapes, rowsFirst);
      assertEquals(SLOTTED_PAGE, slotted[0]);
      final BytesIn<?> image = Bytes.wrapForRead(slotted);
      image.readByte();
      try (final KeyValueLeafPage back = (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePage(
          RowPageFixture.CONFIG, image, SerializationType.DATA)) {
        assertArrayEquals(other.getSlotAsByteArray(5), back.getSlotAsByteArray(5));
      }
      assertEquals(ROW_PAGE, written(known, shapes, rowsFirst)[0]);
      assertEquals(ShapeTable.MAX_SHAPES, shapes.table().size());
    }
  }

  /** FMT-265: such an image is never stored, so it asks for no form and leaves no shape. */
  @ParameterizedTest
  @ValueSource(longs = {Constants.NULL_ID_LONG, IOStorage.SPILL_KEY_BIT | 4_096})
  void aPageWhoseOverflowPageHasNoPlaceYetIsNotAsked(final long place) {
    for (final boolean rowsFirst : new boolean[] {false, true}) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      try (final KeyValueLeafPage page = pageOf(text(RowRecordFixture.text("a")))) {
        page.setPageReference(7, new PageReference().setKey(4_096));
        page.setPageReference(9, new PageReference().setKey(place));
        assertEquals(SLOTTED_PAGE, written(page, shapes, rowsFirst)[0]);
        assertEquals(0, shapes.table().size());
        page.setPageReference(9, new PageReference().setKey(8_192));
        assertEquals(ROW_PAGE, written(page, shapes, rowsFirst)[0]);
        assertEquals(1, shapes.table().size());
      }
    }
  }
}
