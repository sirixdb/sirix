/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The bytes of row pages worked out by hand from FMT-260 to FMT-264, and each rule on both sides. */
@Verifies("FMT-260")
@Verifies("FMT-261")
@Verifies("FMT-262")
@Verifies("FMT-264")
final class RowPageConformanceTest {

  private static final long[] ALONE = {-1, -1, -1, -1, -1};

  /** One object of no page: the parent is outside, the revisions are 0 and 1. */
  private static RowRecordFixture record(final int slot, final int kind, final long[] links, final int name,
      final int path, final byte[] value) {
    return new RowRecordFixture(slot, kind, links, 0, 0, name, path, 0, 1, value);
  }

  /** Twelve objects with a number, a repeated and a unique text, an array that leads far, a removed run. */
  static List<RowRecordFixture> everySection() {
    final List<RowRecordFixture> records = new ArrayList<>();
    final long first = 1_024;
    for (int i = 0; i < 12; i++) {
      final int slot = 4 * i + (i == 11
          ? 2
          : 0);
      final long key = first + slot;
      final int last = i % 2 == 0
          ? 1
          : 5_000;
      final long[] root = {i == 5
          ? 5
          : 1_000, i == 11
              ? -1
              : key + 4, i == 0
                  ? -1
                  : key - 4, key + 1, key + 3};
      records.add(new RowRecordFixture(slot, 24, root, 3, 3, 0, 0, -1, last, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {key, key + 2, -1, -1, -1}, 0, 0, 1, 2, -1, last,
          RowRecordFixture.number(2, 100L * i - 300)));
      records.add(new RowRecordFixture(slot + 2, 50, new long[] {key, key + 3, key + 1, -1, -1}, 0, 0, 2, 3, -1, last,
          i == 7
              ? new byte[] {2, 0}
              : RowRecordFixture.text(i % 2 == 0
                  ? "ab"
                  : "cde")));
      records.add(new RowRecordFixture(slot + 3, 50, new long[] {key, -1, key + 2, -1, -1}, 0, 0, 3, 4, -1, last,
          RowRecordFixture.text("t" + (char) ('a' + i))));
    }
    records.add(new RowRecordFixture(50, 25, new long[] {1_000, -1, -1, 1_100, 9_000}, 3_000, 7_000, 0, 5, -1, 1, null));
    records.add(RowRecordFixture.removed(1_022));
    records.add(RowRecordFixture.removed(1_023));
    return records;
  }

  /** Encode records, require that they come back, and give the image without the bytes in the shape table. */
  private static byte[] encode(final long pageKey, final int revision, final long salt,
      final List<RowRecordFixture> records, final ShapeAppender shapes) {
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, revision, records);
    try {
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      assertNull(RowFormChoice.write(sink, page, salt, shapes, RowPageRoundTrip.ALWAYS, 0));
      final byte[] image = sink.toByteArray();
      new RowPageRoundTrip().requireSame(page, image, shapes.table());
      return image;
    } finally {
      page.close();
    }
  }

  private static RowPageModel model(final long pageKey, final List<RowRecordFixture> records) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    return RowPagePropertyTest.requireAsSpecified(encode(pageKey, 0, 0, records, shapes), shapes.table(), pageKey,
        records);
  }

  private static String hex(final String fields) {
    return fields.replaceAll("\\|[^\n]*", "").replaceAll("\\s+", "");
  }

  @Test
  void aPageOfOneRecordHasTheseBytes() {
    final RowRecordFixture root =
        new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 1, 1}, 1, 1, 0, 0, -1, 1, null);
    assertEquals(hex("""
        16 00 00             | page kind 22, version 0, no flags
        00 01                | page key 0, revision 1
        00 00 00 00 00 00 00 00 | one row, one shape, first slot 0
        00 00 00             | shape 0
        00 01 00 01 00 01    | no row has a parent, a right or a left sibling
        00 00 ff             | previous revision -1, width 0
        00 00 01             | last revision 1, width 0
        """), HexFormat.of().formatHex(encode(0, 1, 0, List.of(root), new ShapeAppender(ShapeTable.EMPTY))));
  }

  @Test
  void aPageWithEverySectionHasTheseBytes() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = encode(1, 9, 0x0102030405060708L, everySection(), shapes);
    assertEquals(hex("""
        16 00 03                | page kind 22, version 0, a salt and overflow references
        01 09                   | page key 1, revision 9
        08 07 06 05 04 03 02 01 | salt
        01 00 02 1e00           | one overflow reference without a checksum, a frame number of 2 bytes, slot 30
        5e04                    | its page is at 1,118 * 8 = 8,944
        0e 00 0d0c 00000000     | gap list, listed values, own texts; 14 rows, 4 shapes, first slot 0
        000000 010000 020000 030000 | shapes 0 to 3
        00 40 00 0e             | rows 0 to 11 have shape 0, but row 7 shape 1; row 12 shape 2, row 13 shape 3
        0200 0bb8d080ff         | two gaps: row 11 starts at slot 46, row 13 at slot 1,022
        022b e803               | parent: width 2, null, outliers, base 1,000
        0100 0500 f1fb          |   one outlier: row 5, 1,039 keys in front
        0105 04                 | right sibling: width 1, null, relative, base 4
        0105 fc                 | left sibling: width 1, null, relative, base -4
        0000 ff                 | previous revision: -1
        0118 02 0100 8813       | last revision: a dictionary with 1 and 5,000
        0340 9401 9501 9601     | listed: last child, child count and descendant count of slot 50
        f61e b80b 581b          |   7,926 keys behind, 3,000 and 7,000
        05                      | a text start has 5 bits: 24 bytes
        0504 d4fe 64000000      | numbers: width 4, base -300, divisor 100
        0001 03 0200            | texts with a dictionary of 2: width 1, offsets of 3 bits
        0402                    | own texts: width 2
        c63befbaf3ce3b2d00      | 14 row words of 5 bits: parent 2, right 1, left 1, revisions 0 and 1
        00188582388d045995868 9a059aaa8db0a | 11 value words of 12 bits: number 4, dictionary 1, start 5, end 2
        e704                    | 1 value word of 11 bits: number, start, end
        5001 6162 636465        | dictionary: offsets 0, 2, 5; ab, cde
        746174627463746474657466746774687469746a746b746c | ta to tl
        """), HexFormat.of().formatHex(image));
    final RowPageModel model = RowPagePropertyTest.requireAsSpecified(image, shapes.table(), 1, everySection());
    assertEquals(14, model.rows.size());
  }

  /** FMT-262, hashes: a record of a kind that stores one has 8 bytes, whatever its hash is, as soon as one of the page is not 0. */
  @Test
  void theHashesOfThePageStandShapeByShape() {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 1, 1}, 1, 3, 0, 0, -1, 1, null).withHash(0x0807060504030201L),
        new RowRecordFixture(1, 24, new long[] {0, -1, -1, 2, 2}, 1, 1, 0, 0, -1, 1, null).withHash(0),
        new RowRecordFixture(2, 52, new long[] {1, -1, -1, 3, 3}, 1, 1, 4, 5, -1, 1, null).withHash(2),
        new RowRecordFixture(3, 51, new long[] {2, -1, -1, -1, -1}, 0, 0, 4, 6, -1, 1, null).withHash(3),
        new RowRecordFixture(4, 24, new long[] {0, -1, -1, 5, 5}, 1, 1, 0, 0, -1, 1, null).withHash(4),
        new RowRecordFixture(5, 52, new long[] {4, -1, -1, 6, 6}, 1, 1, 4, 5, -1, 1, null).withHash(-5),
        new RowRecordFixture(6, 51, new long[] {5, -1, -1, -1, -1}, 0, 0, 4, 6, -1, 1, null));
    final String image = HexFormat.of().formatHex(encode(0, 1, 0, records, new ShapeAppender(ShapeTable.EMPTY)));
    assertTrue(image.endsWith("0102030405060708" // the document root
        + "0000000000000000" + "0200000000000000" + "0400000000000000" + "fbffffffffffffff" // two rows of one shape
        + "06"), image); // the row words: shapes 0, 1, 1
    assertEquals("20", image.substring(10, 12));
    assertTrue(model(0, records).sections.contains("hashes"));
    final List<RowRecordFixture> without = records.stream().map(fixture -> fixture.withHash(0)).toList();
    final String shorter = HexFormat.of().formatHex(encode(0, 1, 0, without, new ShapeAppender(ShapeTable.EMPTY)));
    assertEquals(image.substring(0, 10) + "00" + image.substring(12, image.length() - 82) + "06", shorter);
  }

  /** An optional extension that nobody knows is skipped (FMT-203), and the page has its salt and its references still. */
  @Test
  void anExtensionInFrontOfTheOtherFieldsIsSkipped() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = encode(1, 9, 0x0102030405060708L, everySection(), shapes);
    // Behind the kind, the version and the flags: two bytes of entries, tag 1 without a value.
    final byte[] extended = new byte[image.length + 3];
    System.arraycopy(image, 0, extended, 0, 3);
    extended[2] |= (byte) PageExtensions.FLAG_EXTENSION_BLOCK;
    extended[3] = 2;
    extended[4] = 1;
    System.arraycopy(image, 3, extended, 6, image.length - 3);
    try (final KeyValueLeafPage page = RowPageFixture.page(1, 9, everySection());
        final KeyValueLeafPage read = RowPageReaderPropertyTest.open(extended, shapes.table())) {
      assertEquals(1, read.getPageKey());
      assertEquals(9, read.getRevision());
      assertEquals(page.getReferencesMap().keySet(), read.getReferencesMap().keySet());
      RowPageReaderPropertyTest.requireSlots(page, read);
    }
  }

  /**
   * The records of a list of contracts, each with a number, a customer, a day and a flag, as {@code
   * docs/ROW_FORM_EXPLAINED.md} has them: the document root, the array, and five records for each contract.
   */
  private static List<RowRecordFixture> contracts(final int count, final IntFunction<String> customer,
      final IntFunction<String> signed, final IntPredicate active) {
    final List<RowRecordFixture> records = new ArrayList<>();
    final int fields = 4;
    final int last = 2 + (count - 1) * (fields + 1);
    records.add(new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 1, 1}, 1, 1 + count * (fields + 1L), 0, 0, -1, 1, null));
    records.add(new RowRecordFixture(1, 25, new long[] {0, -1, -1, 2, last}, count, count * (fields + 1L), 0, 1, -1, 1, null));
    for (int i = 0; i < count; i++) {
      final int root = 2 + i * (fields + 1);
      records.add(new RowRecordFixture(root, 24, new long[] {1, i == count - 1
          ? -1
          : root + fields + 1, i == 0
              ? -1
              : root - fields - 1, root + 1, root + fields}, fields, fields, 0, 0, -1, 1, null));
      final int[] kinds = {49, 50, 50, 48};
      final byte[][] values = {RowRecordFixture.number(2, 101L + i), RowRecordFixture.text(customer.apply(i)),
          RowRecordFixture.text(signed.apply(i)), {(byte) (active.test(i)
              ? 1
              : 0)}};
      for (int field = 0; field < fields; field++) {
        final int slot = root + 1 + field;
        records.add(new RowRecordFixture(slot, kinds[field], new long[] {root, field == fields - 1
            ? -1
            : slot + 1, field == 0
                ? -1
                : slot - 1, -1, -1}, 0, 0, field + 1, field + 3, -1, 1, values[field]));
      }
    }
    return records;
  }

  /** The example of {@code docs/ROW_FORM_EXPLAINED.md}, <em>The page, part by part</em>. Change both or none. */
  @Test
  void theFourContractsOfTheExplanationHaveTheseBytes() {
    final List<String> customers = List.of("Meyer", "Kurz", "Meyer", "Meyer");
    final List<String> days = List.of("2026-01-05", "2026-01-07", "2026-01-07", "2026-01-12");
    final List<RowRecordFixture> records = contracts(4, customers::get, days::get, i -> i != 1);
    assertEquals(22, records.size());
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = encode(0, 1, 0, records, shapes);
    assertEquals(hex("""
        16 00 00 00 01          | envelope: page kind 22, version 0, no flags, page 0, revision 1
        00 00 04 04 00 00 00 00 | header: five rows, two shapes, first slot 0
        00 00 00 01 00 00       | shape numbers 0 and 1
        1e                      | row codes: the first row has shape 0, the others shape 1
        01 01 01                | parent: width 1, null, base 1
        01 05 05                | right sibling: width 1, null, relative, base 5
        01 05 fb                | left sibling: width 1, null, relative, base -5
        00 00 ff 00 00 01       | revisions: -1 and 1, width 0
        00 02 65                | id: width 2, base 101
        00 01 04 02 00          | customer: a dictionary of 2
        01 03 ea 4f             | signed: width 3, base 20,458
        00 01 00                | active: width 1, base 0
        d8 5f                   | row words
        c0 8a 74 0f             | value words
        50 09 4d 65 79 65 72 4b 75 72 7a | dictionary: Meyer, Kurz
        """), HexFormat.of().formatHex(image));
    assertEquals(67, image.length);
    final ShapeTable table = shapes.table();
    assertEquals(2, table.size());
    assertEquals(15, ShapeFixture.storedBytes(table, 0));
    assertEquals(34, ShapeFixture.storedBytes(table, 1));
  }

  /** The longer list of {@code docs/ROW_FORM_EXPLAINED.md}, <em>How it grows</em>. */
  @Test
  void twoHundredContractsOfTheExplanationHaveThisLength() {
    final List<String> customers = List.of("Meyer", "Kurz", "Weber", "Fuchs", "Lang");
    final LocalDate first = LocalDate.of(2026, 1, 5);
    final List<RowRecordFixture> records =
        contracts(200, i -> customers.get(i % 5), i -> first.plusDays((long) i / 2).toString(), i -> i % 3 != 1);
    assertEquals(1_002, records.size());
    assertEquals(671, encode(0, 1, 0, records, new ShapeAppender(ShapeTable.EMPTY)).length);
  }

  @Test
  void theSizeOfAnImageIsKnownBeforeItIsWritten() {
    final RowRecordFixture overflow = record(4, 50, ALONE, 1, 1, new byte[] {2, 0});
    for (final List<RowRecordFixture> records : List.of(List.of(RowRecordFixture.removed(3)), List.of(overflow))) {
      for (final long salt : new long[] {0, 1, -1}) {
        for (final boolean checksum : new boolean[] {false, true}) {
          final KeyValueLeafPage page = RowPageFixture.page(300, 5, records);
          if (checksum) {
            page.getReferencesMap().values().forEach(reference -> reference.setOverflowHash(7));
          }
          final RowPageEncoder encoder = RowPageEncoder.current();
          assertNull(encoder.encode(page.getSlottedPage(), 300));
          assertTrue(encoder.addShapes(new ShapeAppender(ShapeTable.EMPTY)));
          for (final long[] ofOlderFragments : new long[][] {null, {1}, new long[255]}) {
            final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
            RowPageImage.write(sink, 300, 5, salt, page.getReferencesMap(), ofOlderFragments, encoder);
            assertEquals(sink.writePosition(),
                RowPageImage.bytes(300, 5, salt, page.getReferencesMap(), ofOlderFragments, encoder.bodyBytes()));
          }
          page.close();
        }
      }
    }
  }

  @Test
  void slotsThatAFragmentOnlyKeepsAreNoRecords() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of(record(5, 24, ALONE, 0, 0, null)));
    final byte[] before = RowPageRoundTrip.encode(page, new ShapeAppender(ShapeTable.EMPTY));
    PageLayout.markSlotPreserved(page.getSlottedPage(), 0);
    PageLayout.markSlotPreserved(page.getSlottedPage(), 700);
    assertArrayEquals(before,
        RowPageRoundTrip.encode(page, new ShapeAppender(ShapeTable.EMPTY)));
    page.close();
  }

  /** FMT-261: removed records are in rows of powers of two up to 64. Those of a page before in the same encoder do not count. */
  @Test
  void rowsOfRemovedRecordsEndWithThePage() {
    for (final int removed : new int[] {1_024, 5, 3, 1_023, 66, 1}) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int slot = 0; slot < removed; slot++) {
        records.add(RowRecordFixture.removed(slot));
      }
      // The model divides them itself and compares.
      model(0, records);
    }
  }

  /** The links and counts of a row that does not start at slot 0 and has more than 64 records. */
  @Test
  void whatLeavesARowIsInItsShapeAsFarAsTheRulesSay() {
    // An object at slot 100 with an object at 110 as its last field, whose fields end at 199 or 1,023.
    for (final int last : new int[] {199, 1_023}) {
      for (final long right : new long[] {-1, last + 1L, last + 2L, 110 + 64, 110 + 65, 1_200}) {
        assertEquals(2, nested(last, right, last - 110L), "sibling " + right);
      }
      for (final long descendants : new long[] {last - 110L, last - 109L, last - 108L, last - 100L, 5_000}) {
        assertEquals(2, nested(last, -1, descendants), "descendants " + descendants);
      }
    }
    // Links that are listed do not make another shape, and those in the shape do.
    final ShapeAppender listed = new ShapeAppender(ShapeTable.EMPTY);
    encode(0, 0, 0, nestedRow(199, 260, 89), listed);
    encode(0, 0, 0, nestedRow(199, 299, 89), listed);
    // Two slots behind the row and more.
    encode(0, 0, 0, nestedRow(199, 201, 89), listed);
    encode(0, 0, 0, nestedRow(199, 202, 89), listed);
    assertEquals(2, listed.table().size());
    encode(0, 0, 0, nestedRow(199, 260, 90), listed);
    assertEquals(3, listed.table().size());
    encode(0, 0, 0, nestedRow(199, 260, 200), listed);
    encode(0, 0, 0, nestedRow(199, 200, 89), listed);
    assertEquals(4, listed.table().size());
  }

  /** A link that leaves a row is in the shape up to 64 keys, to either side. */
  @Test
  void aLinkOutOfARowIsInItsShapeUpTo64Keys() {
    for (final int side : new int[] {-1, 1}) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final int[] expected = {1, 2, 3, 3, 3};
      for (int i = 0; i < expected.length; i++) {
        final List<RowRecordFixture> records = List.of(record(500, 24, new long[] {9_000, -1, -1, 501, 501}, 0, 0, null),
            record(501, 50, new long[] {500, 501L + side * (63 + i), -1, -1, -1}, 1, 1, RowRecordFixture.text("a")));
        RowPagePropertyTest.requireAsSpecified(encode(0, 0, 0, records, shapes), shapes.table(), 0, records);
        assertEquals(expected[i], shapes.table().size(), "distance " + side * (63 + i));
      }
    }
  }

  private static int nested(final int last, final long right, final long descendants) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = nestedRow(last, right, descendants);
    RowPagePropertyTest.requireAsSpecified(encode(0, 0, 0, records, shapes), shapes.table(), 0, records);
    return shapes.table().size();
  }

  private static List<RowRecordFixture> nestedRow(final int last, final long right, final long descendants) {
    final List<RowRecordFixture> records = new ArrayList<>();
    // Rows in front, so that the row starts neither at the first slot nor with the first record.
    for (int slot = 0; slot < 9; slot++) {
      records.add(record(slot, 24, new long[] {9_000, -1, -1, 101, 110}, 0, 0, null));
    }
    records.add(new RowRecordFixture(100, 24, new long[] {9_000, -1, -1, 101, 110}, 10, last - 100L, 0, 0, 0, 1, null));
    for (int slot = 101; slot < 110; slot++) {
      records.add(record(slot, 50, new long[] {100, slot + 1L, slot - 1L, -1, -1}, 0, 0, RowRecordFixture.text("a")));
    }
    records.add(new RowRecordFixture(110, 52, new long[] {100, right, 109, 111, last}, last - 110L, descendants, 0, 0, 0,
        1, null));
    for (int slot = 111; slot <= last; slot++) {
      records.add(record(slot, 50, new long[] {110, slot == last
          ? -1
          : slot + 1L, slot == 111
              ? -1
              : slot - 1L, -1, -1}, 0, 0, RowRecordFixture.text("a")));
    }
    return records;
  }

  /** Two rows of an object with number fields; the first has 0 everywhere, the second all bits set. */
  private static List<RowRecordFixture> numbers(final int... widths) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < 2; row++) {
      final int root = row * (1 + widths.length);
      records.add(record(root, 24, new long[] {7_000, -1, -1, -1, -1}, 0, 0, null));
      for (int i = 0; i < widths.length; i++) {
        final long largest = widths[i] == 64
            ? -1
            : (1L << widths[i]) - 1;
        // Width 64 needs a range of 2^63 and more: from the smallest number to the largest.
        final long number = row == 0
            ? widths[i] == 64
                ? Long.MIN_VALUE
                : 0
            : widths[i] == 64
                ? Long.MAX_VALUE
                : largest;
        records.add(record(root + 1 + i, 49, new long[] {root, -1, -1, -1, -1}, i, 10 + i,
            RowRecordFixture.number(3, number)));
      }
    }
    return records;
  }

  private static void requireEnd(final String valueWords, final List<RowRecordFixture> records) {
    final String image = HexFormat.of().formatHex(encode(0, 0, 0, records, new ShapeAppender(ShapeTable.EMPTY)));
    final String expected = hex(valueWords);
    assertEquals(expected, image.substring(image.length() - expected.length()));
    model(0, records);
  }

  @Test
  void aGroupTakesFieldsUpTo56Bits() {
    requireEnd("00000000000000 ffffffffffffff", numbers(28, 28));
    // One bit more: a group of 28 and one of 29 bits.
    requireEnd("000000f0ffffff 000000e0ffffff03", numbers(28, 29));
    // Fields without a bit belong to the group in front, but not behind one of 64 bits.
    requireEnd("00000000000000 ffffffffffffff", numbers(56, 0));
    // A value of 64 bits stands alone between others, as does one that needs 57 and gets 64.
    requireEnd("f0 0000000000000000 ffffffffffffffff f0", numbers(4, 64, 4));
    requireEnd("f0 0000000000000000 ffffffffffffff01 f0", numbers(4, 57, 4));
  }

  @Test
  void eachGroupWithOwnTextsHasAStartOfItsOwn() {
    final List<RowRecordFixture> records = new ArrayList<>();
    final String[] texts = {"a", "bc", "d", "ef"};
    for (int row = 0; row < 2; row++) {
      final int root = 4 * row;
      final long[] links = {root, -1, -1, -1, -1};
      records.add(record(root, 24, new long[] {7_000, -1, -1, -1, -1}, 0, 0, null));
      records.add(record(root + 1, 50, links, 1, 1, RowRecordFixture.text(texts[2 * row])));
      records.add(record(root + 2, 49, links, 2, 2, RowRecordFixture.number(3, row * ((1L << 51) - 1))));
      records.add(record(root + 3, 50, links, 3, 3, RowRecordFixture.text(texts[2 * row + 1])));
    }
    requireEnd("""
        080000000000 80 fd ffffffffff 3f | 55 bits: start 0 and 3, end 1, number
        9102                             | 5 bits: start 1 and 4, end 2
        6162636465 66                    | a bc d ef
        """, records);
  }

  private static RowRecordFixture leaf(final int slot, final int kind, final long parent, final int previous,
      final int last) {
    final byte[] value = kind == 28
        ? RowRecordFixture.number(2, slot)
        : null;
    return kind == 5
        ? RowRecordFixture.removed(slot)
        : new RowRecordFixture(slot, kind, new long[] {parent, -1, -1, -1, -1}, 0, 0, kind >= 48
            ? 1
            : 0, kind >= 48
                ? 1
                : 0, previous, last, value);
  }

  private static List<RowRecordFixture> run(final int records, final int kind) {
    return Stream.iterate(0, slot -> slot + 1).limit(records).map(slot -> leaf(slot, kind, 9_000, 0, 1)).toList();
  }

  /** The lengths of the rows of records that differ in one thing only. */
  static Stream<Arguments> rules() {
    final RowRecordFixture object = leaf(0, 24, 9_000, 0, 1);
    final RowRecordFixture field = leaf(1, 51, 0, 0, 1);
    return Stream.of(
        Arguments.of("neighbours", List.of(object, field, leaf(2, 51, 0, 0, 1)), List.of(3)),
        Arguments.of("1: a slot is free", List.of(object, field, leaf(3, 51, 0, 0, 1)), List.of(2, 1)),
        Arguments.of("2: an object", List.of(object, field, leaf(2, 24, 0, 0, 1)), List.of(2, 1)),
        Arguments.of("2: a named object is a field", List.of(object, field, leaf(2, 52, 0, 0, 1)), List.of(3)),
        Arguments.of("3: previous revision", List.of(object, field, leaf(2, 51, 0, 1, 1)), List.of(2, 1)),
        Arguments.of("3: last revision", List.of(object, field, leaf(2, 51, 0, 0, 2)), List.of(2, 1)),
        Arguments.of("4: removed behind", List.of(object, field, leaf(2, 5, 0, 0, 0)), List.of(2, 1)),
        Arguments.of("4: removed in front", List.of(leaf(0, 5, 0, 0, 0), leaf(1, 51, 9_000, 0, 1)), List.of(1, 1)),
        Arguments.of("5: another parent", List.of(object, field, leaf(2, 51, 8_999, 0, 1)), List.of(2, 1)),
        Arguments.of("5: the parent of the root", List.of(object, field, leaf(2, 51, 9_000, 0, 1)), List.of(3)),
        Arguments.of("5: a record of the row", List.of(object, field, leaf(2, 51, 1, 0, 1)), List.of(3)),
        Arguments.of("5: the record behind is none of the row", List.of(object, field, leaf(2, 51, 3, 0, 1)),
            List.of(2, 1)),
        Arguments.of("6: eight plain values", run(8, 28), List.of(8)),
        Arguments.of("6: nine and more", run(11, 28), List.of(8, 1, 1, 1)),
        Arguments.of("6: named values", run(11, 51), List.of(11)),
        Arguments.of("7: a power of two", run(64, 5), List.of(64)), Arguments.of("7: 127", run(127, 5),
            List.of(64, 32, 16, 8, 4, 2, 1)),
        Arguments.of("7: 129", run(129, 5), List.of(64, 64, 1)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("rules")
  void aRuleDividesRecordsAndNothingElseDoes(final String rule, final List<RowRecordFixture> records,
      final List<Integer> lengths) {
    assertEquals(lengths, model(0, records).rows.stream().map(List::getLast).toList(), rule);
  }

  @Test
  void aListThatGrowsWithEveryCommitGivesNoMoreShapes() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    int behind64 = 0;
    for (int length = 1; length <= 100; length++) {
      final List<RowRecordFixture> records = new ArrayList<>();
      records.add(new RowRecordFixture(1, 25, new long[] {0, -1, -1, 2, 1 + 2L * length}, length, 2L * length, 0, 4, 1,
          length, null));
      // The page has the array and the new element, an object with a field.
      final int element = 2 * length;
      records.add(new RowRecordFixture(element, 24, new long[] {1, -1, element - 2L, element + 1L, element + 1L}, 1, 1,
          0, 0, -1, length, null));
      records.add(new RowRecordFixture(element + 1, 51, new long[] {element, -1, -1, -1, -1}, 0, 0, 7, 5, -1, length,
          null));
      encode(0, length, 0, records, shapes);
      if (length == 64) {
        behind64 = shapes.table().size();
      }
    }
    assertEquals(behind64, shapes.table().size());
    assertTrue(behind64 <= 34, "a shape for each length: " + behind64);
  }

  @Test
  void aPageCanBeFullOfRowsShapesAndTexts() {
    final List<RowRecordFixture> removedAndNot = new ArrayList<>();
    final List<RowRecordFixture> shapes = new ArrayList<>();
    final List<RowRecordFixture> texts = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      shapes.add(record(slot, 24, ALONE, 0, 0, null).withChildren(slot));
      removedAndNot.add(slot % 2 == 0
          ? RowRecordFixture.removed(slot)
          : record(slot, 24, ALONE, 0, 0, null));
      // 1,021 different texts, one of them four times: the least that pays for the offsets and the codes of so many.
      texts.add(record(slot, 30, new long[] {5_000, -1, -1, -1, -1}, 0, 0,
          RowRecordFixture.text(slot < 4
              ? "x".repeat(1_000)
              : "" + (char) (32 + slot % 32) + (char) (32 + slot / 32))));
    }
    assertEquals(1_024, model(3, shapes).rows.size());
    assertEquals(1_024, model(3, shapes.stream().map(object -> object.withHash(object.slot())).toList()).rows.size());
    assertEquals(1_024, model(3, removedAndNot).rows.size());
    assertTrue(model(3, texts).sections.contains("dictionary"));
  }

  @Test
  void theRandomPagesOfThePropertyReachEverySection() {
    final TreeSet<String> reached = new TreeSet<>();
    for (int seed = 0; seed < 400; seed++) {
      final Random random = new Random(seed);
      reached.addAll(model(seed % 3, RowPageFixture.randomWithLabels(random, seed % 3)).sections);
    }
    assertEquals(new TreeSet<>(Arrays.asList("64 bits", "absolute links", "class 1", "class 11", "class 12", "class 2",
        "class 4", "class 5", "class 6", "class 7", "class 8", "dictionary", "divisor", "gap lane", "gap list", "hashes",
        "labels", "letters", "listed", "no link", "numbers", "numbers of decimals", "outliers", "own", "own of decimals", "own texts",
        "relative links", "revision dictionary")), reached);
  }

  /** Rows of one object each whose links and revisions lie together, but for some. */
  private static List<RowRecordFixture> lanes(final Random random) {
    final int rows = 1 + random.nextInt(48);
    final long[] offsets = {0, 1, 7, 100, 200, 30_000, 40_000, 1L << 33};
    final int[] revisions = {1, 2, 100, 300, 40_000, 1 << 30};
    final int spread = 1 + random.nextInt(9);
    final int others = random.nextInt(6);
    final boolean relative = random.nextBoolean();
    final long base = offsets[random.nextInt(offsets.length)];
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < rows; slot++) {
      final long key = (3L << 10) + slot;
      final long[] links = {-1, -1, -1, -1, -1};
      for (int which = 0; which < 3; which++) {
        if (random.nextInt(12) >= spread / 3) {
          links[which] = (relative
              ? key
              : 0) + (random.nextInt(8) < others
                  ? offsets[random.nextInt(offsets.length)]
                  : base) + random.nextInt(spread);
        }
      }
      records.add(new RowRecordFixture(slot, 24, links, 0, 0, 0, 0, random.nextInt(9) - 1,
          revisions[random.nextInt(1 + others)] + random.nextInt(spread), null));
    }
    return records;
  }

  /** The model tries every form of a lane; a dearer one than the best is a failure. */
  @Test
  void aLaneHasTheFormWithTheFewestBytes() {
    for (int seed = 0; seed < 600; seed++) {
      model(3, lanes(new Random(seed)));
    }
  }

  /** A column for every value, with path node keys that follow no order. */
  private static List<RowRecordFixture> columns() {
    final Random random = new Random(5);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      records.add(record(slot, 49, ALONE, 0, random.nextInt(1 << 30), RowRecordFixture.number(3, slot)));
    }
    return records;
  }

  @Test
  void aLaneHasUpTo56Bits() {
    for (final int bits : new int[] {55, 56, 57}) {
      final Random random = new Random(bits);
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int slot = 0; slot < 40; slot++) {
        records.add(record(slot, 24, new long[] {slot == 0
            ? 0
            : slot == 1
                ? (1L << bits) - 1
                : random.nextLong() >>> (64 - bits), -1, -1, -1, -1}, 0, 0, null));
      }
      assertEquals(bits > 56, model(0, records).sections.contains("outliers"), bits + " bits");
    }
  }

  @Test
  void aRevisionLaneHoldsEveryRevision() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 100; slot++) {
      records.add(new RowRecordFixture(slot, 24, ALONE, 0, 0, 0, 0, slot == 0
          ? -1
          : Integer.MAX_VALUE - slot + 1, Integer.MAX_VALUE, null));
    }
    model(0, records);
  }

  @Test
  void aRevisionLaneHasADictionaryOfUpTo64() {
    for (final int different : new int[] {63, 64, 65, 66}) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int slot = 0; slot < 1_000; slot++) {
        records.add(new RowRecordFixture(slot, 24, ALONE, 0, 0, 0, 0, -1, slot % different * 30_000_000, null));
      }
      assertEquals(different <= 64, model(0, records).sections.contains("revision dictionary"), "" + different);
    }
  }

  private static boolean hasDivisor(final int kind, final long... numbers) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < numbers.length; slot++) {
      records.add(record(slot, kind, new long[] {9_000, -1, -1, -1, -1}, 0, 0, RowRecordFixture.number(3,
          numbers[slot])));
    }
    return model(0, records).sections.contains("divisor");
  }

  @Test
  void aNumberColumnHasADivisorOnlyWithinItsLimits() {
    // Eight bits less for each of 5 and of 6 numbers: 40 bits are not enough, 48 are.
    assertFalse(hasDivisor(28, 0, 256, 512, 1_024, 256 * 255));
    assertTrue(hasDivisor(28, 0, 256, 512, 1_024, 256, 256 * 255));
    // One bit less for each of 40 and of 41.
    for (final int count : new int[] {40, 41}) {
      final long[] numbers = new long[count];
      Arrays.setAll(numbers, i -> i % 2 * 2);
      assertEquals(count == 41, hasDivisor(28, numbers));
    }
    final long largest = (1L << 27) - 1;
    assertTrue(hasDivisor(28, 0, largest, 2 * largest, 3 * largest));
    assertFalse(hasDivisor(28, 0, largest + 1, 2 * (largest + 1), 3 * (largest + 1)));
    // Differences below 2^63, and one of 2^63.
    assertTrue(hasDivisor(28, 0, 1_024, 2_048, 1L << 62, 1_024));
    assertFalse(hasDivisor(28, Long.MIN_VALUE, 0, 1_024, 2_048, 4_096));
  }

  /** An object with so many fields in one row, the first of them with the given links and counts. */
  private static byte[] shapeOf(final int fields, final long lastChild, final long children, final long descendants,
      final long rightOfFirst) {
    final List<RowRecordFixture> records = new ArrayList<>();
    records.add(new RowRecordFixture(0, 24, new long[] {9_000, -1, -1, 1, lastChild}, children, descendants, 0, 0, 0, 1,
        null));
    for (int slot = 1; slot <= fields; slot++) {
      records.add(record(slot, 51, new long[] {0, slot == 1
          ? rightOfFirst
          : -1, -1, -1, -1}, slot, slot, null));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    encode(0, 0, 0, records, shapes);
    model(0, records);
    return shapes.page().shapeBytes();
  }

  private static boolean sameShape(final byte[] one, final byte[] other) {
    return Arrays.equals(one, other);
  }

  /** What is part of the shape makes two shapes of two values, what is listed does not. */
  @Test
  void linksAndCountsAreInTheShapeUpToTheirLimits() {
    // Child counts up to 1,024.
    assertFalse(sameShape(shapeOf(3, 3, 1_023, 3, 2), shapeOf(3, 3, 1_024, 3, 2)));
    assertFalse(sameShape(shapeOf(3, 3, 1_024, 3, 2), shapeOf(3, 3, 1_025, 3, 2)));
    assertTrue(sameShape(shapeOf(3, 3, 1_025, 3, 2), shapeOf(3, 3, 1_026, 3, 2)));
    // Descendant counts up to 64, or up to the number of records behind.
    assertFalse(sameShape(shapeOf(3, 3, 3, 63, 2), shapeOf(3, 3, 3, 64, 2)));
    assertFalse(sameShape(shapeOf(3, 3, 3, 64, 2), shapeOf(3, 3, 3, 65, 2)));
    assertTrue(sameShape(shapeOf(3, 3, 3, 65, 2), shapeOf(3, 3, 3, 66, 2)));
    assertFalse(sameShape(shapeOf(80, 80, 80, 79, 2), shapeOf(80, 80, 80, 80, 2)));
    assertFalse(sameShape(shapeOf(80, 80, 80, 80, 2), shapeOf(80, 80, 80, 81, 2)));
    assertTrue(sameShape(shapeOf(80, 80, 80, 81, 2), shapeOf(80, 80, 80, 82, 2)));
    // Links to the row and the slot behind it, however far, and else up to 64.
    assertFalse(sameShape(shapeOf(80, 80, 80, 80, 80), shapeOf(80, 80, 80, 80, 81)));
    assertFalse(sameShape(shapeOf(80, 80, 80, 80, 81), shapeOf(80, 80, 80, 80, 82)));
    assertTrue(sameShape(shapeOf(80, 80, 80, 80, 82), shapeOf(80, 80, 80, 80, 83)));
    assertFalse(sameShape(shapeOf(3, 3, 3, 3, 64), shapeOf(3, 3, 3, 3, 65)));
    assertFalse(sameShape(shapeOf(3, 3, 3, 3, 65), shapeOf(3, 3, 3, 3, 66)));
    assertTrue(sameShape(shapeOf(3, 3, 3, 3, 66), shapeOf(3, 3, 3, 3, 67)));
    // Counts are listed when the last child is.
    assertFalse(sameShape(shapeOf(3, 64, 3, 3, 2), shapeOf(3, 64, 4, 3, 2)));
    assertTrue(sameShape(shapeOf(3, 65, 3, 3, 2), shapeOf(3, 66, 4, 5, 2)));
  }

  @Test
  void theFirstPageOfAThreadCanBeAnyPage() throws Exception {
    final List<List<RowRecordFixture>> pages = new ArrayList<>();
    pages.add(everySection());
    final List<RowRecordFixture> texts = new ArrayList<>();
    final List<RowRecordFixture> listed = new ArrayList<>();
    final List<RowRecordFixture> numbers = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      texts.add(record(slot, 50, ALONE, 0, 0, RowRecordFixture.text("t".repeat(150) + slot)));
      listed.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, 1L << 40, 1L << 41}, 1L << 42, 1L << 43, 0, 0,
          -1, slot * 1_000, null));
      numbers.add(record(slot, 49, new long[] {(long) slot << 33, 5_000L * slot, -1, -1, -1}, slot, slot,
          RowRecordFixture.number(3, (long) slot << 50)));
    }
    // More bytes of texts than of everything else, kept by the rows and in a dictionary.
    final List<RowRecordFixture> longTexts = new ArrayList<>();
    final List<RowRecordFixture> longDictionary = new ArrayList<>();
    for (int slot = 0; slot < 240; slot++) {
      longTexts.add(record(slot, 50, ALONE, 0, 0, RowRecordFixture.text("t".repeat(980) + slot)));
      longDictionary.add(record(slot, 50, ALONE, 0, 0, RowRecordFixture.text("t".repeat(980) + slot % 191)));
    }
    pages.addAll(List.of(texts, listed, numbers, longTexts, longDictionary, columns()));
    for (final List<RowRecordFixture> records : pages) {
      final Throwable[] failure = new Throwable[1];
      final long pageKey = records.size() == 1_024
          ? 0
          : 1;
      final Thread thread = new Thread(() -> model(pageKey, records));
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      encode(0, 0, 0, List.of(record(5, 49, ALONE, 7, 7, RowRecordFixture.number(3, 1))), shapes);
      final byte[] image = encode(pageKey, 0, 0, records, shapes);
      final Thread checker = new Thread(() -> RowPageCheck.check(image, shapes.table()));
      checker.setUncaughtExceptionHandler((_, thrown) -> failure[0] = thrown);
      checker.start();
      checker.join();
      thread.setUncaughtExceptionHandler((_, thrown) -> failure[0] = thrown);
      thread.start();
      thread.join();
      assertNull(failure[0]);
    }
  }

  private static PageReference reference(final long key, final long hash) {
    final PageReference reference = new PageReference().setKey(key);
    reference.setOverflowHash(hash);
    return reference;
  }

  @Test
  void overflowReferencesHaveTheirChecksums() {
    final KeyValueLeafPage page = RowPageFixture.page(300, 5, List.of(record(1, 50, new long[] {307_200, -1, -1, -1, -1},
        0, 0, new byte[] {2, 0})));
    page.setPageReference(307_201, reference(4_096, 0x11223344L));
    page.setPageReference(308_223, reference(8_192, 0x99AABBCCL));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageRoundTrip.encode(page, shapes);
    assertEquals(hex("""
        16 00 02 ac02 05 | page kind 22, overflow references, page key 300, revision 5
        02 04 02         | two references with checksums, frame numbers of 2 bytes
        0100 ff03        | the slots 1 and 1,023
        0002 0004        | their pages, at 512 * 8 and 1,024 * 8
        """), HexFormat.of().formatHex(image, 0, 17));
    // The checksums as every other page has them (FMT-249), the high byte first.
    assertEquals("1122334499aabbcc", HexFormat.of().formatHex(image, 17, 25));
    assertEquals(image.length, RowPageImage.bytes(300, 5, 0, page.getReferencesMap(), null, image.length - 25));
    new RowPageRoundTrip().requireSame(page, image, shapes.table());
    page.close();
  }

  /** FMT-249: the smallest width that has the largest frame number of the page, up to the last frame of all. */
  @ParameterizedTest
  @CsvSource({"8, 1", "2040, 1", "2048, 2", "524280, 2", "524288, 3", "134217720, 3", "134217728, 4", "34359738360, 4",
      "34359738368, 5", "8796093022200, 5", "8796093022208, 6", "2251799813685240, 6", "2251799813685248, 7",
      "576460752303423480, 7", "576460752303423488, 8", "9223372036854775800, 8"})
  void theFrameNumbersOfOverflowPagesTakeAsFewBytesAsTheyNeed(final long offset, final int width) {
    for (final boolean checksums : new boolean[] {false, true}) {
      final KeyValueLeafPage page = RowPageFixture.page(0, 5, List.of(RowRecordFixture.removed(3)));
      for (final int slot : new int[] {9, 1_023}) {
        final PageReference reference = new PageReference().setKey(slot == 9 ? offset : 8);
        if (checksums) {
          reference.setOverflowHash(slot == 9 ? 0xFFFF_FFFFL : 0);
        }
        page.setPageReference(slot, reference);
      }
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(page, shapes);
      assertEquals(width, image[7]);
      final int front = 8 + 2 * (Short.BYTES + width + (checksums ? Integer.BYTES : 0));
      assertEquals(image.length, RowPageImage.bytes(0, 5, 0, page.getReferencesMap(), null, image.length - front));
      new RowPageRoundTrip().requireSame(page, image, shapes.table());
      page.close();
    }
  }
}
