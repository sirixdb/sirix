/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.bytes.ByteArrayList;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-268: whatever the bytes of a row page are, they are an undamaged page or a named error. */
@Verifies("FMT-268")
@Verifies("FMT-269")
final class RowPageDamageConformanceTest {

  /** The page of {@link RowPageConformanceTest#everySection}, whose fields are explained there. */
  private static final String EVERY_SECTION = """
      160003 01 09 0807060504030201 01 00 02 1e00 5e04
      0e000d0c00000000 000000010000020000030000 0040000e 02000bb8d080ff
      022be80301000500f1fb 010504 0105fc 0000ff 01180201008813
      034094019501 9601f61eb80b581b 05 0504d4fe64000000 0001030200 0402
      c63befbaf3ce3b2d00 00188582388d04599586 89a059aaa8db0a e704
      5001 6162636465 746174627463746474657466746774687469746a746b746c""".replaceAll("\\s", "");

  private static ShapeTable shapes(final long pageKey, final List<RowRecordFixture> records) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    image(pageKey, records, shapes);
    return shapes.table();
  }

  private static byte[] image(final long pageKey, final List<RowRecordFixture> records, final ShapeAppender shapes) {
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, 9, records);
    try {
      return RowPageRoundTrip.encode(page, shapes);
    } finally {
      page.close();
    }
  }

  @Test
  void theUndamagedPagePasses() {
    RowPageCheck.check(HexFormat.of().parseHex(EVERY_SECTION), shapes(1, RowPageConformanceTest.everySection()));
  }

  /** FMT-268, rule 9, and a section that ends too soon; the page ends with two hashes and the byte of the row words. */
  @Test
  void hashesThatAreAllZeroOrCutAreRefused() {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 1, 1}, 1, 1, 0, 0, -1, 1, null).withHash(7),
        new RowRecordFixture(1, 24, new long[] {0, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(0, records, shapes);
    RowPageCheck.check(image, shapes.table());
    for (int cut = 1; cut <= 2 * Long.BYTES + 1; cut++) {
      final byte[] shorter = Arrays.copyOf(image, image.length - cut);
      assertThrows(SirixIOException.class, () -> RowPageCheck.check(shorter, shapes.table()));
    }
    image[image.length - 2 * Long.BYTES - 1] = 0;
    final String message = assertThrows(SirixIOException.class, () -> RowPageCheck.check(image, shapes.table())).getMessage();
    assertTrue(message.contains("it has hashes and each of them is 0"), message);
  }

  /** A document root, two objects with one prefix, one with another prefix and a child, and a removed marker. */
  static List<RowRecordFixture> labelled() {
    final long[] alone = {-1, -1, -1, -1, -1};
    return List.of(new RowRecordFixture(0, 31, new long[] {-1, -1, -1, 900, 900}, 1, 1, 0, 0, -1, 1, null),
        new RowRecordFixture(2, 24, new long[] {900, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null).withLabel(17, 33),
        new RowRecordFixture(4, 24, new long[] {900, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null).withLabel(17, 200),
        new RowRecordFixture(6, 24, new long[] {901, -1, -1, 7, 7}, 1, 1, 0, 0, -1, 1, null).withLabel(5_000, 126, 49),
        new RowRecordFixture(7, 51, new long[] {6, -1, -1, -1, -1}, 0, 0, 3, 4, -1, 1, null).withLabel(5_000, 126, 49, 17),
        RowRecordFixture.removed(9));
  }

  /** A page with these records, and with two that are in overflow pages as a whole. */
  private static byte[] labelledImage(final ShapeAppender shapes) {
    final KeyValueLeafPage page = RowPageFixture.page(0, 9, labelled());
    try {
      RowPageFixture.addRecordInOverflowPage(page, 12, 520, new int[] {5_000});
      RowPageFixture.addRecordInOverflowPage(page, 3, 512, new int[] {17, 49});
      RowPageFixture.addRecordInOverflowPage(page, 14, 528, null);
      return RowPageRoundTrip.encode(page, shapes);
    } finally {
      page.close();
    }
  }

  /** FMT-268, rule 11: whoever checks a page and whoever reads it finds a label that is not that of a record in an overflow page. */
  @ParameterizedTest
  @CsvSource({
      // a slot with a row, one without anything
      "030002001232, 020002001232, 2", "0c0002009309, 0d0002009309, 13"})
  void aLabelBesideTheRowsIsThatOfARecordInAnOverflowPage(final String from, final String to, final int slot) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final String whole = HexFormat.of().formatHex(labelledImage(shapes));
    assertEquals(whole.indexOf(from), whole.lastIndexOf(from));
    final byte[] damaged = HexFormat.of().parseHex(whole.replace(from, to));
    final String reason = "Damaged row page 0: slot " + slot + " and its overflow pages do not agree";
    assertEquals(reason,
        assertThrows(SirixIOException.class, () -> RowPageCheck.check(damaged, shapes.table())).getMessage());
    assertEquals(reason, assertThrows(SirixIOException.class,
        () -> RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, damaged, shapes.table())).getMessage());
  }

  /**
   * FMT-262, by hand: the step 16, two prefixes, offsets of 3 bits; last divisions from 33 on in 8 bits. The five rows have 0, prefix 0 and
   * 33, prefix 0 and 200, prefix 1 and 49, and 0, in 9 bits each. The prefixes start at 0 and 1 and end at 4. They are 17, and 5,000 with 126.
   * Two records have no row and a label: that of slot 3 is 17 with 49, and that of slot 12 is 5,000.
   */
  @Test
  void theLabelsOfAPageAreStoredAsTheSpecificationSays() {
    final byte[] image = labelledImage(new ShapeAppender(ShapeTable.EMPTY));
    final String labels = "10000000 0200 03 0008 21 0000380d0100 0801 12 9309 7f 0200 0300 0200 1232 0c00 0200 9309".replace(" ", "");
    assertTrue(HexFormat.of().formatHex(image).contains(labels), () -> HexFormat.of().formatHex(image));
  }

  /** The largest division that a row page has, 270,549,118: as the last one of a root, and of a child one step behind none. */
  @ParameterizedTest
  @CsvSource({"0008210000, 0208d73f20100000", "10000000020003, 7c402010020003"})
  void aLabelWithTheLargestDivisionIsRead(final String from, final String to) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = HexFormat.of().parseHex(HexFormat.of().formatHex(labelledImage(shapes)).replace(from, to));
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table());
    try (page) {
      final int[] ofRoot = {17, 270_549_118};
      final int[] ofChild = {5_000, 126, 49, 270_549_117};
      final boolean root = from.startsWith("0008");
      assertArrayEquals(RowRecordFixture.removed(0).withLabel(root
          ? ofRoot
          : ofChild).labelBytes(), page.getDeweyIdAsByteArray(root
              ? 4
              : 7));
    }
  }

  /** Each line replaces a run of hex digits that occurs once and names what the refusal has to say. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      160003     | 010003           | another page kind
      1600030109 | 1600038f8080808080808001 09 | page key
      1600030109 | 160003810009     | its page key is not a varint of minimal length
      1600030109 | 16000301ffffffff0f | its revision is 4294967295
      0807060504030201 | 0000000000000000 | its flags announce a salt
      0100021e00 | 0000021e00       | its flags announce overflow pages
      0100021e00 | 0101021e00       | hash form
      0100021e00 | 0102021e00       | hash form
      0100021e00 | 0103021e00       | hash form
      0100021e00 | 0105021e00       | hash form
      0100021e00 | 0100021f00       | slot 30 and its overflow pages do not agree
      0100021e00 | 0100020004       | not in the order of their slots
      0100021e005e04 | 0200021e001e005e045e04 | not in the order of their slots
      0100021e00 | 0100001e00       | overflow pages have a width of 0
      0100021e00 | 0100091e00       | overflow pages have a width of 9
      0100021e005e04 | 0100031e005e0400 | overflow pages have a width of 3 and need less
      0100021e005e04 | 0100081e005e04000000000000 | overflow pages have a width of 8 and need less
      0100021e005e04 | 0100011e0000 | an overflow page has the frame number 0
      0100021e005e04 | 0200021e001f005e040000 | an overflow page has the frame number 0
      0100021e005e04 | 0100081e000000000000000010 | an overflow page has the frame number 1152921504606846976
      0100021e005e04 | 0100081e000000000000000080 | an overflow page has the frame number 9223372036854775808
      5e040e00   | 5e044e00         | a bit that is not assigned
      5e040e00   | 5e048e00         | a bit that is not assigned
      5e040e00   | 5e041e00         | the step of its labels is not even, or none
      5e040e00   | 5e043e00         | the step of its labels is not even, or none
      5e040e00   | 5e045e00         | a bit that is not assigned
      5e040e00   | 5e040e01         | a bit that is not assigned
      0d0c00000000 | 0d0c00400000   | a bit that is not assigned
      0d0c00000000 | 0d0c00800000   | a bit that is not assigned
      0d0c00000000 | 0d0c00000100   | a bit that is not assigned
      0d0c00000000 | 0d0c00000080   | a bit that is not assigned
      0e000d0c   | 0f000d0c         | its gaps as a lane and as a list
      0e000d0c   | 0e000d3c         | more shapes than rows
      0100000200 | 0400000200       | it names shape 4, the shape table has 4
      0100000200 | 0000000200       | it names a shape twice
      0040000e   | 0040001e         | a bit behind the last value of its shape codes
      0040000e   | 0080000e         | not in the order of their first use
      0040000e   | 0040000a         | it names a shape that no row has
      02000bb8d080ff | 00000bb8d080ff | its list of gaps has an impossible length
      02000bb8d080ff | 02000bb0d080ff | it lists a gap that is none
      02000bb8d080ff | 02000bb85080ff | its list of gaps does not ascend
      02000bb8d080ff | 02000bb8d0c0ff | a row ends behind the last slot
      022be803   | 822be803         | a link lane has an unknown form
      022be803   | 3a2be803         | a link lane has an unknown form
      022be80301000500 | 022be80300000500 | an impossible number of outliers
      022be80301000500 | 022be80301000600 | its list of outliers does not fit its rows
      f1fb010504 | f1fb012504       | a link lane has an unknown form
      0000ff     | 0001ff           | a revision lane has an unknown form
      01180201   | 01180001         | a dictionary of revisions has an impossible size
      01180201   | 01180301         | a dictionary of revisions has an impossible size
      03409401   | 00409401         | its list of values has an impossible length
      03409401   | 03409301         | its list of values does not fit its shapes
      034094019501 | 034094019601   | its list of values does not fit its shapes
      f61eb80b581b | f61eb88b581b   | a listed count is negative
      9501960    | 9501970          | its list of values does not fit its shapes
      0340940195 | 0340970195       | its list of values does not fit its shapes
      9501960    | 9501950          | its list of values does not fit its shapes
      687469746a746b746c | '' | the width of its text starts does not fit its texts
      581b05     | 581b00           | a text column has an impossible width
      0504d4fe   | 0d04d4fe         | a number column has an unknown form
      0504d4fe   | 0539d4fe         | a number column has an unknown form
      64000000   | 01000000         | a number column has an impossible divisor
      64000000   | 00000008         | a number column has an impossible divisor
      0001030200 | 0101030200       | symbol table
      0001030200 | 0601030200       | a text column has an unknown form
      0402c63b   | 0602c63b         | a text column has an unknown form
      0001030200 | 0801030200       | a text column has an unknown form
      0001030200 | 0001200200       | a text column has an impossible width
      0001030200 | 0001030300       | a dictionary of texts has an impossible size
      0402c63b   | 0400c63b         | a text column has an impossible width
      0402c63b   | 000203           | a dictionary of texts has an impossible size
      3b2d00     | 3b2d80           | a bit behind the last value of its row words
      0000ff     | 0010ffff         | the writer stores its records in another form
      db0a       | db1a             | a bit behind the last value of its value words
      50016162   | 51016162         | a dictionary does not start at 0
      50016162   | 58006162         | the offsets of a dictionary descend
      746b746c   | 746b             | a text leaves the texts of its row
      """)
  void aBrokenRuleIsRefusedWithItsReason(final String from, final String to, final String reason) {
    final int at = EVERY_SECTION.indexOf(from);
    assertTrue(at >= 0 && at % 2 == 0, from + " is not in the page");
    assertEquals(-1, EVERY_SECTION.indexOf(from, at + 1), from + " is twice in the page");
    final byte[] damaged = HexFormat.of().parseHex(EVERY_SECTION.replace(from, to.replace(" ", "")));
    final String message = String.valueOf(assertThrows(SirixIOException.class,
        () -> RowPageCheck.check(damaged, shapes(1, RowPageConformanceTest.everySection()))).getMessage());
    assertTrue(message.startsWith("Damaged row page ") && message.contains(reason), message);
  }

  private static final long[] ALONE = {-1, -1, -1, -1, -1};

  /** Pages with what {@link #EVERY_SECTION} cannot have beside its own forms. */
  private static List<RowRecordFixture> records(final String page) {
    final List<RowRecordFixture> records = new ArrayList<>();
    switch (page) {
      case "dictionaries" -> {
        // A removed marker, and objects with one text: three parents' keys, revisions and texts.
        records.add(RowRecordFixture.removed(0));
        for (int i = 0; i < 12; i++) {
          final int slot = 1 + 2 * i;
          final int revision = new int[] {7, 1 << 29, 1 << 30}[i % 3];
          records.add(new RowRecordFixture(slot, 24, new long[] {i == 5
              ? 9_000_000_000L
              : 4_000, -1, -1, slot + 1, slot + 1}, 1, 1, -1, -1, -1, revision, null));
          records.add(new RowRecordFixture(slot + 1, 50, new long[] {slot, -1, -1, -1, -1}, 0, 0, 8, i % 3 % 2, -1,
              revision, RowRecordFixture.text(new String[] {"north", "south", "west"}[i / 3 % 3])));
        }
      }
      case "gaps" -> {
        for (int slot = 0; slot < 6; slot += 2) {
          records.add(new RowRecordFixture(slot, 24, new long[] {slot == 2
              ? 1L << 60
              : 0, -1, -1, -1, -1}, 0, 0, -1, -1, -1, 1, null));
        }
      }
      case "divisor" -> {
        final long divisor = (1 << 20) + 1;
        for (final long times : new long[] {0, 1, (1L << 42) + 1}) {
          records.add(new RowRecordFixture(records.size(), 49, ALONE, 0, 0, 1, 1, -1, 1, RowRecordFixture.number(3,
              divisor * times)));
        }
      }
      case "float" -> records.add(new RowRecordFixture(0, 49, ALONE, 0, 0, 1, 1, -1, 1, new byte[] {1, 0, 0, -128, 63}));
      case "labels" -> records.addAll(labelled());
      case "3 prefixes" -> {
        final int[] prefixes = {17, 49, 81, 17};
        for (int row = 0; row < prefixes.length; row++) {
          records.add(object(2 * row, prefixes[row], 33));
        }
      }
      case "divided" -> {
        for (int row = 0; row < 16; row++) {
          records.add(object(2 * row, 17, 17 + 1_600 * row));
        }
      }
      default -> throw new IllegalArgumentException(page);
    }
    return records;
  }

  private static RowRecordFixture object(final int slot, final int... label) {
    return new RowRecordFixture(slot, 24, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null).withLabel(label);
  }

  private static String refusal(final byte[] body, final ShapeTable shapes) {
    return String.valueOf(assertThrows(SirixIOException.class,
        () -> RowPageDecoder.current().decode(body, body.length, 0, shapes)).getMessage());
  }

  /** A reader does not encode a page again, so opening it has to find these by itself. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      dictionaries | 000000010000020000>000000010000000000 | it names a shape twice
      dictionaries | 64599601>645b9601         | its shapes are not in the order of their first use
      dictionaries | 20a66229>22a66229         | a row has a link that its root cannot have
      dictionaries | 20a66229>21a66229         | a row has a link that its root cannot have
      dictionaries | 20a66229>24a66229         | a removed marker has a revision
      dictionaries | 20a66229>e0a66229         | a row names a revision that its lane does not have
      dictionaries | 20a66229>10a66229         | its list of outliers does not fit its rows
      dictionaries | 20a66229>20a6622a         | its list of outliers does not fit its rows
      dictionaries | 20a66229>20a66219         | its list of outliers does not fit its rows
      dictionaries | a00f0100>a00f0d00         | an impossible number of outliers
      dictionaries | a00f0100>a08f0100         | a link leads to node key -28768
      dictionaries | 0a500a24>0a530a24         | a value names text 3 of 3
      dictionaries | 04030020a6>04040020a6     | a dictionary of texts has an impossible size
      dictionaries | 000204030020a6>004004000020a6 | a dictionary of texts has an impossible size
      dictionaries | 00000c08>08000c08,00400002>0040010002 | its flags and its columns differ on own texts
      dictionaries | 00000c08>04000c08,00400002>0040010008000100 02 | its list of values does not fit its shapes
      gaps         | 0100020000>0100020010     | its rows overlap
      gaps         | 00084000>00004000         | its rows overlap
      gaps         | 0100020000>0200020000,00084000>0100000c00 | it lists a gap that is none
      gaps         | 0100020000>0200020000,00084000>0100010400 | it lists a gap that is none
      divisor      | 010000000004>ffffffffff07 | a number is larger than a number can be
      float        | 2801>2802                 | the bytes of a number are not one number
      float        | 2801>0001                 | the bytes of a number are not one number
      labels       | 10000000020003>11000000020003    | the step of its labels is not even, or none
      labels       | 10000000020003>00000000020003    | the step of its labels is not even, or none
      labels       | 10000000020003>00000080020003    | the step of its labels is not even, or none
      labels       | 10000000020003>7e402010020003    | no label follows for a record of a row
      labels       | 10000000020003>10000000000003    | its labels have an impossible number of prefixes
      labels       | 10000000020003>10000000060003    | its labels have an impossible number of prefixes
      labels       | 10000000020003>10000000020004    | the prefixes of its labels do not fit their offsets
      labels       | 10000000020003>10000000020013    | the prefixes of its labels do not fit their offsets
      labels       | 10000000020003>10000000020020    | its labels have an impossible width
      labels       | 0200030008210000>0200030021210000 | its labels have an impossible width
      labels       | 08011293097f>09011293097f        | the prefixes of its labels do not fit their offsets
      labels       | 08011293097f>28011293097f        | the prefixes of its labels do not fit their offsets
      labels       | 08011293097f>30011293097f        | the prefixes of its labels do not fit their offsets
      labels       | 10000000020003>10000000020004,08011293097f>10041293097f | the prefixes of its labels do not fit their offsets
      labels       | 08011293097f>10011293097f        | a label has a division that no row page has
      labels       | 08011293097f>08010093097f        | a label has a division that no row page has
      labels       | 08011293097f>0801f093097f        | a label has a division that no row page has
      labels       | 08011293097f>080112930980        | a label has a division that no row page has
      labels       | 08011293097f>100193099309        | two prefixes of its labels are equal
      labels       | 0000380d0100>000038050100        | its labels have a prefix that no row has
      labels       | 0000380d0100>0002380d0100        | the prefixes of its labels are not in the order of their first use
      labels       | 0000380d0100>0100380d0100        | a row without a label has one
      labels       | 0000380d0100>0000380d1100        | a row without a label has one
      labels       | 0000380d0100>0000380d0120        | a bit behind the last value of its labels is set
      labels       | 0008210000>0008ff0000            | no label follows for a record of a row
      labels       | 0008210000>0208d83f20100000      | no label follows for a record of a row
      labels       | 7f02000300>7f00040300            | it has more labels beside its rows than slots
      labels       | 7f02000300>7fff030300            | it ends in the labels beside its rows
      labels       | 7f02000300>7f1e000300            | it ends in the labels beside its rows
      labels       | 030002001232>0c0002001232        | the slots of the labels beside its rows do not ascend
      labels       | 030002001232>0e0002001232        | the slots of the labels beside its rows do not ascend
      labels       | 0c0002009309>000402009309        | the slots of the labels beside its rows do not ascend
      labels       | 030002001232>030000001232        | a label has a division that no row page has
      labels       | 030002001232>0300020012f0        | a label has a division that no row page has
      labels       | 0c0002009309>0c0001009309        | a label has a division that no row page has
      labels       | 0c0002009309>0c00ffff9309        | its labels
      3 prefixes   | 24e412325200>e4e412325200        | the prefixes of its labels are not in the order of their first use
      3 prefixes   | 24e412325200>24e412323200        | two prefixes of its labels are equal
      divided      | 1140060000>11ffffff07            | no label follows for a record of a row
      """)
  void openingAPageFindsWhatNoReaderMayFollow(final String page, final String changes, final String reason) {
    final List<RowRecordFixture> records = records(page);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] whole = "labels".equals(page)
        ? labelledImage(shapes)
        : image(0, records, shapes);
    final RowPageImage read = RowPageImage.read(Bytes.wrapForRead(Arrays.copyOfRange(whole, 1, whole.length)));
    final byte[] body = Arrays.copyOf(read.body(), read.bodyBytes());
    RowPageDecoder.current().decode(body, body.length, 0, shapes.table());
    String damaged = HexFormat.of().formatHex(body);
    for (final String change : changes.replace(" ", "").split(",", -1)) {
      final String[] parts = change.split(">", -1);
      final int at = damaged.indexOf(parts[0]);
      assertTrue(at >= 0 && at % 2 == 0 && damaged.indexOf(parts[0], at + 1) < 0, () -> parts[0] + " in "
          + HexFormat.of().formatHex(body));
      damaged = damaged.replace(parts[0], parts[1]);
    }
    final String message = refusal(HexFormat.of().parseHex(damaged), shapes.table());
    assertTrue(message.startsWith("Damaged row page 0: ") && message.contains(reason), message);
  }

  /**
   * Whatever is behind a body, its records are the same. Values are read eight bytes at a time, so a body with fewer behind it is copied,
   * and whoever leaves eight, as a commit does that checks what it has written, pays for no copy: its records are read where they stand.
   */
  @Test
  void aBodyWithEightBytesBehindItIsReadWhereItStands() {
    final List<RowRecordFixture> records = List.of(new RowRecordFixture(0, 50, ALONE, 0, 0, 1, 1, -1, 1,
        RowRecordFixture.text("Übergabe")));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] whole = image(0, records, shapes);
    final int length = whole.length - 5;
    final byte[] text = "Übergabe".getBytes(StandardCharsets.UTF_8);
    byte[] expected = null;
    for (int behind = 0; behind <= 20; behind++) {
      final byte[] body = Arrays.copyOfRange(whole, 5, whole.length + behind);
      Arrays.fill(body, length, body.length, (byte) 0xA5);
      final RowPageDecoder decoder = RowPageDecoder.current();
      decoder.decode(body, length, 0, shapes.table());
      final byte[] record = record(decoder);
      if (expected == null) {
        expected = record;
      }
      assertArrayEquals(expected, record, behind + " bytes behind it");
      final int at = Collections.indexOfSubList(ByteArrayList.wrap(body), ByteArrayList.wrap(text));
      assertTrue(at > 0, "the text is not packed");
      body[at + 4] = 'X';
      assertEquals(behind >= Long.BYTES, !Arrays.equals(expected, record(decoder)), behind + " bytes behind it");
    }
  }

  private static byte[] record(final RowPageDecoder decoder) {
    final byte[] target = new byte[decoder.maxBytes(0)];
    return Arrays.copyOf(target, decoder.writeRecord(0, target));
  }

  /** Objects and fields: three rows of two records, whose links are those of page 1, all of them right there. */
  private static List<RowRecordFixture> pairs(final int slot, final int recordIndex, final int link,
      final int distance) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < 3; row++) {
      final int root = slot + row * 300;
      final long key = 1_024L + root;
      // A lane has distances only if they are shorter than the node keys, so no other parent stands beside these.
      final long[] ofRoot = {recordIndex == 1 && link == 0
          ? -1
          : 9_000, -1, -1, key + 1, key + 1};
      final long[] ofField = {key, -1, -1, -1, -1};
      (recordIndex == 0
          ? ofRoot
          : ofField)[link] = key + recordIndex + distance;
      records.add(new RowRecordFixture(root, 24, ofRoot, 1, 1, -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(root + 1, 53, ofField, 0, 0, 1, 1, -1, 1, null));
    }
    return records;
  }

  /**
   * Links count from the record, so the same bytes with page key 0 in place of 1 lead 1,024 node keys lower. The
   * page is refused if that is in front of node 0, which includes -1, the answer for no link at all. Otherwise it
   * opens and has the link. The distances are those of a link in a shape, of a listed one and, for the first three
   * links of the first record of a row, of a lane.
   */
  @ParameterizedTest
  @CsvSource({"0, -1", "0, -64", "0, -65", "0, -900", "5, -5", "5, -6", "5, -7", "20, -300", "62, -62", "62, -63",
      "62, -64", "63, -63", "63, -64", "64, -64", "64, -65", "64, -66", "200, -200", "200, -201", "200, -202", "290, 3"})
  void aLinkInFrontOfTheFirstNodeIsFoundWhenThePageIsOpened(final int slot, final int distance) {
    for (int recordIndex = 0; recordIndex < 2; recordIndex++) {
      for (int link = 0; link < 5; link++) {
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        final byte[] image = image(1, pairs(slot, recordIndex, link, distance), shapes);
        RowPageReaderPropertyTest.open(image, shapes.table()).close();
        assertEquals(1, image[3], "the page key");
        image[3] = 0;
        final long target = (long) slot + recordIndex + distance;
        final String what = "link " + link + " of record " + recordIndex;
        if (target < 0) {
          final String refusal = String.valueOf(assertThrows(SirixIOException.class,
              () -> RowPageReaderPropertyTest.open(image, shapes.table()), what).getMessage());
          assertEquals("Damaged row page 0: a link leads to node key " + target, refusal, what);
        } else {
          final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
          final RowRecord reader = new RowRecord();
          assertTrue(reader.moveTo(page.rows(), slot + recordIndex) > 0);
          assertEquals(target, link(reader, link), what);
          page.close();
        }
      }
    }
  }

  /** FMT-268, 10: a step with which the label of a later sibling would have a division that no row page has. */
  @ParameterizedTest
  @CsvSource({"10, true", "12, true", "14, false", "20, false"})
  void aStepLeadsNoSiblingBehindTheLargestDivision(final String step, final boolean isRight) {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(5, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17, 270_549_100),
        new RowRecordFixture(6, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17, 270_549_116));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final String image = HexFormat.of().formatHex(image(0, records, shapes));
    final int at = image.indexOf("10000000", 2 * 13);
    final byte[] changed = HexFormat.of().parseHex(image.substring(0, at) + step + image.substring(at + 2));
    if (isRight) {
      RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, changed, shapes.table()).close();
    } else {
      assertEquals("Damaged row page 0: no label follows for a record of a row", assertThrows(SirixIOException.class,
          () -> RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, changed, shapes.table())).getMessage());
    }
  }

  /**
   * FMT-262: the step counts for a record behind the root of its row alone. Behind the root 17, 17 of a row stands nothing, a sibling or a
   * child. The one has the step added to the last division of the root, and the other the step and 1 behind the label of the root.
   */
  @ParameterizedTest
  @CsvSource({
      "nothing, 2147483646, ", "sibling, 200000000, 200000017", "sibling, 270549100, 270549117", "sibling, 270549102, ",
      "child, 270549116, 270549117", "child, 270549118, ", "child, 2147483646, "})
  void aStepIsAsLargeAsTheLabelsThatFollowAllow(final String behind, final int step, final @Nullable Integer last) {
    final List<RowRecordFixture> records = new ArrayList<>();
    if (!"child".equals(behind)) {
      for (int slot = 5; slot <= ("sibling".equals(behind)
          ? 6
          : 5); slot++) {
        records.add(new RowRecordFixture(slot, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17,
            17 + 16 * (slot - 5)));
      }
    } else {
      records.add(new RowRecordFixture(5, 24, new long[] {9_000, -1, -1, 6, 6}, 1, 1, 0, 0, -1, 1, null).withLabel(17, 17));
      records.add(new RowRecordFixture(6, 51, new long[] {5, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17, 17, 17));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final String whole = HexFormat.of().formatHex(image(0, records, shapes));
    final String labels = "100000000100010000"; // the step, a prefix, offsets of 1 bit
    assertEquals(whole.indexOf(labels), whole.lastIndexOf(labels));
    final String changed = HexFormat.of().formatHex(ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(step).array());
    final byte[] image = HexFormat.of().parseHex(whole.replace(labels, changed + labels.substring(8)));
    if (last == null && records.size() > 1) {
      assertEquals("Damaged row page 0: no label follows for a record of a row", assertThrows(SirixIOException.class,
          () -> RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table())).getMessage());
      return;
    }
    try (KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table())) {
      assertArrayEquals(records.get(0).labelBytes(), page.getDeweyIdAsByteArray(5));
      if (last != null) {
        final RowRecordFixture second = "child".equals(behind)
            ? records.get(1).withLabel(17, 17, last)
            : records.get(1).withLabel(17, last);
        assertArrayEquals(second.labelBytes(), page.getDeweyIdAsByteArray(6));
      }
    }
  }

  /** FMT-262: the labels beside the rows can be the last bytes of a body, and the shortest label has one byte. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 200})
  void theShortestLabelsBesideTheRowsAreRead(final int labels) {
    final KeyValueLeafPage written = RowPageFixture.page(0, 9, List.of(object(0, 17, 33)));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image;
    try {
      for (int index = 0; index < labels; index++) {
        RowPageFixture.addRecordInOverflowPage(written, 20 + index, 520 + 8L * index, new int[] {index % 126});
      }
      image = RowPageRoundTrip.encode(written, shapes);
    } finally {
      written.close();
    }
    assertEquals((labels - 1) % 126 + 1, image[image.length - 1], "the page ends in a label");
    try (KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table())) {
      for (int index = 0; index < labels; index++) {
        assertArrayEquals(new byte[] {(byte) (index % 126 + 1)}, page.getDeweyIdAsByteArray(20 + index));
      }
    }
  }

  /** FMT-268, 10: a sibling of the root of a row that is of another sort has no label that follows. Without labels such a row is right. */
  @Test
  void aRowWithLabelsHasNoSiblingOfAnotherSortThanItsRoot() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    image(0, elementAndNamespace(9_000, false), shapes);
    final byte[] image = image(0, elementAndNamespace(5, true), shapes);
    RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table()).close();
    assertEquals(1, image[13], "the number of the shape");
    image[13] = 0;
    assertEquals("Damaged row page 0: no label follows for a record of a row", assertThrows(SirixIOException.class,
        () -> RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, shapes.table())).getMessage());
  }

  private static List<RowRecordFixture> elementAndNamespace(final long parentOfTheNamespace, final boolean labels) {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(5, 1, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17),
        new RowRecordFixture(6, 13, new long[] {parentOfTheNamespace, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17, 0, 17));
    return labels
        ? records
        : records.stream().map(RowRecordFixture::withoutLabel).toList();
  }

  /** The same for the keys of the namespaces and attributes of an element, which lead to nodes as a link does (FMT-262). */
  @ParameterizedTest
  @CsvSource({"5, -5", "5, -6", "5, -7", "62, -62", "62, -63", "62, -64", "63, -64", "64, -64", "64, -65", "200, -201",
      "290, 3"})
  void aKeyOfAnElementInFrontOfTheFirstNodeIsFoundWhenThePageIsOpened(final int slot, final int distance) {
    for (int which = 0; which < 4; which++) {
      final long key = 1_024L + slot + distance;
      final long[] keys = which % 2 == 0
          ? new long[] {key, 1_024L + slot + 1}
          : new long[] {1_024L + slot + 1, key};
      final boolean namespaces = which < 2;
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(1, List.of(new RowRecordFixture(slot, 1, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          null, new RowRecordFixture.Xml(-1, -1, namespaces
              ? keys
              : new long[0], namespaces
                  ? new long[0]
                  : keys), 0, null)), shapes);
      RowPageReaderPropertyTest.open(image, shapes.table()).close();
      assertEquals(1, image[3], "the page key");
      image[3] = 0;
      final long target = (long) slot + distance;
      final String what = "key " + which;
      if (target < 0) {
        assertEquals("Damaged row page 0: a link leads to node key " + target, assertThrows(SirixIOException.class,
            () -> RowPageReaderPropertyTest.open(image, shapes.table()), what).getMessage(), what);
      } else {
        try (final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table())) {
          final RowRecord reader = new RowRecord();
          assertTrue(reader.moveTo(page.rows(), slot) > 0);
          assertEquals(target, namespaces
              ? reader.namespaceKey(which % 2)
              : reader.attributeKey(which % 2), what);
        }
      }
    }
  }

  private static long link(final RowRecord rowRecord, final int link) {
    return switch (link) {
      case 0 -> rowRecord.parentKey();
      case 1 -> rowRecord.rightSiblingKey();
      case 2 -> rowRecord.leftSiblingKey();
      case 3 -> rowRecord.firstChildKey();
      default -> rowRecord.lastChildKey();
    };
  }

  /** One row of many leads elsewhere, and that is in front of node 0. */
  @ParameterizedTest
  @CsvSource({"3, 1023, -1", "3, 1024, 0", "7, 500, -524", "9, 1020, -4"})
  void anOutlierInFrontOfTheFirstNodeIsFoundWhenThePageIsOpened(final int row, final long onPageOne,
      final long target) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      final int slot = 40 + i * 50;
      records.add(new RowRecordFixture(slot, 24, new long[] {9_000, -1, i == row
          ? onPageOne
          : 1_024 + slot - 2, -1, -1}, 0, 0, -1, -1, -1, 1, null));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(1, records, shapes);
    image[3] = 0;
    if (target < 0) {
      assertEquals("Damaged row page 0: a link leads to node key " + target, assertThrows(SirixIOException.class,
          () -> RowPageReaderPropertyTest.open(image, shapes.table())).getMessage());
    } else {
      RowPageReaderPropertyTest.open(image, shapes.table()).close();
    }
  }

  @Test
  void aBodyThatIsCutOrLongerSaysWhere() {
    for (final String page : new String[] {"dictionaries", "gaps", "divisor", "float"}) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] whole = image(0, records(page), shapes);
      final byte[] body = Arrays.copyOfRange(whole, 5, whole.length);
      for (int length = 0; length < body.length; length++) {
        final String message = refusal(Arrays.copyOf(body, length), shapes.table());
        assertTrue(length < 8
            ? message.endsWith(": its body ends in the header")
            : length > 10 || message.endsWith(": it ends in its shapes"), message);
      }
      if (!page.equals("float")) {
        assertEquals("Damaged row page 0: 2 bytes follow its last field",
            refusal(Arrays.copyOf(body, body.length + 2), shapes.table()));
      }
    }
  }

  @Test
  void aPageThatEndsInItsReferencesSaysSo() {
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, List.of());
    page.setSlotWithNodeKind(MemorySegment.ofArray(new RowRecordFixture(1, 50, ALONE, 0, 0, 1, 1, -1, 1,
        new byte[] {2, 0}).image(0)), 1, 50);
    final PageReference reference = new PageReference().setKey(4_096);
    reference.setOverflowHash(77);
    page.setPageReference(1, reference);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageRoundTrip.encode(page, shapes);
    page.close();
    for (int length = 6; length < 16; length++) {
      final byte[] cut = Arrays.copyOf(image, length);
      final String message = String.valueOf(assertThrows(SirixIOException.class,
          () -> RowPageCheck.check(cut, shapes.table())).getMessage());
      assertTrue(message.startsWith("Damaged row page 0: "), message);
    }
  }

  @Test
  void aTextThatHadToBeANumberIsFound() {
    final long[] links = {0, -1, -1, -1, -1};
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(0, List.of(new RowRecordFixture(1, 50, links, 0, 0, 1, 1, 0, 1,
        RowRecordFixture.text("2024-01-0x"))), shapes);
    image[image.length - 1] = '1';
    final String message = String.valueOf(
        assertThrows(SirixIOException.class, () -> RowPageCheck.check(image, shapes.table())).getMessage());
    assertTrue(message.contains("its rows have other shapes than the writer gives them"), message);
  }

  /** A reader takes a width up to the limit, although the writer never gives one that is too large. */
  @Test
  void aTextColumnHasAWidthOfUpTo31() {
    final RowRecordFixture fixture = new RowRecordFixture(0, 50, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 1, 1, 0, 1,
        RowRecordFixture.text("ab"));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final String image = HexFormat.of().formatHex(image(0, List.of(fixture), shapes));
    // Own texts of width 2; a start of 2 bits and a length of 2 bits; the text.
    final String end = "0402" + "08" + "6162";
    assertTrue(image.endsWith(end), image);
    final String start = image.substring(0, image.length() - end.length());
    final RowPageDecoder decoder = open(start + "041f" + "0800000000" + "6162", shapes.table());
    final byte[] back = new byte[decoder.maxBytes(0)];
    assertArrayEquals(fixture.image(0), Arrays.copyOf(back, decoder.writeRecord(0, back)));
    final String message = String.valueOf(assertThrows(SirixIOException.class,
        () -> open(start + "0420" + "0800000000" + "6162", shapes.table())).getMessage());
    assertTrue(message.contains("a text column has an impossible width"), message);
  }

  private static RowPageDecoder open(final String image, final ShapeTable table) {
    final BytesIn<?> source = Bytes.wrapForRead(HexFormat.of().parseHex(image));
    source.readByte();
    return RowPageImage.read(source).decode(table);
  }

  @Test
  void aNumberInFrontOfTheBodyHasAtMostNineBytes() {
    final String nine = "8080808080808080 80".replace(" ", "");
    for (final String image : new String[] {"160000" + nine + "01", "160000" + nine + "00", "16000000" + nine + "01"}) {
      final String message = String.valueOf(assertThrows(SirixIOException.class,
          () -> open(image + "00".repeat(40), ShapeTable.EMPTY)).getMessage());
      assertTrue(message.contains("is not a varint of minimal length"), message);
    }
  }

  @Test
  void rowsThatTheWriterMakesOneAreFound() {
    final List<RowRecordFixture> removed = new ArrayList<>();
    for (final int slot : new int[] {1, 3, 4, 6}) {
      removed.add(RowRecordFixture.removed(slot));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final String apart = HexFormat.of().formatHex(image(0, removed, shapes));
    final String gaps = "010c6000";
    assertTrue(apart.contains("01000204") && apart.contains(gaps), apart);
    // Without the gaps the markers 1, 2 and 3, and 4 stand in three rows, and the writer has one of four.
    final byte[] together = HexFormat.of().parseHex(apart.replace("01000204", "00000204").replace(gaps, ""));
    final String message = String.valueOf(
        assertThrows(SirixIOException.class, () -> RowPageCheck.check(together, shapes.table())).getMessage());
    assertTrue(message.contains("its rows are divided in another way than the writer does"), message);
  }

  /** FMT-269: the reservation is refused at the flag, whatever stands behind it and whoever reads the page. */
  @Test
  void aCompressedBodyIsRefusedAtItsFlag() {
    // Page key 1, revision 9, no salt: Zstandard, a body of 60 bytes, no dictionary; then each field damaged.
    final String front = "160004" + "0109";
    for (final String image : new String[] {front + "05" + "3c" + "00" + "28b52ffd", front + "05" + "3c" + "07",
        front + "ff" + "8000" + "ffffffff", front, "160004", "160007" + "0109", "160084" + "ff", "160084",
        "16000c", "1600fc"}) {
      final byte[] bytes = HexFormat.of().parseHex(image);
      for (final Executable reader : List.<Executable>of(() -> RowPageCheck.check(bytes, ShapeTable.EMPTY),
          () -> new PagePersister().deserializePage(RowPageFixture.CONFIG, new ByteArrayBytesIn(bytes),
              SerializationType.DATA))) {
        assertEquals("The body of the row page is compressed — flag 0x04 of the envelope of a row page is reserved for "
            + "compressed bodies and is not supported in this version; the page was written by a newer version",
            assertThrows(IllegalStateException.class, reader, image).getMessage(), image);
      }
    }
    for (final String free : new String[] {"160008", "160010", "160020"}) {
      final String message = String.valueOf(assertThrows(IllegalStateException.class,
          () -> RowPageCheck.check(HexFormat.of().parseHex(free + "0109"), ShapeTable.EMPTY)).getMessage());
      assertTrue(message.startsWith("Unknown page envelope flags") && !message.contains("reserved"), message);
    }
  }

  @Test
  void anErrorInFrontOfThePageKeySaysSo() {
    for (final String image : new String[] {"16", "1600", "160000", "16000080", "160040"}) {
      final String message = String.valueOf(assertThrows(RuntimeException.class,
          () -> RowPageCheck.check(HexFormat.of().parseHex(image), ShapeTable.EMPTY)).getMessage());
      assertTrue(message.startsWith("Damaged row page without a page key: "), message);
    }
    final String message = String.valueOf(assertThrows(SirixIOException.class,
        () -> RowPageCheck.check(HexFormat.of().parseHex("16000000"), ShapeTable.EMPTY)).getMessage());
    assertTrue(message.startsWith("Damaged row page 0: "), message);
  }

  /** The check passes, so the image is one that the writer gives, or it is a named error. */
  private static boolean isRefused(final byte[] image, final ShapeTable shapes) {
    try {
      RowPageCheck.check(image, shapes);
      return false;
    } catch (final UnsupportedFormatVersionException _) {
      return true; // the version that every page has (FMT-201)
    } catch (final SirixIOException refusal) {
      assertTrue(String.valueOf(refusal.getMessage()).startsWith("Damaged row page "), refusal::getMessage);
      return true;
    } catch (final IllegalStateException refusal) {
      // The flags, the extension block (FMT-203) and the checksum list (FMT-249) that other pages have too, and the reserved flag
      // (FMT-269).
      assertTrue(String.valueOf(refusal.getMessage())
                       .matches(
                           "(?i).*page (envelope flags|extension|is reserved for compressed bodies).*|.*checksums of .* older fragments.*"),
          refusal::getMessage);
      return true;
    }
  }

  /** A page without older fragments, and the same page with two (FMT-249). */
  private static List<byte[]> withAndWithoutOlderFragments() {
    final byte[] page = HexFormat.of().parseHex(EVERY_SECTION);
    final String behindTheFlags = HexFormat.of().formatHex(page, 3, page.length);
    final byte[] flags = {page[0], page[1], (byte) (page[2] | 0x40)};
    return List.of(page, HexFormat.of().parseHex(
        HexFormat.of().formatHex(flags) + "02" + "1122334455667788" + "99aabbccddeeff00" + behindTheFlags));
  }

  @Test
  void aPageWithOlderFragmentsIsAccepted() {
    final ShapeTable shapes = shapes(1, RowPageConformanceTest.everySection());
    for (final byte[] image : withAndWithoutOlderFragments()) {
      assertFalse(isRefused(image, shapes));
    }
  }

  /** One of these two pages, or one with labels. */
  private static byte[] page(final int which, final ShapeAppender shapes) {
    if (which == 2) {
      return labelledImage(shapes);
    }
    image(1, RowPageConformanceTest.everySection(), shapes);
    return withAndWithoutOlderFragments().get(which);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void everyOtherValueOfEachByteIsRefusedOrAnotherPage(final int which) {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = page(which, appender);
    final ShapeTable shapes = appender.table();
    int refused = 0;
    for (int at = 0; at < image.length; at++) {
      for (int change = 1; change < 256; change++) {
        image[at] ^= (byte) change;
        if (isRefused(image, shapes)) {
          refused++;
        }
        image[at] ^= (byte) change;
      }
    }
    assertTrue(refused > image.length * 100, "only " + refused);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void eachLengthOfAPageIsRefused(final int which) {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = page(which, appender);
    final ShapeTable shapes = appender.table();
    for (int length = 0; length < image.length; length++) {
      assertTrue(isRefused(Arrays.copyOf(image, length), shapes), "cut to " + length);
    }
    assertTrue(isRefused(Arrays.copyOf(image, image.length + 1), shapes), "one byte more");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void changesOfArbitraryPagesAreRefusedOrGiveAnotherPage(final boolean xml) {
    for (int seed = 0; seed < 250; seed++) {
      final Random random = new Random(seed);
      final long pageKey = random.nextInt(3);
      final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(pageKey, RowPageFixture.randomWithLabels(random, pageKey, xml), appender);
      // Shapes that other pages use: a changed number of a shape is one of these.
      image(pageKey, RowPageFixture.randomWithLabels(random, pageKey, xml), appender);
      final ShapeTable shapes = appender.table();
      for (int i = 0; i < 120; i++) {
        final byte[] damaged = image.clone();
        for (int changes = 1 + random.nextInt(3); changes > 0; changes--) {
          damaged[random.nextInt(random.nextBoolean()
              ? Math.min(100, damaged.length)
              : damaged.length)] = (byte) random.nextInt();
        }
        isRefused(damaged, shapes);
        isRefused(Arrays.copyOf(damaged, random.nextInt(damaged.length)), shapes);
      }
    }
  }

  /** No writer stores a parent in front of the row in a shape, but a table can say so, and its reader lets it pass. */
  @Test
  void aParentInFrontOfTheFirstNodeInAShapeIsFoundWhenThePageIsOpened() {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(3, 24, new long[] {9_000, -1, -1, 4, 4}, 1, 1, -1, -1, -1, 1, null),
        new RowRecordFixture(4, 53, new long[] {3, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null));
    for (int distance = -1; distance >= -8; distance--) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(0, records, shapes);
      final ShapeTable table = shapes.table();
      ShapeFixture.setParent(table, 0, 1, distance);
      if (4 + distance >= 0) {
        RowPageReaderPropertyTest.open(image, table).close();
      } else {
        assertEquals("Damaged row page 0: a link leads to node key " + (4 + distance),
            assertThrows(SirixIOException.class, () -> RowPageReaderPropertyTest.open(image, table)).getMessage());
      }
    }
  }

  /** FMT-262: the label of a record without a parent in front of it in its row is that of a sibling of the root, also if a table calls it its own parent. */
  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void theLabelOfARecordThatIsItsOwnParentEnds() {
    final List<RowRecordFixture> records = List.of(
        new RowRecordFixture(3, 24, new long[] {9_000, -1, -1, 4, 4}, 1, 1, -1, -1, -1, 1, null).withLabel(17, 33),
        new RowRecordFixture(4, 53, new long[] {3, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null).withLabel(17, 33, 17));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(0, records, shapes);
    final ShapeTable table = shapes.table();
    try (KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, table)) {
      assertArrayEquals(records.get(1).labelBytes(), page.getDeweyIdAsByteArray(4));
    }
    ShapeFixture.setParent(table, 0, 1, 0);
    try (KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageFixture.LABELLED, image, table)) {
      assertArrayEquals(records.get(1).withLabel(17, 49).labelBytes(), page.getDeweyIdAsByteArray(4));
    }
  }

  /** The working memory for opening a page is used again. A row of the page before must not count for this one. */
  @Test
  void aPageOpensWhateverWasOpenedBefore() {
    final ShapeAppender shapesBefore = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] before = image(0, List.of(new RowRecordFixture(0, 25, ALONE, 0, 0, 0, 1, -1, 1, null),
        new RowRecordFixture(2, 25, ALONE, 0, 0, 0, 1, -1, 1, null)), shapesBefore);
    // Five node keys back is a node here, and would be none for the second row of the page before.
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image =
        image(0, List.of(new RowRecordFixture(10, 25, new long[] {-1, -1, -1, 5, 5}, 1, 1, 0, 1, -1, 1, null)), shapes);
    RowPageReaderPropertyTest.open(before, shapesBefore.table()).close();
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    final RowRecord reader = new RowRecord();
    assertEquals(25, reader.moveTo(page.rows(), 10));
    assertEquals(5, reader.firstChildKey());
    page.close();
  }

  /** The base of a lane and the code of a row together can be more than the largest node key. */
  @Test
  void aLinkBehindTheLargestNodeKeyIsFoundWhenThePageIsOpened() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < 8; row++) {
      records.add(new RowRecordFixture(2 * row, 25, new long[] {Long.MAX_VALUE - 1 + (row & 1), -1, -1, -1, -1}, 0, 0, 0,
          1, -1, 1, null));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(1, records, shapes);
    RowPageReaderPropertyTest.open(image, shapes.table()).close();
    final String whole = HexFormat.of().formatHex(image);
    final String base = "feffffffffffff7f";
    assertEquals(whole.indexOf(base), whole.lastIndexOf(base));
    final byte[] damaged = HexFormat.of().parseHex(whole.replace(base, "ff" + base.substring(2)));
    assertFalse(Arrays.equals(image, damaged));
    assertEquals("Damaged row page 1: a link leads to node key " + Long.MIN_VALUE, assertThrows(SirixIOException.class,
        () -> RowPageReaderPropertyTest.open(damaged, shapes.table())).getMessage());
  }

  /**
   * A link lane has at most 56 bits, and a code begins at any bit of a byte. Links that are further from each other are outliers
   * (FMT-262). The page has each link as it was written, and as long as the lane has all of them, the first one that a
   * damaged base leads behind the largest node key is named.
   */
  @ParameterizedTest
  @ValueSource(ints = {49, 50, 51, 52, 53, 54, 55, 56, 57, 60, 62})
  void linksThatAreFarFromEachOtherAreReadWhole(final int bits) {
    final int rows = 24;
    final Random random = new Random(bits);
    final long largest = Long.MAX_VALUE - 1;
    final long smallest = largest - (1L << bits);
    final long[] parents = new long[rows];
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      parents[row] = row == 1
          ? smallest
          : row == rows - 1
              ? largest
              : largest - (random.nextLong() & (1L << bits) - 1);
      records.add(new RowRecordFixture(2 * row, 25, new long[] {parents[row], -1, -1, -1, -1}, 0, 0, 0, 1, -1, 1, null));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(1, records, shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    try {
      final RowRecord reader = new RowRecord();
      for (int row = 0; row < rows; row++) {
        reader.moveTo(page.rows(), 2 * row);
        assertEquals(parents[row], reader.parentKey(), "row " + row);
      }
    } finally {
      page.close();
    }
    final String whole = HexFormat.of().formatHex(image);
    // Two forms of the same length: the one that counts from the root of the row goes first.
    final long counted = smallest - (1_024 + 2);
    final String base = HexFormat.of().formatHex(littleEndian(counted));
    if (bits > 55) { // the largest links are outliers, which do not count from the base
      return;
    }
    assertTrue(whole.contains(base));
    assertEquals(whole.indexOf(base), whole.lastIndexOf(base));
    for (final long further : new long[] {2, 1L << bits - 1, (1L << bits) - 1}) {
      final byte[] damaged =
          HexFormat.of().parseHex(whole.replace(base, HexFormat.of().formatHex(littleEndian(counted + further))));
      int first = 0;
      while (parents[first] <= Long.MAX_VALUE - further) {
        first++;
      }
      assertEquals("Damaged row page 1: a link leads to node key " + (parents[first] + further),
          assertThrows(SirixIOException.class, () -> RowPageReaderPropertyTest.open(damaged, shapes.table()))
              .getMessage());
    }
  }

  private static byte[] littleEndian(final long number) {
    return ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(number).array();
  }
}
