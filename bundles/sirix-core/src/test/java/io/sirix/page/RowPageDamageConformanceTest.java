/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-268: whatever the bytes of a row page are, they are an undamaged page or a named error. */
@Verifies("FMT-268")
@Verifies("FMT-269")
final class RowPageDamageConformanceTest {

  /** The page of {@link RowPageConformanceTest#everySection}, whose fields are explained there. */
  private static final String EVERY_SECTION = """
      160003 01 09 0807060504030201 01 00 1e00 f022000000000000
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
      return RowPageRoundTrip.encode(RowPageFixture.CONFIG, page, shapes);
    } finally {
      page.close();
    }
  }

  @Test
  void theUndamagedPagePasses() {
    RowPageCheck.check(HexFormat.of().parseHex(EVERY_SECTION), shapes(1, RowPageConformanceTest.everySection()));
  }

  /** Each line replaces a run of hex digits that occurs once and names what the refusal has to say. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      160003     | 010003           | another page kind
      1600030109 | 1600038f8080808080808001 09 | page key
      1600030109 | 160003810009     | its page key is not a varint of minimal length
      1600030109 | 16000301ffffffff0f | its revision is 4294967295
      0807060504030201 | 0000000000000000 | its flags announce a salt
      01001e00   | 00001e00         | its flags announce overflow pages
      01001e00   | 01021e00         | hash form
      01001e00   | 01001f00         | slot 30 and its overflow pages do not agree
      01001e00   | 01000004         | not in the order of their slots
      01001e00f022000000000000 | 02001e001e00f022000000000000f022000000000000 | not in the order of their slots
      f0220000000000000e | f0220000000000004e | a bit that is not assigned
      f0220000000000000e00 | f0220000000000000e01 | a bit that is not assigned
      0d0c00000000 | 0d0c00400000   | a bit that is not assigned
      0d0c00000000 | 0d0c00000700   | dictionary 7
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
      687469746a746b746c | '' | the width of its text starts does not fit its texts
      581b05     | 581b00           | a text column has an impossible width
      0504d4fe   | 0d04d4fe         | a number column has an unknown form
      0504d4fe   | 0539d4fe         | a number column has an unknown form
      64000000   | 01000000         | a number column has an impossible divisor
      64000000   | 00000008         | a number column has an impossible divisor
      0001030200 | 0101030200       | symbol table
      0001030200 | 0201030200       | a text column has an unknown form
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

  @Test
  void anErrorInFrontOfThePageKeySaysSo() {
    for (final String image : new String[] {"16", "1600", "160000", "16000080"}) {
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
    } catch (final UnsupportedFormatVersionException refusal) {
      return true; // the version that every page has (FMT-201)
    } catch (final SirixIOException refusal) {
      assertTrue(String.valueOf(refusal.getMessage()).startsWith("Damaged row page "), refusal::getMessage);
      return true;
    } catch (final IllegalStateException refusal) {
      // The flags and the extension block that every page has (FMT-203).
      assertTrue(String.valueOf(refusal.getMessage()).matches("(?i).*page (envelope flags|extension).*"),
          refusal::getMessage);
      return true;
    }
  }

  @Test
  void everyOtherValueOfEachByteIsRefusedOrAnotherPage() {
    final byte[] image = HexFormat.of().parseHex(EVERY_SECTION);
    final ShapeTable shapes = shapes(1, RowPageConformanceTest.everySection());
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

  @Test
  void eachLengthOfAPageIsRefused() {
    final byte[] image = HexFormat.of().parseHex(EVERY_SECTION);
    final ShapeTable shapes = shapes(1, RowPageConformanceTest.everySection());
    for (int length = 0; length < image.length; length++) {
      assertTrue(isRefused(Arrays.copyOf(image, length), shapes), "cut to " + length);
    }
    assertTrue(isRefused(Arrays.copyOf(image, image.length + 1), shapes), "one byte more");
  }

  @Test
  void changesOfArbitraryPagesAreRefusedOrGiveAnotherPage() {
    for (int seed = 0; seed < 250; seed++) {
      final Random random = new Random(seed);
      final long pageKey = random.nextInt(3);
      final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(pageKey, RowPageFixture.random(random, pageKey), appender);
      // Shapes that other pages use: a changed number of a shape is one of these.
      image(pageKey, RowPageFixture.random(random, pageKey), appender);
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
}
