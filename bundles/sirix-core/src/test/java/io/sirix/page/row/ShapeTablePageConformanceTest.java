/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Qualified;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-266 and FMT-268: the bytes of shape-table pages, and the refusal of each broken rule. */
@Verifies("FMT-266")
@Verifies("FMT-268")
final class ShapeTablePageConformanceTest {

  /** {@code {"a": "text", "b": 1}} with name keys 3 and -4 and path node keys 5 and 6. */
  private static final Shape OBJECT = new Shape(List.of(
      new Entry(24, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, 1, 2, 0, 0, 2, 2),
      Entry.leaf(50, 3, -1, 1, ShapeFixture.NONE, 3, 5), Entry.leaf(49, 1, -2, ShapeFixture.LISTED, -1, -4, 6)));

  // 3 records; object: first +1 -> 4, last +2 -> 6, 2 children -> 3, 2 descendants -> 4;
  // text: parent -1 -> 3, right +1 -> 4, left none, name 3 -> 6, path 5 -> 10;
  // number: parent -2 -> 5, right listed -> 1, left -1 -> 3, name -4 -> 7, path 6 -> 12.
  private static final String OBJECT_BYTES = "03" + "1804060304" + "32030304" + "00060a" + "3101050103" + "070c";

  private static ShapeTablePage segment(final String shapes, final int count) {
    return new ShapeTablePage(List.of(), new int[0], new int[0], count, HexFormat.of().parseHex(shapes));
  }

  private static PageReference reference(final long key, final long hash) {
    final PageReference reference = new PageReference().setKey(key);
    reference.setHash(hash);
    return reference;
  }

  @Test
  void aPageWithoutOlderSegmentsIsPinned() {
    assertEquals(OBJECT_BYTES, HexFormat.of().formatHex(OBJECT.bytes()));
    final byte[] image = ShapeFixture.image(segment(OBJECT_BYTES + "0105", 2));
    assertEquals("170000" + "00" + "02" + OBJECT_BYTES + "0105", HexFormat.of().formatHex(image));
    final ShapeTable table = ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> ShapeFixture.page(image));
    assertEquals(
        List.of(OBJECT, new Shape(List.of(new Entry(5, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE,
            ShapeFixture.NONE, ShapeFixture.NONE, 0, 0, 0, 0)))),
        ShapeFixture.shapes(table));
  }

  @Test
  void aPageWithOlderSegmentsIsPinned() {
    final ShapeTablePage page = new ShapeTablePage(
        List.of(reference(0x1000, 0x0102030405060708L), reference(0x2000, 0x1112131415161718L)),
        new int[] {300, 1}, new int[] {70_000, 2}, 1, new byte[] {1, 5});
    final String image = HexFormat.of().formatHex(ShapeFixture.image(page));
    assertEquals("170000" + "02", image.substring(0, 8));
    // Sizes 300 and 70,000, then 1 and 2, then one shape: a removed marker.
    assertTrue(image.endsWith("ac02" + "f0a204" + "01" + "02" + "01" + "0105"), image);
    assertTrue(image.contains("0102030405060708") && image.contains("1112131415161718"), image);
    final ShapeTablePage read = ShapeFixture.page(HexFormat.of().parseHex(image));
    assertEquals(2, read.olderSegments());
    assertEquals(301, read.firstShape());
    assertEquals(1, read.shapes());
    assertEquals(300, read.olderShapes(0));
    assertEquals(70_000, read.olderBytes(0));
    assertEquals(0x2000, read.olderReference(1).getKey());
    assertEquals(0x1112131415161718L, read.olderReference(1).getHashAsLong());
    assertEquals(2, read.getReferences().size());
    assertArrayEquals(HexFormat.of().parseHex(image), ShapeFixture.image(read));
  }

  /** Each image breaks one rule of FMT-266. */
  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(delimiter = '|', textBlock = """
      00 05                            | a shape of 0 records
      8108 05                          | number of records is stored as 1025
      0205                             | a shape of 2 records in 1 bytes
      8100 05                          | number of records is not a varint of minimal length
      ffffffffff01                     | number of records is not a varint of minimal length
      8080808080 05                    | number of records is not a varint of minimal length
      01 06                            | a record of kind 6
      01 ff                            | a record of kind 255
      01 1b 01                         | a record of kind 27 with value class 1
      01 1e 01                         | a record of kind 30 with value class 1
      01 1c 03                         | a record of kind 28 with value class 3
      01 1c 00                         | value class 0
      01 1c 0e                         | value class 14 is reserved for times with microseconds
      01 1c 0f                         | value class 15 is reserved for times with a zone offset
      01 1c 10                         | value class 16 is reserved for fields whose class is stated for each value
      01 1e 10                         | value class 16 is reserved for fields whose class is stated for each value
      01 1c 11                         | Unknown value class 17
      01 1c ff                         | Unknown value class 255
      01 1c                            | the last shape is cut
      02 1d 18 00 00 00 00 00 01 01    | a record of kind 24 that does not start its row
      02 1d 1f 00 00 01 01             | a record of kind 31 that does not start its row
      02 05 1d 00 00 00                | removed markers and records in one row
      02 1d 05                         | removed markers and records in one row
      03 05 05 05                      | a row of 3 removed markers
      02 1d 1d 8301 00 00              | a link from record 1 of 2 over -65 node keys
      02 1d 1d 00 8401 00              | a link from record 1 of 2 over 65 node keys
      02 1d 1d 00 02 00                | marked as the parent of the root
      02 1d 1d 00 00 02                | marked as the parent of the root
      01 18 02 00 01 01                | marked as the parent of the root
      01 18 00 02 01 01                | marked as the parent of the root
      02 1d 1d 8310 00 00              | link is stored as 2051
      01 18 00 01 01 01                | a child count in the shape of a record whose last child is listed
      01 18 00 00 8208 01              | child count is stored as 1026
      01 18 00 00 01 43                | descendant count is stored as 67
      01 18 00 01 00 02                | a descendant count in the shape of a record whose last child is listed
      01 18 00 01 00 03                | a descendant count in the shape of a record whose last child is listed
      01 19 00 00 8080808020 01 01     | path node key is stored as 8589934592
      01 33 8080808010 00              | name key is stored as 4294967296
      """)
  void aBrokenRuleIsRefusedWithItsReason(final String shape, final String reason) {
    final ShapeTablePage page = segment(shape.replace(" ", ""), 1);
    final String message = String.valueOf(assertThrows(IllegalStateException.class,
        () -> ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)).getMessage());
    assertTrue(message.startsWith("Damaged shape table: ") && message.contains(reason), message);
  }

  @Test
  void theLargestValuesOfEachFieldAreRead() {
    final Shape largest = new Shape(List.of(new Entry(53, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE,
        64, 1, Integer.MIN_VALUE, Integer.MAX_VALUE, 1_024, 64), Entry.leaf(51, 0, -1, 64, -64, 3, 5)));
    final ShapeTablePage page =
        new ShapeTablePage(List.of(), new int[0], new int[0], 1, largest.bytes());
    assertEquals(List.of(largest),
        ShapeFixture.shapes(ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)));
  }

  /** FMT-266: the elements of a shape have at most 8,000 namespaces and attributes together, whichever of them has how many. */
  @ParameterizedTest
  @CsvSource({"8000, 0, 0, 0, ", "0, 8000, 0, 0, ", "0, 0, 8000, 0, ", "0, 0, 0, 8000, ", "3000, 1000, 2000, 2000, ",
      "8001, 0, 0, 0, namespaces is stored as 8001", "0, 8001, 0, 0, attributes is stored as 8001",
      "4000, 4001, 0, 0, attributes is stored as 4001", "4000, 0, 4001, 0, namespaces is stored as 4001",
      "0, 4000, 4001, 0, namespaces is stored as 4001", "0, 4000, 0, 4001, attributes is stored as 4001",
      "3000, 1000, 2000, 2001, attributes is stored as 2001"})
  void theElementsOfAShapeHaveAtMost8000NamespacesAndAttributes(final int namespaces, final int attributes, final int ofSecond,
      final int attributesOfSecond, final @Nullable String reason) {
    final Shape shape = new Shape(List.of(
        new Entry(1, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, 1, 1, 7, 8, 1, 1, keys(namespaces, attributes)),
        new Entry(1, 0, -1, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 7, 9, 0, 0,
            keys(ofSecond, attributesOfSecond))));
    final ShapeTablePage page = new ShapeTablePage(List.of(), new int[0], new int[0], 1, shape.bytes());
    if (reason == null) {
      assertEquals(List.of(shape), ShapeFixture.shapes(ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)));
    } else {
      final String message = String.valueOf(assertThrows(IllegalStateException.class,
          () -> ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)).getMessage());
      assertTrue(message.contains(reason), message);
    }
  }

  private static Qualified keys(final int namespaces, final int attributes) {
    return new Qualified(-1, -1, Collections.nCopies(namespaces, 1), Collections.nCopies(attributes, 1));
  }

  @Test
  void twoEqualShapesAreRefused() {
    final String message = String.valueOf(assertThrows(IllegalStateException.class, () -> ShapeFixture.read(ShapeTable.EMPTY,
        reference(1, 2), at -> segment(OBJECT_BYTES + "0105" + OBJECT_BYTES, 3))).getMessage());
    assertTrue(message.contains("shape 2 is an earlier one once more"), message);
  }

  /** A page is checked by itself too: a tool reads it without the table. */
  @Test
  void aByteBehindTheLastShapeIsRefusedWithThePage() {
    final String message = String.valueOf(assertThrows(IllegalStateException.class,
        () -> ShapeFixture.page(HexFormat.of().parseHex("170000" + "00" + "01" + "0105" + "0105"))).getMessage());
    assertTrue(message.contains("Trailing bytes behind the last of 1 shapes"), message);
  }

  @Test
  void anOlderSegmentWithoutAPlaceIsRefused() {
    final ShapeTablePage page = new ShapeTablePage(List.of(reference(0, 2)), new int[] {1}, new int[] {2}, 1,
        new byte[] {1, 5});
    final String message = String.valueOf(
        assertThrows(IllegalStateException.class, () -> ShapeFixture.page(ShapeFixture.image(page))).getMessage());
    assertTrue(message.contains("the reference of segment 0 has no key"), message);
  }

  /** A count of descendants may be as large as the rest of the row, or 64 in a short one. */
  @Test
  void aDescendantCountIsWithinItsRowOr64() {
    for (final int records : new int[] {3, 65, 66, 67, 200}) {
      final int rest = Math.max(64, records - 2);
      for (int descendants = rest - 1; descendants <= rest + 1; descendants++) {
        final List<Entry> entries = new ArrayList<>();
        entries.add(new Entry(24, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, 1, 1, 0, 0, 1, 64));
        entries.add(new Entry(52, 0, -1, ShapeFixture.NONE, ShapeFixture.NONE, 1, 1, 0, 0, 1, descendants));
        for (int recordIndex = 2; recordIndex < records; recordIndex++) {
          entries.add(Entry.leaf(51, 0, -1, ShapeFixture.NONE, ShapeFixture.NONE, 0, 0));
        }
        final Shape shape = new Shape(entries);
        final ShapeTablePage page = new ShapeTablePage(List.of(), new int[0], new int[0], 1, shape.bytes());
        if (descendants <= rest) {
          assertEquals(List.of(shape),
              ShapeFixture.shapes(ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)));
        } else {
          final String message = String.valueOf(assertThrows(IllegalStateException.class,
              () -> ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> page)).getMessage());
          assertTrue(message.contains("descendant count is stored as"), message);
        }
      }
    }
  }

  /** 1,024 shapes of 1,024 records fill the table; one record more is refused, as is the number of a page. */
  @Test
  void aTableHasAtMostAMillionRecords() {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    for (int name = 0; name < 1_024; name++) {
      ShapeFixture.varint(bytes, 1_024);
      bytes.write(51);
      ShapeFixture.varint(bytes, 2L * name);
      bytes.write(0);
      for (int recordIndex = 1; recordIndex < 1_024; recordIndex++) {
        bytes.writeBytes(new byte[] {51, 0, 0, 0, 0, 0});
      }
    }
    final ShapeTablePage full =
        new ShapeTablePage(List.of(), new int[0], new int[0], 1_024, bytes.toByteArray());
    final ShapeTable table = ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> full);
    assertEquals(1_024, table.size());
    final ShapeAppender appender = new ShapeAppender(table);
    assertEquals(-1, ShapeFixture.add(appender, ShapeFixture.named(1)));
    assertFalse(appender.hasNewShapes());
    bytes.writeBytes(new byte[] {1, 5});
    final ShapeTablePage tooLong =
        new ShapeTablePage(List.of(), new int[0], new int[0], 1_025, bytes.toByteArray());
    final String message = String.valueOf(assertThrows(IllegalStateException.class,
        () -> ShapeFixture.read(ShapeTable.EMPTY, reference(1, 2), at -> tooLong)).getMessage());
    assertTrue(message.contains("one more than the table can have"), message);
  }

  @Test
  void aSegmentThatDoesNotFitItsPageIsRefused() {
    final PageReference head = reference(1, 2);
    final PageReference older = reference(3, 4);
    final ShapeTablePage first = segment("0105", 1);
    // As many shapes and bytes as the older page has, one too many of either, and a page further on.
    final int[][] sizes = {{1, 2}, {2, 4}, {1, 3}};
    for (int i = 0; i < sizes.length; i++) {
      final ShapeTablePage newest = new ShapeTablePage(List.of(older), new int[] {sizes[i][0]},
          new int[] {sizes[i][1]}, 1, HexFormat.of().parseHex(OBJECT_BYTES));
      final ShapeTable.PageSource source = at -> at.getKey() == head.getKey()
          ? newest
          : first;
      if (i == 0) {
        assertEquals(2, ShapeFixture.read(ShapeTable.EMPTY, head, source).size());
      } else {
        final String message = String.valueOf(assertThrows(IllegalStateException.class,
            () -> ShapeFixture.read(ShapeTable.EMPTY, head, source)).getMessage());
        assertTrue(message.contains("the page at 3 is not segment 0 of the page at 1"), message);
      }
    }
    final ShapeTablePage behindOther = new ShapeTablePage(List.of(older), new int[] {1}, new int[] {2}, 1,
        HexFormat.of().parseHex(OBJECT_BYTES));
    final ShapeTablePage newest = new ShapeTablePage(List.of(older), new int[] {1},
        new int[] {OBJECT_BYTES.length() / 2}, 1, new byte[] {1, 29});
    assertThrows(IllegalStateException.class, () -> ShapeFixture.read(ShapeTable.EMPTY, head, at -> at.getKey() == head.getKey()
        ? newest
        : behindOther));
  }

  /** The numbers in front of the shapes: more than allowed, more than there is, or not minimal. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', textBlock = """
      8108                | older segments
      05 00               | its references end behind the page
      00                  | bytes behind a field
      00 00 0105          | shapes of a segment
      00 818004 0105      | shapes of a segment
      00 02 0105          | shape bytes of a segment
      00 01 05            | shape bytes of a segment
      00 8100 0105        | varint of minimal length
      00 ffffffffff 0105  | varint of minimal length
      00 8080808080 0105  | varint of minimal length
      00 8180808010 0105  | 4294967297 as the number of shapes of a segment
      """)
  void aBrokenNumberOfAPageIsRefused(final String bytes, final String reason) {
    final byte[] image = HexFormat.of().parseHex("170000" + bytes.replace(" ", ""));
    final String message =
        String.valueOf(assertThrows(IllegalStateException.class, () -> ShapeFixture.page(image)).getMessage());
    assertTrue(message.startsWith("Damaged shape-table page: ") && message.contains(reason), message);
  }

  @Test
  void theLimitsOfAPageHoldForWhoeverMakesIt() {
    final List<PageReference> two = List.of(reference(1, 1), reference(2, 2));
    assertThrows(IllegalArgumentException.class,
        () -> new ShapeTablePage(two, new int[] {1}, new int[] {2, 2}, 1, new byte[2]));
    assertThrows(IllegalArgumentException.class,
        () -> new ShapeTablePage(two, new int[] {1, 1}, new int[] {2}, 1, new byte[2]));
    assertEquals(65_535, new ShapeTablePage(two, new int[] {65_534, 1}, new int[] {1 << 26, 2}, 1,
        new byte[2]).firstShape());
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(two, new int[] {65_534, 1}, new int[] {1 << 26, 2}, 2, new byte[4]));
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(two, new int[] {1, 1}, new int[] {(1 << 26) + 1, 2}, 1, new byte[2]));
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(two, new int[] {1, 0}, new int[] {2, 2}, 1, new byte[2]));
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(two, new int[] {1, 1}, new int[] {2, 2}, 0, new byte[0]));
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(two, new int[] {1, 1}, new int[] {2, 2}, 1, new byte[1]));
    final PageReference[] many = new PageReference[1_025];
    Arrays.fill(many, reference(1, 1));
    final int[] ones = new int[1_025];
    Arrays.fill(ones, 1);
    final int[] sizes = new int[1_025];
    Arrays.fill(sizes, 2);
    assertThrows(IllegalStateException.class,
        () -> new ShapeTablePage(Arrays.asList(many), ones, sizes, 1, new byte[2]));
    assertEquals(1_024, new ShapeTablePage(Arrays.asList(many).subList(0, 1_024), Arrays.copyOf(ones, 1_024),
        Arrays.copyOf(sizes, 1_024), 1, new byte[2]).olderSegments());
  }

  @Test
  void everyDamagedByteOfAPageIsRefusedOrIsAnotherPage() {
    final byte[] image = ShapeFixture.image(new ShapeTablePage(
        List.of(reference(0x1000, 0x0102030405060708L), reference(0x2000, 0x1112131415161718L)),
        new int[] {300, 1}, new int[] {70_000, 2}, 1, OBJECT.bytes()));
    for (int at = 1; at < image.length; at++) {
      for (int change = 1; change < 256; change++) {
        final byte[] damaged = image.clone();
        damaged[at] ^= (byte) change;
        assertRefusedOrExact(damaged, at);
      }
    }
    for (int length = 3; length < image.length; length++) {
      final byte[] cut = Arrays.copyOf(image, length);
      assertThrows(IllegalStateException.class, () -> ShapeFixture.page(cut), "cut to " + length);
    }
  }

  private static void assertRefusedOrExact(final byte[] damaged, final int at) {
    final ShapeTablePage page;
    try {
      page = ShapeFixture.page(damaged);
    } catch (final IllegalStateException | UnsupportedFormatVersionException _) {
      return;
    }
    if (at >= 3) {
      assertArrayEquals(damaged, ShapeFixture.image(page), "byte " + at);
    }
  }

  /**
   * The shapes of a table that is not loaded stay as they were stored, in a page for each segment. They are outside of the heap, where no collector
   * copies them, but for a few bytes: the objects that own memory outside would take as much.
   */
  @Test
  void theBytesOfAPageAreOutsideOfTheHeapUnlessTheyAreFew() {
    for (final int length : new int[] {4, 1_023, 1_024, 1_025, 5_000}) {
      final byte[] shape = shapeOf(length).bytes();
      assertEquals(length, shape.length);
      final ShapeTablePage page = ShapeFixture.page(ShapeFixture.image(new ShapeTablePage(List.of(), new int[0], new int[0], 1, shape)));
      assertArrayEquals(shape, page.storedShapes().toArray(ValueLayout.JAVA_BYTE));
      assertEquals(length > 1_024, page.storedShapes().isNative(), length + " bytes");
    }
  }

  /** A shape that takes so many bytes: as many records as fit, and names of two bytes for what is left. */
  private static Shape shapeOf(final int length) {
    final List<Entry> entries = new ArrayList<>();
    entries.add(Entry.leaf(51, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, 0, 0));
    final Entry next = Entry.leaf(51, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 0, 0);
    while (new Shape(append(entries, next)).bytes().length <= length) {
      entries.add(next);
    }
    for (int i = 1; new Shape(entries).bytes().length < length; i++) {
      entries.set(i, Entry.leaf(51, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 1_000, 0));
    }
    return new Shape(entries);
  }

  private static List<Entry> append(final List<Entry> entries, final Entry next) {
    final List<Entry> more = new ArrayList<>(entries);
    more.add(next);
    return more;
  }
}
