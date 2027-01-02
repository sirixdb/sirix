/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** FMT-266 and FMT-268: arbitrary shapes have the bytes of the table and come back; damage is refused. */
@Verifies("FMT-266")
@Verifies("FMT-268")
final class ShapeCodecPropertyTest {

  private static PageReference reference(final long key) {
    final PageReference reference = new PageReference().setKey(key);
    reference.setHash(key * 31);
    return reference;
  }

  static List<Shape> different(final Random random, final int count, final int maxRecords) {
    return different(count, () -> ShapeFixture.random(random, maxRecords));
  }

  private static List<Shape> different(final int count, final Supplier<Shape> any) {
    final List<Shape> shapes = new ArrayList<>();
    while (shapes.size() < count) {
      final Shape shape = any.get();
      if (!shapes.contains(shape)) {
        shapes.add(shape);
      }
    }
    return shapes;
  }

  @Property(tries = 300)
  void shapesHaveTheBytesOfTheSpecificationAndComeBack(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int records = records(random);
    requireBytesAndBack(different(random, 1 + random.nextInt(12), records));
  }

  /** The same for the kinds of XML, with names, namespaces and attributes. */
  @Property(tries = 300)
  void shapesOfXmlHaveTheBytesOfTheSpecificationAndComeBack(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int records = records(random);
    requireBytesAndBack(different(1 + random.nextInt(12), () -> ShapeFixture.randomXml(random, records)));
  }

  private static int records(final Random random) {
    return random.nextInt(20) == 0
        ? 1_024
        : 30;
  }

  private static void requireBytesAndBack(final List<Shape> shapes) {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    for (int number = 0; number < shapes.size(); number++) {
      assertEquals(number, ShapeFixture.add(appender, shapes.get(number)));
    }
    final ShapeTablePage page = appender.page();
    assertArrayEquals(ShapeFixture.concat(shapes), page.shapeBytes());
    final ShapeTablePage stored = ShapeFixture.page(ShapeFixture.image(page));
    final ShapeTable table = ShapeFixture.read(ShapeTable.EMPTY, reference(8), at -> stored);
    assertEquals(shapes, ShapeFixture.shapes(table));
    // In a table that is read, each shape is found again and gets no second number.
    final ShapeAppender next = new ShapeAppender(table);
    for (int number = 0; number < shapes.size(); number++) {
      assertEquals(number, ShapeFixture.add(next, shapes.get(number)));
    }
    assertFalse(next.hasNewShapes());
  }

  /** What is not refused is another table, written down in its only form. */
  @Property(tries = 60)
  void aChangedOrCutShapeIsRefusedOrIsAnotherShape(@ForAll final long seed) {
    final Random random = new Random(seed);
    requireRefusedOrAnother(random, different(random, 1 + random.nextInt(4), 12));
  }

  @Property(tries = 60)
  void aChangedOrCutShapeOfXmlIsRefusedOrIsAnotherShape(@ForAll final long seed) {
    final Random random = new Random(seed);
    requireRefusedOrAnother(random, different(1 + random.nextInt(4), () -> ShapeFixture.randomXml(random, 6)));
  }

  private static void requireRefusedOrAnother(final Random random, final List<Shape> shapes) {
    final byte[] bytes = ShapeFixture.concat(shapes);
    for (int at = 0; at < bytes.length; at++) {
      for (final int change : new int[] {1, 2, 0x80, 0xFF, 1 + random.nextInt(255)}) {
        final byte[] damaged = bytes.clone();
        damaged[at] ^= (byte) change;
        assertRefusedOrExact(shapes.size(), damaged);
      }
      final byte[] cut = Arrays.copyOf(bytes, at);
      if (at >= 2 * shapes.size()) {
        assertFalse(isAccepted(shapes.size(), cut), "cut to " + at);
      }
      final byte[] longer = Arrays.copyOf(bytes, bytes.length + 1 + at % 3);
      assertFalse(isAccepted(shapes.size(), longer), "bytes behind the last shape");
    }
  }

  private static void assertRefusedOrExact(final int count, final byte[] bytes) {
    final ShapeTable table;
    try {
      table = table(count, bytes);
    } catch (final IllegalStateException refused) {
      assertEquals(true, String.valueOf(refused.getMessage()).startsWith("Damaged shape table: "), refused::getMessage);
      return;
    }
    assertArrayEquals(bytes, ShapeFixture.concat(ShapeFixture.shapes(table)));
  }

  private static boolean isAccepted(final int count, final byte[] bytes) {
    try {
      table(count, bytes);
      return true;
    } catch (final IllegalStateException _) {
      return false;
    }
  }

  private static ShapeTable table(final int count, final byte[] bytes) {
    final ShapeTablePage page = new ShapeTablePage(List.of(), new int[0], new int[0], count, bytes);
    return ShapeFixture.read(ShapeTable.EMPTY, reference(8), at -> page);
  }
}
