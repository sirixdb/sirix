/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265 to FMT-267: the accounts of new shapes, two threads that add the same one, and the segments. */
@Verifies("FMT-265")
@Verifies("FMT-266")
@Verifies("FMT-267")
final class ShapeAppenderTest {

  private final RowBytes scratch = new RowBytes(64);

  private static ShapeBatch batch(final Shape... shapes) {
    final ShapeBatch batch = new ShapeBatch();
    refill(batch, shapes);
    return batch;
  }

  private static void refill(final ShapeBatch batch, final Shape... shapes) {
    batch.clear();
    for (final Shape shape : shapes) {
      ShapeFixture.batch(batch, shape);
    }
  }

  /** What is left to pay for a shape. A page that saves nothing asks without paying. */
  private int missing(final ShapeAppender appender, final Shape shape) {
    final ShapeBatch batch = batch(shape);
    assertFalse(appender.isWorth(batch, -1, scratch));
    return batch.missing[0];
  }

  /** The batch is the one of the encoder, and an earlier page of another resource can have left shapes in it. */
  @Test
  void onlyTheShapesOfThePageAreRemembered() {
    final Shape first = ShapeFixture.named(1);
    final Shape other = ShapeFixture.named(100_000);
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final ShapeBatch pages = batch(first, other);
    refill(pages, first);
    assertFalse(appender.isKnown(pages, 0));
    appender.remember(pages);
    assertTrue(appender.isKnown(pages, 0));
    assertEquals(first.bytes().length - 1, missing(appender, first));
    assertFalse(appender.isKnown(batch(other), 0));
    assertEquals(other.bytes().length, missing(appender, other));
    // What is known gets nothing more.
    appender.remember(pages);
    assertEquals(first.bytes().length - 1, missing(appender, first));
  }

  @Test
  void whatAPageSavesIsForItsOwnShapesOnly() {
    final Shape first = ShapeFixture.named(1);
    final Shape second = ShapeFixture.named(100_000);
    final int bytes = first.bytes().length + second.bytes().length;
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    // One batch for all pages, as an encoder has it: what an earlier page left in it does not count.
    final ShapeBatch pages = batch(first, second);
    assertFalse(appender.isWorth(pages, 3, scratch));
    final int left = second.bytes().length - Math.ceilDiv(3 * second.bytes().length, bytes);
    assertEquals(left, missing(appender, second));
    refill(pages, first);
    final int leftOfFirst = missing(appender, first);
    assertFalse(appender.isWorth(pages, 2, scratch));
    assertEquals(leftOfFirst - 2, missing(appender, first));
    assertEquals(left, missing(appender, second));
    assertTrue(appender.isWorth(pages, leftOfFirst - 2L, scratch));
  }

  @Test
  void pagesThatSaveNothingPushNoAccountOut() {
    final Shape shape = ShapeFixture.named(1);
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    assertFalse(appender.isWorth(batch(shape), 1, scratch));
    final int left = missing(appender, shape);
    assertEquals(shape.bytes().length - 1, left);
    final ShapeBatch other = new ShapeBatch();
    for (int name = 2; name < 50_000; name++) {
      refill(other, ShapeFixture.named(name));
      assertFalse(appender.isWorth(other, 0, scratch));
    }
    assertEquals(left, missing(appender, shape));
  }

  /** The accounts hold some thousand shapes; more of them push out those with the least on them. */
  @Test
  void manyShapesPushOutThoseWithTheLeast() {
    final Shape shape = ShapeFixture.named(1);
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    assertFalse(appender.isWorth(batch(shape), 5, scratch));
    final int left = missing(appender, shape);
    final ShapeBatch other = new ShapeBatch();
    for (int name = 2; name < 40_002; name++) {
      refill(other, ShapeFixture.named(name));
      assertFalse(appender.isWorth(other, 1, scratch));
    }
    assertEquals(left, missing(appender, shape));
    final int kept = accounts(appender);
    assertTrue(kept > 4_000 && kept <= 8_192, kept + " accounts");
    // Pages that save nothing change none of them, although the table is full.
    for (int name = 40_002; name < 60_000; name++) {
      refill(other, ShapeFixture.named(name));
      assertFalse(appender.isWorth(other, 0, scratch));
    }
    assertEquals(kept, accounts(appender));
  }

  private int accounts(final ShapeAppender appender) {
    int kept = 0;
    for (int name = 2; name < 40_002; name++) {
      final Shape one = ShapeFixture.named(name);
      if (missing(appender, one) < one.bytes().length) {
        kept++;
      }
    }
    return kept;
  }

  /** Two threads look up the same new shape, and one of them adds it first. */
  @Test
  void aShapeThatAnotherThreadAddedInBetweenHasItsNumber() {
    final Shape known = ShapeFixture.named(1);
    final Shape shape = ShapeFixture.named(2);
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    assertEquals(0, ShapeFixture.add(appender, known));
    final ShapeBatch slow = batch(shape);
    appender.find(slow);
    assertEquals(ShapeBatch.NEW, slow.numbers[0]);
    assertEquals(1, ShapeFixture.add(appender, shape));
    assertTrue(appender.addNew(slow));
    assertEquals(1, slow.numbers[0]);
    assertEquals(List.of(known, shape), ShapeFixture.shapes(appender.table()));
  }

  /** Two transactions start from one table, the second after the first was given up. Neither sees what the other one added. */
  @Test
  void aShapeThatOnlyAnotherTableHasIsNew() {
    final Shape known = ShapeFixture.named(1);
    final Shape shape = ShapeFixture.named(2);
    final ShapeAppender base = new ShapeAppender(ShapeTable.EMPTY);
    assertEquals(0, ShapeFixture.add(base, known));
    final ShapeAppender first = new ShapeAppender(base.table());
    final ShapeAppender second = new ShapeAppender(base.table());
    assertEquals(1, ShapeFixture.add(first, shape));
    final ShapeBatch asked = batch(shape);
    second.find(asked);
    assertEquals(ShapeBatch.NEW, asked.numbers[0], "another table has the shape");
    assertEquals(1, ShapeFixture.add(second, ShapeFixture.named(3)));
    assertEquals(2, ShapeFixture.add(second, shape));
    assertEquals(List.of(known, shape), ShapeFixture.shapes(first.table()));
    assertEquals(List.of(known, ShapeFixture.named(3), shape), ShapeFixture.shapes(second.table()));
    assertEquals(List.of(known), ShapeFixture.shapes(base.table()));
  }

  @Test
  void aTableTakesNoShapeTwice() {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final List<Shape> shapes = List.of(ShapeFixture.named(1), ShapeFixture.named(2), ShapeFixture.named(3));
    for (final Shape shape : shapes) {
      assertTrue(appender.append(shape.longs(), shape.entries().size()));
    }
    for (final Shape shape : shapes) {
      assertFalse(appender.append(shape.longs(), shape.entries().size()));
    }
    assertEquals(shapes, ShapeFixture.shapes(appender.table()));
  }

  /** FMT-266: a table has up to 65,536 shapes, and up to 1,048,576 records. The last one that fits is taken, and none after it. */
  @Test
  void aTableTakesShapesUpToItsLimits() {
    final ShapeAppender many = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < 65_536; name++) {
      assertTrue(many.append(ShapeFixture.named(name).longs(), ShapeFixture.named(name).entries().size()), "shape " + name);
    }
    final Shape further = ShapeFixture.named(65_536);
    assertFalse(many.append(further.longs(), further.entries().size()));
    assertEquals(65_536, many.table().size());

    final ShapeAppender large = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < 1_024; name++) {
      final Shape shape = ofRecords(1_024, name);
      assertTrue(large.append(shape.longs(), 1_024), "shape " + name);
    }
    assertFalse(large.append(ofRecords(1, 5_000).longs(), 1));
    assertEquals(1_024, large.table().size());
  }

  private static Shape ofRecords(final int records, final int name) {
    final List<Entry> entries = new ArrayList<>();
    entries.add(Entry.leaf(51, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, name, 0));
    while (entries.size() < records) {
      entries.add(Entry.leaf(51, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 0, 0));
    }
    return new Shape(entries);
  }

  /** A path and a value class are one field in all shapes that have them, however many fields there are. */
  @Test
  void aFieldHasOneNumberInAllShapes() {
    final int fields = 1_500;
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < 3; name++) {
      for (int first = 0; first < fields; first += 100) {
        final List<Entry> entries = new ArrayList<>();
        for (int path = first; path < first + 100; path++) {
          entries.add(Entry.leaf(49, 2, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, name, path));
        }
        final Shape shape = new Shape(entries);
        assertTrue(appender.append(shape.longs(), 100));
      }
    }
    assertEquals(fields, appender.table().store().fields);
  }

  /** A shape that takes so many bytes: leaves of 6, and up to 4 more in each of the last two with a long name key. */
  private static Shape shapeOf(final int bytes, final int name) {
    final List<Entry> entries = new ArrayList<>();
    entries.add(Entry.leaf(51, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, name, 0));
    final int leaves = (bytes - 5) / 6;
    for (int leaf = 0; leaf < leaves; leaf++) {
      entries.add(Entry.leaf(51, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 0, 0));
    }
    int longer = bytes - new Shape(entries).bytes().length;
    for (int leaf = entries.size() - 1; longer > 0; leaf--) {
      final int more = Math.min(4, longer);
      entries.set(leaf, Entry.leaf(51, 0, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 1 << 7 * more - 1, 0));
      longer -= more;
    }
    final Shape shape = new Shape(entries);
    assertEquals(bytes, shape.bytes().length);
    return shape;
  }

  /** The sizes of the older segments of the last page, after a commit for each list of sizes. */
  private static int[] olderBytes(final int[]... commits) {
    ShapeTable table = ShapeTable.EMPTY;
    int[] older = new int[0];
    int key = 1;
    int name = 0;
    for (final int[] sizes : commits) {
      final ShapeAppender appender = new ShapeAppender(table);
      for (final int bytes : sizes) {
        ShapeFixture.add(appender, shapeOf(bytes, name++ % 64));
      }
      final ShapeTablePage page = appender.page();
      older = new int[page.olderSegments()];
      for (int segment = 0; segment < older.length; segment++) {
        older[segment] = page.olderBytes(segment);
      }
      final PageReference head = new PageReference().setKey(key++);
      head.setHash(key);
      table = appender.storedTable(page, head);
    }
    return older;
  }

  @Test
  void aSegmentTakesOverOlderOnesThatAreNotLarger() {
    assertArrayEquals(new int[0], olderBytes(new int[] {40}, new int[] {40}));
    assertArrayEquals(new int[] {41}, olderBytes(new int[] {41}, new int[] {40}));
    // 20 takes the 20 in front, and both together the 40.
    assertArrayEquals(new int[] {41}, olderBytes(new int[] {41}, new int[] {20}, new int[] {20}));
    assertArrayEquals(new int[0], olderBytes(new int[] {40}, new int[] {20}, new int[] {20}));
    assertArrayEquals(new int[] {100}, olderBytes(new int[] {100}, new int[] {40}, new int[] {20}, new int[] {20}));
  }

  @Test
  void aSegmentOf65536BytesIsNeverTakenOver() {
    final int[] large = new int[17];
    for (int i = 0; i < 16; i++) {
      large[i] = 4_000;
    }
    for (final int last : new int[] {1_535, 1_536}) {
      large[16] = last;
      assertArrayEquals(last == 1_536
          ? new int[] {1 << 16}
          : new int[0], olderBytes(large, new int[] {4_000, 4_000, 4_000, 4_000, 4_000, 4_000, 4_000, 4_000, 4_000,
              4_000, 4_000, 4_000, 4_000, 4_000, 4_000, 4_000, 1_600}));
    }
  }

  @Test
  void aStoreIsCopiedWhenItIsFullAndToTheNextPowerOfTwo() {
    final ShapeStore store = ShapeStore.empty().copy(0, 1_024, 4_096);
    assertEquals(1_024, store.directory.length);
    assertEquals(4_096 * ShapeEntry.LONGS, store.entries.length);
    assertTrue(store.hasRoomFor(1_024, 4_096));
    assertFalse(store.hasRoomFor(1_025, 4_096));
    assertFalse(store.hasRoomFor(1_024, 4_097));
    assertEquals(2_048, ShapeStore.empty().copy(0, 1_025, 1).directory.length);
  }

  /** The hash only says where to look. Two shapes with the same one are two shapes. */
  @Test
  void differentShapesWithTheSameHashStayApart() {
    final long[] one = ShapeFixture.named(1).longs();
    final long[] other = one.clone();
    other[ShapeEntry.HEAD] ^= 1L << 40;
    // The second field takes back what the change of the first one did to the hash.
    final long start = 0x9E37_79B9_7F4A_7C15L;
    final long factor = 0x9FB2_1C65_1E98_DF25L;
    other[ShapeEntry.NAME] ^= Long.rotateLeft((one[0] ^ start) * factor, 29)
        ^ Long.rotateLeft((other[0] ^ start) * factor, 29);
    final int records = one.length / ShapeEntry.LONGS;
    assertEquals(ShapeCodec.hash(one, 0, records), ShapeCodec.hash(other, 0, records));

    final ShapeBatch batch = new ShapeBatch();
    for (final long[] shape : new long[][] {one, other, one, other}) {
      System.arraycopy(shape, 0, batch.entries, batch.nextLong(), shape.length);
      batch.add(records);
    }
    assertEquals(2, batch.size);
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    assertTrue(appender.append(one, records));
    assertTrue(appender.append(other, records));
    assertFalse(appender.append(other, records));
    appender.find(batch);
    assertEquals(0, batch.numbers[0]);
    assertEquals(1, batch.numbers[1]);
  }
}
