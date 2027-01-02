/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Qualified;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * FMT-267: the memory for loaded shapes is made for those that are asked for first, doubles when it is full, and does not grow beyond
 * what the whole table seems to need. A reader of shapes keeps its array as long as a shape fits.
 */
@Verifies("FMT-267")
final class ShapeRoomTest {

  /** A store with room for 100 records of which 60 are taken. */
  private static ShapeStore store() {
    final ShapeStore store = ShapeStore.toLoad(3).withRoomForLoaded(100, 100, 0, false);
    assertEquals(100, store.fieldOfValue.length, "room for what is asked for");
    store.put(0, new long[60 * ShapeEntry.LONGS], 0, 60);
    return store;
  }

  @Test
  void aShapeThatFitsTakesNoMoreMemory() {
    final ShapeStore store = store();
    assertSame(store, store.withRoomForLoaded(40, 500, 500, true));
    assertNotSame(store, store.withRoomForLoaded(41, 41, 0, false));
  }

  @ParameterizedTest(name = "{0} more wanted, {1} expected in all, all wanted: {2}")
  @CsvSource({"41, 0, false, 200", "41, 0, true, 200", // nobody knows how many there are
      "41, 100, false, 200", "41, 100, true, 200", // there are more than was thought
      "41, 101, false, 101", "41, 150, false, 150", "41, 150, true, 150", // no more than all of them need
      "41, 300, false, 200", "41, 300, true, 300", // twice as many, or all at once for who wants them
      "500, 300, false, 560", "500, 0, false, 560"}) // what is asked for at once
  void aFullStoreDoublesUpToWhatTheTableNeeds(final int wanted, final int expected, final boolean isAllWanted, final int room) {
    final ShapeStore larger = store().withRoomForLoaded(41, wanted, expected, isAllWanted);
    assertEquals(room, larger.fieldOfValue.length);
    assertEquals(60, larger.records);
  }

  @Test
  void theFirstShapesGetSomeRoom() {
    assertEquals(64, ShapeStore.toLoad(3).withRoomForLoaded(1, 1, 0, false).fieldOfValue.length);
  }

  private static Shape ofRecords(final int records) {
    return new Shape(Collections.nCopies(records, Entry.leaf(48, 2, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 1, 1)));
  }

  private static int roomAfter(final int... shapes) {
    final List<Shape> all = Arrays.stream(shapes).mapToObj(ShapeRoomTest::ofRecords).toList();
    final ShapeReader reader = new ShapeReader(MemorySegment.ofArray(ShapeFixture.concat(all)));
    for (final int records : shapes) {
      assertEquals(records, reader.next());
    }
    return reader.entries().length / ShapeEntry.LONGS;
  }

  @Test
  void theNextShapeOfNearlyTheSameLengthGetsNoNewArray() {
    assertEquals(128, roomAfter(5));
    assertEquals(128, roomAfter(5, 128));
    assertEquals(258, roomAfter(5, 129));
    assertEquals(225, roomAfter(200));
    assertEquals(225, roomAfter(200, 225));
    assertEquals(452, roomAfter(200, 226));
    assertEquals(1_024, roomAfter(1_000));
  }

  private static int roomAfterElementWith(final int keys) {
    final Shape shape = new Shape(List.of(new Entry(1, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.NONE,
        ShapeFixture.NONE, 1, 1, 0, 0, new Qualified(-1, -1, List.of(), Collections.nCopies(keys, 1)))));
    final ShapeReader reader = new ShapeReader(MemorySegment.ofArray(shape.bytes()));
    reader.next();
    return reader.entries().length / ShapeEntry.LONGS;
  }

  /** The record takes 1 of the 128 places, its lists 126 with four keys in a long, and 1 stays free. */
  @Test
  void theRoomForTheKeysOfAnElementDoubles() {
    assertEquals(128, roomAfterElementWith(2_014));
    assertEquals(256, roomAfterElementWith(2_015));
  }
}
