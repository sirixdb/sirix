/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** FMT-261, the namespaces and attributes of the elements of a page: they stand one behind the other, and their room doubles. */
@Verifies("FMT-261")
final class QualifiedRecordsTest {

  @Test
  void theKeysOfAnElementStandBehindThoseOfTheElementInFront() {
    final QualifiedRecords records = new QualifiedRecords();
    records.start(0, 3, 4);
    assertEquals(0, records.keysOf(0));
    assertEquals(0, records.add(0, 2, 5));
    records.start(1, 5, 6);
    assertEquals(7, records.add(1, 1, 0));
    assertEquals(7, records.keysOf(0));
    assertEquals(1, records.keysOf(1));
    assertEquals(8, records.keysOfAll());
    records.clear();
    assertEquals(0, records.keysOfAll());
  }

  @Test
  void theRoomForKeysDoublesWhenItIsFull() {
    final QualifiedRecords records = new QualifiedRecords();
    final long[] first = records.keys;
    records.start(0, 1, 1);
    records.add(0, 0, first.length);
    assertSame(first, records.keys);
    first[first.length - 1] = 77;
    records.start(1, 1, 1);
    assertEquals(first.length, records.add(1, 1, 0));
    assertEquals(2 * first.length, records.keys.length);
    assertEquals(77, records.keys[first.length - 1]);
  }
}
