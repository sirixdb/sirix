/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-262, labels beside the rows: they ascend by their slot, in whatever order the fragments of a page bring them. */
@Verifies("FMT-262")
final class LabelsBesideRowsPropertyTest {

  @Property(tries = 300)
  void theLabelsAreThoseThatWereTakenInTheOrderOfTheirSlots(@ForAll final long seed) {
    final Random random = new Random(seed);
    final LabelsBesideRows labels = random.nextBoolean()
        ? new LabelsBesideRows()
        : new LabelsBesideRows(random.nextInt(9) + 1);
    for (int page = 0; page < 2; page++) {
      final Map<Integer, byte[]> expected = new TreeMap<>();
      final boolean ascending = random.nextBoolean();
      int slot = -1;
      for (int i = random.nextInt(200); i > 0; i--) {
        slot = ascending
            ? slot + 1 + random.nextInt(5)
            : random.nextInt(1_024);
        final byte[] label = new byte[1 + random.nextInt(random.nextInt(20) == 0
            ? 700
            : 30)];
        random.nextBytes(label);
        final byte[] among = new byte[label.length + 9];
        System.arraycopy(label, 0, among, 4, label.length);
        final int taken = slot;
        if (expected.containsKey(taken)) {
          assertThrows(IllegalArgumentException.class, () -> labels.add(taken, MemorySegment.ofArray(among), 4, label.length));
        } else {
          labels.add(taken, MemorySegment.ofArray(among), 4, label.length);
          expected.put(taken, label);
        }
      }
      requireLabels(expected, labels);
      labels.clear();
      requireLabels(Map.of(), labels);
    }
  }

  private static void requireLabels(final Map<Integer, byte[]> expected, final LabelsBesideRows labels) {
    final List<Integer> slots = new ArrayList<>(expected.keySet());
    assertEquals(slots.size(), labels.count());
    final long[] bitmap = new long[16];
    int bytes = 0;
    for (int index = 0; index < slots.size(); index++) {
      final int slot = slots.get(index);
      final byte[] label = expected.get(slot);
      assertEquals(slot, labels.slot(index));
      assertEquals(index, labels.find(slot));
      assertEquals(label.length, labels.labelLength(index));
      assertArrayEquals(label, labels.label(index));
      bitmap[slot >> 6] |= 1L << slot;
      bytes += label.length + 4;
      // What the slotted form has: the label and its length in two bytes.
      final LabelsBesideRows again = new LabelsBesideRows();
      assertEquals(label.length + 2L, labels.image(index).byteSize());
      assertTrue(again.addImage(7, 0, labels.image(index)));
      assertArrayEquals(label, again.label(0));
      assertFalse(again.addImage(8, 5, labels.image(index)), "the image of a record");
      assertFalse(again.addImage(8, 0, labels.image(index).asSlice(1)), "the length does not fit");
    }
    for (int word = 0; word < bitmap.length; word++) {
      assertEquals(bitmap[word], labels.bitmapWord(word));
    }
    // A slot and a length of two bytes each, and the label.
    final RowBytes out = new RowBytes(bytes + Long.BYTES);
    labels.write(out);
    assertEquals(bytes, out.size);
    assertEquals(bytes, labels.storedBytes());
  }

  @ParameterizedTest
  @CsvSource({"-1, 3", "1024, 3", "5, 0", "5, -1", "5, 65536"})
  void whatIsNoLabelOfASlotIsRefused(final int slot, final int length) {
    final LabelsBesideRows labels = new LabelsBesideRows();
    assertThrows(IllegalArgumentException.class, () -> labels.add(slot, MemorySegment.ofArray(new byte[70_000]), 0, length));
    assertEquals(0, labels.count());
  }

  @Test
  void theLastSlotAndTheLongestLabelAreTaken() {
    final LabelsBesideRows labels = new LabelsBesideRows();
    labels.add(1_023, MemorySegment.ofArray(new byte[65_535]), 0, 65_535);
    labels.add(0, MemorySegment.ofArray(new byte[] {2}), 0, 1);
    assertEquals(65_535, labels.labelLength(1));
  }

  /** Each label that is no encoding of divisions keeps a page from the row form, also one that ends inside a division where the memory ends. */
  @Test
  void aLabelThatEndsInsideADivisionIsNotEncodable() {
    final byte[] label = new byte[300];
    Arrays.fill(label, (byte) 18);
    final LabelsBesideRows labels = new LabelsBesideRows(1);
    labels.add(5, MemorySegment.ofArray(label), 0, label.length);
    assertTrue(labels.isEncodable());
    label[label.length - 1] = (byte) 0xE1; // the first of four bytes
    labels.clear();
    labels.add(5, MemorySegment.ofArray(label), 0, label.length);
    assertFalse(labels.isEncodable());
    assertEquals(-1, RowLabels.lastDivision(MemorySegment.ofArray(label), 0, label.length));
  }

  /** So many labels of 22 bytes as it was made for take no more memory, and the next one doubles it. */
  @Test
  void theRoomForLabelsDoubles() {
    final LabelsBesideRows labels = new LabelsBesideRows(3);
    final long made = labels.retainedBytes();
    for (int slot = 0; slot < 3; slot++) {
      labels.add(slot, MemorySegment.ofArray(new byte[22]), 0, 22);
      assertEquals(made, labels.retainedBytes());
    }
    labels.add(3, MemorySegment.ofArray(new byte[22]), 0, 22);
    assertEquals(2 * made, labels.retainedBytes());
  }

  /** What a page says that it holds in memory has the bytes of its labels and three ints for each. */
  @Test
  void theMemoryOfALabelIsCounted() {
    final LabelsBesideRows labels = new LabelsBesideRows(1);
    labels.add(5, MemorySegment.ofArray(new byte[22]), 0, 22);
    assertEquals(22 + 2 + 3 * Integer.BYTES, labels.retainedBytes());
  }
}
