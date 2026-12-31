/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.BitSet;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271: the work of encoding a page grows with its values and not with their square. The encoder
 * looks for a text and for a column in a table; keys that start at the same place cost a comparison each.
 * An even spread of n keys over m places uses m * (1 - e^(-n/m)) of them; four fifths of that will do.
 */
@Verifies("FMT-271")
final class RowHashSpreadTest {

  private static void requireSpread(final String what, final int keys, final int places, final BitSet used) {
    final double even = places * (1 - Math.exp(-(double) keys / places));
    assertTrue(used.cardinality() >= 0.8 * even, () -> what + ": " + keys + " keys start at " + used.cardinality()
        + " of " + places + " places, evenly spread they would at " + (int) even);
  }

  private static void requireSpreadOfTexts(final String what, final int count, final IntFunction<byte[]> text) {
    final int places = Integer.highestOneBit(count) << 2;
    final BitSet used = new BitSet();
    for (int i = 0; i < count; i++) {
      final byte[] bytes = text.apply(i);
      used.set((int) RowBytes.hash(MemorySegment.ofArray(bytes), 0, bytes.length) & (places - 1));
    }
    requireSpread(what, count, places, used);
  }

  @Test
  void textsThatDifferInOneByteStartApart() {
    for (int length = 1; length <= 25; length++) {
      for (int at = 0; at < length; at++) {
        final int bytes = length;
        final int place = at;
        requireSpreadOfTexts("byte " + at + " of " + length, 256, value -> {
          final byte[] text = "abcdefghijklmnopqrstuvwxyz".substring(0, bytes).getBytes(StandardCharsets.US_ASCII);
          text[place] = (byte) value;
          return text;
        });
      }
    }
  }

  @Test
  void numberedAndRepeatedTextsStartApart() {
    for (final String form : new String[] {"%d", "row %d", "%08d", "customer number %d", "%d of the first half"}) {
      requireSpreadOfTexts(form, 1_000, i -> form.formatted(i).getBytes(StandardCharsets.US_ASCII));
    }
    requireSpreadOfTexts("zeros of each length", 512, byte[]::new);
    // The order of two halves matters, and whether they are equal.
    requireSpreadOfTexts("a half twice", 512, i -> "%08d%08d".formatted(i, i).getBytes(StandardCharsets.US_ASCII));
  }

  @Test
  void columnsStartApart() {
    final BitSet paths = new BitSet();
    for (int path = 1; path <= 1_000; path++) {
      paths.set(RowColumns.place(path, 3));
    }
    requireSpread("paths", 1_000, 2_048, paths);
    final BitSet classes = new BitSet();
    for (int i = 0; i < 1_000; i++) {
      classes.set(RowColumns.place(10 + i / 10, 1 + i % 10));
    }
    requireSpread("paths with ten classes", 1_000, 2_048, classes);
  }

  /** The fields of a shape table are looked up for every new shape. */
  @Test
  void fieldsOfAShapeTableStartApart() {
    final BitSet paths = new BitSet();
    final BitSet classes = new BitSet();
    for (int i = 0; i < 1_000; i++) {
      paths.set(ShapeStore.slotOf(ShapeStore.keyOf(1 + i, 3), 2_048));
      classes.set(ShapeStore.slotOf(ShapeStore.keyOf(10 + i / 10, 1 + i % 10), 2_048));
    }
    requireSpread("paths", 1_000, 2_048, paths);
    requireSpread("paths with ten classes", 1_000, 2_048, classes);
  }

  @Test
  void shapesThatDifferInOneFieldStartApart() {
    final long[] shape = ShapeFixture.named(1).longs();
    for (int field = 0; field < ShapeEntry.LONGS; field++) {
      for (int from = 0; from + Byte.SIZE <= Long.SIZE; from += Byte.SIZE) {
        final BitSet used = new BitSet();
        for (int value = 0; value < 256; value++) {
          final long[] other = shape.clone();
          other[field] ^= (long) value << from;
          used.set((int) ShapeCodec.hash(other, 0, 1) & 1_023);
        }
        requireSpread("byte " + from / Byte.SIZE + " of field " + field, 256, 1_024, used);
      }
    }
  }
}
