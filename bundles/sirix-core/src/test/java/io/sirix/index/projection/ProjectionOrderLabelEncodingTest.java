/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexRowGroupCodec.Cursor;
import io.sirix.index.projection.ProjectionIndexRowGroupCodec.OrderLabelLane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-310.6. Materialize competing wire images independently of the writer's cost model. */
@Verifies("FMT-310")
@Isolated("Other codec tests toggle the process-wide compact label writer")
final class ProjectionOrderLabelEncodingTest {
  private static byte[] encode(final byte[][] labels) {
    final var page = new ProjectionIndexRowGroupPage(new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG});
    for (int i = 0; i < labels.length; i++) {
      assertTrue(page.appendExtractedUtf8Row(i + 1L, new long[] {i}, new boolean[1], new byte[1][], new int[1],
          new String[1][], new boolean[] {true}, new boolean[1], new boolean[1], new boolean[1], false, labels[i]));
    }
    final var out = new ByteArrayOutputStream();
    ProjectionIndexRowGroupCodec.encodeOrderLabels(out, page);
    return out.toByteArray();
  }

  private static byte[][] run(final int count, final int length, final int tail) {
    final byte[][] rows = new byte[count][length];
    for (int i = 0; i < count; i++) {
      rows[i][length - tail] = (byte) i;
    }
    return rows;
  }

  @Test
  void tiesPreferLegacyThenTheNarrowestRunThenFrontCoding() {
    // At 16 bytes of overhead front coding ties the two-offset-plus-end legacy lane.
    for (final int length : new int[] {16, 17, 18}) {
      final byte[][] labels = {new byte[1], new byte[length]};
      labels[1][0] = 1;
      assertArrayEquals(reference(labels), encode(labels));
    }
    // Both tail widths and front coding occupy 32 bytes. Change the final delta across the tie.
    final byte[][] labels = run(7, 5, 1);
    labels[6][3] = 1;
    for (final int low : new int[] {4, 5, 6}) {
      labels[6][4] = (byte) low;
      assertArrayEquals(reference(labels), encode(labels));
    }
  }

  @Test
  void compactBytesMatchTheOriginalFormatAcrossRunAndPackingBoundaries() {
    final Random random = new Random(310);
    for (final int count : new int[] {1, 2, 3, 4, 7, 8, 9, 63, 64, 65, 127, 128, 129}) {
      for (int tail = 1; tail <= 8; tail++) {
        final byte[][] labels = run(count, tail, tail);
        assertArrayEquals(reference(labels), encode(labels), "whole-label tail " + tail + " rows " + count);
        // The first adjacent pair need not advertise a run. Put literals of a different
        // length at both edges so only the interior determines the best tail width.
        if (count >= 4) {
          labels[0] = new byte[tail + 1];
          labels[count - 1] = Arrays.copyOf(labels[count - 1], tail + 1);
          assertArrayEquals(reference(labels), encode(labels), "interior tail " + tail + " rows " + count);
        }
        for (int row = 0; row < count; row++) {
          final byte[] label = new byte[tail + random.nextInt(4)];
          random.nextBytes(label);
          label[0] = (byte) row;
          labels[row] = label;
        }
        assertArrayEquals(reference(labels), encode(labels), "mixed tail " + tail + " rows " + count);
      }
    }
  }

  @Test
  void exactRoomAndOneByteShortForBothStoredAndDerivedLabels() throws Throwable {
    final var copy = MethodHandles.lookup()
                                  .findVirtual(OrderLabelLane.class, "copyInto",
                                      MethodType.methodType(int.class, int.class, byte[].class, int.class));
    for (final byte[][] labels : new byte[][][] {run(1, 8, 1), run(3, 8, 1), run(65, 8, 1)}) {
      final OrderLabelLane lane =
          ProjectionIndexRowGroupCodec.decodeOrderLabelLane(new Cursor(encode(labels), 0), labels.length);
      for (int row = 0; row < labels.length; row++) {
        final int length = labels[row].length;
        final byte[] target = new byte[length + 3];
        Arrays.fill(target, (byte) 0x55);
        final byte[] expected = target.clone();
        assertEquals(-length, (int) copy.invokeExact(lane, row, target, 4));
        assertArrayEquals(expected, target);
        System.arraycopy(labels[row], 0, expected, 3, length);
        assertEquals(length, (int) copy.invokeExact(lane, row, target, 3));
        assertArrayEquals(expected, target);
      }
    }
  }

  // The old wire rule chooses the shortest image, breaking ties in enumeration order.
  private static byte[] reference(final byte[][] labels) {
    final int count = labels.length;
    final int total = Arrays.stream(labels).mapToInt(label -> label.length).sum();
    final ByteBuffer out = ByteBuffer.allocate(total + count * 32 + 32).order(ByteOrder.LITTLE_ENDIAN);
    out.putInt(total).putInt(0);
    int end = 0;
    for (final byte[] label : labels) {
      end += label.length;
      out.putInt(end);
    }
    for (final byte[] label : labels) {
      out.put(label);
    }
    byte[] best = Arrays.copyOf(out.array(), out.position());
    for (int width = 1; width <= 7; width++) {
      final long[] anchors = new long[count];
      final long[] lengths = new long[count];
      final long[] deltas = new long[count];
      boolean needed = false;
      int literals = 0;
      int derived = 0;
      for (int i = 0; i < count; i++) {
        final byte[] label = labels[i];
        final int prefix = label.length - width;
        if (i > 0 && prefix >= 0 && labels[i - 1].length == label.length
            && Arrays.equals(label, 0, prefix, labels[i - 1], 0, prefix)) {
          // As in the original format, only probe widths that some label actually needs.
          needed |= label[prefix] != labels[i - 1][prefix];
          long delta = 0;
          for (int j = prefix; j < label.length; j++) {
            delta = delta * 256 + Byte.toUnsignedInt(label[j]) - Byte.toUnsignedInt(labels[i - 1][j]);
          }
          deltas[derived++] = delta;
        } else {
          anchors[literals] = i;
          lengths[literals++] = label.length;
        }
      }
      if (!needed) {
        continue;
      }
      final long base = Arrays.stream(deltas, 0, derived).min().orElseThrow();
      final int bits = width(deltas, derived, base);
      out.clear().putInt(-1).put((byte) width).put((byte) bits).putLong(base).putInt(literals);
      final int rowBits = width(anchors, literals, 0);
      final int lengthBits = width(lengths, literals, 0);
      pack(out.put((byte) rowBits), anchors, 1, literals, rowBits, 0);
      pack(out.put((byte) lengthBits), lengths, 0, literals, lengthBits, 0);
      for (int i = 0; i < literals; i++) {
        out.put(labels[(int) anchors[i]]);
      }
      pack(out, deltas, 0, derived, bits, base);
      if (out.position() < best.length) {
        best = Arrays.copyOf(out.array(), out.position());
      }
    }
    final long[] prefixes = new long[count];
    final long[] suffixes = new long[count];
    for (int i = 0; i < count; i++) {
      prefixes[i] = i == 0
          ? 0
          : Arrays.mismatch(labels[i - 1], labels[i]);
      suffixes[i] = labels[i].length - prefixes[i];
    }
    final long min = Arrays.stream(suffixes).min().orElseThrow();
    final int prefixBits = width(prefixes, count, 0);
    final int suffixBits = width(suffixes, count, min);
    out.clear().putInt(-2).putInt(total).put((byte) prefixBits).put((byte) suffixBits).putInt((int) min);
    pack(out, prefixes, 0, count, prefixBits, 0);
    pack(out, suffixes, 0, count, suffixBits, min);
    for (int i = 0; i < count; i++) {
      out.put(labels[i], (int) prefixes[i], (int) suffixes[i]);
    }
    return out.position() < best.length
        ? Arrays.copyOf(out.array(), out.position())
        : best;
  }

  private static int width(final long[] values, final int count, final long base) {
    return Long.SIZE - Long.numberOfLeadingZeros(Arrays.stream(values, 0, count).max().orElseThrow() - base);
  }

  private static void pack(final ByteBuffer out, final long[] values, final int start, final int end, final int bits,
      final long base) {
    int used = 0;
    int packed = 0;
    for (int i = start; i < end; i++) {
      for (int bit = 0; bit < bits; bit++) {
        packed |= (int) (((values[i] - base) >>> bit) & 1) << used++;
        if (used == Byte.SIZE) {
          out.put((byte) packed);
          packed = 0;
          used = 0;
        }
      }
    }
    if (used != 0) {
      out.put((byte) packed);
    }
  }
}
