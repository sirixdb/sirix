package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.page.pax.NumberRegion;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** FMT-227: generated slabs against the entries they were built from. */
@Verifies("FMT-227")
final class ChangeLogSlabPropertyTest {
  @Property(tries = 1500)
  void everySlabReadsBackAndEncodesTheSameAgain(@ForAll final long seed,
      @ForAll @IntRange(min = 1, max = 12) final int columns, @ForAll @IntRange(max = 80) final int count) {
    final Random random = new Random(seed);
    roundTrip(ChangeLogTestData.slab(random, random.nextInt(5), 1 + random.nextInt(1000),
        ChangeLogTestData.kinds(random, columns), count));
  }

  @Property(tries = 60)
  void slabsWithMoreColumnsThanOneMaskWordReadBack(@ForAll final long seed,
      @ForAll @IntRange(min = 60, max = 200) final int columns, @ForAll @IntRange(max = 20) final int count) {
    final Random random = new Random(seed);
    roundTrip(ChangeLogTestData.slab(random, 0, 1, ChangeLogTestData.kinds(random, columns), count));
  }

  /** Every width a number lane can have, at both ends of the signed range. */
  @Property(tries = 65 * 40)
  void everyWidthIsWrittenAsTheSmallestThatFits(@ForAll @IntRange(max = 64) final int width, @ForAll final long seed) {
    final Random random = new Random(seed);
    final long spread = width == 64
        ? -1L
        : (1L << width) - 1;
    final long base = width == 64
        ? Long.MIN_VALUE
        : random.nextInt(4) == 0
            ? Long.MIN_VALUE
            : Long.MIN_VALUE + (random.nextLong() >>> 1 >>> Math.max(0, width - 1));
    final long[] values = {base, base + spread, base + Math.min(1, width), base + (spread & random.nextLong())};
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      final Row row = new Row(true, 1);
      row.flags[0] = ChangeLogSlab.PRESENT;
      row.numbers[0] = values[i];
      entries.add(new Entry(i, new long[] {1}, null, row));
    }
    final byte[] bytes = roundTrip(new ChangeLogSlab(0, 1, 0, new byte[] {ChangeLogSlab.LONG}, entries));
    final int lane = NumberRegion.packedBytes(values.length, width);
    final int widthAt = bytes.length - lane - (width == 0
        ? 1
        : 2);
    assertEquals(width, bytes[widthAt], "width byte before a one-byte divisor and the lane");
    if (width != 0) {
      assertEquals(1, bytes[widthAt + 1], "distances 0 and 1 have no larger common divisor");
    }
  }

  /** A flipped bit gives the documented error or other content, never another exception. */
  @Property(tries = 3000)
  void aFlippedBitIsRefusedOrReadsAsAnotherSlab(@ForAll final long seed) {
    final Random random = new Random(seed);
    final byte[] bytes =
        ChangeLogTestData.slab(random, 0, 9, ChangeLogTestData.kinds(random, 1 + random.nextInt(5)), random.nextInt(12))
                         .encode();
    bytes[random.nextInt(bytes.length)] ^= (byte) (1 << random.nextInt(8));
    try {
      ChangeLogSlab.decode(bytes).encode();
    } catch (final IllegalStateException refused) {
      return; // Any other exception fails the property.
    }
  }

  @Property(tries = 300)
  void everyTruncationIsRefused(@ForAll final long seed) {
    final Random random = new Random(seed);
    final byte[] bytes =
        ChangeLogTestData.slab(random, 0, 9, ChangeLogTestData.kinds(random, 1 + random.nextInt(5)), random.nextInt(12))
                         .encode();
    final byte[] cut = new byte[random.nextInt(bytes.length)];
    System.arraycopy(bytes, 0, cut, 0, cut.length);
    assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(cut));
  }

  private static byte[] roundTrip(final ChangeLogSlab slab) {
    final byte[] bytes = slab.encode();
    final ChangeLogSlab decoded = ChangeLogSlab.decode(bytes);
    ChangeLogTestData.assertSameContent(slab, decoded);
    assertArrayEquals(bytes, decoded.encode(), "equal content gives equal bytes");
    return bytes;
  }
}
