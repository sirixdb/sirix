package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Generated change-log content and the comparison FMT-237 defines for it. */
final class ChangeLogTestData {
  private static final byte ALL_KINDS = ChangeLogSlab.DATE;

  private ChangeLogTestData() {}

  /** Page memory is native; a heap segment would test another access path than production uses. */
  static MemorySegment nativeCopy(final byte[] bytes) {
    final MemorySegment segment = Arena.ofAuto().allocate(bytes.length + 64L, Long.BYTES).asSlice(0, bytes.length);
    MemorySegment.copy(bytes, 0, segment, ValueLayout.JAVA_BYTE, 0, bytes.length);
    return segment;
  }

  static byte[] kinds(final Random random, final int columns) {
    final byte[] kinds = new byte[columns];
    for (int column = 0; column < columns; column++) {
      kinds[column] = (byte) (1 + random.nextInt(ALL_KINDS));
    }
    return kinds;
  }

  /** Entries with every combination of absent, unsupported, flagged, changed and unchanged cells. */
  static ChangeLogSlab slab(final Random random, final int projection, final int revision, final byte[] kinds,
      final int count) {
    final int[] styles = random.ints(kinds.length, 0, 6).toArray();
    final int flagged = random.nextInt(4);
    final List<Entry> entries = new ArrayList<>(count);
    long recordKey = random.nextInt(3) == 0
        ? random.nextLong(Long.MAX_VALUE - 1_000_000)
        : random.nextInt(5);
    for (int i = 0; i < count; i++) {
      final Row before = random.nextInt(5) == 0
          ? null
          : row(random, kinds, styles, flagged);
      final Row after;
      if (random.nextInt(5) == 0) {
        after = null;
      } else if (before == null || random.nextInt(6) == 0) {
        after = row(random, kinds, styles, flagged);
      } else {
        after = before.copy();
        final Row source = row(random, kinds, styles, flagged);
        for (int changes = random.nextInt(3); changes > 0; changes--) {
          final int column = random.nextInt(kinds.length);
          after.flags[column] = source.flags[column];
          after.numbers[column] = source.numbers[column];
          after.text[column] = source.text[column];
        }
      }
      final long[] changed = new long[(kinds.length + 63) >>> 6];
      for (int word = 0; word < changed.length; word++) {
        changed[word] = random.nextInt(3) == 0
            ? -1L
            : 1L << random.nextInt(64);
      }
      entries.add(new Entry(recordKey, changed, before, after));
      recordKey += 1 + (random.nextInt(20) == 0
          ? random.nextInt(1000)
          : random.nextInt(3));
    }
    return new ChangeLogSlab(projection, revision, random.nextInt(revision), kinds, entries);
  }

  private static Row row(final Random random, final byte[] kinds, final int[] styles, final int flagged) {
    final Row row = new Row(random.nextInt(8) != 0, kinds.length);
    for (int column = 0; column < kinds.length; column++) {
      row.flags[column] = (byte) (random.nextInt(4) < flagged
          ? random.nextInt(16)
          : random.nextInt(8) == 0
              ? 0
              : ChangeLogSlab.PRESENT);
      if (!carries(row, column, kinds[column])) {
        continue;
      }
      switch (kinds[column]) {
        case ChangeLogSlab.STRING -> row.text[column] = text(random, styles[column]);
        case ChangeLogSlab.STRING_SET -> {
          final String[] set = new String[random.nextInt(4)];
          for (int i = 0; i < set.length; i++) {
            set[i] = text(random, styles[column]);
          }
          row.text[column] = set;
        }
        default -> row.numbers[column] = number(random, styles[column]);
      }
    }
    return row;
  }

  private static long number(final Random random, final int style) {
    return switch (style) {
      case 0 -> 42;
      case 1 -> random.nextInt(100) - 50;
      case 2 -> 1_704_067_200L + 86_400L * random.nextInt(1000);
      case 3 -> random.nextLong();
      case 4 -> List.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L).get(random.nextInt(4));
      default -> random.nextLong() >> random.nextInt(64);
    };
  }

  private static String text(final Random random, final int style) {
    return switch (style) {
      case 0 -> "";
      case 1 -> "s" + random.nextInt(5);
      case 2 -> "\u00e4\uD83D\uDE00".repeat(random.nextInt(4));
      default -> Long.toString(random.nextLong(), 36);
    };
  }

  /** The definition of <em>carries a value</em> in FMT-237. */
  static boolean carries(final Row row, final int column, final byte kind) {
    return (row.flags[column] & ChangeLogSlab.PRESENT) != 0
        && ((row.flags[column] & ChangeLogSlab.UNREPRESENTABLE) == 0 || kind == ChangeLogSlab.TIMESTAMP);
  }

  static void assertSameContent(final ChangeLogSlab expected, final ChangeLogSlab actual) {
    assertEquals(expected.projection(), actual.projection());
    assertEquals(expected.revision(), actual.revision());
    assertEquals(expected.baseRevision(), actual.baseRevision());
    final byte[] kinds = expected.kinds();
    assertArrayEquals(kinds, actual.kinds());
    assertEquals(expected.entries().size(), actual.entries().size());
    for (int i = 0; i < expected.entries().size(); i++) {
      final Entry left = expected.entries().get(i);
      final Entry right = actual.entries().get(i);
      assertEquals(left.record(), right.record());
      final long[] mask = left.changed().clone();
      if ((kinds.length & 63) != 0) {
        mask[mask.length - 1] &= (1L << kinds.length) - 1;
      }
      assertArrayEquals(mask, right.changed());
      assertSameRow(kinds, left.before(), right.before());
      assertSameRow(kinds, left.after(), right.after());
    }
  }

  private static void assertSameRow(final byte[] kinds, final @Nullable Row expected, final @Nullable Row actual) {
    if (expected == null) {
      assertNull(actual);
      return;
    }
    Objects.requireNonNull(actual);
    assertEquals(expected.object, actual.object);
    assertArrayEquals(expected.flags, actual.flags);
    for (int column = 0; column < kinds.length; column++) {
      if (!carries(expected, column, kinds[column])) {
        assertEquals(0, actual.numbers[column]);
        assertNull(actual.text[column]);
      } else if (kinds[column] == ChangeLogSlab.STRING) {
        assertEquals(expected.text[column], actual.text[column]);
      } else if (kinds[column] == ChangeLogSlab.STRING_SET) {
        assertArrayEquals((String[]) expected.text[column], (String[]) actual.text[column]);
      } else {
        assertEquals(expected.numbers[column], actual.numbers[column]);
      }
    }
  }
}
