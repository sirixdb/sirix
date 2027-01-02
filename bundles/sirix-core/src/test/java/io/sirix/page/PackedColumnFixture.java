/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.page.row.RowRecordFixture;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/** Pages with text columns that hold numbers or few letters, and with columns that nearly do (FMT-278). */
final class PackedColumnFixture {

  static final int NUMBER = 49;
  static final int TEXT = 50;
  private static final String[] NEARLY_NUMBERS =
      {"007", "+1", "-0", "1 ", "", "-", "1e3", "9223372036854775808", "-9223372036854775809", "00", "1.0", "٣"};

  private PackedColumnFixture() {}

  /**
   * Rows of an object and a field for each column, from slot 0 on. A row without a value has no field.
   *
   * @param columns for each column the values of the rows, texts or stored numbers
   */
  @SafeVarargs
  static List<RowRecordFixture> rows(final int kind, final List<byte @Nullable []>... columns) {
    final int[] kinds = new int[columns.length];
    Arrays.fill(kinds, kind);
    return rows(kinds, List.of(columns));
  }

  static List<RowRecordFixture> rows(final int[] kinds, final List<List<byte @Nullable []>> columns) {
    final List<RowRecordFixture> records = new ArrayList<>();
    int root = 0;
    for (int row = 0; row < columns.getFirst().size(); row++) {
      final List<Integer> fields = new ArrayList<>();
      for (int column = 0; column < kinds.length; column++) {
        if (columns.get(column).get(row) != null) {
          fields.add(column);
        }
      }
      final int count = fields.size();
      if (root + count + 1 > PageLayout.SLOT_COUNT) {
        break;
      }
      records.add(new RowRecordFixture(root, 24, new long[] {5_000_000, root + count + 1, root - 1, count == 0
          ? -1
          : root + 1, count == 0
              ? -1
              : root + count}, count, count, -1, -1, -1, 1, null));
      for (int i = 1; i <= count; i++) {
        final int column = fields.get(i - 1);
        final byte[] value = columns.get(column).get(row);
        records.add(new RowRecordFixture(root + i, kinds[column], new long[] {root, i == count
            ? -1
            : root + i + 1, i == 1
                ? -1
                : root + i - 1, -1, -1}, 0, 0, column + 1, column + 1, -1, 1, kinds[column] == TEXT && value != null
                    ? RowRecordFixture.text(value)
                    : value));
      }
      root += count + 1;
    }
    return records;
  }

  static List<byte @Nullable []> texts(final String... texts) {
    final List<byte @Nullable []> values = new ArrayList<>();
    for (final String text : texts) {
      values.add(text.getBytes(StandardCharsets.UTF_8));
    }
    return values;
  }

  /** A number as a page stores it. */
  static byte[] stored(final Number number) {
    final BytesOut<?> out = Bytes.elasticOffHeapByteBuffer();
    NodeKind.serializeNumber(number, out);
    return out.toByteArray();
  }

  static List<byte @Nullable []> decimals(final String... numbers) {
    final List<byte @Nullable []> values = new ArrayList<>();
    for (final String number : numbers) {
      values.add(stored(new BigDecimal(number)));
    }
    return values;
  }

  /** A page of up to four columns, most of which can be packed. */
  static List<RowRecordFixture> random(final Random random) {
    final int rows = 1 + random.nextInt(random.nextBoolean()
        ? 12
        : 400);
    final int[] kinds = new int[1 + random.nextInt(4)];
    final List<List<byte @Nullable []>> columns = new ArrayList<>();
    for (int i = 0; i < kinds.length; i++) {
      kinds[i] = random.nextInt(3) == 0
          ? NUMBER
          : TEXT;
      final List<byte @Nullable []> values = kinds[i] == NUMBER
          ? decimals(random, rows)
          : random.nextBoolean()
              ? wholeNumbers(random, rows)
              : letters(random, rows);
      repeat(random, values);
      if (random.nextInt(4) == 0) {
        values.replaceAll(value -> random.nextInt(5) == 0
            ? null
            : value);
      }
      columns.add(values);
    }
    return rows(kinds, columns);
  }

  /** Take the place of values with other values, so that few different ones are left. */
  private static void repeat(final Random random, final List<byte @Nullable []> values) {
    final int different = switch (random.nextInt(4)) {
      case 0 -> 1 + random.nextInt(4);
      case 1 -> 1 + random.nextInt(values.size());
      default -> values.size();
    };
    for (int i = different; i < values.size(); i++) {
      values.set(i, values.get(random.nextInt(different)));
    }
  }

  private static long number(final Random random, final int style, final long least, final int bits, final long step) {
    return switch (style) {
      case 0 -> random.nextLong();
      case 1 -> random.nextBoolean()
          ? Long.MIN_VALUE + random.nextInt(3)
          : Long.MAX_VALUE - random.nextInt(3);
      case 2 -> Long.MIN_VALUE + (random.nextLong() >>> 1 + random.nextInt(62));
      case 3 -> least + step * random.nextInt(1 << Math.min(bits, 20));
      default -> least + (bits == 0
          ? 0
          : random.nextLong() >>> Long.SIZE - bits);
    };
  }

  private static List<byte @Nullable []> wholeNumbers(final Random random, final int rows) {
    final int style = random.nextInt(8);
    final long least = random.nextLong() >> random.nextInt(64);
    final int bits = random.nextInt(63);
    final long step = 1L + random.nextInt(random.nextBoolean()
        ? 1 << 27
        : 1_000);
    final List<byte @Nullable []> values = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      values.add(Long.toString(number(random, style, least, bits, step)).getBytes(StandardCharsets.US_ASCII));
    }
    if (random.nextInt(4) == 0) {
      values.set(random.nextInt(rows),
          NEARLY_NUMBERS[random.nextInt(NEARLY_NUMBERS.length)].getBytes(StandardCharsets.UTF_8));
    }
    return values;
  }

  private static List<byte @Nullable []> decimals(final Random random, final int rows) {
    final int style = random.nextInt(8);
    final long least = random.nextLong() >> random.nextInt(64);
    final int bits = random.nextInt(random.nextBoolean()
        ? 63
        : 20);
    final int scale = random.nextInt(random.nextBoolean()
        ? 66
        : 4);
    final int scales = random.nextInt(4) == 0
        ? 1 + random.nextInt(64)
        : 1;
    final List<byte @Nullable []> values = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      values.add(stored(BigDecimal.valueOf(number(random, style, least, bits, 7), scale + random.nextInt(scales))));
    }
    if (random.nextInt(5) == 0) {
      values.set(random.nextInt(rows), switch (random.nextInt(6)) {
        case 0 -> stored(1.5f);
        case 1 -> stored(BigInteger.ONE.shiftLeft(70));
        case 2 -> stored(new BigDecimal(BigInteger.ONE.shiftLeft(63), 1));
        case 3 -> stored(new BigDecimal(BigInteger.ONE, -1));
        case 4 -> new byte[] {5, 2, 0, 7, 0}; // more bytes than the number needs
        default -> new byte[] {5, 1, 7, 1}; // scale -1
      });
    }
    return values;
  }

  private static List<byte @Nullable []> letters(final Random random, final int rows) {
    final int length = switch (random.nextInt(8)) {
      case 0 -> 7 + random.nextInt(3);
      case 1 -> 126 + random.nextInt(4);
      default -> 8 + random.nextInt(60);
    };
    // Runs of letters with gaps between them.
    final StringBuilder alphabet = new StringBuilder();
    final int runs = 1 + random.nextInt(6);
    int letter = random.nextInt(60);
    final int most = 1 + random.nextInt(random.nextInt(4) == 0
        ? 40
        : 12);
    for (int run = 0; run < runs; run++) {
      for (int i = 1 + random.nextInt(most); i > 0 && letter < 128; i--) {
        alphabet.append((char) letter++);
      }
      letter += 1 + random.nextInt(12);
    }
    final byte[] one = new byte[length];
    for (int i = 0; i < length; i++) {
      one[i] = (byte) alphabet.charAt(random.nextInt(alphabet.length()));
    }
    if (random.nextInt(4) == 0) {
      one[random.nextInt(length)] = (byte) random.nextInt(256);
    }
    final boolean[] same = new boolean[length];
    for (int parts = random.nextInt(4); parts > 0; parts--) {
      final int from = random.nextInt(3) == 0
          ? 0
          : random.nextInt(length);
      Arrays.fill(same, from, Math.min(length, from + 5 + random.nextInt(random.nextBoolean()
          ? 8
          : 40)), true);
    }
    final List<byte @Nullable []> values = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      final byte[] text = one.clone();
      for (int i = 0; i < length; i++) {
        if (!same[i]) {
          text[i] = (byte) alphabet.charAt(random.nextInt(alphabet.length()));
        }
      }
      values.add(text);
    }
    if (random.nextInt(8) == 0) {
      values.set(random.nextInt(rows), new byte[random.nextInt(2 * length)]);
    }
    return values;
  }
}
