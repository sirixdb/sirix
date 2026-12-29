/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.MemorySegment;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-278, <i>Choice</i>: the form of a column and its bits are those of the table. The columns are so small that the
 * forms often have nearly or exactly the same size, and the memory of the texts ends with the last one.
 */
@Verifies("FMT-278")
final class PackedColumnEncoderPropertyTest {

  /** In the order of the numbers that the encoder has for them. */
  private static final List<String> FORMS =
      List.of("plain", "numbers", "numbers in a dictionary", "letters", "letters in a dictionary");

  /** A writer has one for all columns. */
  private final PackedColumnEncoder encoder = new PackedColumnEncoder();

  /** The different texts of a column in a memory without a byte behind them. */
  private record Texts(MemorySegment memory, long[] at, int[] length, int[] order, List<byte[]> different) {

    static Texts of(final List<byte[]> values) {
      final Map<String, byte[]> different = new LinkedHashMap<>();
      values.forEach(value -> different.putIfAbsent(new String(value, StandardCharsets.ISO_8859_1), value));
      final List<byte[]> texts = List.copyOf(different.values());
      final ByteArrayOutputStream memory = new ByteArrayOutputStream();
      final long[] at = new long[texts.size()];
      final int[] length = new int[at.length];
      final int[] order = new int[at.length];
      for (int text = 0; text < at.length; text++) {
        at[text] = memory.size();
        length[text] = texts.get(text).length;
        order[text] = text;
        memory.writeBytes(texts.get(text));
      }
      return new Texts(MemorySegment.ofArray(memory.toByteArray()), at, length, order, texts);
    }
  }

  private static List<byte[]> numbers(final Random random, final int different) {
    final long base = switch (random.nextInt(4)) {
      case 0 -> Long.MIN_VALUE + random.nextInt(2);
      case 1 -> random.nextInt(200) - 100;
      default -> random.nextLong() >> random.nextInt(64);
    };
    final long step = switch (random.nextInt(6)) {
      case 0 -> (1L << 26) - 1 + random.nextInt(2);
      case 1 -> 1L << 61 + random.nextInt(3);
      case 2 -> 1 + random.nextInt(1 << 25);
      default -> 1 + random.nextInt(12);
    };
    final int range = 1 << random.nextInt(8);
    final List<byte[]> texts = new ArrayList<>();
    for (int text = 0; text < different; text++) {
      texts.add(Long.toString(base + step * random.nextInt(range)).getBytes(StandardCharsets.US_ASCII));
    }
    return texts;
  }

  /** Decimals as they are stored: tag, length, digits, and the scale with its sign. */
  private static List<byte[]> decimals(final Random random, final int different) {
    final long base = random.nextLong() >> random.nextInt(64);
    final int bits = 1 + random.nextInt(random.nextBoolean()
        ? 63
        : 12);
    final int scale = random.nextInt(4);
    final int scales = 1 + random.nextInt(random.nextBoolean()
        ? 3
        : 60);
    final List<byte[]> values = new ArrayList<>();
    for (int value = 0; value < different; value++) {
      final byte[] digits = BigInteger.valueOf(base + (random.nextLong() >>> 64 - bits)).toByteArray();
      final byte[] bytes = new byte[digits.length + 3];
      bytes[0] = 5;
      bytes[1] = (byte) digits.length;
      System.arraycopy(digits, 0, bytes, 2, digits.length);
      bytes[bytes.length - 1] = (byte) (scale + random.nextInt(scales) << 1);
      values.add(bytes);
    }
    return values;
  }

  private static List<byte[]> letters(final Random random, final int different) {
    final int length = random.nextInt(8) == 0
        ? 126 + random.nextInt(4)
        : 7 + random.nextInt(34);
    final byte[] alphabet = new byte[1 + random.nextInt(random.nextBoolean()
        ? 5
        : 20)];
    final int span = 1 + random.nextInt(128);
    final int lowest = random.nextInt(129 - span);
    for (int i = 0; i < alphabet.length; i++) {
      alphabet[i] = (byte) (random.nextInt(4) == 0
          ? random.nextInt(2) * 127
          : lowest + random.nextInt(span));
    }
    final byte[] common = new byte[length];
    random.nextBytes(common);
    final int front = random.nextInt(length);
    final int middle = front + random.nextInt(length - front);
    final int back = middle + random.nextInt(length - middle + 1);
    final List<byte[]> texts = new ArrayList<>();
    for (int text = 0; text < different; text++) {
      final byte[] bytes = common.clone();
      for (int i = front; i < length; i++) {
        if (i < middle || i >= back) {
          bytes[i] = alphabet[random.nextInt(alphabet.length)];
        }
      }
      texts.add(bytes);
    }
    return texts;
  }

  private static List<byte[]> column(final Random random, final boolean decimals) {
    final int different = 1 + random.nextInt(random.nextBoolean()
        ? 6
        : 60);
    final List<byte[]> texts = decimals
        ? decimals(random, different)
        : random.nextBoolean()
            ? numbers(random, different)
            : letters(random, different);
    final int values = different + (random.nextBoolean()
        ? 0
        : random.nextInt(3 * different));
    while (texts.size() < values) {
      texts.add(texts.get(random.nextInt(different)));
    }
    return texts;
  }

  private void requireChoice(final boolean decimals, final List<byte[]> values, final Set<String> forms) {
    final Texts texts = Texts.of(values);
    final int found = texts.different.size();
    final long all = values.stream().mapToLong(value -> value.length).sum();
    final long kept = texts.memory.byteSize();
    final int longest = values.stream().mapToInt(value -> value.length).max().orElseThrow();
    final long plain = RowColumnEncoder.keepsTextsInRows(values.size(), found, all, kept)
        ? RowColumnEncoder.ownBits(values.size(), all, longest)
        : RowColumnEncoder.dictionaryBits(values.size(), found, kept);
    final PackedColumnModel.Choice expected = PackedColumnModel.choose(decimals, values);
    final long bits =
        encoder.choose(decimals, texts.memory, texts.at, texts.length, texts.order, 0, found, values.size(), plain);
    assertEquals(expected.bits(), bits);
    final int form = Math.max(PackedColumnEncoder.NONE, FORMS.indexOf(expected.form()));
    assertEquals(FORMS.get(form), FORMS.get(encoder.form));
    forms.add(FORMS.get(form) + (form != PackedColumnEncoder.NONE && bits >= plain - Byte.SIZE
        ? ", hardly less"
        : ""));
    if (form >= PackedColumnEncoder.LETTERS) {
      requireLetters(texts);
    }
  }

  /** What is written for each different text gives the text, whatever the memory had before. */
  private void requireLetters(final Texts texts) {
    final RowBytes out = new RowBytes(0);
    out.reserve(4_096);
    Arrays.fill(out.bytes, (byte) -1);
    encoder.writeLetters(texts.memory, texts.at, texts.order, 0, texts.at.length, out);
    final MemorySegment page = MemorySegment.ofArray(out.bytes);
    final int length = texts.length[0];
    final int bitsOfText = (length - (out.bytes[1] & 0xFF) - (out.bytes[3] & 0xFF)) * encoder.width;
    final long lane = out.size - RowPageLayout.laneBytes(texts.at.length, bitsOfText);
    final byte[] target = new byte[length + Long.BYTES];
    for (int text = 0; text < texts.at.length; text++) {
      assertEquals(length,
          PackedLetters.write(page, 0, (lane << 3) + (long) text * bitsOfText, encoder.width, target, 0));
      assertArrayEquals(texts.different.get(text), Arrays.copyOf(target, length));
    }
    final int unused = 7 & -(texts.at.length * bitsOfText);
    assertEquals(0, (out.bytes[out.size - 1] & 0xFF) >>> 8 - unused, "bits behind the last letter");
  }

  @Property(tries = 3_000)
  void theFormIsThatOfTheTable(@ForAll final long seed) {
    requireChoice(false, column(new Random(seed), false), new TreeSet<>());
  }

  /** A number and a scale that need more than 64 bits together leave the column as it is. */
  @Property(tries = 3_000)
  void theFormOfDecimalsIsThatOfTheTable(@ForAll final long seed) {
    requireChoice(true, column(new Random(seed), true), new TreeSet<>());
  }

  /** The property says nothing about equal sizes unless there are some. */
  @Test
  void eachFormIsTakenIfItIsHardlyLess() {
    final Set<String> forms = new TreeSet<>();
    for (int seed = 0; seed < 60_000; seed++) {
      requireChoice(false, column(new Random(seed), false), forms);
    }
    assertTrue(forms.containsAll(FORMS), forms::toString);
    for (final String form : FORMS.subList(1, FORMS.size())) {
      assertTrue(forms.contains(form + ", hardly less"), forms::toString);
    }
  }
}
