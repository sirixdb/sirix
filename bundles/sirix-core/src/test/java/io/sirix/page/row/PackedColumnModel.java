/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.stream.IntStream;

/**
 * What FMT-278 says of the values of one text column, worked out slowly and without product code: which form the
 * column has, and every field of its head.
 */
public final class PackedColumnModel {

  /** A form with its bits, and what its fields are, as text. */
  public record Choice(String form, long bits, String fields) {}

  private record Number(BigInteger unscaled, int scale) {}

  private PackedColumnModel() {}

  /**
   * The form of a column with these values, which are texts, or the tag and bytes of numbers.
   *
   * @param meanOfRow the bytes of all texts and stored numbers of the page, divided by its rows
   */
  public static Choice choose(final boolean decimals, final List<byte[]> values, final long meanOfRow) {
    final Map<String, byte[]> different = new LinkedHashMap<>();
    long all = 0;
    for (final byte[] value : values) {
      different.putIfAbsent(new String(value, StandardCharsets.ISO_8859_1), value);
      all += value.length;
    }
    final long n = values.size();
    final int d = different.size();
    final long kept = different.values().stream().mapToLong(value -> value.length).sum();
    final long placeBits = n * bits((long) d - 1);
    final List<Choice> choices = new ArrayList<>();
    if (d < n) {
      choices.add(new Choice("dictionary", 8 * (5 + kept + bytes((long) d + 1, Math.max(1, bits(kept)))) + placeBits,
          ""));
    }
    choices.add(new Choice("own", 8 * (2 + all) + n * Math.max(1, bits(meanOfRow)), ""));
    final List<Number> numbers = new ArrayList<>();
    for (final byte[] value : different.values()) {
      final Number number = number(decimals, value);
      if (number != null) {
        numbers.add(number);
      }
    }
    if (numbers.size() == d) {
      addNumbers(choices, decimals, numbers, n, placeBits);
    } else if (!decimals && d > 1) {
      addLetters(choices, List.copyOf(different.values()), n, placeBits);
    }
    Choice best = choices.getFirst();
    for (final Choice choice : choices) {
      if (choice.bits < best.bits) {
        best = choice;
      }
    }
    return best;
  }

  private static @Nullable Number number(final boolean decimals, final byte[] value) {
    if (!decimals) {
      final String text = new String(value, StandardCharsets.ISO_8859_1);
      if (!text.matches("-?[0-9]{1,30}")) {
        return null;
      }
      final BigInteger number = new BigInteger(text);
      return number.bitLength() < 64 && number.toString().equals(text)
          ? new Number(number, 0)
          : null;
    }
    // The tag, the number of bytes, the bytes, the scale with its sign in the lowest bit.
    if (value[0] != 5 || value[1] < 1 || value[1] > 8 || value.length != value[1] + 3) {
      return null;
    }
    final byte[] digits = Arrays.copyOfRange(value, 2, 2 + value[1]);
    final BigInteger unscaled = new BigInteger(digits);
    final int scale = value[value.length - 1];
    return Arrays.equals(unscaled.toByteArray(), digits) && scale >= 0 && scale % 2 == 0
        ? new Number(unscaled, scale / 2)
        : null;
  }

  private static void addNumbers(final List<Choice> choices, final boolean decimals, final List<Number> numbers,
      final long n, final long placeBits) {
    final BigInteger base = numbers.stream().map(Number::unscaled).reduce(BigInteger::min).orElseThrow();
    final BigInteger range = numbers.stream().map(Number::unscaled).reduce(BigInteger::max).orElseThrow().subtract(base);
    final int largest = numbers.stream().mapToInt(Number::scale).max().orElseThrow();
    final int scaleBits = bits((long) largest - numbers.stream().mapToInt(Number::scale).min().orElseThrow());
    if (range.bitLength() + scaleBits > 64) {
      return;
    }
    final int size = size(base);
    final long head = size + (decimals
        ? 2
        : 0);
    final int plain = numberWidth(range.bitLength() + scaleBits);
    long bits = 8 * (2 + head) + n * plain;
    int width = plain;
    BigInteger divisor = BigInteger.ONE;
    BigInteger common = BigInteger.ZERO;
    for (final Number number : numbers) {
      common = common.gcd(number.unscaled.subtract(base));
    }
    if (!decimals && range.bitLength() < 64 && common.compareTo(BigInteger.TWO) >= 0 && common.bitLength() <= 26) {
      final int narrow = numberWidth(range.divide(common).bitLength());
      if ((plain - narrow) * n > 40) {
        divisor = common;
        width = narrow;
        bits = 8 * (2 + head + 4) + n * narrow;
      }
    }
    final String scales = " scale " + largest + "/" + scaleBits;
    choices.add(new Choice("numbers", bits, "width " + width + " base " + base + scales + " divisor " + divisor));
    if (numbers.size() < n) {
      choices.add(new Choice("numbers in a dictionary",
          8 * (4 + head + bytes(numbers.size(), plain)) + placeBits, "width " + plain + " base " + base + scales
              + " divisor 1"));
    }
  }

  private static int numberWidth(final int bits) {
    return bits > 56
        ? 64
        : bits;
  }

  private static void addLetters(final List<Choice> choices, final List<byte[]> texts, final long n,
      final long placeBits) {
    final int length = texts.getFirst().length;
    if (length < 8 || length > 128 || texts.stream().anyMatch(text -> text.length != length)) {
      return;
    }
    final boolean[] same = new boolean[length];
    for (int i = 0; i < length; i++) {
      final int place = i;
      same[i] = texts.stream().allMatch(text -> text[place] == texts.getFirst()[place]);
    }
    int front = 0;
    while (same[front]) {
      front++;
    }
    int middle = 0;
    int middleAt = length;
    for (int from = front; from < length; from++) {
      int to = from;
      while (to < length && same[to]) {
        to++;
      }
      if (to - from >= 8 && to - from > middle) {
        middle = to - from;
        middleAt = from;
      }
    }
    final TreeSet<Integer> letters = new TreeSet<>();
    for (final byte[] text : texts) {
      for (int i = front; i < length; i++) {
        if (i < middleAt || i >= middleAt + middle) {
          letters.add(text[i] & 0xFF);
        }
      }
    }
    if (letters.last() > 127 || letters.size() > 64) {
      return;
    }
    final int width = Math.max(1, bits((long) letters.size() - 1));
    int left = (1 << width) - letters.size();
    while (left > 0) {
      final List<Integer> sorted = List.copyOf(letters);
      final int most = left;
      final int gap = IntStream.range(1, sorted.size()).map(i -> sorted.get(i) - sorted.get(i - 1) - 1)
                               .filter(size -> size > 0 && size <= most).min().orElse(0);
      if (gap == 0) {
        break;
      }
      final int behind = IntStream.range(1, sorted.size()).filter(i -> sorted.get(i) - sorted.get(i - 1) - 1 == gap)
                                  .map(i -> sorted.get(i - 1)).findFirst().orElseThrow();
      IntStream.rangeClosed(behind + 1, behind + gap).forEach(letters::add);
      left -= gap;
    }
    while (left > 0 && letters.last() < 127) {
      letters.add(letters.last() + 1);
      left--;
    }
    while (left > 0 && letters.first() > 0) {
      letters.add(letters.first() - 1);
      left--;
    }
    if (left > 0) {
      return;
    }
    final StringBuilder steps = new StringBuilder();
    final List<Integer> sorted = List.copyOf(letters);
    int count = 0;
    for (int i = 1; i < sorted.size(); i++) {
      final int size = sorted.get(i) - sorted.get(i - 1) - 1;
      if (size > 0) {
        steps.append(' ').append(i).append('+').append(size);
        count++;
      }
    }
    if (count > 4) {
      return;
    }
    final int lettersOfText = length - front - middle;
    final long head = 6 + 2L * count + front + middle;
    final int between = middle == 0
        ? 0
        : middleAt - front;
    final String fields = "width " + width + " length " + length + " front " + front + " between " + between + " middle "
        + middle + " first " + sorted.getFirst() + " steps" + steps;
    choices.add(new Choice("letters", 8 * (2 + head + bytes(n, (long) lettersOfText * width)), fields));
    if (texts.size() < n) {
      choices.add(new Choice("letters in a dictionary",
          8 * (4 + head + bytes(texts.size(), (long) lettersOfText * width)) + placeBits, fields));
    }
  }

  private static long bytes(final long count, final long width) {
    return (count * width + 7) / 8;
  }

  private static int bits(final long largest) {
    return BigInteger.valueOf(largest).bitLength();
  }

  private static int size(final BigInteger number) {
    int size = 1;
    while (number.bitLength() > 8 * size - 1) {
      size *= 2;
    }
    return size;
  }
}
