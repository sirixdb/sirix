/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Random;

/** Names, texts and numbers of a history. */
final class Values {

  private static final String[] NAMES = {"a", "b", "c", "d", "e", "id", "s", "n", "Aa", "BB", "AaAa", "BBBB", "AaBB",
      "BBAa", "name", "value", "x-y", "k.l", "ключ", "名前", "n".repeat(300), "n".repeat(299) + "m"};
  private static final String[] TEXTS = {"", " ", "0", "00", "-0", "007", "1.0", "1.10", "1e5", "NaN", "true", "null",
      "9223372036854775807", "9223372036854775808", "2024-01-01", "2024-02-30", "2024-01-01T00:00:00Z",
      "2024-01-01T00:00:00.000Z", "2024-01-01T00:00:00.123456789Z", "9999-12-31", "é", "é", "😀", "a\tb",
      "\"\\/", "x", "y", "z", "a", "b"};
  private static final long[] EDGES = {0, 1, -1, 127, 128, -128, -129, 32_767, 32_768, 2_147_483_647L, 2_147_483_648L,
      -2_147_483_648L, -2_147_483_649L, 9_007_199_254_740_993L, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1};
  private static final int[] LENGTHS = {1, 7, 8, 63, 64, 65, 127, 128, 235, 237, 255, 256, 257, 900, 1_023, 1_024,
      1_025, 2_048, 4_096, 8_191, 16_384, 40_000, 65_535, 65_536, 70_000};

  /** Words that a symbol table can shorten. */
  private static final String[] WORDS = {"customer", "order", "shipment", "delivered", "warehouse", "https://www.",
      ".example/", "invoice", "the", "of", "and", "number", "street", "reference-", "pending", "\u00fe", "0000"};
  private static final boolean SENTENCES = Boolean.getBoolean("loss.sentences");

  /** How many names without a meaning there are; one of 12 names is one of them, or three of four when set. */
  private static final int MORE_NAMES = Integer.getInteger("loss.names", 200);
  private static final boolean MANY_NAMES = MORE_NAMES != 200;

  private Values() {}

  static String name(final Random random, final boolean xml) {
    if (MANY_NAMES
        ? random.nextInt(4) > 0
        : random.nextInt(12) == 0) {
      return "v" + random.nextInt(MORE_NAMES);
    }
    final String name = NAMES[random.nextInt(random.nextInt(3) == 0
        ? NAMES.length
        : 8)];
    return xml && name.equals("名前")
        ? "nm"
        : name;
  }

  static String text(final Random random, final boolean big) {
    if (SENTENCES && random.nextInt(3) > 0) {
      final StringBuilder text = new StringBuilder();
      for (int i = 0, n = 2 + random.nextInt(12); i < n; i++) {
        text.append(WORDS[random.nextInt(WORDS.length)]).append(random.nextInt(9) == 0
            ? "é "
            : " ");
      }
      return text.append(random.nextInt(1_000)).toString();
    }
    final int kind = random.nextInt(20);
    if (kind < 7) {
      return TEXTS[random.nextInt(TEXTS.length)];
    }
    if (kind < 16) {
      return "w" + Integer.toString(random.nextInt(kind < 12
          ? 50
          : 1 << 30), 36);
    }
    if (kind < 19 && !big) {
      return sized(random, random.nextInt(200));
    }
    if (big) {
      return sized(random, random.nextInt(4) == 0
          ? random.nextInt(600_000)
          : LENGTHS[random.nextInt(LENGTHS.length)]);
    }
    return sized(random, LENGTHS[random.nextInt(random.nextInt(20) == 0
        ? LENGTHS.length
        : 16)]);
  }

  static String sized(final Random random, final int length) {
    final StringBuilder text = new StringBuilder(length + 1);
    final boolean repeating = random.nextBoolean();
    while (text.length() < length) {
      if (repeating) {
        text.append("abcdefgh".charAt(text.length() & 7));
      } else if (random.nextInt(60) == 0) {
        text.append(random.nextBoolean()
            ? "€"
            : "😀");
      } else {
        text.append((char) ('!' + random.nextInt(90)));
      }
    }
    return text.toString();
  }

  /** Text that an XML import keeps: no space at an end and not empty. */
  static String xmlText(final Random random, final boolean big) {
    final String text = text(random, big).strip();
    return text.isEmpty()
        ? "t" + random.nextInt(9)
        : text;
  }

  static Number number(final Random random) {
    return switch (random.nextInt(12)) {
      case 0 -> narrow(EDGES[random.nextInt(EDGES.length)]);
      case 1 -> narrow(random.nextLong());
      case 2 -> new BigDecimal(random.nextInt(2_000) - 1_000 + "." + (1 + random.nextInt(9)));
      case 3 -> random.nextInt(1_000) + 0.5;
      case 4 -> random.nextInt(3) == 0
          ? new BigInteger("123456789012345678901234567890").add(BigInteger.valueOf(random.nextInt(9)))
          : new BigDecimal("0.1234567890123456789012345");
      case 5, 6 -> random.nextInt();
      default -> random.nextInt(60);
    };
  }

  static Number narrow(final long value) {
    return value == (int) value
        ? (Number) (int) value
        : (Number) value;
  }
}
