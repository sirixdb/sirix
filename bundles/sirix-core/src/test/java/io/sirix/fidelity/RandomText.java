package io.sirix.fidelity;

import java.util.SplittableRandom;

/**
 * Any sequence of chars, half surrogate pairs and U+0000 included, of any length around the limits
 * of a page.
 */
final class RandomText {

  /**
   * Pairs and triples with one hash each, names whose hash is the "no name" key or its neighbours,
   * reserved words.
   */
  private static final String[] NAMES = {"", "a", "b", "Aa", "BB", "AaAa", "BBBB", "AaBB", "BBAa", "Ab", "BC", "\u0000",
      "\u0000\u0000", "a\u0000", "a\u0000\u0000\u0000\u0000", "__array__", "__object__", "?", "??", "\uffff", "\u00ff",
      "\ud83d\ude00", "/", "[]", "a/b", "name", " ", "\"", "\\", "\ufeff", "null", "a b"};

  /** Lengths around the longest record, name key, string column value and page. */
  private static final int[] LENGTHS =
      {7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 255, 256, 257, 511, 512, 1_023, 1_024, 1_025, 1_500,
          1_550, 1_600, 2_047, 2_048, 4_071, 4_084, 4_095, 4_096, 4_097, 8_192, 16_384, 32_768, 65_535, 65_536, 70_000};

  private RandomText() {}

  static String name(final SplittableRandom random, final int halfPairs) {
    return random.nextInt(4) == 0
        ? text(random, halfPairs)
        : NAMES[random.nextInt(NAMES.length)];
  }

  /**
   * @param halfPairs one text in this many may hold half surrogate pairs, none for 0
   */
  static String text(final SplittableRandom random, final int halfPairs) {
    final int length = switch (random.nextInt(12)) {
      case 0 -> 0;
      case 1 -> LENGTHS[random.nextInt(LENGTHS.length)];
      case 2 -> random.nextInt(3_000);
      default -> random.nextInt(24);
    };
    final boolean halves = halfPairs > 0 && random.nextInt(halfPairs) == 0;
    final int alphabet = random.nextInt(7);
    final StringBuilder text = new StringBuilder(length);
    while (text.length() < length) {
      switch (alphabet) {
        case 0 -> text.append((char) random.nextInt(0x80));
        case 1 -> text.append((char) random.nextInt(0x100));
        case 2 -> text.append("abcdefgh");
        case 3 -> text.appendCodePoint(random.nextInt(0x10000, 0x110000));
        case 4 -> text.append((char) (' ' + random.nextInt(95)));
        default -> {
          final int c = random.nextInt(0x11000);
          if (c >= 0x10000) {
            text.appendCodePoint(random.nextInt(0x10000, 0x110000));
          } else if (!Character.isSurrogate((char) c)) {
            text.append((char) c);
          }
        }
      }
    }
    if (halves && length > 0) {
      text.setCharAt(random.nextInt(text.length()), (char) (0xD800 + random.nextInt(0x800)));
    }
    return text.toString();
  }

  /**
   * The index of the first char that is half a surrogate pair, or -1. Written apart from the encoder
   * under test.
   */
  static int firstHalfPair(final String text) {
    int i = 0;
    while (i < text.length()) {
      final int codePoint = text.codePointAt(i);
      if (codePoint >= 0xD800 && codePoint <= 0xDFFF) {
        return i;
      }
      i += Character.charCount(codePoint);
    }
    return -1;
  }
}
