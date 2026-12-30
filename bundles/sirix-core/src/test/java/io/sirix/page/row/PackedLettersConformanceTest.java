/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-278, letters: a text is made of its parts, and what is read behind the parts in the page, and written behind the
 * text, is less than a word. A page has no more behind its body, and a text has the next one behind it.
 */
@Verifies("FMT-278")
final class PackedLettersConformanceTest {

  private static final int SPARE = Long.BYTES - 1;
  private static final byte UNTOUCHED = (byte) 0xA5;

  /** The parts of a text, and the bytes of a page that has them. */
  private record Packed(byte[] text, byte[] head, byte[] letters, int bit) {
  }

  private static Packed packed(final Random random, final int width, final int steps, final int[] parts) {
    final int codes = 1 << width;
    final int[] codeOfStep = random.ints(1, codes).distinct().limit(Math.min(steps, codes - 1)).sorted().toArray();
    final byte[] head = new byte[6 + 2 * codeOfStep.length + parts[0] + parts[2]];
    final byte[] text = new byte[Arrays.stream(parts).sum()];
    head[0] = (byte) text.length;
    head[1] = (byte) parts[0];
    head[2] = (byte) parts[1];
    head[3] = (byte) parts[2];
    head[4] = (byte) random.nextInt(128 - codes - 8 * codeOfStep.length);
    head[5] = (byte) codeOfStep.length;
    final byte[] letterOfCode = new byte[codes];
    for (int code = 0; code < codes; code++) {
      letterOfCode[code] = (byte) (head[4] + code);
    }
    for (int step = 0; step < codeOfStep.length; step++) {
      final int size = 1 + random.nextInt(8);
      head[6 + 2 * step] = (byte) codeOfStep[step];
      head[7 + 2 * step] = (byte) size;
      for (int code = codeOfStep[step]; code < codes; code++) {
        letterOfCode[code] += (byte) size;
      }
    }
    final int bit = random.nextInt(8);
    final byte[] letters = new byte[(bit + (parts[1] + parts[3]) * width + 7) / 8];
    random.nextBytes(letters);
    int constant = 6 + 2 * codeOfStep.length;
    int letter = 0;
    int at = 0;
    for (int part = 0; part < parts.length; part++) {
      for (int i = 0; i < parts[part]; i++, at++) {
        if (part % 2 == 0) {
          text[at] = (byte) random.nextInt(256);
          head[constant++] = text[at];
        } else {
          int code = 0;
          for (int b = 0; b < width; b++) {
            final int place = bit + letter * width + b;
            code |= (letters[place >>> 3] >>> (place & 7) & 1) << b;
          }
          text[at] = letterOfCode[code];
          letter++;
        }
      }
    }
    return new Packed(text, head, letters, bit);
  }

  private static byte[] page(final byte[] front, final byte[] back) {
    final byte[] page = Arrays.copyOf(front, front.length + back.length + SPARE);
    System.arraycopy(back, 0, page, front.length, back.length);
    Arrays.fill(page, front.length + back.length, page.length, UNTOUCHED);
    return page;
  }

  private static void requireText(final Packed packed, final byte[] page, final int headAt, final int lettersAt,
      final int width) {
    final int from = 3;
    final byte[] target = new byte[from + packed.text.length + SPARE];
    Arrays.fill(target, UNTOUCHED);
    assertEquals(packed.text.length, PackedLetters.write(MemorySegment.ofArray(page), headAt,
        ((long) lettersAt << 3) + packed.bit, width, target, from));
    assertArrayEquals(packed.text, Arrays.copyOfRange(target, from, from + packed.text.length));
    for (int at = 0; at < from; at++) {
      assertEquals(UNTOUCHED, target[at]);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 6})
  void aTextIsMadeOfItsPartsAndNoWordMoreIsTouched(final int width) {
    final Random random = new Random(width);
    final int[] lengths = {0, 1, 7, 8, 9, 16, 24};
    for (final int front : lengths) {
      for (final int between : lengths) {
        for (final int middle : lengths) {
          for (final int rest : lengths) {
            if (front + between + middle + rest < Long.BYTES || between + rest == 0) {
              continue;
            }
            final Packed packed =
                packed(random, width, random.nextInt(5), new int[] {front, between, middle, rest});
            // The page ends behind the letters, and behind the common parts.
            requireText(packed, page(packed.head, packed.letters), 0, packed.head.length, width);
            requireText(packed, page(packed.letters, packed.head), packed.letters.length, 0, width);
          }
        }
      }
    }
  }
}
