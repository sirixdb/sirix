/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.utils;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.exception.SirixUsageException;
import io.sirix.spec.Verifies;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

/**
 * Every text has the UTF-8 form the JDK's decoder reads back as the same text, or is refused at the
 * right index.
 */
final class Utf8PropertyTest {

  /**
   * Few chars of each kind, so that marks, halves and pairs meet at every place of a word and of its
   * neighbours.
   */
  @Provide
  Arbitrary<String> texts() {
    final Arbitrary<String> parts = Arbitraries.frequencyOf(
        Tuple.of(12, Arbitraries.of("a", "?", ">", "@", "\u0000", "\u007F")), Tuple.of(4, Arbitraries.of("\u00BF",
            "\u07FF", "\u0800", "\uFFFF", "\u3F3F", "\uD83D\uDE00", "\uD800\uDC00", "\uDBFF\uDFFF")),
        Tuple.of(1, Arbitraries.of("\uD800", "\uDBFF", "\uDC00", "\uDFFF")));
    return parts.list().ofMaxSize(70).map(list -> String.join("", list));
  }

  /** The index of the first half pair, found char by char. */
  private static int half(final String text) {
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (Character.isHighSurrogate(c) && i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1))) {
        i++;
      } else if (Character.isSurrogate(c)) {
        return i;
      }
    }
    return -1;
  }

  @Property(tries = 5_000)
  @Verifies("TXN-921")
  void aTextIsEncodedExactlyOrRefused(@ForAll("texts") final String text) {
    final int half = half(text);
    final char[] chars = ("xy" + text + "z").toCharArray();
    final byte[] target = new byte[3 + Utf8.maxLength(text.length())];
    assertEquals(half < 0, Utf8.isExact(text));
    if (half < 0) {
      final byte[] encoded = Utf8.encode(text);
      assertEquals(text, new String(encoded, StandardCharsets.UTF_8));
      assertArrayEquals(encoded, Utf8.encodeAny(text));
      final int end = Utf8.encode(chars, 2, text.length(), target, 3);
      assertArrayEquals(encoded, Arrays.copyOfRange(target, 3, end));
      assertDoesNotThrow(() -> Utf8.check(text));
    } else {
      final String position =
          "U+" + Integer.toHexString(text.charAt(half)).toUpperCase(Locale.ROOT) + " at index " + half + ",";
      assertTrue(assertThrows(SirixUsageException.class, () -> Utf8.encode(text)).getMessage().contains(position));
      assertTrue(assertThrows(SirixUsageException.class, () -> Utf8.check(text)).getMessage().contains(position));
      assertTrue(
          assertThrows(SirixUsageException.class, () -> Utf8.encode(chars, 2, text.length(), target, 3)).getMessage()
                                                                                                        .contains(
                                                                                                            position));
    }
  }

  /** Two texts have one form only when they are the same text. */
  @Property(tries = 5_000)
  @Verifies("TXN-921")
  void aFormForAnyTextIsItsOwn(@ForAll("texts") final String text) {
    final byte[] form = Utf8.encodeAny(text);
    assertEquals(half(text) < 0, new String(form, StandardCharsets.UTF_8).equals(text));
    for (final char half : new char[] {'\uD800', '\uDBFF', '\uDC00', '\uDFFF'}) {
      final String other = text.replace(half, '?');
      assertEquals(other.equals(text), Arrays.equals(form, Utf8.encodeAny(other)));
    }
  }

  /** The form of a half is the three bytes of its number: 2,048 forms, and none of them is UTF-8. */
  @Example
  @Verifies("TXN-921")
  void everyHalfHasTheFormOfItsNumber() {
    for (int half = Character.MIN_SURROGATE; half <= Character.MAX_SURROGATE; half++) {
      final byte[] form = Utf8.encodeAny("a" + (char) half + "\u00E9?");
      assertEquals(
          "61" + Integer.toHexString(0xE08080 | (half & 0xF000) << 4 | (half & 0xFC0) << 2 | half & 0x3F) + "c3a93f",
          HexFormat.of().formatHex(form));
      assertThrows(CharacterCodingException.class, () -> Utf8.decode(form));
    }
  }

  @Example
  @Verifies("TXN-921")
  void everyCharIsEncodedAsTheJdkDoesAndReadsBack() throws CharacterCodingException {
    final byte[] target = new byte[Utf8.maxLength(1)];
    for (int c = 0; c <= Character.MAX_VALUE; c++) {
      if (!Character.isSurrogate((char) c)) {
        final String text = String.valueOf((char) c);
        final byte[] expected = text.getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(expected, Arrays.copyOf(target, Utf8.encode(new char[] {(char) c}, 0, 1, target, 0)));
        assertEquals(text, Utf8.decode(expected));
      }
    }
  }

  /** The search answers for each length and each place, and takes no neighbour of the mark for it. */
  @Example
  @Verifies("TXN-921")
  void aQuestionMarkIsFoundWhereOneIsAndNowhereElse() {
    for (int length = 0; length <= 40; length++) {
      for (final byte filler : new byte[] {'a', '>', '@', 0, (byte) 0x7F, (byte) 0xBF, (byte) 0xC0, (byte) 0xFF}) {
        final byte[] bytes = new byte[length];
        Arrays.fill(bytes, filler);
        assertFalse(Utf8.hasQuestionMark(bytes));
        for (int at = 0; at < length; at++) {
          bytes[at] = '?';
          assertTrue(Utf8.hasQuestionMark(bytes));
          bytes[at] = filler;
        }
      }
    }
  }

  /** A half at every index of texts around the length of a word, with and without marks beside it. */
  @Example
  @Verifies("TXN-921")
  void everyPlaceIsLookedAt() {
    for (final char filler : new char[] {'a', '?', '\u00E9', '\u65E5'}) {
      for (int length = 1; length <= 40; length++) {
        final char[] chars = new char[length];
        Arrays.fill(chars, filler);
        assertEquals(new String(chars), new String(Utf8.encode(new String(chars)), StandardCharsets.UTF_8));
        for (int at = 0; at < length; at++) {
          chars[at] = '\uDC00';
          final String text = new String(chars);
          assertTrue(
              assertThrows(SirixUsageException.class, () -> Utf8.encode(text)).getMessage()
                                                                              .contains(" at index " + at + ","));
          assertFalse(Utf8.isExact(text));
          chars[at] = filler;
        }
      }
    }
  }
}
