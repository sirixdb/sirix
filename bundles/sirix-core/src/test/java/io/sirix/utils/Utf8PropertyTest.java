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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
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
