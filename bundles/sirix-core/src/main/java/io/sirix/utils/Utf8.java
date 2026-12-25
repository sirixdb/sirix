/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.utils;

import io.sirix.exception.SirixUsageException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * The encoding of every text and name the store keeps: exact, or refused (TXN-921). UTF-8 has no form for half a
 * surrogate pair, and {@code String.getBytes} silently writes {@code ?} instead.
 */
public final class Utf8 {

  private static final VarHandle WORDS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private static final long QUESTION_MARKS = 0x3F3F_3F3F_3F3F_3F3FL;

  private static final long LOW_BITS = 0x7F7F_7F7F_7F7F_7F7FL;

  private static final int MAX_BYTES_PER_CHAR = 3;

  private Utf8() {
    throw new AssertionError("no instances");
  }

  /**
   * The UTF-8 form of {@code text}.
   *
   * <p>
   * HFT: the JDK's encoder does the work, and only what it wrote is looked at. A replaced half leaves a {@code ?}
   * that the text does not have, so output without {@code ?} is exact, eight bytes at a time.
   *
   * @throws SirixUsageException if {@code text} holds half a surrogate pair; the message names its index
   */
  public static byte[] encode(final String text) {
    final byte[] encoded = text.getBytes(StandardCharsets.UTF_8);
    final int written = questionMarks(encoded);
    if (written != 0 && written != questionMarks(text)) {
      throw halfPair(text.toCharArray(), 0, text.length());
    }
    return encoded;
  }

  /**
   * Refuses what {@link #encode(String)} refuses, for a text that is encoded only after the first change.
   *
   * @throws SirixUsageException if {@code text} holds half a surrogate pair; the message names its index
   */
  public static void check(final String text) {
    final int length = text.length();
    int index = 0;
    while (index < length) {
      final char c = text.charAt(index++);
      if (Character.isSurrogate(c)
          && (Character.isLowSurrogate(c) || index == length || !Character.isLowSurrogate(text.charAt(index++)))) {
        throw halfPair(text.toCharArray(), 0, length);
      }
    }
  }

  /**
   * Writes the UTF-8 form of {@code length} chars, which takes up to {@link #maxLength(int)} bytes.
   *
   * @return the end of the written bytes
   * @throws SirixUsageException if the chars hold half a surrogate pair; the message names its index
   */
  public static int encode(final char[] chars, final int from, final int length, final byte[] target, final int at) {
    final int end = from + length;
    int out = at;
    int in = from;
    while (in < end) {
      final char c = chars[in++];
      if (c < 0x80) {
        target[out++] = (byte) c;
      } else if (c < 0x800) {
        target[out++] = (byte) (0xC0 | c >> 6);
        target[out++] = (byte) (0x80 | c & 0x3F);
      } else if (!Character.isSurrogate(c)) {
        target[out++] = (byte) (0xE0 | c >> 12);
        target[out++] = (byte) (0x80 | c >> 6 & 0x3F);
        target[out++] = (byte) (0x80 | c & 0x3F);
      } else {
        if (Character.isLowSurrogate(c) || in == end || !Character.isLowSurrogate(chars[in])) {
          throw halfPair(chars, from, length);
        }
        final int codePoint = Character.toCodePoint(c, chars[in++]);
        target[out++] = (byte) (0xF0 | codePoint >> 18);
        target[out++] = (byte) (0x80 | codePoint >> 12 & 0x3F);
        target[out++] = (byte) (0x80 | codePoint >> 6 & 0x3F);
        target[out++] = (byte) (0x80 | codePoint & 0x3F);
      }
    }
    return out;
  }

  /**
   * A form for any text: UTF-8, and for half a surrogate pair the three bytes of its number, which no UTF-8 has. A
   * search for such a text therefore finds nothing instead of the texts with a {@code ?}.
   */
  public static byte[] encodeAny(final String text) {
    final byte[] encoded = text.getBytes(StandardCharsets.UTF_8);
    final int written = questionMarks(encoded);
    if (written == 0 || written == questionMarks(text)) {
      return encoded;
    }
    final byte[] target = new byte[maxLength(text.length())];
    int out = 0;
    for (int in = 0; in < text.length();) {
      final int codePoint = text.codePointAt(in);
      in += Character.charCount(codePoint);
      if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
        target[out++] = (byte) (0xE0 | codePoint >> 12);
        target[out++] = (byte) (0x80 | codePoint >> 6 & 0x3F);
        target[out++] = (byte) (0x80 | codePoint & 0x3F);
      } else {
        final char[] chars = Character.toChars(codePoint);
        out = encode(chars, 0, chars.length, target, out);
      }
    }
    return Arrays.copyOf(target, out);
  }

  /** The most bytes {@code chars} chars can take; a pair takes four bytes for its two chars. */
  public static int maxLength(final int chars) {
    return Math.multiplyExact(chars, MAX_BYTES_PER_CHAR);
  }

  private static int questionMarks(final byte[] encoded) {
    final int length = encoded.length;
    int count = 0;
    int at = 0;
    for (; at <= length - Long.BYTES; at += Long.BYTES) {
      final long word = (long) WORDS.get(encoded, at) ^ QUESTION_MARKS;
      // The high bit of a byte is set exactly where the byte is zero, with no carry between bytes.
      count += Long.bitCount(~((word & LOW_BITS) + LOW_BITS | word | LOW_BITS));
    }
    for (; at < length; at++) {
      if (encoded[at] == '?') {
        count++;
      }
    }
    return count;
  }

  private static int questionMarks(final String text) {
    int count = 0;
    for (int at = text.indexOf('?'); at >= 0; at = text.indexOf('?', at + 1)) {
      count++;
    }
    return count;
  }

  private static SirixUsageException halfPair(final char[] chars, final int from, final int length) {
    int index = 0;
    while (index < length) {
      final int codePoint = Character.codePointAt(chars, from + index, from + length);
      if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
        return new SirixUsageException("The text holds half a surrogate pair, U+", Integer.toHexString(codePoint),
            " at index ", Integer.toString(index), ", and cannot be stored.");
      }
      index += Character.charCount(codePoint);
    }
    throw new AssertionError("No half surrogate pair in " + length + " chars");
  }
}
