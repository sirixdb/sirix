/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.utils;

import io.sirix.exception.UnstorableTextException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;

/**
 * The encoding of every text and name the store keeps: exact, or refused (TXN-921). UTF-8 has no
 * form for half a surrogate pair, and {@code String.getBytes} silently writes {@code ?} instead.
 */
public final class Utf8 {

  private static final VarHandle WORDS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private static final long QUESTION_MARKS = 0x3F3F_3F3F_3F3F_3F3FL;

  private static final long ONES = 0x0101_0101_0101_0101L;

  private static final long HIGH_BITS = 0x8080_8080_8080_8080L;

  private static final long LOW_BITS = 0x7F7F_7F7F_7F7F_7F7FL;

  private static final int MAX_BYTES_PER_CHAR = 3;

  /** What the JDK's decoder writes for bytes that are not UTF-8. */
  private static final char REPLACEMENT = '\uFFFD';

  private Utf8() {
    throw new AssertionError("no instances");
  }

  /**
   * The UTF-8 form of {@code text}.
   *
   * <p>
   * HFT: the JDK's encoder does the work, and only what it wrote is looked at, eight bytes at a time.
   * A replaced half leaves a {@code ?} that the text does not have, so output without {@code ?} is
   * exact.
   *
   * @throws UnstorableTextException if {@code text} holds half a surrogate pair; the message names
   *         its index
   */
  public static byte[] encode(final String text) {
    final byte[] encoded = text.getBytes(StandardCharsets.UTF_8);
    if (hasQuestionMark(encoded) && questionMarks(encoded) != questionMarks(text)) {
      throw halfPair(text.toCharArray(), 0, text.length());
    }
    return encoded;
  }

  /**
   * Refuses what {@link #encode(String)} refuses, for a text that is encoded only after the first
   * change.
   *
   * @throws UnstorableTextException if {@code text} holds half a surrogate pair; the message names
   *         its index
   */
  public static void check(final String text) {
    if (!isExact(text)) {
      throw halfPair(text.toCharArray(), 0, text.length());
    }
  }

  /** Whether UTF-8 can say {@code text}, which is any text without half a surrogate pair. */
  public static boolean isExact(final String text) {
    final int length = text.length();
    int index = 0;
    while (index < length) {
      final char c = text.charAt(index++);
      if (Character.isSurrogate(c)
          && (Character.isLowSurrogate(c) || index == length || !Character.isLowSurrogate(text.charAt(index++)))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Writes the UTF-8 form of {@code length} chars, which takes up to {@link #maxLength(int)} bytes.
   *
   * @return the end of the written bytes
   * @throws UnstorableTextException if the chars hold half a surrogate pair; the message names its
   *         index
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
   * A form for any text: UTF-8, and for half a surrogate pair the three bytes of its number, which no
   * UTF-8 has. A search for such a text therefore finds nothing instead of the texts with a
   * {@code ?}.
   */
  // Sonar S127: the loop moves its own position by what it consumed. A second variable would add a
  // store to every step.
  @SuppressWarnings("java:S127")
  public static byte[] encodeAny(final String text) {
    final byte[] encoded = text.getBytes(StandardCharsets.UTF_8);
    if (!hasQuestionMark(encoded) || questionMarks(encoded) == questionMarks(text)) {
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

  /**
   * Reads UTF-8 and nothing else. {@code new InputStreamReader(stream)} would put U+FFFD in the place
   * of bytes that are not UTF-8, and a document other than the given one would be stored; this reader
   * throws a {@link CharacterCodingException}.
   */
  public static Reader reader(final InputStream stream) {
    return new InputStreamReader(stream, StandardCharsets.UTF_8.newDecoder());
  }

  /**
   * The text of {@code encoded}, which has to be UTF-8.
   *
   * @throws CharacterCodingException if it is not; {@code new String} would put U+FFFD in the place
   *         of such bytes
   */
  public static String decode(final byte[] encoded) throws CharacterCodingException {
    return decode(encoded, 0, encoded.length);
  }

  /**
   * The text of {@code length} bytes from {@code from} on, which have to be UTF-8.
   *
   * <p>
   * HFT: the JDK's decoder does the work. It puts U+FFFD in the place of what is not UTF-8, so only a
   * text with that character, which may also stand in the bytes, is read a second time.
   *
   * @throws CharacterCodingException if they are not
   */
  public static String decode(final byte[] encoded, final int from, final int length) throws CharacterCodingException {
    final String text = new String(encoded, from, length, StandardCharsets.UTF_8);
    return text.indexOf(REPLACEMENT) < 0
        ? text
        : StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(encoded, from, length)).toString();
  }

  /** The most bytes {@code chars} chars can take; a pair takes four bytes for its two chars. */
  public static int maxLength(final int chars) {
    return Math.multiplyExact(chars, MAX_BYTES_PER_CHAR);
  }

  /** Whether one of the bytes is a question mark. */
  static boolean hasQuestionMark(final byte[] encoded) {
    final int length = encoded.length;
    if (length / Long.BYTES == 0) {
      for (int at = 0; at < length; at++) {
        if (encoded[at] == '?') {
          return true;
        }
      }
      return false;
    }
    // HFT: one plain word a round, which the compiler turns into vectors: 2,400 bytes take some 550
    // instructions. Four words a round by hand take 2,400, and the vector API allocates until the top
    // tier has reached every caller.
    long found = 0;
    // The words up to the last one, which ends with the bytes and may overlap the one before.
    final int end = length - 1 & -Long.BYTES;
    for (int at = 0; at < end; at += Long.BYTES) {
      found |= zeroBytes((long) WORDS.get(encoded, at) ^ QUESTION_MARKS);
    }
    found |= zeroBytes((long) WORDS.get(encoded, length - Long.BYTES) ^ QUESTION_MARKS);
    return (found & HIGH_BITS) != 0;
  }

  /**
   * The high bit of a byte is set where {@code word} has a zero byte; without a zero byte none is
   * set.
   */
  private static long zeroBytes(final long word) {
    return word - ONES & ~word;
  }

  private static int questionMarks(final byte[] encoded) {
    final int length = encoded.length;
    int count = 0;
    final int words = length >>> 3;
    int at = 0;
    for (int word = 0; word < words; word++) {
      final long bytes = (long) WORDS.get(encoded, at) ^ QUESTION_MARKS;
      // The high bit of a byte is set exactly where the byte is zero, with no carry between bytes.
      count += Long.bitCount(~((bytes & LOW_BITS) + LOW_BITS | bytes | LOW_BITS));
      at += Long.BYTES;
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

  /** The refusal of a text that holds half a surrogate pair. */
  private static UnstorableTextException halfPair(final char[] chars, final int from, final int length) {
    int index = 0;
    while (true) {
      final int codePoint = Character.codePointAt(chars, from + index, from + length);
      if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
        return new UnstorableTextException(
            "The text holds half a surrogate pair, U+" + Integer.toHexString(codePoint).toUpperCase(Locale.ROOT)
                + " at index " + index + ", and cannot be stored.");
      }
      index += Character.charCount(codePoint);
    }
  }
}
