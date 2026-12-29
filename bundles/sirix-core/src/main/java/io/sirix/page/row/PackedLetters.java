/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Texts of one length whose letters are packed into bits (FMT-262, <em>letters in bits</em>): what the page says once
 * for all of them, the head, and for each text the codes of its letters.
 *
 * <p>
 * Eight letters are taken with one read of the page and a few operations on one word, on every processor. A text is
 * written with whole words from the back to the front, so that a word may reach into what is written after it, and no
 * letter is written by itself.
 */
final class PackedLetters {

  static final int LEAST_LENGTH = Long.BYTES;
  static final int MOST_LENGTH = 128;
  /** The second constant part has at least so many bytes, so a word of letters may reach into it. */
  static final int LEAST_MIDDLE = Long.BYTES;
  static final int MOST_WIDTH = 6;
  static final int MOST_STEPS = 4;
  static final int LARGEST_LETTER = 127;
  /** The bytes of a head without its steps and constant parts. */
  static final int HEAD_BYTES = 6;
  static final int STEP_BYTES = 2;

  // Where the fields of a head are in its first word.
  static final int FRONT_SHIFT = 8;
  static final int BETWEEN_SHIFT = 16;
  static final int MIDDLE_SHIFT = 24;
  static final int FIRST_SHIFT = 32;
  static final int STEPS_SHIFT = 40;
  private static final int STEP_SHIFT = 48;
  private static final int BYTE_MASK = 0xFF;

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  static final long BYTES = 0x0101_0101_0101_0101L;
  static final long HIGH = 0x8080_8080_8080_8080L;

  private PackedLetters() {}

  /** The length of every text, from the first word of the head. */
  static int length(final long head) {
    return (int) head & BYTE_MASK;
  }

  static int front(final long head) {
    return (int) (head >>> FRONT_SHIFT) & BYTE_MASK;
  }

  static int between(final long head) {
    return (int) (head >>> BETWEEN_SHIFT) & BYTE_MASK;
  }

  static int middle(final long head) {
    return (int) (head >>> MIDDLE_SHIFT) & BYTE_MASK;
  }

  static int first(final long head) {
    return (int) (head >>> FIRST_SHIFT) & BYTE_MASK;
  }

  static int steps(final long head) {
    return (int) (head >>> STEPS_SHIFT) & BYTE_MASK;
  }

  /** The code from which on a step counts, for the first step of a word of steps. */
  static int stepCode(final long steps) {
    return (int) steps & BYTE_MASK;
  }

  /** By how much the letters of these codes are larger. */
  static int stepSize(final long steps) {
    return (int) (steps >>> Byte.SIZE) & BYTE_MASK;
  }

  /** Spread eight codes over the bytes of a word. */
  private static long spread(final long packed, final int width) {
    final int four = width << 2;
    final int two = width << 1;
    final long halves = (1L << four) - 1;
    final long quarters = 0x0000_0001_0000_0001L * ((1L << two) - 1);
    final long eighths = 0x0001_0001_0001_0001L * ((1L << width) - 1);
    long codes = packed & halves | (packed >>> four & halves) << 32;
    codes = codes & quarters | (codes >>> two & quarters) << 16;
    return codes & eighths | (codes >>> width & eighths) << 8;
  }

  /** Put eight codes, each in its byte, one behind the other. */
  static long gather(final long spread, final int width) {
    final int one = Byte.SIZE - width;
    long codes = spread & 0x00FF_00FF_00FF_00FFL | (spread & 0xFF00_FF00_FF00_FF00L) >>> one;
    codes = codes & 0x0000_FFFF_0000_FFFFL | (codes & 0xFFFF_0000_FFFF_0000L) >>> 2 * one;
    return codes & 0xFFFF_FFFFL | codes >>> 32 << 4 * width;
  }

  /** Those of eight codes from {@code from} on get {@code size} more. A code is below 64 and a letter below 128. */
  private static long step(final long codes, final long from, final long size) {
    // The high bit of a byte is set exactly from this code on.
    return ((codes + BYTES * (0x80 - from) & HIGH) >>> 7) * size;
  }

  private static long letters(final MemorySegment page, final long bit, final int width, final long first,
      final long steps, final long moreSteps) {
    final long codes = spread(page.get(LE.LONG, bit >>> 3) >>> (bit & 7), width);
    // A step that is not there has size 0.
    long letters = codes + first + step(codes, stepCode(steps), stepSize(steps));
    for (long rest = moreSteps; rest != 0; rest >>>= Short.SIZE) {
      letters += step(codes, stepCode(rest), stepSize(rest));
    }
    return letters;
  }

  /** The steps behind the first one, or 0. */
  private static long moreSteps(final MemorySegment page, final long at, final int steps) {
    return steps <= 1
        ? 0
        : page.get(LE.LONG, at + Long.BYTES) & -1L >>> Long.SIZE - (steps - 1) * Short.SIZE;
  }

  /**
   * Write a text.
   *
   * @param page has the head and the letters, and eight readable bytes behind them
   * @param headAt where the head is
   * @param bit the first bit of the letters of the text
   * @param width the bits of a letter
   * @param text gets the text from {@code from} on; it has room for it
   * @return the length of the text
   */
  static int write(final MemorySegment page, final long headAt, final long bit, final int width, final byte[] text,
      final int from) {
    final long head = page.get(LE.LONG, headAt);
    final int length = length(head);
    final int front = front(head);
    final int between = between(head);
    final int middle = middle(head);
    final int steps = steps(head);
    final long first = BYTES * first(head);
    final long step = steps == 0
        ? 0
        : head >>> STEP_SHIFT;
    final long more = moreSteps(page, headAt, steps);
    final int last = from + length - Long.BYTES;
    final int eight = width << 3;
    int out = from + front + between + middle;
    long in = bit + (long) between * width;
    for (; out <= last; out += Long.BYTES, in += eight) {
      LONG.set(text, out, letters(page, in, width, first, step, more));
    }
    final int left = from + length - out;
    if (left > 0) {
      final int missing = Long.BYTES - left;
      // Letters in front of these are read again if the text has them; what stands there is written later otherwise.
      LONG.set(text, last, length - front - middle - between >= Long.BYTES
          ? letters(page, in - (long) missing * width, width, first, step, more)
          : letters(page, in, width, first, step, more) << (missing << 3));
    }
    final long constants = headAt + HEAD_BYTES + (long) steps * STEP_BYTES;
    if (middle != 0) {
      in = bit;
      for (int at = 0; at < between; at += Long.BYTES, in += eight) {
        LONG.set(text, from + front + at, letters(page, in, width, first, step, more));
      }
      copy(page, constants + front, text, from + front + between, middle);
    }
    if (front >= Long.BYTES) {
      copy(page, constants, text, from, front);
    } else if (front != 0) {
      final long own = -1L >>> Long.SIZE - (front << 3);
      LONG.set(text, from, (long) LONG.get(text, from) & ~own | page.get(LE.LONG, constants) & own);
    }
    return length;
  }

  /** Copy eight bytes or more. */
  private static void copy(final MemorySegment page, final long from, final byte[] text, final int to,
      final int length) {
    final int last = length - Long.BYTES;
    for (int at = 0; at < last; at += Long.BYTES) {
      LONG.set(text, to + at, page.get(LE.LONG, from + at));
    }
    LONG.set(text, to + last, page.get(LE.LONG, from + last));
  }
}
