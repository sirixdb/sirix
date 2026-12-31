/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The front of an encoded body, decoded without the rest (QRY-208): the same bytes the whole
 * decoder gives, and a refusal instead of an exception for bytes that are cut off or damaged.
 */
final class SirixLZ77PrefixDecodeTest {

  /** What every byte of an output that must not be touched holds. */
  private static final byte UNTOUCHED = 0x5A;

  /** Bodies between plain noise and one repeated byte, with matches of all lengths and distances. */
  @Provide
  Arbitrary<byte[]> bodies() {
    return Combinators.combine(Arbitraries.of(0, 1, 5, 13, 14, 300, 4_000, 70_000), Arbitraries.of(1, 2, 7, 40, 3_000),
        Arbitraries.longs()).as((length, run, seed) -> {
          final Random random = new Random(seed);
          final byte[] body = new byte[length];
          int at = 0;
          while (at < length) {
            final int part = Math.min(length - at, 1 + random.nextInt(run));
            if (at > 0 && random.nextBoolean()) {
              final int from = random.nextInt(at);
              for (int i = 0; i < part; i++) {
                body[at + i] = body[from + i];
              }
            } else {
              for (int i = 0; i < part; i++) {
                body[at + i] = (byte) random.nextInt(256);
              }
            }
            at += part;
          }
          return body;
        });
  }

  private static byte[] encoded(final byte[] body) {
    final byte[] out = new byte[SirixLZ77Codec.maxEncodedSize(body.length)];
    return Arrays.copyOf(out, SirixLZ77Codec.encode(MemorySegment.ofArray(body), 0, body.length, out, 0));
  }

  private static byte[] untouched(final int length) {
    final byte[] bytes = new byte[length];
    Arrays.fill(bytes, UNTOUCHED);
    return bytes;
  }

  @Property(tries = 400)
  @Verifies("QRY-208")
  @Label("the front of a frame decodes to the front of the body, and nothing behind it is written")
  void theFrontOfTheBodyComesBack(@ForAll("bodies") final byte[] body, @ForAll final Random random) {
    final byte[] frame = encoded(body);
    final int wanted = random.nextInt(body.length + 1);
    final byte[] output = untouched(body.length + 3);

    assertTrue(SirixLZ77Codec.decodePrefix(frame, frame.length, output, wanted));

    final byte[] expected = untouched(body.length + 3);
    System.arraycopy(body, 0, expected, 0, wanted);
    assertArrayEquals(expected, output);
  }

  @Property(tries = 400)
  @Verifies("QRY-208")
  @Label("a frame that is cut off gives the right bytes or none")
  void aFrameThatIsCutOffIsRefusedOrRight(@ForAll("bodies") final byte[] body, @ForAll final Random random) {
    final byte[] frame = encoded(body);
    final int kept = random.nextInt(frame.length + 1);
    final int wanted = random.nextInt(body.length + 1);
    final byte[] output = new byte[body.length];

    if (SirixLZ77Codec.decodePrefix(Arrays.copyOf(frame, kept), kept, output, wanted)) {
      assertArrayEquals(Arrays.copyOf(body, wanted), Arrays.copyOf(output, wanted));
    }
  }

  @Property(tries = 1_000)
  @Verifies("QRY-208")
  @Label("a damaged frame never raises an exception and writes only what was asked for")
  void aDamagedFrameRaisesNothing(@ForAll("bodies") final byte[] body, @ForAll final Random random) {
    final byte[] frame = encoded(body);
    for (int damage = 0; damage <= random.nextInt(4); damage++) {
      frame[random.nextInt(frame.length)] = (byte) random.nextInt(256);
    }
    final int wanted = random.nextInt(body.length + 1);
    final byte[] output = untouched(body.length + 3);

    SirixLZ77Codec.decodePrefix(frame, frame.length, output, wanted);

    for (int i = wanted; i < output.length; i++) {
      assertTrue(output[i] == UNTOUCHED, "byte " + i + " behind the " + wanted + " wanted ones was written");
    }
  }

  private static boolean decodes(final int wanted, final int... frame) {
    final byte[] bytes = new byte[frame.length];
    for (int i = 0; i < frame.length; i++) {
      bytes[i] = (byte) frame[i];
    }
    return SirixLZ77Codec.decodePrefix(bytes, bytes.length, new byte[16], wanted);
  }

  @Test
  @Verifies("QRY-208")
  void whatIsNoFrameIsRefused() {
    assertTrue(decodes(2, 0xFD, 5, 0x50, 1, 2, 3, 4, 5), "control: five literals");
    assertFalse(decodes(2, 0xFC, 5, 0x50, 1, 2, 3, 4, 5), "another marker");
    assertFalse(decodes(6, 0xFD, 5, 0x50, 1, 2, 3, 4, 5), "a body shorter than what is wanted");
    assertFalse(decodes(0, 0xFD), "no length");
    assertTrue(decodes(0, 0xFD, 0), "control: the frame of an empty body");
    assertTrue(decodes(1, 0xFD, 0x80, 0x80, 0x80, 0x80, 0x01, 0x10, 9),
        "control: a body of 256 MiB, of which one byte");
    assertFalse(decodes(0, 0xFD, 0x80), "a length that is cut off");
    assertFalse(decodes(1, 0xFD, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 0x10, 1), "a length of more than 32 bits");
    assertFalse(decodes(1, 0xFD, 5), "no token");
    assertFalse(decodes(16, 0xFD, 40, 0xF0), "a literal length that is cut off");
    assertFalse(decodes(9, 0xFD, 9, 0x10, 1, 1), "a distance that is cut off");
    assertFalse(decodes(9, 0xFD, 9, 0x10, 1, 0, 0), "a match at no distance");
    assertFalse(decodes(9, 0xFD, 9, 0x10, 1, 2, 0), "a match from before the first byte");
    assertTrue(decodes(5, 0xFD, 9, 0x10, 1, 1, 0), "control: the same match from the first byte");
    assertFalse(decodes(16, 0xFD, 40, 0x1F, 1, 1, 0), "a match length that is cut off");
  }

  @Test
  void lengthsOutsideTheArraysAreAProgrammingError() {
    assertThrows(IndexOutOfBoundsException.class, () -> SirixLZ77Codec.decodePrefix(new byte[4], 5, new byte[4], 1));
    assertThrows(IndexOutOfBoundsException.class, () -> SirixLZ77Codec.decodePrefix(new byte[4], 4, new byte[4], 5));
  }
}
