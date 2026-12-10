/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-216 frame bounds of the Byte-run codec, checked at the exact limit and one byte past it.
 *
 * <p>
 * Oracles come from the specification text, not from the decoder: the frame starts with its marker
 * and a stop-bit u32 decoded size (FMT-211: seven payload bits per byte, least significant group
 * first, terminating within five bytes); {@code 00..7f} is a literal run of opcode plus one bytes;
 * {@code fd} and {@code fe} carry stop-bit counts; decoding MUST produce exactly the declared size,
 * and malformed or truncated tokens MUST be rejected before payload bytes are exposed. Every output
 * segment here is larger than the declared size, so a decoder that ignored a bound would write
 * inside the segment rather than fail on it.
 */
final class ByteRunCodecFrameBoundsTest {

  private static final byte M = ByteRunCodec.FRAME_MARKER;

  /**
   * Decodes {@code frame[0..frameLength)} from an array that may hold more bytes behind the frame.
   */
  private static byte[] decode(final byte[] array, final int frameLength, final int outputBytes, final int outputOff) {
    final byte[] out = new byte[outputBytes];
    final int produced = ByteRunCodec.decode(array, 0, frameLength, MemorySegment.ofArray(out), outputOff);
    return Arrays.copyOfRange(out, outputOff, outputOff + produced);
  }

  private static byte[] bytes(final int... values) {
    final byte[] b = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      b[i] = (byte) values[i];
    }
    return b;
  }

  private static byte[] filled(final int n, final int value) {
    final byte[] b = new byte[n];
    Arrays.fill(b, (byte) value);
    return b;
  }

  @Test
  void theSpecificationsByteRunFixtureEndsItsLongRunExactlyAtTheDeclaredSize() {
    // FMT-216 acceptance fixture body: fe 40 fe 40 2a -> 64 copies of 2a.
    final byte[] frame = bytes(M, 0x40, 0xFE, 0x40, 0x2A);
    assertArrayEquals(filled(64, 0x2A), decode(frame, frame.length, 128, 0));
  }

  @Test
  void aLongZeroRunEndingExactlyAtTheDeclaredSizeIsAccepted() {
    final byte[] frame = bytes(M, 0x40, 0xFD, 0x40);
    assertArrayEquals(new byte[64], decode(frame, frame.length, 128, 0));
  }

  @Test
  void longRunsOneBytePastTheDeclaredSizeAreRefused() {
    final byte[] zeros = bytes(M, 0x3F, 0xFD, 0x40);
    final byte[] repeats = bytes(M, 0x3F, 0xFE, 0x40, 0x2A);
    assertThrows(IllegalStateException.class, () -> decode(zeros, zeros.length, 128, 0));
    assertThrows(IllegalStateException.class, () -> decode(repeats, repeats.length, 128, 0));
  }

  @Test
  void aLiteralEndingExactlyAtTheFrameEndIsAcceptedAndOneBytePastItIsRefused() {
    // Opcode 03: a literal run of four bytes.
    final byte[] frame = bytes(M, 0x04, 0x03, 0x01, 0x02, 0x03, 0x04);
    assertArrayEquals(bytes(1, 2, 3, 4), decode(frame, frame.length, 64, 0));
    // The fourth literal byte is still in the array, but outside the stored frame.
    assertThrows(IllegalStateException.class, () -> decode(frame, frame.length - 1, 64, 0));
  }

  @Test
  void aLiteralReachingPastTheFrameNeverPlacesTheBytesBehindItInTheOutput() {
    // The decoder is handed six bytes; the seventh, 5a, is stale data behind the stored frame.
    final byte[] array = bytes(M, 0x04, 0x03, 0x01, 0x02, 0x03, 0x5A);
    final byte[] out = new byte[64];
    assertThrows(IllegalStateException.class,
        () -> ByteRunCodec.decode(array, 0, array.length - 1, MemorySegment.ofArray(out), 0L));
    for (int i = 0; i < out.length; i++) {
      assertEquals(0, out[i], "a refused frame exposed byte " + i);
    }
  }

  @Test
  void longRunCountsOfExactlyTwoAreAccepted() {
    // FMT-216 rejects long counts below two, so two is the smallest valid count.
    final byte[] zeros = bytes(M, 0x02, 0xFD, 0x02);
    final byte[] repeats = bytes(M, 0x02, 0xFE, 0x02, 0x2A);
    assertArrayEquals(new byte[2], decode(zeros, zeros.length, 16, 0));
    assertArrayEquals(filled(2, 0x2A), decode(repeats, repeats.length, 16, 0));
    final byte[] belowTwo = bytes(M, 0x01, 0xFD, 0x01);
    assertThrows(IllegalStateException.class, () -> decode(belowTwo, belowTwo.length, 16, 0));
  }

  @Test
  void aLiteralPastTheDeclaredSizeIsRefused() {
    final byte[] frame = bytes(M, 0x03, 0x03, 0x01, 0x02, 0x03, 0x04);
    assertThrows(IllegalStateException.class, () -> decode(frame, frame.length, 64, 0));
  }

  @Test
  void theDeclaredSizeIsCheckedAgainstTheOutputRemainingBehindTheOffset() {
    final byte[] fits = bytes(M, 0x20, 0xFD, 0x20);
    assertArrayEquals(new byte[32], decode(fits, fits.length, 64, 32));
    final byte[] tooLarge = bytes(M, 0x21, 0xFD, 0x21);
    assertThrows(IllegalStateException.class, () -> decode(tooLarge, tooLarge.length, 64, 32));
  }

  @Test
  void stopBitFieldsUsingAllFiveBytesAreAccepted() {
    // 64 in five stop-bit bytes (c0 80 80 80 00), for the frame size and for the run count.
    final byte[] frame = bytes(M, 0xC0, 0x80, 0x80, 0x80, 0x00, 0xFD, 0xC0, 0x80, 0x80, 0x80, 0x00);
    final byte[] decoded = decode(frame, frame.length, 128, 0);
    assertEquals(64, decoded.length);
    assertArrayEquals(new byte[64], decoded);
  }

  @Test
  void aStopBitFieldThatDoesNotTerminateWithinFiveBytesIsRefused() {
    final byte[] frame = bytes(M, 0xC0, 0x80, 0x80, 0x80, 0x80, 0x00, 0xFD, 0x40);
    assertThrows(IllegalStateException.class, () -> decode(frame, frame.length, 128, 0));
  }
}
