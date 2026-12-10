/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * FMT-216 frame bounds of the Sirix LZ77 codec's checked decode, on both of its decoders.
 *
 * <p>
 * Oracles come from the specification text: a token's upper nibble is the literal length and its
 * lower nibble the match length minus four; a nibble of 15 extends by successive bytes summed until
 * a byte below 255; a u16 LE distance precedes the match extension; the frame size is a stop-bit
 * u32 (FMT-211: terminates within five bytes); decoding MUST produce exactly the declared size and
 * malformed tokens MUST be rejected. {@link SirixLZ77Codec#decodeChecked} documents its dispatch: a
 * frame with {@link SirixLZ77Codec#NATIVE_INPUT_TAIL_SLACK} input and
 * {@link SirixLZ77Codec#NATIVE_OUTPUT_TAIL_SLACK} output slack decodes natively when the guarded
 * native decoder is available, any other frame on the Java single pass, with identical refusals.
 * Every frame is therefore decoded once with and once without that slack.
 */
final class SirixLZ77CodecFrameBoundsTest {

  private static final byte M = SirixLZ77Codec.FRAME_MARKER;
  private static final int SPARE_OUTPUT = 256;

  /** FMT-216 acceptance fixture body: fd 40 1f 2a 01 00 2c -> 64 copies of 2a. */
  private static final byte[] FIXTURE = bytes(M, 0x40, 0x1F, 0x2A, 0x01, 0x00, 0x2C);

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

  /**
   * Decodes {@code frame} from an array with or without the documented input slack behind it, into a
   * segment of {@code outputBytes} (always more than the frame declares) at {@code outputOff}.
   */
  private static byte[] decode(final byte[] frame, final boolean slack, final int outputBytes, final int outputOff) {
    final byte[] input = Arrays.copyOf(frame, frame.length + (slack
        ? SirixLZ77Codec.NATIVE_INPUT_TAIL_SLACK
        : 0));
    final byte[] out = new byte[outputBytes];
    final int produced = SirixLZ77Codec.decodeChecked(input, 0, frame.length, MemorySegment.ofArray(out), outputOff);
    return Arrays.copyOfRange(out, outputOff, outputOff + produced);
  }

  @Test
  void theSpecificationsFixtureEndsItsMatchExactlyAtTheDeclaredSize() {
    for (final boolean slack : new boolean[] {true, false}) {
      assertArrayEquals(filled(64, 0x2A), decode(FIXTURE, slack, 64 + SPARE_OUTPUT, 0), "slack=" + slack);
    }
  }

  @Test
  void aMatchOneBytePastTheDeclaredSizeIsRefused() {
    final byte[] frame = bytes(M, 0x3F, 0x1F, 0x2A, 0x01, 0x00, 0x2C);
    for (final boolean slack : new boolean[] {true, false}) {
      assertThrows(IllegalStateException.class, () -> decode(frame, slack, 64 + SPARE_OUTPUT, 0), "slack=" + slack);
    }
  }

  @Test
  void anEmptyFrameAtTheEndOfItsArrayIsRefusedAsCorrupt() {
    final MemorySegment out = MemorySegment.ofArray(new byte[64]);
    assertThrows(IllegalStateException.class, () -> SirixLZ77Codec.decodeChecked(new byte[0], 0, 0, out, 0L));
    final byte[] frame = FIXTURE.clone();
    assertThrows(IllegalStateException.class, () -> SirixLZ77Codec.decodeChecked(frame, frame.length, 0, out, 0L));
  }

  @Test
  void theDeclaredSizeIsCheckedAgainstTheOutputRemainingBehindTheOffset() {
    // One literal, then a match of 15 + 12 + 4 = 31 bytes: 32 bytes.
    final byte[] fits = bytes(M, 0x20, 0x1F, 0x2A, 0x01, 0x00, 0x0C);
    // The same with a 32-byte match: 33 bytes.
    final byte[] tooLarge = bytes(M, 0x21, 0x1F, 0x2A, 0x01, 0x00, 0x0D);
    for (final boolean slack : new boolean[] {true, false}) {
      assertArrayEquals(filled(32, 0x2A), decode(fits, slack, 64, 32), "slack=" + slack);
      assertThrows(IllegalStateException.class, () -> decode(tooLarge, slack, 64, 32), "slack=" + slack);
    }
  }

  @Test
  void aFrameSizeUsingAllFiveStopBitBytesIsAccepted() {
    final byte[] frame = bytes(M, 0xC0, 0x80, 0x80, 0x80, 0x00, 0x1F, 0x2A, 0x01, 0x00, 0x2C);
    for (final boolean slack : new boolean[] {true, false}) {
      assertArrayEquals(filled(64, 0x2A), decode(frame, slack, 64 + SPARE_OUTPUT, 0), "slack=" + slack);
    }
  }

  @Test
  void aFrameWithTheDocumentedSlackDecodesNativelyAndOneByteLessOnTheJavaPass() {
    // Independent of the decoder: the guarded native decoder is available exactly when this platform's
    // library is bundled (NativeCodecLibrary's resource layout) and it is not disabled by property.
    final String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    final String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
    final String platform = os.contains("linux") && (arch.equals("amd64") || arch.equals("x86_64"))
        ? "linux-x86_64"
        : os.contains("linux") && arch.equals("aarch64")
            ? "linux-aarch64"
            : "none";
    final boolean bundled = SirixLZ77Codec.class.getResource("/native/" + platform + "/libsirix_lz77.so") != null;
    final boolean expected = bundled && !Boolean.getBoolean("sirix.lz77Codec.native.disable");
    assertEquals(expected, SirixLZ77NativeDecoder.isGuardedAvailable(), "guarded native decoder availability");
    assumeTrue(expected, "no guarded native decoder on this platform");
    assumeTrue(Boolean.getBoolean("sirix.lz77Codec.diag.counters"), "dispatch counters disabled");
    final int exactOutput = 64 + SirixLZ77Codec.NATIVE_OUTPUT_TAIL_SLACK;
    assertDispatch(FIXTURE.length + SirixLZ77Codec.NATIVE_INPUT_TAIL_SLACK, exactOutput, 1L, 0L);
    assertDispatch(FIXTURE.length + SirixLZ77Codec.NATIVE_INPUT_TAIL_SLACK - 1, exactOutput, 0L, 1L);
    assertDispatch(FIXTURE.length + SirixLZ77Codec.NATIVE_INPUT_TAIL_SLACK, exactOutput - 1, 0L, 1L);
  }

  private static void assertDispatch(final int inputBytes, final int outputBytes, final long natives,
      final long javas) {
    final byte[] input = Arrays.copyOf(FIXTURE, inputBytes);
    final byte[] out = new byte[outputBytes];
    final long nativeBefore = SirixLZ77Codec.getNativeCallCount();
    final long javaBefore = SirixLZ77Codec.getJavaCallCount();
    assertEquals(64, SirixLZ77Codec.decodeChecked(input, 0, FIXTURE.length, MemorySegment.ofArray(out), 0L));
    assertArrayEquals(filled(64, 0x2A), Arrays.copyOf(out, 64));
    final String where = "input=" + inputBytes + " output=" + outputBytes;
    assertEquals(natives, SirixLZ77Codec.getNativeCallCount() - nativeBefore, "native decodes, " + where);
    assertEquals(javas, SirixLZ77Codec.getJavaCallCount() - javaBefore, "Java decodes, " + where);
  }

  /**
   * A match-length extension whose sum wraps a 32-bit length back to the 63 bytes still needed must
   * be refused, not decoded: 15 + 255 x 16,843,009 + 45 = 2^32 + 59, plus the minimum match of four.
   * Generated rather than stored: it is sixteen mebibytes.
   */
  @Test
  void aMatchLengthExtensionWrappingThirtyTwoBitsIsRefusedByBothDecoders() {
    final int fills = 16_843_009;
    assertEquals((1L << 32) + 59, 15L + 255L * fills + 45, "the extension must wrap to 59");
    final byte[] frame = new byte[6 + fills + 1];
    System.arraycopy(bytes(M, 0x40, 0x1F, 0x2A, 0x01, 0x00), 0, frame, 0, 6);
    Arrays.fill(frame, 6, 6 + fills, (byte) 0xFF);
    frame[6 + fills] = 0x2D;
    for (final boolean slack : new boolean[] {true, false}) {
      assertThrows(IllegalStateException.class, () -> decode(frame, slack, 64 + SPARE_OUTPUT, 0), "slack=" + slack);
    }
  }
}
