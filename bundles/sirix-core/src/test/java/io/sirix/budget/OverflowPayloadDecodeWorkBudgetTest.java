/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.page.SirixLZ77Codec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A valid compressed overflow payload within the reader's decode landing is walked once: its
 * bounded decode is its FMT-216 verification, and no token scan precedes it. A payload beyond the
 * landing is scanned before anything is reserved for it, which is the positive control.
 *
 * <p>
 * The landing holds 65,472 bytes: 64 KiB less the 64 bytes the native decoder stores past its
 * output. Measured over 16 reads of each image, on the ordinary and the projection route: 0 scans
 * at 64, 16,320 and 65,472 bytes for a zero run, a repeated-byte run and an LZ77 match, and for the
 * writer's own output between 1 KiB and 60 KiB; 16 scans at 65,473 bytes.
 *
 * <p>
 * Scanning ahead of every decode again fails each within-landing case with 16 scans. That was the
 * shipped shape until the 2026-12-02 native gate: the scan walked the stored tokens of every
 * payload a cold query read (101 of them for SH1 Q1) and cost the short cold reads 2 to 11 %.
 */
@Isolated
final class OverflowPayloadDecodeWorkBudgetTest {
  private static final ResourceConfiguration CONFIG = new ResourceConfiguration.Builder("overflow-decode-work").build();
  private static final WorkCounter SCANS = EngineWorkCounters.OVERFLOW_TOKEN_SCANS;
  private static final WorkCapture CAPTURE = WorkCapture.of(SCANS);
  private static final int LANDING = (1 << 16) - SirixLZ77Codec.NATIVE_OUTPUT_TAIL_SLACK;
  private static final int READS = 16;

  @ParameterizedTest
  @ValueSource(ints = {64, 16_320, 65_472})
  void aPayloadWithinTheLandingIsVerifiedByItsDecodeAlone(final int size) throws Exception {
    final byte[] zeros = new byte[size];
    final byte[] repeated = new byte[size];
    Arrays.fill(repeated, (byte) 0x2a);
    for (final int flags : new int[] {1, 3}) {
      assertReads(image(flags, size, 0, zeroRun(size)), zeros, 0);
      assertReads(image(flags, size, 2, byteRun(size)), repeated, 0);
      assertReads(image(flags, size, 3, lz77Match(size)), repeated, 0);
    }
  }

  @Test
  void aPayloadBeyondTheLandingIsScannedBeforeItsDecode() throws Exception {
    final int size = LANDING + 1;
    final byte[] zeros = new byte[size];
    final byte[] repeated = new byte[size];
    Arrays.fill(repeated, (byte) 0x2a);
    for (final int flags : new int[] {1, 3}) {
      assertReads(image(flags, size, 0, zeroRun(size)), zeros, READS);
      assertReads(image(flags, size, 2, byteRun(size)), repeated, READS);
      assertReads(image(flags, size, 3, lz77Match(size)), repeated, READS);
    }
  }

  /**
   * What the page writer itself emits for a compressible payload, whichever codec it elects: sixteen
   * distinct byte values in runs of pseudo-random length, the shape of a low-cardinality column.
   */
  @ParameterizedTest
  @ValueSource(ints = {1_024, 16_320, 60_000})
  void theWritersOwnCompressedPayloadIsVerifiedByItsDecodeAlone(final int size) throws Exception {
    final byte[] payload = new byte[size];
    final Random random = new Random(0x0F216L + size);
    for (int i = 0; i < size;) {
      final byte value = (byte) (1 + random.nextInt(16));
      for (int run = 1 + random.nextInt(24); run > 0 && i < size; run--) {
        payload[i++] = value;
      }
    }
    for (final boolean projection : new boolean[] {false, true}) {
      try (MemorySegmentBytesOut out = new MemorySegmentBytesOut()) {
        PageKind.OVERFLOWPAGE.serializePage(CONFIG, out, projection
            ? OverflowPage.forProjectionPayload(payload)
            : new OverflowPage(payload), SerializationType.DATA);
        final byte[] wire = out.toByteArray();
        assertEquals(1, wire[2] & 1, "the fixture has to exercise a compressed payload");
        assertReads(wire, payload, 0);
      }
    }
  }

  private static void assertReads(final byte[] image, final byte[] expected, final long scans) throws Exception {
    final PagePersister persister = new PagePersister();
    final ByteArrayBytesIn input = new ByteArrayBytesIn(image);
    final WorkReport work = CAPTURE.run(() -> {
      for (int read = 0; read < READS; read++) {
        input.position(0);
        final OverflowPage page = (OverflowPage) persister.deserializePage(CONFIG, input, SerializationType.DATA);
        assertArrayEquals(expected, page.getDataBytes());
      }
    });
    work.assertExactly(SCANS, scans, scans == 0
        ? "a payload within the decode landing has its tokens walked twice: scanned, then decoded"
        : "a payload beyond the decode landing is decoded without its tokens being verified first");
  }

  /** One long zero run: opcode {@code ff} and the stop-bit count. */
  private static byte[] zeroRun(final int size) {
    final byte[] count = stopBits(size);
    final byte[] tokens = new byte[1 + count.length];
    tokens[0] = (byte) 0xff;
    System.arraycopy(count, 0, tokens, 1, count.length);
    return tokens;
  }

  /** One long repeat run: opcode {@code fe}, the stop-bit count and the repeated byte. */
  private static byte[] byteRun(final int size) {
    final byte[] count = stopBits(size);
    final byte[] tokens = new byte[2 + count.length];
    tokens[0] = (byte) 0xfe;
    System.arraycopy(count, 0, tokens, 1, count.length);
    tokens[1 + count.length] = 0x2a;
    return tokens;
  }

  /**
   * One literal byte, then a match of the rest at distance one: both nibbles carry what FMT-216 gives
   * them, and the match length is nibble 15 plus the four-byte minimum plus its extension.
   */
  private static byte[] lz77Match(final int size) {
    final int extension = size - 1 - 19;
    return HexFormat.of().parseHex("1f2a0100" + "ff".repeat(extension / 255) + String.format("%02x", extension % 255));
  }

  /** FMT-216's stop-bit u32: seven payload bits per byte, low group first. */
  private static byte[] stopBits(final int value) {
    final byte[] encoded = new byte[5];
    int remaining = value;
    int length = 0;
    do {
      final int part = remaining & 0x7f;
      remaining >>>= 7;
      encoded[length++] = (byte) (remaining == 0
          ? part
          : part | 0x80);
    } while (remaining != 0);
    return Arrays.copyOf(encoded, length);
  }

  /** A kind-9 image with a compressed payload: envelope, codec marker, stop-bit size, tokens. */
  private static byte[] image(final int flags, final int size, final int codec, final byte[] tokens) {
    final byte marker = (byte) (codec == 0
        ? 0xff
        : codec == 2
            ? 0xfe
            : 0xfd);
    final byte[] count = stopBits(size);
    final int stored = 1 + count.length + tokens.length;
    return ByteBuffer.allocate(12 + stored)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put((byte) 9)
                     .put((byte) 0)
                     .put((byte) flags)
                     .putInt(size)
                     .putInt(stored)
                     .put((byte) codec)
                     .put(marker)
                     .put(count)
                     .put(tokens)
                     .array();
  }
}
