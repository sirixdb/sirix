/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Overflow page envelope bounds at their limits (FMT-216), read through the page persister.
 *
 * <p>
 * Images follow the specification's own fixtures: kind {@code 09}, version {@code 00}, flags, the
 * decoded length as i32 LE and, for a compressed payload, the stored length as i32 LE, the codec ID
 * and the codec frame. Zero-run opcodes {@code 80..fe} produce opcode minus {@code 80} plus two
 * zero bytes, so {@code fe} is the longest short run, 128 bytes.
 */
final class PageKindOverflowFrameBoundsTest {

  private static final ResourceConfiguration CONFIG =
      new ResourceConfiguration.Builder("overflow-frame-bounds").build();

  private static OverflowPage read(final String hex) throws Exception {
    return (OverflowPage) new PagePersister().deserializePage(CONFIG,
        new ByteArrayBytesIn(HexFormat.of().parseHex(hex)), SerializationType.DATA);
  }

  /**
   * Two longest short zero runs produce 256 bytes from two token bytes, so a frame that declares 256
   * bytes behind them declares exactly what its body can produce and must decode.
   */
  @Test
  void aFrameDeclaringExactlyWhatItsTokensProduceIsAccepted() throws Exception {
    final OverflowPage page = read("090003" + "00010000" + "05000000" + "00" + "ff8002fefe");
    assertArrayEquals(new byte[256], page.getDataBytes());
  }

  /** Seven longest short zero runs: a run-codec body longer than six bytes that decodes in full. */
  @Test
  void aRunCodecBodyOfSevenTokensDecodesWhatItDeclares() throws Exception {
    final OverflowPage page = read("090003" + "80030000" + "0a000000" + "00" + "ff8007" + "fe".repeat(7));
    assertArrayEquals(new byte[896], page.getDataBytes());
  }

  @Test
  void aFrameDeclaringMoreThanItsTokensCanProduceIsRefusedBeforeDecoding() {
    // Sirix LZ77: one token byte can produce at most 255 bytes, and the frame declares 300.
    assertThrows(IllegalStateException.class,
        () -> read("090003" + "2c010000" + "04000000" + "03" + "fdac0210"));
  }

  @Test
  void tokenValidationRefusesEveryMalformedCodecOnBothOverflowRoutes() {
    for (final int flags : new int[] {1, 3}) {
      for (final String body : new String[] {
          "00ff40", "00ff403f", "00ff40002a", "00ff40ff01", "00ff40ff8000", "00ff40ff8080808080",
          "00ff40ff8080808008", "00ff40bf", "00ff40be00", "00ff40ff", "00ff40ff41",
          "02fe40", "02fe403f", "02fe40fd01", "02fe40fe402a00", "02fe40c000", "02fe40c0",
          "02fe40fe4000", "02fe40fe40", "02fe40fe012a", "02fe40fd", "02fe40ff", "02fe40bf",
          "02fe40fe412a", "02fe40fd8080808008",
          "03fd40", "03fd40f0", "03fd40f0ff", "03fd40f032", "03fd40702a", "03fd40102a",
          "03fd40102a0000", "03fd40102a0200", "03fd401f2a0100", "03fd401f2a0100ff",
          "03fd401f2a01002d", "03fd40102a0100"}) {
        final int stored = body.length() / 2 - 1;
        final String image = "0900" + String.format("%02x", flags) + "40000000"
            + String.format("%02x000000", stored) + body;
        assertThrows(IllegalStateException.class, () -> read(image), image);
      }
    }
  }

  @Test
  void specifiedTokenFormsRemainReadableOnBothOverflowRoutes() throws Exception {
    for (final String flags : new String[] {"01", "03"}) {
      for (final String[] fixture : new String[][] {
          {"00ff40be", "00"}, {"00ff40ff40", "00"}, {"02fe40be", "00"}, {"02fe40fd40", "00"},
          {"02fe40fe402a", "2a"}, {"02fe40fc2a012a2a", "2a"},
          {"03fd401f2a01002c", "2a"}, {"03fd401f2a01002c00", "2a"},
          {"03fd40f031" + "2a".repeat(64), "2a"},
          {"03fd40102a0100f02c" + "2a".repeat(59), "2a"}}) {
        final int stored = fixture[0].length() / 2 - 1;
        final OverflowPage page = read("0900" + flags + "40000000"
            + String.format("%02x000000", stored) + fixture[0]);
        assertArrayEquals(HexFormat.of().parseHex(fixture[1].repeat(64)), page.getDataBytes());
        assertEquals(flags.equals("03"), page.isProjectionPayload());
      }
      for (final String body : new String[] {"0200000000ff00", "0200000002fe00", "0300000003fd0000"}) {
        assertArrayEquals(new byte[0], read("0900" + flags + "00000000" + body).getDataBytes());
      }
    }
  }

  @Test
  void aFrameWhoseMarkerDoesNotMatchItsCodecIsRefused() {
    // Codec 0 (zero-run, marker ff) carrying the Byte-run marker fe.
    assertThrows(IllegalStateException.class, () -> read("090003" + "40000000" + "03000000" + "00" + "fe40be"));
  }

  /**
   * At exactly five bytes of saving the compressed and raw images are the same size (twelve envelope
   * bytes plus the frame against seven plus the payload), and the raw form is kept. The payload is
   * 189 distinct nonzero bytes and eleven zeros: by FMT-216's opcode tables a zero-run or Byte-run
   * frame is the marker, a two-byte size, two literal opcodes, the 189 literals and one short zero
   * run, 195 bytes, and no four-byte sequence repeats for LZ77 to match.
   */
  @Test
  void aPayloadSavingExactlyTheFramingIsStoredRaw() throws Exception {
    final byte[] payload = new byte[200];
    for (int i = 0; i < 189; i++) {
      payload[i] = (byte) (i + 1);
    }
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut()) {
      PageKind.OVERFLOWPAGE.serializePage(CONFIG, out, new OverflowPage(payload), SerializationType.DATA);
      final byte[] wire = out.toByteArray();
      assertEquals(7 + payload.length, wire.length, "raw envelope plus payload");
      assertEquals(0, wire[2], "no flag: the payload is stored raw");
    }
  }

  /**
   * Compressed framing costs five more envelope bytes than the raw form (stored length and codec ID),
   * so a payload no codec shrinks by more than that is stored raw: the image is the raw fixture's
   * layout, seven envelope bytes and the payload, with no flag set.
   */
  @Test
  void aPayloadNoCodecShrinksByMoreThanItsFramingIsStoredRaw() throws Exception {
    final byte[] payload = new byte[100];
    new Random(0x0F1L).nextBytes(payload);
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut()) {
      PageKind.OVERFLOWPAGE.serializePage(CONFIG, out, new OverflowPage(payload), SerializationType.DATA);
      final byte[] wire = out.toByteArray();
      assertEquals(7 + payload.length, wire.length, "raw envelope plus payload");
      assertEquals(0, wire[2], "no flag: the payload is stored raw");
      assertArrayEquals(payload, ((OverflowPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(wire),
          SerializationType.DATA)).getDataBytes());
    }
  }
}
