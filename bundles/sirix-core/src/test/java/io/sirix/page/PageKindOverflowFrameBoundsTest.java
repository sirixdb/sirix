/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Overflow page envelope bounds at their limits (FMT-216), read through the page persister.
 *
 * <p>
 * Images follow the specification's own fixtures: kind {@code 09}, version {@code 00}, flags, the
 * decoded length as i32 LE and, for a compressed payload, the stored length as i32 LE, the codec ID
 * and the codec frame. Zero-run opcodes {@code 80..fe} produce opcode minus {@code 80} plus two
 * zero bytes, so {@code fe} is the longest short run, 128 bytes.
 *
 * <p>
 * FMT-216 lets a reader verify a token stream in more than one way and requires the same accepted
 * and rejected forms in each. This reader has two: a payload within its fixed decode landing is
 * verified by the bounded decode, a larger one is scanned before any reservation. Every fixture
 * below is therefore read both ways.
 */
final class PageKindOverflowFrameBoundsTest {

  private static final ResourceConfiguration CONFIG =
      new ResourceConfiguration.Builder("overflow-frame-bounds").build();

  /** The specification's zero-run accept-fixture: 64 zero bytes behind one short run. */
  private static final byte[] VALID = HexFormat.of().parseHex("090003400000000300000000ff40be");

  /** The page reader as production calls it: the reader picks the route from the declared length. */
  private static OverflowPage readThroughThePersister(final byte[] image) throws Exception {
    return (OverflowPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image),
        SerializationType.DATA);
  }

  /**
   * The same image with its token stream scanned before anything is decoded, whatever it declares.
   */
  private static OverflowPage readScanningFirst(final byte[] image) {
    final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
    assertEquals(PageKind.OVERFLOWPAGE.getID(), source.readByte());
    return (OverflowPage) PageKind.deserializeOverflowPage(source, -1);
  }

  /** Read an image both ways; the two routes must publish the same payload and payload mode. */
  private static OverflowPage read(final String hex) throws Exception {
    final byte[] image = HexFormat.of().parseHex(hex);
    final OverflowPage page = readThroughThePersister(image);
    final OverflowPage scanned = readScanningFirst(image);
    assertArrayEquals(page.getDataBytes(), scanned.getDataBytes(), hex);
    assertEquals(page.isProjectionPayload(), scanned.isProjectionPayload(), hex);
    return page;
  }

  /**
   * Both routes must refuse the image, and a refusal must leave the reader usable: the next valid
   * payload on the same thread decodes, so no route keeps its scratch borrowed after refusing.
   */
  private static void assertRefused(final String hex) throws Exception {
    final byte[] image = HexFormat.of().parseHex(hex);
    assertThrows(IllegalStateException.class, () -> readThroughThePersister(image), hex);
    assertArrayEquals(new byte[64], readThroughThePersister(VALID).getDataBytes(), hex);
    assertThrows(IllegalStateException.class, () -> readScanningFirst(image), hex);
    assertArrayEquals(new byte[64], readScanningFirst(VALID).getDataBytes(), hex);
  }

  /** An LZ77 nibble extension of the given total: bytes of 255 until a byte below it, included. */
  private static String extension(final int total) {
    return "ff".repeat(total / 255) + String.format("%02x", total % 255);
  }

  /**
   * FMT-216's stop-bit u32, the bit order of FMT-211: seven payload bits per byte, low group first.
   */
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

  /**
   * A kind-9 image with a compressed payload: the envelope of FMT-216, then the codec frame as its
   * marker, its stop-bit decoded size and the supplied token bytes.
   */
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

  /** The least bytes four refusals of the same image allocate, past the first scratch growth. */
  private static long leastRefusalAllocation(final ThreadMXBean bean, final byte[] wire) {
    final ByteArrayBytesIn input = new ByteArrayBytesIn(wire);
    final PagePersister persister = new PagePersister();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int pass = 0; pass < 4; pass++) {
      input.position(0);
      final long before = bean.getThreadAllocatedBytes(thread);
      assertThrows(IllegalStateException.class, () -> persister.deserializePage(CONFIG, input, SerializationType.DATA));
      least = Math.min(least, bean.getThreadAllocatedBytes(thread) - before);
    }
    return least;
  }

  private static ThreadMXBean allocationBean() {
    assumeTrue(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    bean.setThreadAllocatedMemoryEnabled(true);
    return bean;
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
  void aFrameDeclaringMoreThanItsTokensCanProduceIsRefusedBeforeDecoding() throws Exception {
    // Sirix LZ77: one token byte can produce at most 255 bytes, and the frame declares 300.
    assertRefused("090003" + "2c010000" + "04000000" + "03" + "fdac0210");
  }

  @Test
  void tokenValidationRefusesEveryMalformedCodecOnBothOverflowRoutes() throws Exception {
    for (final int flags : new int[] {1, 3}) {
      for (final String body : new String[] {"00ff40", "00ff403f", "00ff40002a", "00ff40ff01", "00ff40ff8000",
          "00ff40ff8080808080", "00ff40ff8080808008", "00ff40bf", "00ff40be00", "00ff40ff", "00ff40ff41", "02fe40",
          "02fe403f", "02fe40fd01", "02fe40fe402a00", "02fe40c000", "02fe40c0", "02fe40fe4000", "02fe40fe40",
          "02fe40fe012a", "02fe40fd", "02fe40ff", "02fe40bf", "02fe40fe412a", "02fe40fd8080808008", "03fd40",
          "03fd40f0", "03fd40f0ff", "03fd40f032", "03fd40702a", "03fd40102a", "03fd40102a0000", "03fd40102a0200",
          "03fd401f2a0100", "03fd401f2a0100ff", "03fd401f2a01002d", "03fd40102a0100"}) {
        final int stored = body.length() / 2 - 1;
        assertRefused("0900" + String.format("%02x", flags) + "40000000" + String.format("%02x000000", stored) + body);
      }
    }
  }

  /**
   * FMT-216 requires refusal before destination reservation, not merely a decoder exception. This
   * coarse bound distinguishes a one-mebibyte destination from exception/instrumentation overhead;
   * exact zero-allocation contracts still run in the dedicated clean JVM.
   */
  @Test
  void malformedTokensDoNotReserveTheirDeclaredDestination() {
    final ThreadMXBean bean = allocationBean();
    final int size = 1 << 20;
    // Independent opcode fixtures from FMT-216: missing tokens, truncated literal spans, overlong
    // runs, a run beyond the output the earlier tokens left, a literal span one byte beyond the
    // stored region, a missing match distance and a match exceeding the remaining output. Each
    // declares more than its tokens can produce, which FMT-216 refuses before reserving the
    // destination, so none may reserve its declared length.
    final int wide = 1 << 17;
    record Malformed(int codec, String tokens, int declared) {
    }
    final Malformed[] fixtures = {new Malformed(0, "", size), new Malformed(0, "7f", size),
        new Malformed(0, "ff818040", size), new Malformed(0, "feff818040", size), new Malformed(2, "", size),
        new Malformed(2, "7f", size), new Malformed(2, "fd818040", size), new Malformed(2, "befd818040", size),
        new Malformed(3, "", size), new Malformed(3, "10", size), new Malformed(3, "f0" + extension(size - 15), size),
        new Malformed(3, "1f2a0100" + extension(size - 30) + "e0" + "2a".repeat(14), size),
        new Malformed(3, "1f2a0100" + extension(size - 30) + "0b0100", size),
        // A literal of exactly the declared length whose last byte is missing from the frame.
        new Malformed(3, "f0" + extension(wide - 15) + "2a".repeat(wide - 1), wide)};
    for (final int flags : new int[] {1, 3}) {
      for (final Malformed fixture : fixtures) {
        final byte[] wire =
            image(flags, fixture.declared(), fixture.codec(), HexFormat.of().parseHex(fixture.tokens()));
        final long least = leastRefusalAllocation(bean, wire);
        assertTrue(least < 65_536,
            "destination reserved for codec=" + fixture.codec() + ", flags=" + flags + ": " + least);
      }
    }
  }

  /**
   * FMT-216 requires the same refusal of a malformed span after decode-scratch reuse. A frame cut off
   * before its match distance is refused without reserving its declared destination even when the
   * shared decode scratch still holds the remainder of that very frame, whose bytes continue the
   * grammar: the scan reads only the stored region of the frame it was handed.
   */
  @Test
  void aFrameTruncatedBeforeItsMatchDistanceIsRefusedAfterTheScratchHeldItsRemainder() throws Exception {
    final ThreadMXBean bean = allocationBean();
    final int size = 1 << 20;
    // One literal byte, then a match of the remaining 1,048,575 bytes at distance one: nibble 15
    // extends the match length by 4,111 bytes of 255 and a final 251.
    final byte[] tokens = HexFormat.of().parseHex("1f2a0100" + "ff".repeat(4111) + "fb");
    for (final int flags : new int[] {1, 3}) {
      final byte[] whole = image(flags, size, 3, tokens);
      final OverflowPage page = (OverflowPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(whole),
          SerializationType.DATA);
      final byte[] expected = new byte[size];
      Arrays.fill(expected, (byte) 0x2a);
      assertArrayEquals(expected, page.getDataBytes());
      // The same frame without its distance and match extension: two token bytes remain, and the
      // bytes the scan would need next are exactly the ones the scratch still holds.
      final long least = leastRefusalAllocation(bean, image(flags, size, 3, Arrays.copyOf(tokens, 2)));
      assertTrue(least < 65_536, "destination reserved for flags=" + flags + ": " + least);
    }
  }

  @Test
  void specifiedTokenFormsRemainReadableOnBothOverflowRoutes() throws Exception {
    for (final String flags : new String[] {"01", "03"}) {
      for (final String[] fixture : new String[][] {{"00ffc080808000be", "00"}, {"02fec080808000be", "00"},
          {"03fdc0808080001f2a01002c", "2a"},
          // A literal run of 64 bytes (opcodes 00..7f) that ends exactly at the stored length.
          {"00ff403f" + "2a".repeat(64), "2a"}, {"02fe403f" + "2a".repeat(64), "2a"}, {"00ff40be", "00"},
          {"00ff40ff40", "00"}, {"02fe40be", "00"}, {"02fe40fd40", "00"}, {"02fe40fe402a", "2a"},
          {"02fe40fc2a012a2a", "2a"}, {"03fd401f2a01002c", "2a"}, {"03fd401f2a01002c00", "2a"},
          {"03fd40f031" + "2a".repeat(64), "2a"},
          // A match distance in the frame's last two bytes.
          {"03fd40f02d" + "2a".repeat(60) + "0100", "2a"}, {"03fd40102a0100f02c" + "2a".repeat(59), "2a"}}) {
        final int stored = fixture[0].length() / 2 - 1;
        final OverflowPage page = read("0900" + flags + "40000000" + String.format("%02x000000", stored) + fixture[0]);
        assertArrayEquals(HexFormat.of().parseHex(fixture[1].repeat(64)), page.getDataBytes());
        assertEquals(flags.equals("03"), page.isProjectionPayload());
      }
      for (final String body : new String[] {"0200000000ff00", "0200000002fe00", "0300000003fd0000"}) {
        assertArrayEquals(new byte[0], read("0900" + flags + "00000000" + body).getDataBytes());
      }
    }
  }

  @Test
  void minimumLengthRunsRemainReadableInEveryRunOpcodeForm() throws Exception {
    // FMT-216's opcode table is the oracle: 80/ff02 (zero-run) and 80/fd02 (Byte-run)
    // produce two zeros; c02a/fe022a produce two copies of 2a. A reader treating 80 as a
    // literal opcode or refusing a count of exactly two must reject these valid images.
    for (final String[] fixture : new String[][] {{"0", "80", "0000"}, {"0", "ff02", "0000"}, {"2", "80", "0000"},
        {"2", "fd02", "0000"}, {"2", "c02a", "2a2a"}, {"2", "fe022a", "2a2a"}}) {
      final int codec = Integer.parseInt(fixture[0]);
      for (final int flags : new int[] {1, 3}) {
        // Check a standalone run and one between literals: neither output length nor surrounding
        // payload bytes may depend on the opcode form used to encode the same two-byte run.
        for (final boolean surrounded : new boolean[] {false, true}) {
          final byte[] tokens = HexFormat.of()
                                         .parseHex(surrounded
                                             ? "012a2b" + fixture[1] + "012c2d"
                                             : fixture[1]);
          final byte[] expected = HexFormat.of()
                                           .parseHex(surrounded
                                               ? "2a2b" + fixture[2] + "2c2d"
                                               : fixture[2]);
          final byte[] wire = image(flags, expected.length, codec, tokens);
          for (final OverflowPage page : new OverflowPage[] {readThroughThePersister(wire), readScanningFirst(wire)}) {
            assertArrayEquals(expected, page.getDataBytes(), HexFormat.of().formatHex(wire));
            assertEquals(flags == 3, page.isProjectionPayload());
          }
        }
      }
    }
  }

  @Test
  void aFrameWhoseMarkerDoesNotMatchItsCodecIsRefused() throws Exception {
    // Codec 0 (zero-run, marker ff) carrying the Byte-run marker fe.
    assertRefused("090003" + "40000000" + "03000000" + "00" + "fe40be");
  }

  /**
   * FMT-216 note: this reader's decode landing holds payloads of up to 65,472 bytes, 64 KiB less the
   * 64 bytes the native decoder stores past its output. A payload of exactly that size and one a byte
   * larger sit on either side of the two verification routes, and every codec must read both back: a
   * zero run, a repeated-byte run, and one LZ77 literal followed by a match at distance one.
   */
  @Test
  void payloadsOnEitherSideOfTheDecodeLandingReadBackOnEveryCodec() throws Exception {
    final int landing = (1 << 16) - SirixLZ77Codec.NATIVE_OUTPUT_TAIL_SLACK;
    for (final int size : new int[] {landing - 1, landing, landing + 1}) {
      final byte[] zeros = new byte[size];
      final byte[] repeated = new byte[size];
      Arrays.fill(repeated, (byte) 0x2a);
      for (final int flags : new int[] {1, 3}) {
        final byte[] count = stopBits(size);
        final byte[] zeroRun = new byte[1 + count.length];
        zeroRun[0] = (byte) 0xff;
        System.arraycopy(count, 0, zeroRun, 1, count.length);
        assertArrayEquals(zeros, readThroughThePersister(image(flags, size, 0, zeroRun)).getDataBytes());
        final byte[] byteRun = new byte[2 + count.length];
        byteRun[0] = (byte) 0xfe;
        System.arraycopy(count, 0, byteRun, 1, count.length);
        byteRun[1 + count.length] = 0x2a;
        assertArrayEquals(repeated, readThroughThePersister(image(flags, size, 2, byteRun)).getDataBytes());
        // One literal, then a match of the remaining bytes: nibble 15 plus the four-byte minimum.
        final byte[] lz77 = HexFormat.of().parseHex("1f2a0100" + extension(size - 1 - 19));
        assertArrayEquals(repeated, readThroughThePersister(image(flags, size, 3, lz77)).getDataBytes());
      }
    }
  }

  /**
   * The route bound is the reader's to raise only as far as its landing reaches: a larger one would
   * hand the bounded decode a payload its fixed landing cannot hold.
   */
  @Test
  void aDecodeBoundBeyondTheLandingIsRefused() {
    final ByteArrayBytesIn source = new ByteArrayBytesIn(Arrays.copyOfRange(VALID, 1, VALID.length));
    assertArrayEquals(new byte[64], ((OverflowPage) PageKind.deserializeOverflowPage(source,
        PageKind.OVERFLOW_DECODE_VALIDATED_MAX)).getDataBytes());
    source.position(0);
    assertThrows(IllegalArgumentException.class,
        () -> PageKind.deserializeOverflowPage(source, PageKind.OVERFLOW_DECODE_VALIDATED_MAX + 1));
    assertEquals(0, source.position(), "refused before reading the page");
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
