/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.RegionTable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The two reservations of the 1.0 format, on the page kinds whose images this test can write by
 * hand: the Zstandard codec ID in overflow and region payloads (FMT-220) and the reference-form
 * flag of indirect pages (FMT-221). The record-page bodies of FMT-220 are in
 * {@code io.sirix.page.chunked.ReservedCodecIdRecordPageTest}.
 */
@DisplayName("Reserved format IDs")
final class ReservedFormatIdsConformanceTest {

  private static final ResourceConfiguration CONFIG = new ResourceConfiguration.Builder("reserved-format-ids").build();

  private static final String ZSTD_RESERVATION = "codec ID 5 is reserved for Zstandard";

  private static final String FLAG_RESERVATION = "reserved for a later reference form";

  /** FMT-216's zero-run fixture: 64 zero bytes, as a projection payload and as an ordinary one. */
  private static final String[] OVERFLOW_IMAGES = {"090003400000000300000000ff40be", "090001400000000300000000ff40be"};

  /** Offset of the codec ID in {@link #OVERFLOW_IMAGES}: kind, version, flags, two i32 lengths. */
  private static final int OVERFLOW_CODEC_AT = 11;

  private static Page readPage(final byte[] image) throws IOException {
    return new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image), SerializationType.DATA);
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-220: overflow payloads (kind 9)
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("an overflow payload with codec ID 5 is refused as reserved for Zstandard")
  void overflowPayloadRefusesTheReservedCodecId() throws IOException {
    for (final String hex : OVERFLOW_IMAGES) {
      final byte[] valid = HexFormat.of().parseHex(hex);
      final byte[] reserved = valid.clone();
      reserved[OVERFLOW_CODEC_AT] = 5;

      final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> readPage(reserved), hex);
      assertTrue(refusal.getMessage().contains(ZSTD_RESERVATION), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("not supported in this version"), refusal.getMessage());

      // The route that scans the token stream first refuses the same way.
      final ByteArrayBytesIn scanned = new ByteArrayBytesIn(reserved);
      scanned.readByte();
      final IllegalStateException scanRefusal =
          assertThrows(IllegalStateException.class, () -> PageKind.deserializeOverflowPage(scanned, -1), hex);
      assertTrue(scanRefusal.getMessage().contains(ZSTD_RESERVATION), scanRefusal.getMessage());

      // The refusal leaves the reader usable, and the unchanged image still decodes.
      assertArrayEquals(new byte[64], ((OverflowPage) readPage(valid)).getDataBytes(), hex);
    }
  }

  @Test
  @DisplayName("other unassigned overflow codec IDs stay unknown, not reserved")
  void otherUnassignedOverflowCodecIdsAreOnlyUnknown() {
    for (final int codec : new int[] {1, 4, 6, 7, 127, 128, 255}) {
      final byte[] image = HexFormat.of().parseHex(OVERFLOW_IMAGES[0]);
      image[OVERFLOW_CODEC_AT] = (byte) codec;
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> readPage(image), "codec " + codec);
      assertTrue(refusal.getMessage().contains("Unknown OverflowPage payload codec"), refusal.getMessage());
      assertFalse(refusal.getMessage().contains("reserved"), refusal.getMessage());
    }
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-220: region payloads of a record page's region table
  // ---------------------------------------------------------------------------------------------

  /** A table of one region: {@code count, kind, codec, rawLen, payload}. */
  private static byte[] regionTable(final byte kind, final int codec) {
    final BytesOut<?> wire = Bytes.elasticHeapByteBuffer();
    wire.writeInt(1);
    wire.writeByte(kind);
    wire.writeByte((byte) codec);
    wire.writeInt(4);
    wire.write(new byte[] {1, 2, 3, 4});
    return wire.toByteArray();
  }

  /** The three routes a region can take through the reader. */
  private static List<Function<byte[], RegionTable>> regionReadRoutes() {
    final int wanted = 1 << RegionTable.KIND_STRING;
    final List<Function<byte[], RegionTable>> routes = new ArrayList<>();
    routes.add(wire -> RegionTable.read(Bytes.wrapForRead(wire))); // materialised
    routes.add(wire -> RegionTable.read(Bytes.wrapForRead(wire), wanted, wanted)); // deferred
    routes.add(wire -> RegionTable.read(Bytes.wrapForRead(wire), 0)); // stepped over
    return routes;
  }

  @Test
  @DisplayName("a region payload with codec ID 5 is refused on every read route")
  void regionPayloadRefusesTheReservedCodecId() {
    final List<Function<byte[], RegionTable>> routes = regionReadRoutes();
    for (int route = 0; route < routes.size(); route++) {
      final Function<byte[], RegionTable> read = routes.get(route);
      final String what = "route " + route;

      final byte[] reserved = regionTable(RegionTable.KIND_STRING, 5);
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> read.apply(reserved).close(), what);
      assertTrue(refusal.getMessage().contains(ZSTD_RESERVATION), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("region kind " + RegionTable.KIND_STRING), refusal.getMessage());

      for (final int codec : new int[] {1, 2, 4, 6, 255}) {
        final byte[] unknown = regionTable(RegionTable.KIND_STRING, codec);
        final IllegalStateException unknownRefusal =
            assertThrows(IllegalStateException.class, () -> read.apply(unknown).close(), what + " codec " + codec);
        assertTrue(unknownRefusal.getMessage().contains("has unknown codec"), unknownRefusal.getMessage());
        assertFalse(unknownRefusal.getMessage().contains("reserved"), unknownRefusal.getMessage());
      }

      // The same table with the raw codec is accepted on this route.
      read.apply(regionTable(RegionTable.KIND_STRING, 0)).close();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-221: indirect pages (kind 4)
  // ---------------------------------------------------------------------------------------------

  /** One written indirect page per reference layout, and the layouts they cover. */
  private static List<byte[]> indirectPageImages(final Set<Class<?>> layouts) throws IOException {
    final PagePersister persister = new PagePersister();
    final List<byte[]> images = new ArrayList<>();
    for (final int references : new int[] {0, 3, 5, 600, 1024}) {
      final IndirectPage page = new IndirectPage();
      for (int offset = 0; offset < references; offset++) {
        page.getOrCreateReference(offset).setKey(4096L + offset);
      }
      layouts.add(page.delegate().getClass());
      final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
      persister.serializePage(CONFIG, sink, page, SerializationType.DATA);
      images.add(sink.toByteArray());
    }
    return images;
  }

  @Test
  @DisplayName("every written indirect page carries a zero flags byte")
  void writtenIndirectPagesNeverSetAFlag() throws IOException {
    final Set<Class<?>> layouts = new HashSet<>();
    final List<byte[]> images = indirectPageImages(layouts);
    assertEquals(3, layouts.size(), "the images must cover the three reference layouts: " + layouts);
    for (final byte[] image : images) {
      assertEquals(4, image[0], "page kind");
      assertEquals(0, image[1], "binary version");
      assertEquals(0, image[2], "flags");
      // What was written reads back to the same bytes.
      final BytesOut<?> rewritten = Bytes.elasticHeapByteBuffer();
      new PagePersister().serializePage(CONFIG, rewritten, readPage(image), SerializationType.DATA);
      assertArrayEquals(image, rewritten.toByteArray());
    }
  }

  @Test
  @DisplayName("an indirect page with flag 0x01 is refused as reserved, before its body is read")
  void indirectPageRefusesTheReservedFlag() throws IOException {
    for (final byte[] image : indirectPageImages(new HashSet<>())) {
      // Every flags byte that sets 0x01 and no extension block.
      for (int flags = 0x01; flags < 0x80; flags += 2) {
        final byte[] reserved = image.clone();
        reserved[2] = (byte) flags;
        assertReservedFlagRefusal(reserved, "flags " + flags);
      }
      // The same flag beside a well-formed extension block: one optional entry, tag 1, payload 2a.
      for (int flags = 0x81; flags <= 0xFF; flags += 2) {
        final byte[] extended = new byte[image.length + 4];
        System.arraycopy(image, 0, extended, 0, 3);
        extended[2] = (byte) flags;
        extended[3] = 3;
        extended[4] = 1;
        extended[5] = 1;
        extended[6] = 0x2a;
        System.arraycopy(image, 3, extended, 7, image.length - 3);
        assertReservedFlagRefusal(extended, "flags " + flags);
      }
    }
  }

  @Test
  @DisplayName("an indirect page cut off behind a reserved flags byte is still refused as reserved")
  void truncatedIndirectPageNamesTheReservedFlag() {
    assertReservedFlagRefusal(new byte[] {4, 0, 0x01}, "an image that ends behind its flags byte");
    assertReservedFlagRefusal(new byte[] {4, 0, (byte) 0x81}, "an image that ends ahead of its extension block");
  }

  private static void assertReservedFlagRefusal(final byte[] image, final String what) {
    final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class,
        () -> new PagePersister().deserializePage(CONFIG, source, SerializationType.DATA), what);
    assertTrue(refusal.getMessage().contains(FLAG_RESERVATION), what + ": " + refusal.getMessage());
    assertTrue(refusal.getMessage().contains("not supported in this version"), what + ": " + refusal.getMessage());
    assertEquals(3, source.position(), what + ": nothing behind the flags byte may be read");
  }

  @Test
  @DisplayName("the other kind-4 flags stay unknown, and an extension block alone still reads")
  void otherIndirectFlagsAreOnlyUnknown() throws IOException {
    for (final byte[] image : indirectPageImages(new HashSet<>())) {
      for (int flags = 0x02; flags < 0x80; flags += 2) {
        final byte[] unknown = image.clone();
        unknown[2] = (byte) flags;
        final IllegalStateException refusal =
            assertThrows(IllegalStateException.class, () -> readPage(unknown), "flags " + flags);
        assertTrue(refusal.getMessage().contains("Unknown page envelope flags"), refusal.getMessage());
        assertFalse(refusal.getMessage().contains("reserved"), refusal.getMessage());
      }

      final byte[] extended = new byte[image.length + 4];
      System.arraycopy(image, 0, extended, 0, 3);
      extended[2] = (byte) 0x80;
      extended[3] = 3;
      extended[4] = 1;
      extended[5] = 1;
      extended[6] = 0x2a;
      System.arraycopy(image, 3, extended, 7, image.length - 3);
      final BytesOut<?> rewritten = Bytes.elasticHeapByteBuffer();
      new PagePersister().serializePage(CONFIG, rewritten, readPage(extended), SerializationType.DATA);
      assertArrayEquals(image, rewritten.toByteArray());
    }
  }
}
