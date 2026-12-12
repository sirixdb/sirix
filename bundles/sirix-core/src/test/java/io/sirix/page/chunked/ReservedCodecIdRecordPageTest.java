/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.chunked;

import io.sirix.JsonTestHelper;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.exception.SirixIOException;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.Utils;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.page.chunked.ChunkedPageGenerator.Body;
import io.sirix.page.chunked.ChunkedPageGenerator.Hash;
import io.sirix.page.chunked.ChunkedPageGenerator.Names;
import io.sirix.page.chunked.ChunkedPageGenerator.ParentKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.PathKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.Recipe;
import io.sirix.page.chunked.ChunkedPageGenerator.Shape;
import io.sirix.page.chunked.ChunkedPageGenerator.Sizes;
import io.sirix.page.chunked.ChunkedPageGenerator.Values;
import io.sirix.page.chunked.ChunkedPageHarness.ChunkedLayout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-220 on the three record-page bodies: a body or frame whose codec ID is 5 is refused as
 * reserved for Zstandard, another unassigned ID is refused as unknown, and what the writer emits is
 * neither.
 */
@DisplayName("Reserved Zstandard codec ID in record-page bodies")
final class ReservedCodecIdRecordPageTest {

  private static final String ZSTD_RESERVATION = "codec ID 5 is reserved for Zstandard";

  /** An ID that no record-page codec field assigns and that is not reserved either. */
  private static final int UNASSIGNED_CODEC = 7;

  private boolean previouslyEnabled;
  private int previousTarget;
  private ResourceConfiguration config;

  @BeforeEach
  void setUp() {
    Allocators.getInstance().init(256L * 1024 * 1024);
    previouslyEnabled = ChunkedBodyConfig.setEnabledForTesting(false);
    previousTarget = ChunkedBodyConfig.setTargetChunkBytesForTesting(256);
    config = new ResourceConfiguration.Builder(JsonTestHelper.RESOURCE).build();
  }

  @AfterEach
  void tearDown() {
    ChunkedBodyConfig.setEnabledForTesting(previouslyEnabled);
    ChunkedBodyConfig.setTargetChunkBytesForTesting(previousTarget);
  }

  @Test
  @DisplayName("a monolith body with codec ID 5 is refused as reserved")
  void monolithBodyRefusesTheReservedCodecId() {
    final MemorySegment wire = page(Body.TEMPLATED, false);
    final MonolithPrefix prefix = parseMonolithPrefix(wire);
    assertTrue(prefix.templateCount > 0, "a templated page takes the deduplicated body");
    assertTrue(prefix.codec >= 0 && prefix.codec <= 3, "the writer emitted codec " + prefix.codec);
    assertCodecField(wire, prefix.codecAt, "unknown body codec");
  }

  @Test
  @DisplayName("an inline body with codec ID 5 is refused as reserved")
  void inlineBodyRefusesTheReservedCodecId() {
    final MemorySegment wire = page(Body.DEGENERATE, false);
    final MonolithPrefix prefix = parseMonolithPrefix(wire);
    assertEquals(0, prefix.templateCount, "a page of raw records takes the inline body");
    assertTrue(prefix.codec == 0 || prefix.codec == 2 || prefix.codec == 3, "the writer emitted codec " + prefix.codec);
    assertCodecField(wire, prefix.codecAt, "unknown inline-body codec");
  }

  @Test
  @DisplayName("a chunked body's META frame and chunk rows refuse codec ID 5 as reserved")
  void chunkedFramesRefuseTheReservedCodecId() {
    final MemorySegment wire = page(Body.TEMPLATED, true);
    final ChunkedLayout layout = ChunkedPageHarness.parseChunkedLayout(wire);
    assertTrue(layout.chunkCount >= 2, "this test wants a page of several chunks, got " + layout.chunkCount);
    assertWriterCodec(layout.metaCodec);
    // The META frame header ends rawLen, encLen, codec, xxh3 directly ahead of the chunk table.
    assertCodecField(wire, (int) layout.chunkTableOffset - Long.BYTES - 1, "unsupported codec");
    for (int chunk = 0; chunk < layout.chunkCount; chunk++) {
      assertWriterCodec(layout.chunkCodec[chunk]);
      // A chunk row is firstEntry u16, entryCount u16, rawLen i32, encLen i32, codec u8, xxh3.
      assertCodecField(wire, (int) layout.chunkRowOffset[chunk] + 2 + 2 + 4 + 4, "unsupported codec");
    }
  }

  /**
   * A lazy read decodes a chunk only when a record of it is asked for. Whenever it gets to the frame,
   * it refuses it the same way: no record of a frame with the reserved ID is ever returned.
   */
  @Test
  @DisplayName("a lazily read chunk with codec ID 5 is refused when it is decoded")
  void lazilyReadChunkRefusesTheReservedCodecId() {
    final MemorySegment wire = page(Body.TEMPLATED, true);
    final ChunkedLayout layout = ChunkedPageHarness.parseChunkedLayout(wire);
    final int lastChunk = layout.chunkCount - 1;
    final byte[] reserved = ChunkedPageHarness.toArray(wire);
    reserved[(int) layout.chunkRowOffset[lastChunk] + 2 + 2 + 4 + 4] = 5;

    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> {
      final KeyValueLeafPage lazy = ChunkedPageHarness.deserializeLazily(config, MemorySegment.ofArray(reserved));
      try {
        for (final int slot : ChunkedPageHarness.populatedSlots(lazy)) {
          lazy.getSlotAsByteArray(slot);
        }
      } finally {
        lazy.close();
      }
    });
    assertTrue(refusal.getMessage().contains("chunk " + lastChunk), refusal.getMessage());
    assertTrue(refusal.getMessage().contains(ZSTD_RESERVATION), refusal.getMessage());
  }

  private static void assertWriterCodec(final int codec) {
    assertTrue(codec == 0 || codec == 2 || codec == 3 || codec == 4, "the writer emitted codec " + codec);
  }

  /**
   * Replace the codec ID at {@code codecAt}: 5 is refused naming the reservation, another unassigned
   * ID is refused with the field's own message alone, and the unchanged image decodes.
   */
  private void assertCodecField(final MemorySegment wire, final int codecAt, final String unknownMessage) {
    final byte[] reserved = ChunkedPageHarness.toArray(wire);
    reserved[codecAt] = 5;
    final SirixIOException refusal = assertThrows(SirixIOException.class,
        () -> ChunkedPageHarness.deserialize(config, MemorySegment.ofArray(reserved)).close());
    assertTrue(refusal.getMessage().contains(unknownMessage), refusal.getMessage());
    assertTrue(refusal.getMessage().contains(ZSTD_RESERVATION), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("not supported in this version"), refusal.getMessage());

    final byte[] unknown = ChunkedPageHarness.toArray(wire);
    unknown[codecAt] = UNASSIGNED_CODEC;
    final SirixIOException unknownRefusal = assertThrows(SirixIOException.class,
        () -> ChunkedPageHarness.deserialize(config, MemorySegment.ofArray(unknown)).close());
    assertTrue(unknownRefusal.getMessage().contains(unknownMessage), unknownRefusal.getMessage());
    assertFalse(unknownRefusal.getMessage().contains("reserved"), unknownRefusal.getMessage());

    ChunkedPageHarness.deserialize(config, MemorySegment.ofArray(ChunkedPageHarness.toArray(wire))).close();
  }

  private MemorySegment page(final Body body, final boolean chunked) {
    final Recipe recipe = new Recipe(body, Hash.ALTERNATING, ParentKeys.MIXED_NULL, PathKeys.FEW, Values.MIXED,
        Names.WIDE, Shape.DENSE, Sizes.MIXED, 96, false);
    final KeyValueLeafPage page = ChunkedPageGenerator.build(recipe, config);
    try {
      return ChunkedPageHarness.serialize(config, page, chunked);
    } finally {
      page.close();
    }
  }

  private static final class MonolithPrefix {
    int templateCount;
    int codec;
    int codecAt;
  }

  /**
   * Walk a monolith page's envelope and prefix up to its body codec. A second implementation of the
   * reader's walk on purpose, as {@link ChunkedPageHarness#parseChunkedLayout} is for chunked pages.
   */
  private static MonolithPrefix parseMonolithPrefix(final MemorySegment wire) {
    final MonolithPrefix prefix = new MonolithPrefix();
    final MemorySegmentBytesIn in = new MemorySegmentBytesIn(wire);
    in.readByte(); // page-kind id
    in.readByte(); // binary version
    assertEquals(0, in.readByte() & ChunkedBodyConfig.FLAG_CHUNKED_BODY, "the envelope must not flag a chunked body");
    Utils.getVarLong(in); // record page key
    in.readInt(); // revision
    in.readByte(); // index type
    in.skip(PageLayout.DISK_HEADER_BITMAP_SIZE);
    in.readInt(); // populated count
    in.readInt(); // on-disk heap size
    prefix.templateCount = in.readByte() & 0xFF;
    if (prefix.templateCount > 0) {
      final int structuralFlags = in.readByte() & 0xFF;
      if ((structuralFlags & 0x80) != 0) {
        in.readByte(); // extended structural flags
      }
    }
    in.readInt(); // template pool bytes
    in.readInt(); // compressed body length
    prefix.codecAt = (int) in.position();
    prefix.codec = in.readByte() & 0xFF;
    return prefix;
  }
}
