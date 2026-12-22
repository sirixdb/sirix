/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.page.pax.NumberRegion;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-404: a reader decodes exactly the forms a 1.0 writer emits. For each form that was removed,
 * an image in that form, written by hand, is refused, and the image a writer emits for the same
 * content reads back. The path-statistics trailer is covered by
 * {@code io.sirix.index.path.summary.PathStatsSingleFormConformanceTest}.
 */
@DisplayName("One form of every persisted structure")
final class SingleFormConformanceTest {

  // ---------------------------------------------------------------------------------------------
  // Value-dictionary header (record kind 39): the trailer is all or nothing
  // ---------------------------------------------------------------------------------------------

  /**
   * {@code [i32 version][i32 entryCount][i64 forwardRootKey][i64 reverseRootKey][i32 generation]}.
   */
  private static ByteBuffer dictionaryHeader(final int trailerBytes) {
    final ByteBuffer image = ByteBuffer.allocate(28 + trailerBytes).order(ByteOrder.LITTLE_ENDIAN);
    return image.putInt(0).putInt(512).putLong(0L).putLong(99L).putInt(3);
  }

  private static ValueDictionaryHeaderNode readDictionaryHeader(final ByteBuffer image) {
    return (ValueDictionaryHeaderNode) NodeKind.VALUE_DICTIONARY_HEADER.deserialize(Bytes.wrapForRead(image.array()),
        7L, null, null);
  }

  @Test
  @DisplayName("a value-dictionary header reads with no trailer and with the whole trailer")
  void dictionaryHeaderReadsInTheFormsAWriterEmits() {
    final ValueDictionaryHeaderNode bare = readDictionaryHeader(dictionaryHeader(0));
    assertEquals(512, bare.getEntryCount());
    assertEquals(0, bare.getOrderedPrefixCount());
    assertEquals(0L, bare.getBlockIndexKey());
    assertEquals(0L, bare.getRankTableKey());

    // [i32 orderedPrefixCount][i64 blockIndexKey][i64 rankTableKey]
    final ValueDictionaryHeaderNode whole =
        readDictionaryHeader(dictionaryHeader(20).putInt(512).putLong(77L).putLong(900L));
    assertEquals(512, whole.getOrderedPrefixCount());
    assertEquals(77L, whole.getBlockIndexKey());
    assertEquals(900L, whole.getRankTableKey());

    // What the writer emits for each is the image that was read.
    for (final ValueDictionaryHeaderNode header : new ValueDictionaryHeaderNode[] {bare, whole}) {
      try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
        NodeKind.VALUE_DICTIONARY_HEADER.serialize(sink, header, null);
        assertEquals(header, readDictionaryHeader(ByteBuffer.wrap(sink.toByteArray())));
        assertEquals(header == bare
            ? 28
            : 48, sink.toByteArray().length);
      }
    }
  }

  @Test
  @DisplayName("a value-dictionary header whose trailer stops before the rank-table key is refused")
  void dictionaryHeaderWithoutTheRankTableKeyIsRefused() {
    // [i32 orderedPrefixCount][i64 blockIndexKey] and no rank-table key: twelve trailer bytes.
    final ByteBuffer image = dictionaryHeader(12).putInt(512).putLong(77L);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> readDictionaryHeader(image));
    assertTrue(refusal.getMessage().contains("trailer of 12 bytes"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("legal lengths are 0 and 20"), refusal.getMessage());
  }

  // ---------------------------------------------------------------------------------------------
  // Number region: every encoding carries per-tag bounds
  // ---------------------------------------------------------------------------------------------

  /**
   * The removed layout: {@code [u8 encodingKind][u8 tagKind][i32 count][i64 valueMin][i64 valueMax]
   * [i64 valueBase][u8 valueBitWidth][i32 dictSize][i32 dict][i32 tagStart][i32 tagCount]} and the
   * values, with no per-tag bounds. Kind 0 holds plain 64-bit values.
   */
  private static byte[] numberRegionWithoutPerTagBounds(final int encodingKind) {
    final ByteBuffer image = ByteBuffer.allocate(2 + 4 + 8 + 8 + 8 + 1 + 4 + 12 + 16).order(ByteOrder.LITTLE_ENDIAN);
    image.put((byte) encodingKind).put((byte) 0);
    image.putInt(2).putLong(10L).putLong(20L).putLong(0L).put((byte) 64);
    image.putInt(1).putInt(42).putInt(0).putInt(2);
    image.putLong(10L).putLong(20L);
    return image.array();
  }

  @Test
  @DisplayName("a number region reads in the form a writer emits")
  void numberRegionReadsInTheFormAWriterEmits() {
    final byte[] written = NumberRegion.encode(new long[] {10L, 20L}, new int[] {42, 42}, 2);
    final NumberRegion.Header header = new NumberRegion.Header().parseInto(MemorySegment.ofArray(written));
    assertTrue(header.encodingKind >= NumberRegion.ENC_PLAIN_LONG_ZM, "kind " + header.encodingKind);
    assertEquals(2, header.count);
    assertEquals(10L, NumberRegion.decodeValueAt(MemorySegment.ofArray(written), header, 0));
    assertEquals(20L, NumberRegion.decodeValueAt(MemorySegment.ofArray(written), header, 1));
  }

  @Test
  @DisplayName("a number region in an encoding without per-tag bounds, or in an unknown one, is refused")
  void numberRegionWithoutPerTagBoundsIsRefused() {
    for (final int encodingKind : new int[] {0, 1, 8, 9, 127, -1, -128}) {
      final byte[] image = numberRegionWithoutPerTagBounds(encodingKind);
      final IllegalStateException refusal = assertThrows(IllegalStateException.class,
          () -> new NumberRegion.Header().parseInto(MemorySegment.ofArray(image)), "kind " + encodingKind);
      assertTrue(refusal.getMessage().contains("Unknown number region encoding " + encodingKind), refusal.getMessage());
      assertFalse(refusal.getMessage().contains("legacy"), refusal.getMessage());
    }
  }
}
