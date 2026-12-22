/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.path.summary;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-404 for the path-statistics trailer of a path-summary record: every writer emits the length
 * of the page-key bitmap, {@code -1} when there is none, so a record that ends before that length
 * is refused and is not read as a record without a bitmap.
 */
@DisplayName("Path statistics have one form")
final class PathStatsSingleFormConformanceTest {

  private static byte[] written(final boolean withPageKeys) {
    final PathStats stats = new PathStats();
    stats.count = 5;
    stats.nullCount = 2;
    stats.min = -3;
    stats.max = 77;
    if (withPageKeys) {
      stats.setPageKeys(RoaringBitmap.bitmapOf(4, 9));
    }
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      stats.writeTo(sink);
      return sink.toByteArray();
    }
  }

  @Test
  @DisplayName("path statistics read back in the form a writer emits, with and without page keys")
  void readInTheFormAWriterEmits() {
    final PathStats without = PathStats.readFrom(Bytes.wrapForRead(written(false)));
    assertEquals(5L, without.count);
    assertEquals(2L, without.nullCount);
    assertEquals(-3L, without.min);
    assertEquals(77L, without.max);
    assertNull(without.pageKeysToArray(), "length -1 means no bitmap");

    final PathStats with = PathStats.readFrom(Bytes.wrapForRead(written(true)));
    assertEquals(5L, with.count);
    assertArrayEquals(new int[] {4, 9}, with.pageKeysToArray());
  }

  @Test
  @DisplayName("path statistics that end before the page-key bitmap length are refused")
  void recordWithoutTheBitmapLengthIsRefused() {
    final byte[] written = written(false);
    // Without page keys the record ends with the four-byte length -1.
    assertEquals(-1, ByteBuffer.wrap(written, written.length - 4, 4).order(ByteOrder.LITTLE_ENDIAN).getInt());
    for (int missing = 1; missing <= 4; missing++) {
      final byte[] truncated = Arrays.copyOf(written, written.length - missing);
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> PathStats.readFrom(Bytes.wrapForRead(truncated)));
      assertTrue(refusal.getMessage().contains("page-key bitmap length"), refusal.getMessage());
    }
  }
}
