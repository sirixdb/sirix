/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.spec.Verifies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** {@link BytesIn#readUnsignedLong(int)} against a byte-by-byte model, on every kind of source. */
@Verifies("FMT-249")
final class BytesInReadUnsignedLongTest {
  private static final int LENGTH = 41;

  /** The bytes behind the number are never zero, so a value that takes one of them along is wrong. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  void readsExactlyItsBytesAtEveryPositionUpToTheEnd(final int width) {
    final SplittableRandom random = new SplittableRandom(817L + width);
    try (Arena arena = Arena.ofConfined()) {
      for (int trial = 0; trial < 50; trial++) {
        final byte[] bytes = new byte[LENGTH];
        for (int i = 0; i < LENGTH; i++) {
          bytes[i] = (byte) random.nextInt(1, 256);
        }
        for (final BytesIn<?> source : sources(bytes, arena)) {
          for (int position = 0; position <= LENGTH - width; position++) {
            source.position(position);
            assertEquals(model(bytes, position, width), source.readUnsignedLong(width),
                () -> source.getClass().getSimpleName());
            assertEquals(position + width, source.position());
          }
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  void aNumberCutOffByTheEndIsRefused(final int width) {
    try (Arena arena = Arena.ofConfined()) {
      for (final BytesIn<?> source : sources(new byte[LENGTH], arena)) {
        source.position(LENGTH - width + 1);
        assertThrows(IndexOutOfBoundsException.class, () -> source.readUnsignedLong(width));
      }
    }
  }

  private static long model(final byte[] bytes, final int position, final int width) {
    long value = 0;
    for (int i = width - 1; i >= 0; i--) {
      value = value * 256 + Byte.toUnsignedLong(bytes[position + i]);
    }
    return value;
  }

  private static List<BytesIn<?>> sources(final byte[] bytes, final Arena arena) {
    final MemorySegment nativeSegment = arena.allocate(bytes.length);
    MemorySegment.copy(bytes, 0, nativeSegment, ValueLayout.JAVA_BYTE, 0, bytes.length);
    return List.of(new ByteArrayBytesIn(bytes), new MemorySegmentBytesIn(MemorySegment.ofArray(bytes)),
        new MemorySegmentBytesIn(nativeSegment));
  }
}
