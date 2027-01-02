/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.filechannel;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** TXN-710 for the spill file: places that are written again and again, and read back. */
final class FileChannelWriterSpilledBytesTest {

  private static final int EXTENT = 1_024;

  @TempDir
  Path directory;

  private IOStorage storage;
  private Writer writer;

  @BeforeEach
  void open() {
    final ResourceConfiguration configuration = ResourceConfiguration.newBuilder("spill")
                                                                     .storageType(StorageType.FILE_CHANNEL)
                                                                     .byteHandlerPipeline(new ByteHandlerPipeline())
                                                                     .build();
    configuration.resourcePath = directory;
    storage = new FileChannelStorage(configuration, Caffeine.newBuilder().buildAsync(), new RevisionIndexHolder());
    writer = storage.createWriter();
  }

  @AfterEach
  void close() {
    writer.close();
    storage.close();
  }

  @Test
  @Verifies("TXN-710")
  @DisplayName("each place keeps its bytes when others are written, and a second write needs no more room")
  void aPlaceIsWrittenAgain() throws IOException {
    final byte[] first = bytes(1, 700);
    final byte[] second = bytes(2, EXTENT);
    final byte[] longer = bytes(3, EXTENT);
    final long firstPlace = write(-1L, first);
    final long secondPlace = write(-1L, second);
    assertNotEquals(firstPlace, secondPlace);
    assertArrayEquals(first, read(firstPlace, first.length));
    assertArrayEquals(second, read(secondPlace, second.length));

    assertEquals(firstPlace, write(firstPlace, longer));
    assertArrayEquals(longer, read(firstPlace, longer.length));
    assertArrayEquals(second, read(secondPlace, second.length), "the neighbour is untouched");
    assertEquals(2L * EXTENT, Files.size(spillFile()));

    assertEquals(firstPlace, write(firstPlace, new byte[0]), "a leaf without entries has no bytes");
    assertArrayEquals(new byte[0], read(firstPlace, 0));

    final long third = write(-1L, first);
    assertEquals(3L * EXTENT - (EXTENT - first.length), Files.size(spillFile()), "one more place at the end");
    assertArrayEquals(first, read(third, first.length));
    assertArrayEquals(second, read(secondPlace, second.length));
  }

  @Test
  @Verifies("TXN-710")
  @DisplayName("bytes that are not in the file, or no longer, are refused")
  void bytesThatWereNotWrittenAreRefused() {
    assertThrows(SirixIOException.class, () -> read(0L, 1), "nothing was written");
    final long place = write(-1L, bytes(4, EXTENT));
    assertThrows(SirixIOException.class, () -> read(place + 1, EXTENT), "one byte behind the end");
    assertThrows(SirixIOException.class, () -> read(-1L, 1));
    assertThrows(IllegalArgumentException.class, () -> write(-1L, bytes(5, EXTENT + 1)), "more than the place has");

    writer.discardSpilledWrites();
    assertThrows(SirixIOException.class, () -> read(place, EXTENT), "after the end of the transaction");
    final byte[] next = bytes(6, 10);
    assertArrayEquals(next, read(write(-1L, next), next.length), "the next transaction starts again");
    writer.close();
    assertFalse(Files.exists(spillFile()));
    open();
  }

  private Path spillFile() {
    return directory.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve("sirix.spill");
  }

  private long write(final long place, final byte[] bytes) {
    try (final Arena arena = Arena.ofConfined()) {
      return writer.writeSpilledBytes(place, arena.allocateFrom(ValueLayout.JAVA_BYTE, bytes), bytes.length, EXTENT);
    }
  }

  private byte[] read(final long place, final int length) {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment target = arena.allocate(length);
      writer.readSpilledBytes(place, target, length);
      return target.toArray(ValueLayout.JAVA_BYTE);
    }
  }

  private static byte[] bytes(final long seed, final int length) {
    final byte[] bytes = new byte[length];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }
}
