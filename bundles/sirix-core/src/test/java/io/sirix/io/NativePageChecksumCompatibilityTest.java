/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.node.Bytes;
import io.sirix.page.IndirectPage;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** FMT-202. Exercise selection independently of the host's linker and installed libraries. */
final class NativePageChecksumCompatibilityTest {
  private static final LongHashFunction JAVA = LongHashFunction.xx3();
  private static final NativePageChecksum UNEXPECTED = range -> fail("ineligible buffer reached native checksum");

  @Test
  void directViewsPassTheOriginalBoundedRangeAndUseItsResultOnce() {
    final byte[] bytes = randomBytes(8192);
    final ByteBuffer page = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();
    final long base = MemorySegment.ofBuffer(page).address();
    for (final ByteBuffer view : new ByteBuffer[] {page.slice(3, 5000), page.slice(3, 5000).asReadOnlyBuffer()}) {
      view.order(ByteOrder.LITTLE_ENDIAN).position(2).mark().position(8).limit(4104);
      final long expected = JAVA.hashBytes(bytes, 11, 4096);
      final AtomicInteger calls = new AtomicInteger();
      final NativePageChecksum adapter = range -> {
        calls.incrementAndGet();
        assertTrue(range.isNative());
        assertEquals(base + 11, range.address());
        assertEquals(4096, range.byteSize());
        assertEquals(expected, JAVA.hashBytes(range.toArray(ValueLayout.JAVA_BYTE)));
        return ~expected;
      };

      assertEquals(~expected, PageHasher.computeLong(view, HashAlgorithm.XXH3, adapter));
      assertEquals(1, calls.get());
      assertEquals(expected, PageHasher.computeLong(view, HashAlgorithm.XXH3, null));
      assertEquals(expected, PageHasher.computeLong(view, HashAlgorithm.XXH3));
      assertEquals(8, view.position());
      assertEquals(4104, view.limit());
      assertEquals(ByteOrder.LITTLE_ENDIAN, view.order());
      assertEquals(2, view.reset().position());
      assertArrayEquals(bytes, MemorySegment.ofBuffer(page).toArray(ValueLayout.JAVA_BYTE));
    }
  }

  @Test
  void missingAlgorithmCannotSilentlySelectXXH3() {
    final ByteBuffer direct = ByteBuffer.allocateDirect(41);
    assertThrows(NullPointerException.class, () -> PageHasher.computeLong(direct, null, UNEXPECTED));
    assertThrows(NullPointerException.class, () -> PageHasher.computeLong(direct, null));
  }

  @Test
  void emptyAndHeapBuffersAlwaysUseJava() {
    final byte[] data = randomBytes(73);
    final ByteBuffer heap = ByteBuffer.wrap(data).slice(3, 60).position(5).limit(58);
    for (final ByteBuffer view : new ByteBuffer[] {heap, heap.asReadOnlyBuffer()}) {
      assertJavaOnly(view, JAVA.hashBytes(data, 8, 53));
    }
    final ByteBuffer empty = ByteBuffer.allocateDirect(15).position(9).limit(9);
    assertJavaOnly(empty, JAVA.hashBytes(new byte[0]));
    assertJavaOnly(empty.asReadOnlyBuffer(), JAVA.hashBytes(new byte[0]));
  }

  @Test
  void fileBackedViewsStayOnCheckedJavaAccess(@TempDir final Path directory) throws IOException {
    final byte[] data = randomBytes(4096);
    final Path file = Files.write(directory.resolve("mapped"), data);
    try (final FileChannel channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
        final Arena arena = Arena.ofConfined()) {
      final ByteBuffer mapping = channel.map(FileChannel.MapMode.READ_WRITE, 0, data.length, arena).asByteBuffer();
      assertJavaOnly(mapping, JAVA.hashBytes(data));
      assertJavaOnly(mapping.slice(5, 800).asReadOnlyBuffer().position(3), JAVA.hashBytes(data, 8, 797));
      final ByteBuffer readOnly = channel.map(FileChannel.MapMode.READ_ONLY, 0, data.length);
      assertJavaOnly(readOnly.duplicate().position(7).limit(73), JAVA.hashBytes(data, 7, 66));
    }
  }

  @Test
  void inaccessibleBuffersFailAtThePublicEntryPoint() throws Exception {
    final ByteBuffer buffer;
    try (final Arena arena = Arena.ofConfined(); final var worker = Executors.newVirtualThreadPerTaskExecutor()) {
      buffer = arena.allocate(64).asByteBuffer().asReadOnlyBuffer();
      worker.submit(
          () -> assertThrows(WrongThreadException.class, () -> PageHasher.computeLong(buffer, HashAlgorithm.XXH3)))
            .get();
    }
    assertThrows(IllegalStateException.class, () -> PageHasher.computeLong(buffer, HashAlgorithm.XXH3));
  }

  @Test
  void fileChannelRejectsChangedPageBytesIncludingTheLastByte(@TempDir final Path directory) throws IOException {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder("checksums")
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .byteHandlerPipeline(new ByteHandlerPipeline())
                                                              .hashAlgorithm(HashAlgorithm.XXH3)
                                                              .verifyChecksumsOnRead(true)
                                                              .build();
    final PagePersister persister = new PagePersister();
    final IndirectPage page = new IndirectPage();
    page.getOrCreateReference(1).setKey(12345);
    final byte[] payload;
    try (final var out = Bytes.elasticHeapByteBuffer()) {
      persister.serializePage(config, out, page, SerializationType.DATA);
      payload = out.toByteArray();
    }
    final PageReference reference = new PageReference().setKey(IOStorage.DATA_REGION_START);
    reference.setHash(JAVA.hashBytes(payload));
    final int start = Math.toIntExact(reference.getKey()) + IOStorage.OTHER_BEACON;
    final ByteBuffer file = ByteBuffer.allocate(start + payload.length).order(ByteOrder.LITTLE_ENDIAN);
    file.position(Math.toIntExact(reference.getKey())).putInt(payload.length).put(payload);
    final Path path = Files.write(directory.resolve(IOStorage.FILENAME), file.array());
    final Path revisions = Files.createFile(directory.resolve(IOStorage.REVISIONS_FILENAME));

    try (final FileChannel data = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        final FileChannel index = FileChannel.open(revisions, StandardOpenOption.READ);
        final FileChannelReader reader = new FileChannelReader(data, index, config.byteHandlePipeline,
            SerializationType.DATA, persister, Caffeine.newBuilder().build())) {
      final IndirectPage original = assertInstanceOf(IndirectPage.class, reader.read(reference, config));
      assertEquals(12345L, original.referenceAt(1).getKey());
      for (final int offset : new int[] {payload.length / 2, payload.length - 1}) {
        final long location = start + offset;
        final byte originalByte = payload[offset];
        assertEquals(1, data.write(ByteBuffer.wrap(new byte[] {(byte) (originalByte ^ 1)}), location));
        final SirixCorruptionException error =
            assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config));
        assertEquals(reference.getKey(), error.getPageKey());
        assertEquals(JAVA.hashBytes(payload), reference.getHashAsLong());
        assertEquals(1, data.write(ByteBuffer.wrap(new byte[] {originalByte}), location));
        assertInstanceOf(IndirectPage.class, reader.read(reference, config));
      }
    }
  }

  private static void assertJavaOnly(final ByteBuffer buffer, final long expected) {
    final int position = buffer.position();
    final int limit = buffer.limit();
    assertEquals(expected, PageHasher.computeLong(buffer, HashAlgorithm.XXH3, UNEXPECTED));
    assertEquals(expected, PageHasher.computeLong(buffer, HashAlgorithm.XXH3));
    assertEquals(position, buffer.position());
    assertEquals(limit, buffer.limit());
  }

  private static byte[] randomBytes(final int size) {
    final byte[] bytes = new byte[size];
    new Random(131).nextBytes(bytes);
    return bytes;
  }
}
