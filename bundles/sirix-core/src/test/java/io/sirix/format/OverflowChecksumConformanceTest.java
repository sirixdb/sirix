/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.node.Bytes;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Read checksums from committed record pages and damage the images before the ordinary file reader.
 */
@Isolated
@Verifies("FMT-249")
final class OverflowChecksumConformanceTest {
  private static final String RESOURCE = ParentPageStores.RESOURCE;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void committedOverflowReferencesContainTheChecksumOfExactlyTheirStoredImage(final VersioningType versioning)
      throws IOException {
    final Path database = createStore(versioning);
    final List<PageReference> references = checkedReferences(database);
    assertTrue(references.size() >= 2);
  }

  @Test
  void everyChangedByteAndEveryBurstLengthIsRefusedBeforeDecoding() throws IOException {
    final Path database = createStore(VersioningType.SLIDING_SNAPSHOT);
    final Map<Long, StoredPage> images = images(database);
    final List<PageReference> references =
        checkedReferences(database).stream()
                                   .filter(reference -> images.get(reference.getKey()).image().length > 512)
                                   .sorted(Comparator.comparingLong(PageReference::getKey))
                                   .toList();
    assertTrue(references.size() >= 2);
    final ResourceConfiguration config = ParentPageStores.configuration(database);
    final Path file = directory.resolve("damage.data");
    try (
        FileChannel channel =
            FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FileChannelReader reader = new FileChannelReader(channel, mock(FileChannel.class), new ByteHandlerPipeline(),
            SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build())) {
      final SplittableRandom random = new SplittableRandom(0x13471L);
      for (int index = 0; index < 2; index++) {
        final PageReference reference = references.get(index);
        final byte[] image = images.get(reference.getKey()).image();
        final long offset = reference.getKey();
        putFrame(channel, offset, image);
        try (OverflowPage page = assertInstanceOf(OverflowPage.class, reader.read(reference, config))) {
          assertTrue(page.dataLength() > 512);
        }
        for (int at = 0; at < image.length; at++) {
          final byte damaged = (byte) (image[at] ^ random.nextInt(1, 256));
          put(channel, offset + Integer.BYTES + at, new byte[] {damaged});
          assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config), "byte " + at);
          put(channel, offset + Integer.BYTES + at, new byte[] {image[at]});
        }
        for (int length = 1; length <= 32; length++) {
          for (int trial = 0; trial < 32; trial++) {
            final byte[] damaged = image.clone();
            final int from = random.nextInt(image.length * Byte.SIZE - length + 1);
            for (int bit = 0; bit < length; bit++) {
              if (bit == 0 || bit == length - 1 || random.nextBoolean()) {
                final int position = from + bit;
                damaged[position / Byte.SIZE] ^= (byte) (1 << (position % Byte.SIZE));
              }
            }
            putFrame(channel, offset, damaged);
            assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config),
                "burst length " + length);
          }
        }
        putFrame(channel, offset, Arrays.copyOf(image, image.length - 1));
        assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config), "truncated image");
        final byte[] foreign = images.get(references.get(1 - index).getKey()).image();
        putFrame(channel, offset, foreign);
        assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config), "foreign valid image");
        putFrame(channel, offset, image);
        reader.read(reference, config).close();
      }
    }
  }

  @Test
  void zeroChecksumIsPresentAndChecked() throws IOException {
    final byte[] image = HexFormat.of().parseHex("09000004000000ae11d27d");
    final CRC32C crc = new CRC32C();
    crc.update(image);
    assertEquals(0, crc.getValue());
    final Path database = createStore(VersioningType.FULL);
    final ResourceConfiguration config = ParentPageStores.configuration(database);
    final PageReference reference = new PageReference().setKey(4096);
    reference.setOverflowHash(0);
    final Path file = directory.resolve("zero.data");
    try (
        FileChannel channel =
            FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FileChannelReader reader = new FileChannelReader(channel, mock(FileChannel.class), new ByteHandlerPipeline(),
            SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build())) {
      putFrame(channel, reference.getKey(), image);
      try (OverflowPage page = assertInstanceOf(OverflowPage.class, reader.read(reference, config))) {
        assertEquals(4, page.dataLength());
      }
      image[image.length - 1] ^= 1;
      putFrame(channel, reference.getKey(), image);
      assertThrows(SirixCorruptionException.class, () -> reader.read(reference, config));
      channel.truncate(reference.getKey() + Integer.BYTES + image.length - 1);
      assertThrows(SirixIOException.class, () -> reader.read(reference, config));
    }
  }

  private Path createStore(final VersioningType versioning) {
    final Path databasePath = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    final SplittableRandom random = new SplittableRandom(813L);
    final StringBuilder json = new StringBuilder("[");
    for (int value = 0; value < 3; value++) {
      if (value != 0) {
        json.append(',');
      }
      json.append('"');
      for (int i = 0; i < 2048; i++) {
        json.append((char) ('a' + random.nextInt(26)));
      }
      json.append('"');
    }
    json.append(']');
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        trx.commit();
        trx.moveToDocumentRoot();
        assertTrue(trx.moveToFirstChild());
        assertTrue(trx.moveToFirstChild());
        trx.setStringValue("updated");
        trx.commit();
      }
    }
    return databasePath;
  }

  private static List<PageReference> checkedReferences(final Path database) throws IOException {
    final ResourceConfiguration config = ParentPageStores.configuration(database);
    final Map<Long, StoredPage> images = images(database);
    final List<PageReference> result = new ArrayList<>();
    final Set<Long> seen = new HashSet<>();
    for (final StoredPage stored : images.values()) {
      if (stored.kind() != PageKind.KEYVALUELEAFPAGE && stored.kind() != PageKind.ROW_PAGE
          && stored.kind() != PageKind.NODE_HISTORY_PAGE) {
        continue;
      }
      try (KeyValueLeafPage leaf = assertInstanceOf(KeyValueLeafPage.class,
          new PagePersister().deserializePage(config, Bytes.wrapForRead(stored.image()), SerializationType.DATA))) {
        for (final PageReference reference : leaf.getReferencesMap().values()) {
          final StoredPage target = images.get(reference.getKey());
          assertEquals(PageKind.OVERFLOWPAGE, target.kind());
          final CRC32C crc = new CRC32C();
          crc.update(target.image());
          assertTrue(reference.hasHash());
          assertTrue(reference.usesOverflowChecksum());
          assertEquals(crc.getValue(), reference.getHashAsLong(), "overflow image at " + reference.getKey());
          if (seen.add(reference.getKey())) {
            result.add(new PageReference(reference));
          }
        }
      }
    }
    return result;
  }

  private static Map<Long, StoredPage> images(final Path database) throws IOException {
    final Map<Long, StoredPage> images = new HashMap<>();
    for (final StoredPage stored : ParentPageStores.pages(database)) {
      images.put(stored.offset(), stored);
    }
    return images;
  }

  private static void putFrame(final FileChannel channel, final long offset, final byte[] image) throws IOException {
    final ByteBuffer frame = ByteBuffer.allocate(Integer.BYTES + image.length).order(ByteOrder.LITTLE_ENDIAN);
    frame.putInt(image.length).put(image).flip();
    put(channel, offset, frame.array());
  }

  private static void put(final FileChannel channel, final long offset, final byte[] bytes) throws IOException {
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    long position = offset;
    while (buffer.hasRemaining()) {
      position += channel.write(buffer, position);
    }
  }
}
