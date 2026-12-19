package io.sirix.io;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixRevisionPrunedException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
final class CompactRevisionIndexTest {
  @Test
  void storageProvidersMustOptIntoHashRetention() {
    assertFalse(mock(IOStorage.class, CALLS_REAL_METHODS).retainRootHashes());
  }

  @Test
  void usesThePublishedOffsetsAndHashesTogether(@TempDir final Path dir) {
    final Path path = dir.resolve("roots");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final ResourceConfiguration config;
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storageType(StorageType.FILE_CHANNEL).build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.commit();
        writer.insertNumberValueAsFirstChild(7);
        writer.commit();
        config = session.getResourceConfig();
      }
    }
    final String key = "sirix.filechannel.compactRevisionIndex";
    final String previous = System.getProperty(key);
    final var holder = StorageType.getRevisionIndexHolder(config);
    holder.update(RevisionIndex.EMPTY);
    final var file =
        config.resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);
    final var cache = StorageType.CACHE_REPOSITORY.get(file);
    try {
      System.setProperty(key, "false");
      cache.synchronous().invalidateAll();
      final var standard = StorageType.FILE_CHANNEL.getInstance(config);
      try {
        assertFalse(standard.retainRootHashes());
        assertFalse(cache.asMap().isEmpty());
        assertEquals(0, holder.get().rootHash(1));
      } finally {
        standard.close();
      }
      System.setProperty(key, "true");
      holder.update(RevisionIndex.EMPTY);
      cache.synchronous().invalidateAll();
      final var storage = StorageType.FILE_CHANNEL.getInstance(config);
      try (var reader = storage.createReader()) {
        assertTrue(storage.retainRootHashes());
        assertTrue(cache.asMap().isEmpty());
        final var index = holder.get();
        final var recoveryIndex = IOStorage.readRevisionIndex(reader, 2);
        assertEquals(0, recoveryIndex.rootHash(2));
        assertEquals(index.getOffset(2), recoveryIndex.getOffset(2));
        for (int r = 0; r <= 2; r++) {
          final var data = reader.getRevisionFileData(r);
          assertNotEquals(0, index.rootHash(r));
          assertEquals(data.pageHash(), index.rootHash(r));
          assertEquals(data.offset(), index.getOffset(r));
          assertEquals(r, reader.readRevisionRootPage(r, config).getRevision());
        }
        holder.update(
            RevisionIndex.fromOwnedArrays(new long[] {1, 2}, new long[] {index.getOffset(0), index.getOffset(1)},
                new long[] {index.rootHash(0), index.rootHash(1) ^ 1L}));
        assertThrows(SirixCorruptionException.class, () -> reader.readRevisionRootPage(1, config));
        assertTrue(cache.asMap().isEmpty());
        holder.update(RevisionIndex.fromOwnedArrays(new long[] {1, 2},
            new long[] {index.getOffset(0), IOStorage.PRUNED_REVISION_OFFSET},
            new long[] {index.rootHash(0), IOStorage.PRUNED_REVISION_TAG}));
        assertThrows(SirixRevisionPrunedException.class, () -> reader.readRevisionRootPage(1, config));
        holder.update(index.truncateTo(1));
        assertEquals(2, reader.readRevisionRootPage(2, config).getRevision());
      } finally {
        storage.close();
      }
    } finally {
      holder.update(RevisionIndex.EMPTY);
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }
}
