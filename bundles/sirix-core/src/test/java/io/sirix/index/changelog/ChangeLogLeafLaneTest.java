package io.sirix.index.changelog;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Planned tests of FMT-229. They need the leaf mode that stores a HOT leaf as integer lanes. The
 * census has to learn that mode before {@link #leavesMeetTheBound} can pass.
 */
@Disabled("FMT-229 is planned: HOT leaves cannot be stored as integer lanes yet")
final class ChangeLogLeafLaneTest {
  private static final int BLOCKS = 700;
  private static final int REVISIONS = 6;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void leavesMeetTheBound(final VersioningType versioning, @TempDir final Path directory) throws IOException {
    final Path path = build(versioning, directory);
    final long excess = ChangeLogCensusMain.worstExcess(path.resolve("resources/data/data/sirix.data"));
    assertTrue(excess <= 0, "a leaf exceeds the bound by " + excess + " bytes");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void slotsReadBackFromACachedLeafThatStaysEncoded(final VersioningType versioning, @TempDir final Path directory) {
    final Path path = build(versioning, directory);
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        StorageEngineReader storage = session.beginStorageEngineReader(REVISIONS);
        HOTTrieReader reader = new HOTTrieReader(storage)) {
      final var root = Objects.requireNonNull(
          storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0));
      for (int pass = 0; pass < 2; pass++) {
        for (int block = 0; block < BLOCKS; block++) {
          assertArrayEquals(value(block, block % REVISIONS + 1), ChangeLogStorage.read(reader, root, key(block)));
          final HOTLeafPage leaf = Objects.requireNonNull(reader.currentLeafPage());
          assertTrue(leaf.hasPackedBody(), "the cache holds the leaf as it is stored");
        }
      }
    }
  }

  private static Path build(final VersioningType versioning, final Path directory) {
    final Path path = directory.resolve("log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        for (int revision = 1; revision <= REVISIONS; revision++) {
          try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
            log.initialize(1, new byte[] {ChangeLogSlab.LONG});
            for (int block = 0; block < BLOCKS; block++) {
              if (block % REVISIONS + 1 == revision || revision == 1) {
                log.put(key(block), value(block, revision));
              }
            }
            log.write(ChangeLogTestData.slab(new Random(revision), 0, revision, new byte[] {ChangeLogSlab.LONG}, 900));
          }
          writer.commit();
        }
      }
    }
    return path;
  }

  /** The keys and typical value sizes of flag blocks. */
  private static byte[] key(final int block) {
    return ByteBuffer.allocate(10).putLong(1L << 56 | block * 3L).putShort((short) 0).array();
  }

  private static byte[] value(final int block, final int revision) {
    final byte[] value = new byte[60 + block % 40];
    new Random(block * 31L + revision).nextBytes(value);
    return value;
  }
}
