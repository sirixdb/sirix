package io.sirix.index.changelog;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-237 and FMT-238 through real revisions: random slabs and flag changes, a revert, a reopen and
 * a crash with an unfinished commit, each compared with a map per revision.
 */
@Verifies("FMT-237")
@Verifies("FMT-238")
final class ChangeLogVersioningTest {
  private static final int COLUMNS = 5;
  private static final int RECORDS = 9000;
  private static final int REVISIONS = 12;
  private static final int REVERTED_TO = 4;

  private final List<TreeMap<Long, byte[]>> flags = new ArrayList<>(List.of(new TreeMap<>()));
  private final List<ChangeLogSlab> slabs = new ArrayList<>();
  private final Random random = new Random(7);
  private final byte[] kinds = ChangeLogTestData.kinds(random, COLUMNS);

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionReadsBackAfterRevertReopenAndCrash(final VersioningType versioning, @TempDir final Path directory)
      throws IOException {
    final Path path = directory.resolve("log");
    final Path crashed = directory.resolve("crashed");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("data")) {
        commitThenCrash(session, path, crashed);
        check(session);
      }
    }
    for (final Path store : List.of(path, crashed)) {
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          JsonResourceSession session = database.beginResourceSession("data")) {
        check(session);
      }
    }
  }

  private void commitThenCrash(final JsonResourceSession session, final Path path, final Path crashed)
      throws IOException {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      for (int revision = 1; revision <= REVISIONS; revision++) {
        if (revision == REVISIONS - 2) {
          writer.revertTo(REVERTED_TO);
          flags.add(new TreeMap<>(flags.get(REVERTED_TO)));
        } else {
          flags.add(new TreeMap<>(flags.getLast()));
        }
        change(writer, revision);
        writer.commit();
      }
      // Not committed: the copy is what a crash at this point leaves behind.
      flags.add(new TreeMap<>(flags.getLast()));
      change(writer, REVISIONS + 1);
      flags.removeLast();
      slabs.removeLast();
      copy(path, crashed);
      writer.rollback();
    }
  }

  private void change(final JsonNodeTrx writer, final int revision) {
    final TreeMap<Long, byte[]> model = flags.getLast();
    try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
      log.initialize(1, kinds);
      final int changes = revision == 1
          ? 4000
          : revision % 3 == 0
              ? 1
              : 200;
      for (int i = 0; i < changes; i++) {
        final long recordKey = random.nextInt(RECORDS) * 3L;
        final Row row = random.nextInt(4) == 0
            ? null
            : new Row(random.nextInt(5) != 0, COLUMNS);
        if (row != null) {
          for (int column = 0; column < COLUMNS; column++) {
            row.flags[column] = (byte) (random.nextInt(3) == 0
                ? random.nextInt(16)
                : ChangeLogSlab.PRESENT);
          }
        }
        log.provenance(recordKey, row);
        if (row == null || !row.exceptional()) {
          model.remove(recordKey);
        } else {
          final byte[] expected = new byte[COLUMNS + 1];
          expected[0] = (byte) (row.object
              ? 1
              : 2);
          for (int column = 0; column < COLUMNS; column++) {
            expected[column + 1] = (byte) (row.flags[column] & ~ChangeLogSlab.PRESENT);
          }
          model.put(recordKey, expected);
        }
      }
      if (revision == 6) {
        log.clearProvenance();
        model.clear();
      }
      final ChangeLogSlab slab = ChangeLogTestData.slab(random, 0, revision, kinds, revision % 3 == 0
          ? 1
          : 300);
      log.write(slab);
      slabs.add(slab);
    }
  }

  private void check(final JsonResourceSession session) {
    assertEquals(REVISIONS, session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= REVISIONS; revision++) {
      try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
        ChangeLogTestData.assertSameContent(slabs.get(revision - 1), ChangeLogStorage.read(reader, 0, revision));
      }
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(revision);
        final TreeMap<Long, byte[]> model = flags.get(revision);
        try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
          for (long recordKey = 0; recordKey < RECORDS * 3L; recordKey++) {
            assertArrayEquals(model.get(recordKey), log.provenance(recordKey),
                "record " + recordKey + " of " + revision);
          }
        }
        writer.rollback();
      }
    }
  }

  /**
   * The files of an open database without its lock file, which Windows does not let a second handle
   * read.
   */
  private static void copy(final Path source, final Path target) throws IOException {
    try (Stream<Path> paths = Files.walk(source)) {
      paths.filter(path -> !path.endsWith(".lock")).forEach(path -> {
        try {
          Files.copy(path, target.resolve(source.relativize(path)));
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
      });
    }
  }
}
