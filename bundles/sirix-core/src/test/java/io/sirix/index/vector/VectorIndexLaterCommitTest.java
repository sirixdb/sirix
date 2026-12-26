package io.sirix.index.vector;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.page.VectorPage;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.io.File;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

/** Vectors of every commit are stored, and an older revision keeps finding its own only. */
final class VectorIndexLaterCommitTest {
  private static final int COMMITS = 8;
  /** More than the four that a page keeps in its smallest form. */
  private static final int INDEXES = 6;
  private static final int DIMENSION = 2;

  @TempDir
  File directory;

  private final VectorIndex vectors = new JsonVectorIndexImpl();
  private final IndexDef[] definitions =
      IntStream.range(0, INDEXES).mapToObj(VectorIndexLaterCommitTest::definition).toArray(IndexDef[]::new);

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void eachRevisionFindsTheVectorsInsertedUpToIt(final VersioningType versioning) {
    try (Database<JsonResourceSession> database = databaseWithResource(versioning)) {
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        for (int commit = 1; commit <= COMMITS; commit++) {
          // Each further index is created beside those that an earlier revision holds.
          for (int index = 0; index < definitions.length && index < commit; index++) {
            if (commit == index + 1) {
              vectors.createIndex(writer.getStorageEngineWriter(), definitions[index], DatabaseType.JSON);
            }
            vectors.insertVector(writer.getStorageEngineWriter(), definitions[index], document(commit, index),
                vector(commit));
          }
          writer.commit();
        }
        verify(session);
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.toPath().resolve("vectors"));
        JsonResourceSession session = database.beginResourceSession("r")) {
      verify(session);
    }
  }

  /** More vectors than one record page holds, so a later commit gives the index a further level. */
  @Test
  void anIndexThatGrowsInALaterCommitKeepsEveryVector() {
    final int perCommit = Constants.NDP_NODE_COUNT * 2 / 3;
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), definitions[0], DatabaseType.JSON);
      for (int commit = 0; commit < 3; commit++) {
        for (int vector = 1; vector <= perCommit; vector++) {
          final int position = commit * perCommit + vector;
          vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], position, vector(position));
        }
        writer.commit();
      }
      for (int revision = 1; revision <= 3; revision++) {
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          final StorageEngineReader engine = reader.getStorageEngineReader();
          for (int position = 1; position <= 3 * perCommit; position++) {
            // Key 0 is the root of the index and key 1 its description.
            final VectorNode stored = engine.getRecord(position + 1, IndexType.VECTOR, 0);
            assertEquals(position <= revision * perCommit, stored != null, "revision " + revision + ", " + position);
            if (stored != null) {
              assertEquals(position, stored.getDocumentNodeKey());
            }
          }
        }
      }
    }
  }

  /** The numbers of the indexes are the caller's choice: neither gapless nor created in order. */
  @Test
  void indexesWhoseNumbersHaveGapsKeepTheVectorsOfLaterCommits() {
    final IndexDef[] gapped = {definition(9), definition(2), definition(70)};
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int commit = 1; commit <= 3; commit++) {
        for (int index = 0; index < gapped.length; index++) {
          if (commit == 1) {
            vectors.createIndex(writer.getStorageEngineWriter(), gapped[index], DatabaseType.JSON);
          }
          vectors.insertVector(writer.getStorageEngineWriter(), gapped[index], document(commit, index), vector(commit));
        }
        writer.commit();
      }
      for (int revision = 1; revision <= 3; revision++) {
        for (int index = 0; index < gapped.length; index++) {
          final int number = index;
          assertEquals(
              IntStream.rangeClosed(1, revision)
                       .mapToObj(commit -> document(commit, number))
                       .collect(Collectors.toSet()),
              documents(session, revision, gapped[index]), "revision " + revision + ", index " + gapped[index].getID());
        }
      }
    }
  }

  /** The first commit already gives the index two levels, which the page has to keep as well. */
  @Test
  void anIndexWithAHighNumberKeepsItsLevels() {
    final int stored = Constants.NDP_NODE_COUNT * 3 / 2;
    final IndexDef high = definition(7);
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), high, DatabaseType.JSON);
      for (int position = 1; position <= stored; position++) {
        vectors.insertVector(writer.getStorageEngineWriter(), high, position, vector(position));
      }
      writer.commit();
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
        for (int position = 1; position <= stored; position++) {
          final VectorNode vector = reader.getStorageEngineReader().getRecord(position + 1, IndexType.VECTOR, 7);
          assertEquals(position, vector.getDocumentNodeKey());
        }
      }
    }
  }

  /**
   * The writer hands out the page that its commit writes, and a reader keeps the one of its revision.
   */
  @Test
  void aChangeToThePageOfTheIndexesBelongsToTheCommitThatMakesIt() {
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), definitions[0], DatabaseType.JSON);
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 1, vector(1));
      writer.commit();

      // Nothing else touches the index in this commit, so only the getter can have copied the page.
      final StorageEngineWriter engine = writer.getStorageEngineWriter();
      engine.getVectorPage(engine.getActualRevisionRootPage()).incrementAndGetMaxNodeKey(0);
      writer.commit();

      // Key 0 is the root of the index, key 1 its description and key 2 the vector.
      assertEquals(2, highestKey(session, 1));
      assertEquals(3, highestKey(session, 2));
    }
  }

  /** Such an index was stored before the repair. A new vector must not replace its description. */
  @Test
  void anIndexStoredWithoutItsHighestKeyRefusesAVector() {
    final StorageEngineWriter writer = mock(StorageEngineWriter.class);
    when(writer.getRecord(1L, IndexType.VECTOR, 0)).thenReturn(new VectorIndexMetadataNode(1L, DIMENSION, "L2", 1));
    when(writer.getVectorPage(any())).thenReturn(new VectorPage());

    assertThrows(IllegalStateException.class, () -> vectors.insertVector(writer, definitions[0], 1, vector(1)));
    Mockito.verify(writer, never()).createRecord(any(), any(), anyInt());
  }

  @Test
  void aVectorThatALaterCommitDeletesIsGoneFromThenOn() {
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), definitions[0], DatabaseType.JSON);
      for (int vector = 1; vector <= 3; vector++) {
        vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], vector, vector(vector));
      }
      writer.commit();
      vectors.deleteVector(writer.getStorageEngineWriter(), definitions[0], 3);
      writer.commit();

      assertEquals(Set.of(1L, 2L, 3L), documents(session, 1));
      assertEquals(Set.of(1L, 3L), documents(session, 2));
    }
  }

  @Test
  void aCommitAfterARevertContinuesFromTheRevertedVectors() {
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), definitions[0], DatabaseType.JSON);
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 1, vector(1));
      writer.commit();
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 2, vector(2));
      writer.commit();
      writer.revertTo(1);
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 3, vector(3));
      writer.commit();

      assertEquals(Set.of(1L), documents(session, 1));
      assertEquals(Set.of(1L, 2L), documents(session, 2));
      assertEquals(Set.of(1L, 3L), documents(session, 3));
    }
  }

  @Test
  void aRollbackLeavesTheCommittedVectors() {
    try (Database<JsonResourceSession> database = databaseWithResource(VersioningType.SLIDING_SNAPSHOT);
        JsonResourceSession session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      vectors.createIndex(writer.getStorageEngineWriter(), definitions[0], DatabaseType.JSON);
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 1, vector(1));
      writer.commit();
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 2, vector(2));
      writer.rollback();
      vectors.insertVector(writer.getStorageEngineWriter(), definitions[0], 3, vector(3));
      writer.commit();

      assertEquals(Set.of(1L), documents(session, 1));
      assertEquals(Set.of(1L, 3L), documents(session, 2));
    }
  }

  private static long highestKey(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader engine = reader.getStorageEngineReader();
      return engine.getVectorPage(engine.getActualRevisionRootPage()).getMaxNodeKey(0);
    }
  }

  private Set<Long> documents(final JsonResourceSession session, final int revision) {
    return documents(session, revision, definitions[0]);
  }

  private Set<Long> documents(final JsonResourceSession session, final int revision, final IndexDef index) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final VectorSearchResult found = vectors.searchKnn(reader.getStorageEngineReader(), index, vector(0), COMMITS);
      return IntStream.range(0, found.count()).mapToObj(found::nodeKeyAt).collect(Collectors.toSet());
    }
  }

  private Database<JsonResourceSession> databaseWithResource(final VersioningType versioning) {
    final Path path = directory.toPath().resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
    return database;
  }

  private void verify(final JsonResourceSession session) {
    for (int revision = 1; revision <= COMMITS; revision++) {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        for (int index = 0; index < definitions.length && index < revision; index++) {
          for (int commit = index + 1; commit <= COMMITS; commit++) {
            final VectorSearchResult found =
                vectors.searchKnn(reader.getStorageEngineReader(), definitions[index], vector(commit), COMMITS);
            assertEquals(revision - index, found.count(), "revision " + revision + ", index " + index);
            // The vectors lie on a line, so the last one inserted is the nearest to every later one.
            assertEquals(document(Math.min(commit, revision), index), found.nodeKeyAt(0),
                "revision " + revision + ", index " + index);
          }
        }
      }
    }
  }

  private static long document(final int commit, final int index) {
    return 100L * (index + 1) + commit;
  }

  private static float[] vector(final int commit) {
    return new float[] {commit, 1};
  }

  private static IndexDef definition(final int number) {
    return IndexDefs.createVectorIdxDef(DIMENSION, "L2", Set.of(), number, IndexDef.DbType.JSON);
  }
}
