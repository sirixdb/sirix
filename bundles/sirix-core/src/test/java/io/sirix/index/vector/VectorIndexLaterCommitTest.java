package io.sirix.index.vector;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.util.Set;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
    final var path = directory.toPath().resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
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
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("r")) {
      verify(session);
    }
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
