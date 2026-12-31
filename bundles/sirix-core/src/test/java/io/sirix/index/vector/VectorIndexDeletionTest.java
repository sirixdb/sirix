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
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** What a search finds after deletions, and in a revision that does not have the index. */
final class VectorIndexDeletionTest {
  /** Key 0 is the root of the index and key 1 its description. */
  private static final long FIRST_VECTOR = 2;

  @TempDir
  Path directory;

  private final VectorIndex vectors = new JsonVectorIndexImpl();
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx writer;

  @AfterEach
  void close() {
    writer.close();
    session.close();
    database.close();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("VER-501")
  void vectorsInsertedAfterTheOnlyOneWasDeletedAreFound(final VersioningType versioning) {
    open(versioning);
    vectors.createIndex(writer.getStorageEngineWriter(), index(0), DatabaseType.JSON);
    insert(1);
    delete(FIRST_VECTOR);
    insert(2);
    insert(3);
    insert(4);
    writer.commit();

    assertEquals(List.of(2L, 3L, 4L), findInRevision(1, 0));
  }

  @Test
  @Verifies("VER-501")
  void anIndexThatWasEmptiedInACommitStartsAgainInTheNext() {
    open(VersioningType.SLIDING_SNAPSHOT);
    vectors.createIndex(writer.getStorageEngineWriter(), index(0), DatabaseType.JSON);
    for (int document = 1; document <= 5; document++) {
      insert(document);
    }
    writer.commit();
    for (int vector = 0; vector < 5; vector++) {
      delete(FIRST_VECTOR + vector);
    }
    writer.commit();
    insert(6);
    insert(7);
    writer.commit();

    assertEquals(List.of(1L, 2L, 3L, 4L, 5L), findInRevision(1, 0));
    assertEquals(List.of(), findInRevision(2, 0));
    assertEquals(List.of(6L, 7L), findInRevision(3, 0));
  }

  @Test
  @Verifies("VER-501")
  void deletingADeletedVectorChangesNothing() {
    open(VersioningType.SLIDING_SNAPSHOT);
    vectors.createIndex(writer.getStorageEngineWriter(), index(0), DatabaseType.JSON);
    insert(1);
    insert(2);
    insert(3);
    delete(FIRST_VECTOR);
    delete(FIRST_VECTOR);

    assertEquals(List.of(2L, 3L), find(writer.getStorageEngineWriter(), 0));
    final VectorIndexMetadataNode description = writer.getStorageEngineWriter().getRecord(1, IndexType.VECTOR, 0);
    assertEquals(2, description.getNodeCount());
  }

  @Test
  @Verifies("VER-501")
  void anIndexWithASingleLinkPerVectorIsRefused() {
    open(VersioningType.SLIDING_SNAPSHOT);
    final IndexDef single = IndexDefs.createVectorIdxDef(1, "L2", Set.of(), 1, 200, 0, IndexDef.DbType.JSON);
    vectors.createIndex(writer.getStorageEngineWriter(), single, DatabaseType.JSON);

    final StorageEngineWriter engine = writer.getStorageEngineWriter();
    final float[] vector = {1};
    final IllegalArgumentException refusal =
        assertThrows(IllegalArgumentException.class, () -> vectors.insertVector(engine, single, 1, vector));
    assertEquals("m must be at least 2: 1", refusal.getMessage());
  }

  @Test
  @Verifies("VER-502")
  void aRevisionWithoutTheIndexFindsNothing() {
    open(VersioningType.SLIDING_SNAPSHOT);
    assertEquals(List.of(), find(writer.getStorageEngineWriter(), 0));
    writer.insertArrayAsFirstChild();
    writer.commit();
    vectors.createIndex(writer.getStorageEngineWriter(), index(0), DatabaseType.JSON);
    insert(1);
    assertEquals(List.of(1L), find(writer.getStorageEngineWriter(), 0));
    assertEquals(List.of(), find(writer.getStorageEngineWriter(), 1));
    writer.commit();

    assertEquals(List.of(), findInRevision(1, 0));
    assertEquals(List.of(1L), findInRevision(2, 0));
    // Beside another vector index: within its page of roots, and past what the page holds so far.
    assertEquals(List.of(), findInRevision(2, 1));
    assertEquals(List.of(), findInRevision(2, 9));
  }

  @Test
  @Verifies("VER-502")
  void anIndexThatWasNotCreatedRefusesChanges() {
    open(VersioningType.SLIDING_SNAPSHOT);
    assertEquals("Vector index 0 was not created",
        assertThrows(IllegalStateException.class, () -> insert(1)).getMessage());
    vectors.createIndex(writer.getStorageEngineWriter(), index(1), DatabaseType.JSON);
    assertEquals("Vector index 0 was not created",
        assertThrows(IllegalStateException.class, () -> delete(FIRST_VECTOR)).getMessage());
  }

  private void open(final VersioningType versioning) {
    final Path path = directory.resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
    session = database.beginResourceSession("r");
    writer = session.beginNodeTrx();
  }

  private void insert(final int document) {
    vectors.insertVector(writer.getStorageEngineWriter(), index(0), document, new float[] {document});
  }

  private void delete(final long vector) {
    vectors.deleteVector(writer.getStorageEngineWriter(), index(0), vector);
  }

  private List<Long> findInRevision(final int revision, final int index) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return find(reader.getStorageEngineReader(), index);
    }
  }

  /** The documents found, those of the smallest vectors first. */
  private List<Long> find(final StorageEngineReader engine, final int index) {
    final VectorSearchResult found = vectors.searchKnn(engine, index(index), new float[] {0}, 10);
    return IntStream.range(0, found.count()).mapToObj(found::nodeKeyAt).toList();
  }

  private static IndexDef index(final int number) {
    return IndexDefs.createVectorIdxDef(1, "L2", Set.of(), number, IndexDef.DbType.JSON);
  }
}
