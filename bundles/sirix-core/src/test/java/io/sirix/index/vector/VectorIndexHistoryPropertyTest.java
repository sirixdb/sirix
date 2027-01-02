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
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.Tuple;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Random histories of a stored vector index: each revision finds what a map of its vectors holds.
 */
@Verifies("VER-501")
final class VectorIndexHistoryPropertyTest {
  private static final IndexDef INDEX = IndexDefs.createVectorIdxDef(1, "L2", Set.of(), 2, 6, 0, IndexDef.DbType.JSON);
  private static final VectorIndex VECTORS = new JsonVectorIndexImpl();

  enum Action {
    INSERT, DELETE, COMMIT, REVERT, ROLLBACK
  }

  record Step(Action action, int number) {
  }

  /**
   * The documents of the vectors that are not deleted by the key of the vector, and the next free
   * key.
   */
  record State(TreeMap<Long, Long> documents, long nextKey) {
    State insert(final long document) {
      final TreeMap<Long, Long> changed = new TreeMap<>(documents);
      changed.put(nextKey, document);
      return new State(changed, nextKey + 1);
    }

    State delete(final long key) {
      final TreeMap<Long, Long> changed = new TreeMap<>(documents);
      changed.remove(key);
      return new State(changed, nextKey);
    }
  }

  @Property(tries = 40, shrinking = ShrinkingMode.BOUNDED)
  void eachRevisionFindsItsVectors(@ForAll final VersioningType versioning,
      @ForAll("histories") final List<Step> history) throws IOException {
    final Path path = Files.createTempDirectory("vector-history").resolve("database");
    final TreeMap<Integer, State> revisions = new TreeMap<>();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
        try (JsonResourceSession session = database.beginResourceSession("r");
            JsonNodeTrx writer = session.beginNodeTrx()) {
          run(history, session, writer, revisions);
          verify(session, revisions);
        }
      }
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession("r")) {
        verify(session, revisions);
      }
    } finally {
      Databases.removeDatabase(path);
      Files.deleteIfExists(path.getParent());
    }
  }

  private static void run(final List<Step> history, final JsonResourceSession session, final JsonNodeTrx writer,
      final TreeMap<Integer, State> revisions) {
    VECTORS.createIndex(writer.getStorageEngineWriter(), INDEX, DatabaseType.JSON);
    // Key 0 is the root of the index and key 1 its description.
    State state = new State(new TreeMap<>(), 2);
    writer.commit();
    revisions.put(session.getMostRecentRevisionNumber(), state);

    long document = 0;
    for (final Step step : history) {
      switch (step.action) {
        case INSERT -> {
          VECTORS.insertVector(writer.getStorageEngineWriter(), INDEX, ++document, new float[] {step.number % 25});
          state = state.insert(document);
        }
        case DELETE -> {
          if (!state.documents.isEmpty()) {
            final long key = List.copyOf(state.documents.keySet()).get(step.number % state.documents.size());
            VECTORS.deleteVector(writer.getStorageEngineWriter(), INDEX, key);
            state = state.delete(key);
          }
        }
        case COMMIT -> {
          writer.commit();
          revisions.put(session.getMostRecentRevisionNumber(), state);
        }
        case REVERT -> {
          final int revision = List.copyOf(revisions.keySet()).get(step.number % revisions.size());
          writer.rollback();
          writer.revertTo(revision);
          state = revisions.get(revision);
        }
        case ROLLBACK -> {
          writer.rollback();
          state = revisions.lastEntry().getValue();
        }
      }
    }
    writer.commit();
    revisions.put(session.getMostRecentRevisionNumber(), state);
  }

  private static void verify(final JsonResourceSession session, final TreeMap<Integer, State> revisions) {
    revisions.forEach((revision, state) -> {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        final int width = Math.max(1, state.documents.size());
        for (final float query : new float[] {-1, 12.5f, 30}) {
          final VectorSearchResult found =
              VECTORS.searchKnn(reader.getStorageEngineReader(), INDEX, new float[] {query}, width, width);
          final Set<Long> documents = new TreeSet<>();
          for (int i = 0; i < found.count(); i++) {
            documents.add(found.nodeKeyAt(i));
          }
          assertEquals(new TreeSet<>(state.documents.values()), documents, "revision " + revision);
          assertEquals(state.documents.size(), found.count(), "revision " + revision);
        }
      }
    });
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    final Arbitrary<Action> action = Arbitraries.frequency(Tuple.of(10, Action.INSERT), Tuple.of(7, Action.DELETE),
        Tuple.of(4, Action.COMMIT), Tuple.of(1, Action.REVERT), Tuple.of(1, Action.ROLLBACK));
    return Combinators.combine(action, Arbitraries.integers().between(0, 1_000))
                      .as(Step::new)
                      .list()
                      .ofMinSize(5)
                      .ofMaxSize(80);
  }
}
