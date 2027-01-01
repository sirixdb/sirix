package io.sirix.index.vector;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.vector.hnsw.HnswGraph;
import io.sirix.index.vector.hnsw.HnswParams;
import io.sirix.index.vector.hnsw.InMemoryVectorStore;
import io.sirix.index.vector.hnsw.VectorStore;
import io.sirix.index.vector.ops.DistanceFunction;
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The recall promised for the default parameters, compared with a search of all vectors. */
@Verifies("VER-503")
final class VectorIndexRecallAfterChangesTest {
  private static final double PROMISED = 0.95;
  private static final int K = 10;
  private static final int QUERIES = 100;
  private static final int CLUSTERS = 20;

  enum Spread {
    EVEN, CLUSTERS
  }

  @ParameterizedTest
  @CsvSource({"EVEN, 2", "EVEN, 16", "EVEN, 128", "CLUSTERS, 2", "CLUSTERS, 16", "CLUSTERS, 128"})
  void recallHoldsAfterEveryKindOfChangeByEuclideanDistance(final Spread spread, final int dimension) {
    changeAndVerify(VectorDistanceType.L2, spread, dimension, 1_000, 50);
  }

  @ParameterizedTest
  @CsvSource({"EVEN, 2", "EVEN, 16", "EVEN, 128", "CLUSTERS, 2", "CLUSTERS, 16", "CLUSTERS, 128"})
  void recallHoldsAfterEveryKindOfChangeByCosineDistance(final Spread spread, final int dimension) {
    changeAndVerify(VectorDistanceType.COSINE, spread, dimension, 1_000, 50);
  }

  @ParameterizedTest
  @CsvSource({"EVEN, 8", "EVEN, 128", "CLUSTERS, 8", "CLUSTERS, 128"})
  void recallHoldsAfterEveryKindOfChangeByInnerProduct(final Spread spread, final int dimension) {
    changeAndVerify(VectorDistanceType.INNER_PRODUCT, spread, dimension, 1_000, 50);
  }

  @Test
  void aWiderSearchHoldsTheRecallOfALargerIndex() {
    changeAndVerify(VectorDistanceType.L2, Spread.EVEN, 128, 2_000, 100);
  }

  @ParameterizedTest
  @ValueSource(ints = {32, 128})
  void recallHoldsWhenEachVectorIsThereFiveTimes(final int dimension) {
    final Vectors vectors = new Vectors(Spread.EVEN, dimension, 5);
    final Index index =
        new Index(new InMemoryVectorStore(dimension), VectorDistanceType.L2, dimension, 100, vectors.random);
    final List<float[]> copies = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      copies.addAll(Collections.nCopies(5, vectors.next()));
    }
    Collections.shuffle(copies, vectors.random);
    copies.forEach(index::insert);
    verify(index, vectors, "of vectors that are there five times");
  }

  @ParameterizedTest
  @EnumSource(Spread.class)
  void deletionsDoNotWearAnIndexOut(final Spread spread) {
    final int dimension = 32;
    double afterDeletions = 0;
    double newIndex = 0;
    final int seeds = 5;
    for (int seed = 1; seed <= seeds; seed++) {
      final Vectors vectors = new Vectors(spread, dimension, seed);
      final Index index =
          new Index(new InMemoryVectorStore(dimension), VectorDistanceType.L2, dimension, 50, vectors.random);
      index.insert(vectors, 1_500);
      index.deleteUntilLeft(150);
      final Index rebuilt =
          new Index(new InMemoryVectorStore(dimension), VectorDistanceType.L2, dimension, 50, vectors.random);
      index.left.values().forEach(rebuilt::insert);
      afterDeletions += recall(index, vectors, "after deleting 90 percent") / seeds;
      newIndex += recall(rebuilt, vectors, "of a new index") / seeds;
    }
    assertTrue(afterDeletions >= newIndex - 0.005, afterDeletions + " after deletions, " + newIndex + " when new");
  }

  private static void changeAndVerify(final VectorDistanceType distance, final Spread spread, final int dimension,
      final int size, final int efSearch) {
    final Vectors vectors = new Vectors(spread, dimension, 42);
    final Index index = new Index(new InMemoryVectorStore(dimension), distance, dimension, efSearch, vectors.random);

    index.insert(vectors, size);
    verify(index, vectors, "after inserting");
    index.deleteUntilLeft(size * 9 / 10);
    verify(index, vectors, "after deleting 10 percent");
    index.deleteUntilLeft(size / 2);
    verify(index, vectors, "after deleting 50 percent");
    index.deleteUntilLeft(size / 10);
    verify(index, vectors, "after deleting 90 percent");
    index.deleteUntilLeft(0);
    index.insert(vectors, size);
    verify(index, vectors, "after deleting everything and inserting again");
    for (final long key : List.copyOf(index.left.keySet())) {
      index.delete(key);
      index.insert(vectors, 1);
    }
    verify(index, vectors, "after replacing every vector");
  }

  @ParameterizedTest
  @EnumSource(Spread.class)
  void recallHoldsInEveryRevision(final Spread spread, @TempDir final Path directory) {
    final int commits = 20;
    final int dimension = 32;
    final Vectors vectors = new Vectors(spread, dimension, 7);
    final Map<Integer, Map<Long, float[]>> revisions = new TreeMap<>();
    final Path path = directory.resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        Map<Long, float[]> left = Map.of();
        for (int commit = 1; commit <= commits; commit++) {
          final PageBackedVectorStore store =
              new PageBackedVectorStore(writer.getStorageEngineWriter(), 0, dimension, "L2");
          if (commit == 1) {
            store.initializeIndex(DatabaseType.JSON, 1);
          } else {
            store.loadMetadata(1);
          }
          final Index index = new Index(store, VectorDistanceType.L2, dimension, 50, vectors.random);
          index.left.putAll(left);
          index.insert(vectors, 100);
          // Each commit but the first takes away more than half of what it adds.
          index.deleteUntilLeft(100 + 40 * (commit - 1));
          left = index.left;
          writer.commit();
          revisions.put(commit, left);
        }

        revisions.forEach((revision, expected) -> {
          try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
            final Index index = new Index(new ReadOnlyPageBackedVectorStore(reader.getStorageEngineReader(), 0, 1),
                VectorDistanceType.L2, dimension, 50, vectors.random);
            index.left.putAll(expected);
            verify(index, vectors, "in revision " + revision);
          }
        });
      }
    }
  }

  private static void verify(final Index index, final Vectors vectors, final String when) {
    final double recall = recall(index, vectors, when);
    assertTrue(recall >= PROMISED, "recall " + recall + " " + when);
  }

  private static double recall(final Index index, final Vectors vectors, final String when) {
    int found = 0;
    for (int i = 0; i < QUERIES; i++) {
      final float[] query = vectors.next();
      final float[] distances = new float[index.left.size()];
      int count = 0;
      for (final float[] vector : index.left.values()) {
        distances[count++] = index.distance.distance(query, vector);
      }
      Arrays.sort(distances);
      final long[] answer = index.graph.searchKnn(query, K);
      assertEquals(K, answer.length, when);
      for (final long key : answer) {
        // A vector as near as the tenth nearest is as good as that one.
        if (index.distance.distance(query, index.left.get(key)) <= distances[K - 1]) {
          found++;
        }
      }
    }
    return found / (double) (QUERIES * K);
  }

  /** A graph and the vectors that are not deleted from it. */
  private static final class Index {
    private final VectorStore store;
    private final HnswParams params;
    private final HnswGraph graph;
    private final DistanceFunction distance;
    private final Random random;
    private final Map<Long, float[]> left = new TreeMap<>();

    private Index(final VectorStore store, final VectorDistanceType distance, final int dimension, final int efSearch,
        final Random random) {
      this.store = store;
      this.params = HnswParams.builder(dimension, distance).efSearch(efSearch).build();
      this.graph = new HnswGraph(store, params);
      this.distance = distance.getDistanceFunction(dimension);
      this.random = random;
    }

    private void insert(final Vectors vectors, final int count) {
      for (int i = 0; i < count; i++) {
        insert(vectors.next());
      }
    }

    private void insert(final float[] vector) {
      // As HnswGraph.generateRandomLevel, from a fixed seed.
      final int level = (int) Math.floor(-Math.log(1 - random.nextDouble()) * params.mL());
      final long key = store.createNode(0, vector, level);
      graph.insert(key);
      left.put(key, vector);
    }

    private void delete(final long key) {
      graph.delete(key);
      left.remove(key);
    }

    private void deleteUntilLeft(final int count) {
      final List<Long> keys = new ArrayList<>(left.keySet());
      Collections.shuffle(keys, random);
      keys.subList(0, keys.size() - count).forEach(this::delete);
    }
  }

  private static final class Vectors {
    private final Random random;
    private final Spread spread;
    private final float[][] centers;

    private Vectors(final Spread spread, final int dimension, final long seed) {
      this.random = new Random(seed);
      this.spread = spread;
      this.centers = new float[CLUSTERS][dimension];
      for (final float[] center : centers) {
        for (int i = 0; i < dimension; i++) {
          center[i] = (float) random.nextGaussian(0, 10);
        }
      }
    }

    private float[] next() {
      final float[] center = centers[random.nextInt(CLUSTERS)];
      final float[] vector = new float[center.length];
      for (int i = 0; i < vector.length; i++) {
        vector[i] = spread == Spread.EVEN
            ? random.nextFloat()
            : center[i] + (float) random.nextGaussian();
      }
      return vector;
    }
  }
}
