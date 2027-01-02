package io.sirix.budget;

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
import io.sirix.index.vector.PageBackedVectorStore;
import io.sirix.index.vector.ReadOnlyPageBackedVectorStore;
import io.sirix.index.vector.hnsw.HnswGraph;
import io.sirix.index.vector.hnsw.HnswParams;
import io.sirix.index.vector.hnsw.InMemoryVectorStore;
import io.sirix.index.vector.hnsw.VectorStore;
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a search, an insertion and a deletion read of a vector index, whatever was deleted before.
 */
@Verifies("VER-504")
final class VectorIndexWorkBudgetTest {
  private static final int DIMENSION = 8;
  private static final int LEFT = 20;
  private static final int DELETED = 2_000;

  private final HnswParams params = HnswParams.defaults(DIMENSION, VectorDistanceType.L2);
  private final Random random = new Random(3);

  @Test
  void manyDeletedVectorsDoNotSlowASearchOrAnInsertionDown() {
    final CountingStore store = new CountingStore();
    final HnswGraph graph = new HnswGraph(store, params);
    for (int i = 0; i < DELETED + LEFT; i++) {
      graph.insert(store.createNode(i, vector(), level()));
    }
    // The first ones, among them those that most of the others were linked with.
    for (long key = 0; key < DELETED; key++) {
      graph.delete(key);
    }

    for (int i = 0; i < 20; i++) {
      store.reset();
      graph.searchKnn(vector(), 10);
      verifyBound(store, "search");
    }

    // The place of the new vector is found by the same search, on each of its layers.
    store.reset();
    graph.insert(store.createNode(0, vector(), 0));
    assertTrue(store.lists.size() <= LEFT + 1, "lists read by an insertion: " + store.lists.size());
    assertTrue(store.vectors.size() <= LEFT * params.mMax0(), "vectors read by an insertion: " + store.vectors.size());
  }

  @Test
  void aSearchStartsWhereItEndedOnTheLayerAboveAndStopsAtTheNearest() {
    final int between = 10;
    final int length = 400;
    final CountingStore store = new CountingStore();
    final HnswGraph graph = new HnswGraph(store, HnswParams.builder(DIMENSION, VectorDistanceType.L2).m(4).build());
    // A row of vectors, every tenth of them on the second layer. The first one is the entry point.
    for (int i = 0; i < length; i++) {
      graph.insert(store.createNode(i, inARow(i), i % between == 0
          ? 1
          : 0));
    }

    for (int i = 0; i < length; i++) {
      store.reset();
      assertArrayEquals(new long[] {i}, graph.searchKnn(inARow(i), 1, 1));
      assertTrue(store.lowestListsRead <= between, "lists read on the lowest layer: " + store.lowestListsRead);
      // Nothing is nearer than the vector itself, so the search stops there.
      assertEquals(i, store.lastLowestList);
    }
  }

  private static float[] inARow(final int place) {
    final float[] vector = new float[DIMENSION];
    vector[0] = place;
    return vector;
  }

  private void verifyBound(final CountingStore store, final String what) {
    int bound = 0;
    int listsBound = 0;
    for (int layer = 0; layer <= store.getMaxLevel(); layer++) {
      bound += LEFT * params.maxNeighbors(layer);
      listsBound += LEFT;
    }
    assertTrue(store.listsRead <= listsBound, "lists read by a " + what + ": " + store.listsRead);
    // One more is the entry point.
    assertTrue(store.vectorsRead <= bound + store.getMaxLevel() + 2,
        "vectors read by a " + what + ": " + store.vectorsRead);
    assertTrue(store.lists.size() <= LEFT, "a " + what + " followed a deleted vector");
  }

  @Test
  void aDeletionChangesOnlyItsSurroundings() {
    final CountingStore store = new CountingStore();
    final HnswGraph graph = new HnswGraph(store, params);
    final int size = 1_000;
    for (int i = 0; i < size; i++) {
      graph.insert(store.createNode(i, vector(), level()));
    }
    store.reset();
    for (long key = 0; key < size; key++) {
      graph.delete(key);
    }

    assertTrue(store.vectorsRead <= 100 * size, "vectors read by 1,000 deletions: " + store.vectorsRead);
    assertTrue(store.listsChanged <= 100 * size, "lists changed by 1,000 deletions: " + store.listsChanged);
  }

  @Test
  void aCopyOfAVectorDisplacesNoneOfTheOthers() {
    final CountingStore store = new CountingStore();
    final HnswGraph graph = new HnswGraph(store, params);
    final float[] vector = vector();
    for (int i = 0; i < 500; i++) {
      final long key = store.createNode(i, vector.clone(), 0);
      store.reset();
      graph.insert(key);
      if (i > params.mMax0()) {
        assertTrue(store.listsChanged <= 2, "lists changed by copy " + i + ": " + store.listsChanged);
      }
    }

    store.reset();
    assertEquals(10, graph.searchKnn(vector, 10).length);
    assertTrue(store.listsRead <= params.efSearch(), "lists read by a search: " + store.listsRead);
  }

  @Test
  void aVectorReadInARowIsAskedForOnce(@TempDir final Path directory) {
    final Path path = directory.resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final AtomicInteger records = new AtomicInteger();
        final PageBackedVectorStore store = new PageBackedVectorStore(
            counting(StorageEngineWriter.class, writer.getStorageEngineWriter(), records), 0, DIMENSION, "L2");
        store.initializeIndex(DatabaseType.JSON, 1);
        final long first = store.createNode(1, vector(), 0);
        final long second = store.createNode(2, vector(), 0);

        records.set(0);
        readInARow(store, first);
        assertEquals(1, records.get());
        store.setNeighbors(first, 0, new long[] {second}, 1);
        // A change is seen at once, also of the vector that was read last.
        assertEquals(1, store.getNeighborCount(first, 0));
        store.markDeleted(first);
        assertTrue(store.isDeleted(first));
        readInARow(store, second);
        assertEquals(2, records.get());
        writer.commit();

        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          final ReadOnlyPageBackedVectorStore stored = new ReadOnlyPageBackedVectorStore(
              counting(StorageEngineReader.class, reader.getStorageEngineReader(), records), 0, 1);
          records.set(0);
          readInARow(stored, first);
          assertTrue(stored.isDeleted(first));
          assertEquals(1, records.get());
          readInARow(stored, second);
          assertEquals(2, records.get());
        }
      }
    }
  }

  private static void readInARow(final VectorStore store, final long key) {
    store.getVector(key);
    store.isDeleted(key);
    store.getNeighbors(key, 0);
    store.getNeighborCount(key, 0);
    store.getMaxLayer(key);
  }

  private static <T> T counting(final Class<T> type, final T engine, final AtomicInteger records) {
    return type.cast(
        Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
          if (method.getName().equals("getRecord")) {
            records.incrementAndGet();
          }
          try {
            return method.invoke(engine, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        }));
  }

  private float[] vector() {
    final float[] vector = new float[DIMENSION];
    for (int i = 0; i < DIMENSION; i++) {
      vector[i] = random.nextFloat();
    }
    return vector;
  }

  private int level() {
    return (int) Math.floor(-Math.log(1 - random.nextDouble()) * params.mL());
  }

  private static final class CountingStore implements VectorStore {
    private final InMemoryVectorStore vectorStore = new InMemoryVectorStore(DIMENSION);
    private final Set<Long> vectors = new HashSet<>();
    private final Set<Long> lists = new HashSet<>();
    private int vectorsRead;
    private int listsRead;
    private int lowestListsRead;
    private long lastLowestList;
    private int listsChanged;

    private void reset() {
      vectors.clear();
      lists.clear();
      vectorsRead = 0;
      listsRead = 0;
      lowestListsRead = 0;
      listsChanged = 0;
    }

    @Override
    public float[] getVector(final long nodeKey) {
      vectorsRead++;
      vectors.add(nodeKey);
      return vectorStore.getVector(nodeKey);
    }

    @Override
    public long[] getNeighbors(final long nodeKey, final int layer) {
      listsRead++;
      if (layer == 0) {
        lowestListsRead++;
        lastLowestList = nodeKey;
      }
      lists.add(nodeKey);
      return vectorStore.getNeighbors(nodeKey, layer);
    }

    @Override
    public int getNeighborCount(final long nodeKey, final int layer) {
      return vectorStore.getNeighborCount(nodeKey, layer);
    }

    @Override
    public int getMaxLayer(final long nodeKey) {
      return vectorStore.getMaxLayer(nodeKey);
    }

    @Override
    public void setNeighbors(final long nodeKey, final int layer, final long[] neighbors, final int count) {
      listsChanged++;
      vectorStore.setNeighbors(nodeKey, layer, neighbors, count);
    }

    @Override
    public long createNode(final long documentNodeKey, final float[] vector, final int maxLayer) {
      return vectorStore.createNode(documentNodeKey, vector, maxLayer);
    }

    @Override
    public void updateEntryPoint(final long entryPointKey, final int maxLevel) {
      vectorStore.updateEntryPoint(entryPointKey, maxLevel);
    }

    @Override
    public long getEntryPointKey() {
      return vectorStore.getEntryPointKey();
    }

    @Override
    public int getMaxLevel() {
      return vectorStore.getMaxLevel();
    }

    @Override
    public int getDimension() {
      return vectorStore.getDimension();
    }

    @Override
    public void markDeleted(final long nodeKey) {
      vectorStore.markDeleted(nodeKey);
    }

    @Override
    public boolean isDeleted(final long nodeKey) {
      return vectorStore.isDeleted(nodeKey);
    }
  }
}
