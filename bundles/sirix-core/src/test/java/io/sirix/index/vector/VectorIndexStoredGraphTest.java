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
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A stored index has the links, layers and entry point of the same index in memory, for which
 * {@code HnswGraphDeletionPropertyTest} checks that they hold it together.
 */
@Verifies("VER-501")
final class VectorIndexStoredGraphTest {
  private static final int DIMENSION = 3;
  private static final int LAYERS = 3;
  private static final HnswParams PARAMS = HnswParams.builder(DIMENSION, VectorDistanceType.L2).m(3).mMax0(4).build();

  @TempDir
  private Path directory;

  @Test
  void aStoredIndexHasTheSameGraphAsOneInMemory() {
    final Path path = directory.resolve("vectors");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final InMemoryVectorStore inMemory = new InMemoryVectorStore(DIMENSION);
        final PageBackedVectorStore stored =
            new PageBackedVectorStore(writer.getStorageEngineWriter(), 0, DIMENSION, "L2");
        stored.initializeIndex(DatabaseType.JSON, 1);

        final HnswGraph expected = new HnswGraph(inMemory, PARAMS);
        final HnswGraph actual = new HnswGraph(stored, PARAMS);
        final List<Long> keys = new ArrayList<>();
        final List<Long> storedKeys = new ArrayList<>();
        final Random random = new Random(11);
        for (int i = 0; i < 100; i++) {
          final float[] vector = {random.nextFloat(), random.nextFloat(), random.nextFloat()};
          final int layer = random.nextInt(LAYERS);
          keys.add(inMemory.createNode(i, vector, layer));
          storedKeys.add(stored.createNode(i, vector, layer));
          expected.insert(keys.get(i));
          actual.insert(storedKeys.get(i));
        }
        assertSameGraph(inMemory, keys, stored, storedKeys);

        final List<Integer> order = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++) {
          order.add(i);
        }
        Collections.shuffle(order, random);
        for (final int i : order.subList(0, 98)) {
          expected.delete(keys.get(i));
          actual.delete(storedKeys.get(i));
          assertSameGraph(inMemory, keys, stored, storedKeys);
        }
        writer.commit();

        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertSameGraph(inMemory, keys,
              new ReadOnlyPageBackedVectorStore(reader.getStorageEngineReader(), 0, stored.getMetadataNodeKey()),
              storedKeys);
        }
      }
    }
  }

  private static void assertSameGraph(final VectorStore expected, final List<Long> keys, final VectorStore actual,
      final List<Long> storedKeys) {
    assertEquals(expected.getMaxLevel(), actual.getMaxLevel());
    assertEquals(keys.indexOf(expected.getEntryPointKey()), storedKeys.indexOf(actual.getEntryPointKey()));
    assertTrue(storedKeys.contains(actual.getEntryPointKey()));
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.get(i);
      final long storedKey = storedKeys.get(i);
      assertEquals(expected.isDeleted(key), actual.isDeleted(storedKey));
      assertEquals(expected.getMaxLayer(key), actual.getMaxLayer(storedKey));
      for (int layer = 0; layer <= expected.getMaxLayer(key); layer++) {
        assertEquals(links(expected, key, layer, keys), links(actual, storedKey, layer, storedKeys));
      }
    }
  }

  /** The positions of the vectors a vector is linked to. A list has no order: it is stored by key. */
  private static Set<Integer> links(final VectorStore store, final long key, final int layer, final List<Long> keys) {
    final long[] links = store.getNeighbors(key, layer);
    final Set<Integer> positions = new TreeSet<>();
    for (int i = 0; i < store.getNeighborCount(key, layer); i++) {
      assertTrue(positions.add(keys.indexOf(links[i])), "linked twice");
    }
    return positions;
  }
}
