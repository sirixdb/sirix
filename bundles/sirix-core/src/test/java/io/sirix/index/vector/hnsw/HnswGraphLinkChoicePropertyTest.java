package io.sirix.index.vector.hnsw;

import io.sirix.index.vector.ops.DistanceFunction;
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Which vectors a new one is linked with, against a choice from all vectors of the index. */
@Verifies("VER-503")
final class HnswGraphLinkChoicePropertyTest {
  private static final int DIMENSION = 3;
  private static final int EF_CONSTRUCTION = 40;

  @Property(tries = 300)
  void aNewVectorIsLinkedWithTheNearestInDifferentDirections(@ForAll final long seed,
      @ForAll @IntRange(min = 3, max = 8) final int bound,
      @ForAll @IntRange(min = 1, max = EF_CONSTRUCTION) final int size, @ForAll final VectorDistanceType distance) {
    final Random random = new Random(seed);
    final InMemoryVectorStore store = new InMemoryVectorStore(DIMENSION);
    final HnswGraph graph = new HnswGraph(store,
        HnswParams.builder(DIMENSION, distance).mMax0(bound).efConstruction(EF_CONSTRUCTION).build());
    final Map<Long, float[]> left = new TreeMap<>();
    for (int i = 0; i < 2 * size; i++) {
      final float[] vector = {random.nextFloat(-1, 1), random.nextFloat(-1, 1), random.nextFloat(-1, 1)};
      final long key = store.createNode(i, vector, 0);
      graph.insert(key);

      final Set<Long> links = links(store, key);
      final Set<Long> expected = choose(left, vector, distance.getDistanceFunction(DIMENSION), bound);
      if (left.isEmpty() || expected.stream().anyMatch(other -> links(store, other).contains(key))) {
        assertEquals(expected, links);
      }
      left.put(key, vector);
      if (left.size() == size) {
        final long deleted = List.copyOf(left.keySet()).get(random.nextInt(size));
        graph.delete(deleted);
        left.remove(deleted);
      }
    }
  }

  private static Set<Long> choose(final Map<Long, float[]> vectors, final float[] added,
      final DistanceFunction distance, final int bound) {
    final List<Long> nearestFirst = new ArrayList<>(vectors.keySet());
    nearestFirst.sort(Comparator.comparingDouble(key -> distance.distance(added, vectors.get(key))));
    final List<Long> diverse = new ArrayList<>();
    for (final long key : nearestFirst) {
      final float[] vector = vectors.get(key);
      if (diverse.stream()
                 .allMatch(
                     taken -> distance.distance(vector, vectors.get(taken)) >= distance.distance(added, vector))) {
        diverse.add(key);
      }
    }
    final Set<Long> chosen = new HashSet<>();
    addUntil(bound, chosen, diverse);
    addUntil(bound, chosen, nearestFirst);
    return chosen;
  }

  private static void addUntil(final int size, final Set<Long> chosen, final Collection<Long> keys) {
    for (final long key : keys) {
      if (chosen.size() < size) {
        chosen.add(key);
      }
    }
  }

  private static Set<Long> links(final VectorStore store, final long key) {
    final Set<Long> links = new HashSet<>();
    for (int i = 0; i < store.getNeighborCount(key, 0); i++) {
      links.add(store.getNeighbors(key, 0)[i]);
    }
    return links;
  }
}
