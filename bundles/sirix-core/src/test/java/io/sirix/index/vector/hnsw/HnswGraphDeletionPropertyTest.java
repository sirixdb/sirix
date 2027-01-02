package io.sirix.index.vector.hnsw;

import io.sirix.index.vector.ops.DistanceFunction;
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.RandomDistribution;
import net.jqwik.api.Tuple;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Random histories of insertions and deletions against a map of the vectors that are left. */
@Verifies("VER-501")
final class HnswGraphDeletionPropertyTest {
  private static final int DIMENSION = 2;

  /** Lists this short are full after a few insertions, so every rule about full lists is reached. */
  record Settings(int m, int mMax0, int efConstruction, VectorDistanceType distance) {
  }

  /** An insertion of (x, y) on the layers up to level, or the deletion of one of the vectors left. */
  record Step(boolean delete, int pick, float x, float y, int level) {
  }

  @Property(tries = 2_000)
  void aSearchAsWideAsTheIndexFindsExactlyTheVectorsLeft(@ForAll("settings") final Settings settings,
      @ForAll("histories") final List<Step> history) {
    final HnswParams params = HnswParams.builder(DIMENSION, settings.distance)
                                        .m(settings.m)
                                        .mMax0(settings.mMax0)
                                        .efConstruction(settings.efConstruction)
                                        .efSearch(1)
                                        .build();
    final InMemoryVectorStore store = new InMemoryVectorStore(DIMENSION);
    final HnswGraph graph = new HnswGraph(store, params);
    final TreeMap<Long, float[]> left = new TreeMap<>();
    final Map<Long, Integer> levels = new HashMap<>();

    for (final Step step : history) {
      if (step.delete && !left.isEmpty()) {
        final long key = List.copyOf(left.keySet()).get(step.pick % left.size());
        graph.delete(key);
        left.remove(key);
      } else {
        final float[] vector = {step.x, step.y};
        final long key = store.createNode(0, vector, step.level);
        graph.insert(key);
        left.put(key, vector);
        levels.put(key, step.level);
      }
      verifyAnswers(graph, settings.distance.getDistanceFunction(DIMENSION), left);
      verifyLayers(store, settings, left, levels);
    }
  }

  private static void verifyAnswers(final HnswGraph graph, final DistanceFunction distance,
      final TreeMap<Long, float[]> left) {
    final int width = Math.max(1, left.size());
    for (final float[] query : new float[][] {{-3, -3}, {3, -1}, {0.25f, 3}}) {
      final long[] found = graph.searchKnn(query, width, width);
      assertEquals(left.keySet(), Arrays.stream(found).boxed().collect(Collectors.toSet()));
      assertEquals(left.size(), found.length);

      final float[] distances = new float[found.length];
      for (int i = 0; i < found.length; i++) {
        distances[i] = distance.distance(query, left.get(found[i]));
      }
      final float[] sorted = distances.clone();
      Arrays.sort(sorted);
      assertArrayEquals(sorted, distances);
    }
  }

  private static void verifyLayers(final VectorStore store, final Settings settings, final TreeMap<Long, float[]> left,
      final Map<Long, Integer> levels) {
    final int highest = left.keySet().stream().mapToInt(levels::get).max().orElse(-1);
    assertEquals(highest, store.getMaxLevel());
    assertEquals(left.isEmpty(), store.getEntryPointKey() == -1);
    if (!left.isEmpty()) {
      assertTrue(left.containsKey(store.getEntryPointKey()), "the entry point is deleted");
      assertEquals(highest, levels.get(store.getEntryPointKey()));
    }

    levels.forEach((key, level) -> {
      for (int layer = 0; layer <= level; layer++) {
        verifyList(store, left, key, layer);
      }
    });
    for (int layer = 0; layer <= highest; layer++) {
      final int bound = layer == 0
          ? settings.mMax0
          : settings.m;
      boolean oldest = true;
      for (final long key : left.keySet()) {
        if (levels.get(key) >= layer) {
          assertTrue(store.getNeighborCount(key, layer) <= bound, "a list outgrew its bound");
          assertTrue(oldest || hasMutualLinkWithAnOlderOne(store, left, key, layer),
              "nothing holds " + key + " on layer " + layer);
          oldest = false;
        }
      }
    }
  }

  private static void verifyList(final VectorStore store, final TreeMap<Long, float[]> left, final long key,
      final int layer) {
    final int count = store.getNeighborCount(key, layer);
    assertTrue(left.containsKey(key) || count == 0, key + " is deleted and has links");
    final long[] links = Arrays.copyOf(store.getNeighbors(key, layer), count);
    assertEquals(count, Arrays.stream(links).distinct().count(), "a list names a vector twice");
    assertTrue(Arrays.stream(links).noneMatch(link -> link == key), "a list names its owner");
  }

  private static boolean hasMutualLinkWithAnOlderOne(final VectorStore store, final TreeMap<Long, float[]> left,
      final long key, final int layer) {
    return left.headMap(key)
               .keySet()
               .stream()
               .anyMatch(older -> lists(store, key, layer, older) && lists(store, older, layer, key));
  }

  private static boolean lists(final VectorStore store, final long owner, final int layer, final long key) {
    final long[] links = store.getNeighbors(owner, layer);
    for (int i = 0; i < store.getNeighborCount(owner, layer); i++) {
      if (links[i] == key) {
        return true;
      }
    }
    return false;
  }

  @Provide
  Arbitrary<Settings> settings() {
    return Combinators.combine(Arbitraries.integers().between(2, 4), Arbitraries.integers().between(2, 5),
        Arbitraries.integers().between(1, 6), Arbitraries.of(VectorDistanceType.class)).as(Settings::new);
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    // A coarse grid without the origin: equal vectors and equal distances are frequent.
    final Arbitrary<Float> coordinate = Arbitraries.integers().between(-2, 2).map(i -> i + 0.5f);
    final Arbitrary<Integer> level = Arbitraries.frequency(Tuple.of(4, 0), Tuple.of(2, 1), Tuple.of(1, 2));
    return Combinators.combine(Arbitraries.of(true, false, false), Arbitraries.integers().between(0, 40), coordinate,
        coordinate, level)
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(60)
                      .withSizeDistribution(RandomDistribution.uniform());
  }
}
