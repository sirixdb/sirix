package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A chunk with its deltas, counted, read and compared, against a bit set that knows nothing of its stored form. */
@Verifies("FMT-269")
final class ChunkLookupPropertyTest {

  private static final int ORDINALS = 1 << 16;
  private static final long HIGH = 5L << 16;

  /** A stored list and changes to it. {@code misses} moves the list, so that two lists can share few keys or none. */
  private record Chunk(long seed, int ordinals, int greatestGap, int changes, int misses) {
    BitSet stored() {
      final Random random = new Random(seed);
      final BitSet keys = new BitSet(ORDINALS);
      for (int i = 0, key = misses; i < ordinals && key < ORDINALS; i++, key += 2 * (1 + random.nextInt(greatestGap))) {
        keys.set(key);
      }
      return keys;
    }

    /** Applies the changes to a model, and to a lookup if there is one. */
    void change(final BitSet keys, final ChunkAccumulator lookup) {
      final Random random = new Random(~seed);
      for (int i = 0; i < changes; i++) {
        final int near = keys.nextSetBit(random.nextInt(ORDINALS));
        final boolean remove = near >= 0 && random.nextBoolean();
        final int key = remove
            ? near
            : random.nextInt(ORDINALS);
        keys.set(key, !remove);
        if (lookup != null) {
          final HOTLeafPage leaf = leaf(NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {key})));
          try {
            assertTrue(lookup.applyDelta(leaf, leaf.valueRef(0), HIGH >>> 16,
                Integer.toUnsignedLong(PostingDeltas.suffix(i, remove)), null));
          } finally {
            leaf.close();
          }
        }
      }
    }

    BitSet model() {
      final BitSet keys = stored();
      change(keys, null);
      return keys;
    }

    ChunkAccumulator lookup() {
      final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
      final BitSet keys = stored();
      add(lookup, bytes(keys));
      change(keys, lookup);
      return lookup;
    }
  }

  private static byte[] bytes(final BitSet keys) {
    return NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(keys.stream().asLongStream().toArray()));
  }

  private static void add(final ChunkAccumulator lookup, final byte[] payload) {
    final HOTLeafPage leaf = leaf(payload);
    try {
      lookup.addChunk(leaf, leaf.valueRef(0), HIGH);
    } finally {
      leaf.close();
    }
  }

  private static HOTLeafPage leaf(final byte[] value) {
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.CAS);
    assertTrue(leaf.put(new byte[] {1}, value));
    return leaf;
  }

  @Provide
  Arbitrary<Chunk> chunks() {
    return Combinators
        .combine(Arbitraries.longs(), Arbitraries.of(1, 64, 65, 129, 700, 2_048, 2_500, 9_000, ORDINALS),
            Arbitraries.of(1, 2, 8, 300), Arbitraries.of(0, 1, 5, 15, 90), Arbitraries.of(0, 1, 2, 30_001, 65_000))
        .as(Chunk::new);
  }

  @Property(tries = 400)
  @Label("a chunk is counted and read as its model says")
  void readsWhatTheModelHas(@ForAll("chunks") final Chunk chunk) {
    final BitSet model = chunk.model();
    final ChunkAccumulator lookup = chunk.lookup();
    assertEquals(model.cardinality(), lookup.size());

    final BitSet read = new BitSet(ORDINALS);
    long before = -1;
    for (int count = lookup.nextRun(); count != 0; count = lookup.nextRun()) {
      for (int i = 0; i < count; i++) {
        final long key = lookup.run()[i];
        assertTrue(key > before, "the keys ascend");
        assertEquals(HIGH, key & ~0xFFFFL);
        read.set((int) (key & 0xFFFF));
        before = key;
      }
    }
    assertEquals(model, read);

    final NodeReferences references = chunk.lookup().toNodeReferencesAndReset();
    if (model.isEmpty()) {
      assertNull(references);
    } else {
      assertNotNull(references);
      assertEquals(model.cardinality(), references.cardinality());
      for (final long key : references.toSortedArray()) {
        assertTrue(model.get((int) (key & 0xFFFF)));
      }
    }
  }

  @Property(tries = 800)
  @Label("two chunks have a key in common if their models have")
  void intersectsAsTheModelsDo(@ForAll("chunks") final Chunk one, @ForAll("chunks") final Chunk other) {
    final boolean expected = one.model().intersects(other.model());
    final ChunkAccumulator first = one.lookup();
    final ChunkAccumulator second = other.lookup();
    assertEquals(expected, first.intersects(second));
    assertEquals(expected, second.intersects(first));
  }

  @Property(tries = 300)
  @Label("one key in common is found wherever it lies, and not any more once it is removed")
  void findsTheOnlyCommonKey(@ForAll("chunks") final Chunk chunk, @ForAll final long seed) {
    // All keys of a chunk without changes have the parity of its first one.
    final BitSet keys = chunk.stored();
    final BitSet others = new BitSet(ORDINALS);
    final Random random = new Random(seed);
    for (int key = 1 - (chunk.misses() & 1); key < ORDINALS; key += 2 * (1 + random.nextInt(50))) {
      others.set(key);
    }
    final ChunkAccumulator first = ChunkAccumulator.forChunkLookup();
    add(first, bytes(keys));
    final ChunkAccumulator second = ChunkAccumulator.forChunkLookup();
    add(second, bytes(others));
    assertFalse(first.intersects(second));
    assertFalse(second.intersects(first));

    final int[] all = keys.stream().toArray();
    final int common = all[random.nextInt(all.length)];
    others.set(common);
    second.reset();
    add(second, bytes(others));
    assertTrue(first.intersects(second));
    assertTrue(second.intersects(first));

    final HOTLeafPage leaf = leaf(NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {common})));
    try {
      assertTrue(first.applyDelta(leaf, leaf.valueRef(0), HIGH >>> 16,
          Integer.toUnsignedLong(PostingDeltas.suffix(0, true)), null));
    } finally {
      leaf.close();
    }
    assertFalse(first.intersects(second));
    assertFalse(second.intersects(first));
  }

  @Property(tries = 500)
  @Label("FMT-269: the union of two chunks of any length has the keys of both, or is none if nothing is new")
  void unitesAsTheModelsDo(@ForAll("chunks") final Chunk one, @ForAll("chunks") final Chunk other) {
    final BitSet existing = one.stored();
    final BitSet incoming = other.stored();
    final BitSet both = (BitSet) existing.clone();
    both.or(incoming);
    final byte[] added = bytes(incoming);
    final byte[] union = NodeReferencesSerializer.union(bytes(existing), Arrays.copyOf(added, added.length + 5),
        added.length);
    if (both.equals(existing)) {
      assertNull(union);
      return;
    }
    assertNotNull(union);
    final BitSet read = new BitSet(ORDINALS);
    for (final long key : NodeReferencesSerializer.deserialize(union).toSortedArray()) {
      read.set((int) key);
    }
    assertEquals(both, read);
  }

  @Example
  @Label("a list whose count is not that of its blocks is neither counted nor read to its end")
  void refusesAWrongCount() {
    final BitSet sparse = new Chunk(3, 5_000, 6, 0, 0).stored();
    final BitSet dense = new BitSet(ORDINALS);
    dense.set(0, 50_000);
    for (final BitSet keys : new BitSet[] {sparse, dense}) {
      for (final int off : new int[] {-1, 1}) {
        final byte[] damaged = bytes(keys);
        damaged[1] += (byte) off;
        final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
        add(lookup, damaged);
        assertThrows(IllegalArgumentException.class, lookup::size);
        assertThrows(IllegalArgumentException.class, () -> {
          while (lookup.nextRun() != 0) {
            // to the end
          }
        });
        lookup.reset();
        add(lookup, damaged);
        assertThrows(IllegalArgumentException.class, lookup::toNodeReferencesAndReset);
      }
    }
  }
}
