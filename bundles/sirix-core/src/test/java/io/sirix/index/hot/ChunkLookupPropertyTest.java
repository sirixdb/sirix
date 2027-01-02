package io.sirix.index.hot;

import com.sun.management.ThreadMXBean;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkScratch;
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
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.AddLifecycleHook;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A chunk with its deltas, counted, read and compared, against a bit set that knows nothing of its stored form. */
@Verifies("FMT-290")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class ChunkLookupPropertyTest {

  private static final int ORDINALS = 1 << 16;
  private static final long HIGH = 5L << 16;
  /** Instead of a greatest gap: so many keys without an order that the list is a bitmap. */
  private static final int DENSE = 0;

  /** A stored list and changes to it. {@code misses} moves the list, so that two lists can share few keys or none. */
  private record Chunk(long seed, int ordinals, int greatestGap, int changes, int misses) {
    BitSet stored() {
      final Random random = new Random(seed);
      final BitSet keys = new BitSet(ORDINALS);
      for (int i = 0, key = misses; i < ordinals && key < ORDINALS; i++, key += greatestGap == DENSE
          ? 1 + random.nextInt(4) / 3 * (1 + random.nextInt(2))
          : 2 * (1 + random.nextInt(greatestGap))) {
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
                Integer.toUnsignedLong(PostingDeltas.suffix(i % (PostingDeltas.MAX_SEQ + 1), remove)), null));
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
            Arbitraries.of(DENSE, 1, 2, 8, 300), Arbitraries.of(0, 1, 5, 15, 90, 700), Arbitraries.of(0, 1, 2, 30_001, 65_000))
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
    final BitSet keys = chunk.stored();
    final BitSet others = new BitSet(ORDINALS);
    final Random random = new Random(seed);
    for (int key = random.nextInt(2); key < ORDINALS; key += 1 + random.nextInt(100)) {
      others.set(key);
    }
    others.andNot(keys);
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
  @Label("FMT-290: the union of two chunks of any length has the keys of both, or is none if nothing is new")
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

  private static long[] everyThird(final int count, final long first) {
    return LongStream.range(0, count).map(key -> first + 3 * key).toArray();
  }

  private static byte[] bytes(final long... keys) {
    return NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(keys));
  }

  private static void delta(final ChunkAccumulator lookup, final long chunk, final int key, final boolean remove) {
    final HOTLeafPage leaf = leaf(bytes(new long[] {key}));
    try {
      assertTrue(lookup.applyDelta(leaf, leaf.valueRef(0), chunk, Integer.toUnsignedLong(PostingDeltas.suffix(0, remove)),
          null));
    } finally {
      leaf.close();
    }
  }

  private static List<Integer> runs(final ChunkAccumulator lookup) {
    final List<Integer> runs = new ArrayList<>();
    for (int count = lookup.nextRun(); count != 0; count = lookup.nextRun()) {
      runs.add(count);
    }
    return runs;
  }

  /** So many keys fill half of a cache of 32 KiB: what was read is still there when it is used. */
  @Example
  @Label("a long list is read in runs of 2,048 keys, and a change counts for the run that it belongs to")
  void readsRunsOfOneSize() {
    final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
    add(lookup, bytes(everyThird(9_000, 0)));
    assertEquals(List.of(2_048, 2_048, 2_048, 2_048, 808), runs(lookup));

    lookup.reset();
    add(lookup, bytes(everyThird(9_000, 0)));
    delta(lookup, 5, 3 * 2_047, true); // the last key of the first run
    delta(lookup, 5, 3 * 4_095 + 1, false); // between the second run and the third
    assertEquals(List.of(2_047, 2_048, 2_049, 2_048, 808), runs(lookup));

    lookup.reset();
    add(lookup, bytes(everyThird(2_049, 0)));
    delta(lookup, 5, 3 * 2_048, true);
    assertEquals(List.of(2_048), runs(lookup));
  }

  @Example
  @Label("a key that one chunk lost and that the other has got is not common to them")
  void aRemovedKeyIsNotMetByAnAddedOne() {
    final ChunkAccumulator lost = ChunkAccumulator.forChunkLookup();
    final ChunkAccumulator got = ChunkAccumulator.forChunkLookup();
    add(lost, bytes(everyThird(500, 0)));
    add(got, bytes(everyThird(500, 1)));
    delta(lost, 5, 300, true);
    delta(got, 5, 300, false);
    assertFalse(lost.intersects(got));
    assertFalse(got.intersects(lost));
    delta(got, 5, 303, false);
    assertTrue(lost.intersects(got));
    assertTrue(got.intersects(lost));
  }

  @Example
  @Label("FMT-290: only those blocks are read that can have a common key")
  void readsNoBlockWithoutACommonKey() {
    final byte[] list = bytes(everyThird(384, 0));
    final int directory = 5;
    final int second = directory + (list[directory + 6] & 0xFF);
    assertEquals(127, list[second]);
    list[second + 1] = 17; // a width that no block has
    final ChunkAccumulator damaged = ChunkAccumulator.forChunkLookup();
    add(damaged, list);
    final byte[] one = new byte[PackedGaps.BUFFER_LENGTH];
    final ChunkAccumulator other = ChunkAccumulator.forChunkLookup();
    add(other, Arrays.copyOf(one, PackedGaps.write(new char[] {3 * 256}, 0, 1, one, 0)));
    assertTrue(damaged.intersects(other), "the first key of the third block");
    assertTrue(other.intersects(damaged), "the first key of the third block");
    final ChunkAccumulator inSecond = ChunkAccumulator.forChunkLookup();
    add(inSecond, Arrays.copyOf(one, PackedGaps.write(new char[] {3 * 255}, 0, 1, one, 0)));
    assertThrows(IllegalArgumentException.class, () -> damaged.intersects(inSecond));
  }

  @Property(tries = 3_000)
  @Label("FMT-290: every way to read a chunk refuses the same damaged lists and has the same keys of the others")
  void readsDamagedListsTheSameWay(@ForAll @IntRange(min = 65, max = 1_200) final int count,
      @ForAll final boolean dense, @ForAll final long seed) {
    final Random random = new Random(seed);
    final byte[] list = bytes(new Chunk(seed, count, dense
        ? DENSE
        : 3, 0, random.nextInt(3) * random.nextInt(20_000)).stored());
    final int at = 1 + random.nextInt(Math.min(list.length - 1, random.nextBoolean()
        ? 40
        : list.length - 1));
    list[at] += (byte) (random.nextBoolean()
        ? 1 - 2 * random.nextInt(2)
        : random.nextInt(256));
    final char[] keys = new char[ORDINALS + PackedGaps.MAX_BLOCK];
    final long[] expected;
    try {
      PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]);
      final int read = PackedGaps.read(list, 0, list.length, keys, 0);
      expected = IntStream.range(0, read).mapToLong(key -> HIGH | keys[key]).toArray();
    } catch (final IllegalArgumentException refused) {
      final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
      assertThrows(IllegalArgumentException.class, () -> {
        add(lookup, list);
        runs(lookup);
      });
      assertThrows(IllegalArgumentException.class, () -> add(bitmapCollector(), list));
      return;
    }
    final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
    add(lookup, list);
    assertEquals(expected.length, lookup.size());
    assertEquals(expected.length, runs(lookup).stream().mapToInt(Integer::intValue).sum());
    final ChunkAccumulator collector = bitmapCollector();
    add(collector, list);
    assertArrayEquals(expected,
        Arrays.stream(requireNonNull(collector.toNodeReferencesAndReset()).toSortedArray()).filter(key -> key >= HIGH)
              .toArray());
  }

  /** A collector of several chunks that has too many keys for a run. */
  private static ChunkAccumulator bitmapCollector() {
    final ChunkAccumulator collector = new ChunkAccumulator();
    collect(collector, 0, bytes(everyThird(600, 0)));
    assertFalse(collector.isCompact());
    return collector;
  }

  private static void collect(final ChunkAccumulator collector, final long chunk, final byte[] payload) {
    final HOTLeafPage leaf = leaf(payload);
    try {
      collector.addChunk(leaf, leaf.valueRef(0), chunk << 16);
    } finally {
      leaf.close();
    }
  }

  @Example
  @Label("several chunks are a run up to 512 keys, and a bitmap above")
  void collectsARunOfFewKeys() {
    final ChunkAccumulator collector = new ChunkAccumulator();
    for (int round = 0; round < 2; round++) {
      // The second round begins below the keys of the first one.
      final long chunk = 7 - 3 * round;
      collect(collector, chunk, bytes(everyThird(12, 0)));
      collect(collector, chunk + 1, bytes(everyThird(500, 1)));
      assertTrue(collector.isCompact());
      assertEquals(512, collector.compactCount());
      final long[] expected = LongStream.concat(Arrays.stream(everyThird(12, chunk << 16)),
          Arrays.stream(everyThird(500, (chunk + 1 << 16) + 1))).toArray();
      assertArrayEquals(expected, requireNonNull(collector.toNodeReferencesAndReset()).toSortedArray());

      collect(collector, chunk, bytes(everyThird(13, 0)));
      collect(collector, chunk + 1, bytes(everyThird(500, 1)));
      assertFalse(collector.isCompact());
      assertEquals(513, requireNonNull(collector.toNodeReferencesAndReset()).cardinality());

      // The list alone.
      collect(collector, chunk, bytes(everyThird(100, 2)));
      assertTrue(collector.isCompact());
      assertArrayEquals(everyThird(100, (chunk << 16) + 2),
          requireNonNull(collector.toNodeReferencesAndReset()).toSortedArray());
    }

    for (int chunk = 1; chunk <= 8; chunk++) {
      collect(collector, chunk, bytes(everyThird(64, 0)));
    }
    assertTrue(collector.isCompact());
    delta(collector, 1, 1, false);
    assertFalse(collector.isCompact());
    assertEquals(513, requireNonNull(collector.toNodeReferencesAndReset()).cardinality());
  }

  @Example
  @Label("chunks that do not ascend are collected like those that do")
  void collectsChunksInAnyOrder() {
    final ChunkAccumulator collector = new ChunkAccumulator();
    for (final long second : new long[] {1, 2}) {
      // Chunk 1 is below chunk 2; in the same chunk the second list begins with the last key of the first one.
      final long first = second == 1
          ? 0
          : 3 * 99;
      collect(collector, 2, bytes(everyThird(100, 0)));
      collect(collector, second, bytes(everyThird(100, first)));
      assertFalse(collector.isCompact());
      final long[] expected = LongStream.concat(Arrays.stream(everyThird(100, (second << 16) + first)),
          Arrays.stream(everyThird(100, 2L << 16))).sorted().distinct().toArray();
      assertArrayEquals(expected, requireNonNull(collector.toNodeReferencesAndReset()).toSortedArray());
    }
  }

  @Example
  @Label("the run of a lookup has the keys of its list with their changes")
  void aLookupHasARunAsWell() {
    final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
    add(lookup, bytes(everyThird(700, 0)));
    assertEquals(700, lookup.compactCount());
    lookup.reset();
    add(lookup, bytes(everyThird(700, 0)));
    delta(lookup, 5, 1, false);
    assertArrayEquals(new long[] {HIGH, HIGH + 1, HIGH + 3}, Arrays.copyOf(lookup.compactKeys(), 3));
    assertTrue(lookup.isCompact());
  }

  private static byte[] bitmap(final int from, final int to) {
    final BitSet keys = new BitSet(ORDINALS);
    // A hole in each block makes its gaps wide, and so the bitmap is shorter.
    for (int key = from; key < to; key++) {
      keys.set(key, (key - from) % 100 < 80);
    }
    keys.set(to - 1);
    final byte[] list = bytes(keys);
    assertEquals(PackedGaps.BITMAP_FORMAT, list[0]);
    return list;
  }

  private static ChunkAccumulator lookup(final byte[] payload) {
    final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
    add(lookup, payload);
    return lookup;
  }

  private static void assertIntersects(final boolean expected, final ChunkAccumulator one, final ChunkAccumulator other) {
    assertEquals(expected, one.intersects(other));
    assertEquals(expected, other.intersects(one));
  }

  @Example
  @Label("bitmaps and short lists are compared whatever part their keys are in")
  void comparesBitmapsAndShortLists() {
    // The first parts of the one have no key, and the first key of the other is 0.
    assertIntersects(false, lookup(bitmap(30_000, 50_000)), lookup(bitmap(0, 20_000)));
    assertIntersects(true, lookup(bitmap(30_000, 50_000)), lookup(bytes(new long[] {3, 30_000})));
    assertIntersects(false, lookup(bitmap(30_000, 50_000)), lookup(new byte[] {(byte) 0xFE}));

    // A common key that one of them lost, as the last key of the other and with one more behind it.
    for (final boolean more : new boolean[] {false, true}) {
      final ChunkAccumulator lost = lookup(bitmap(30_000, 50_000));
      delta(lost, 5, 30_000, true);
      delta(lost, 5, 49_999, false);
      assertIntersects(more, lost, lookup(more
          ? bytes(new long[] {30_000, 49_999})
          : bytes(new long[] {30_000})));
    }

    // A short list that grew by its deltas, after the arrays were used for a long one.
    final ChunkAccumulator grown = lookup(bitmap(0, 9_000));
    final ChunkAccumulator high = lookup(bitmap(30_000, 50_000));
    assertIntersects(false, grown, high);
    for (final int size : new int[] {255, 256, 257, 511, 512, 513}) {
      grown.reset();
      add(grown, bytes(new long[] {0}));
      for (int key = 1; key < size - 1; key++) {
        delta(grown, 5, 2 * key, false);
      }
      delta(grown, 5, 29_999, false);
      assertIntersects(false, grown, high);
      assertIntersects(false, grown, lookup(bytes(everyThird(700, 30_001))));
      assertIntersects(true, grown, lookup(bitmap(29_999, 50_000)));
    }
  }

  @Example
  @Label("a lookup has room for 64 deltas and looks no further")
  void comparesWithAllDeltas() {
    final ChunkAccumulator first = lookup(bytes(everyThird(500, 0)));
    for (int key = 0; key < 64; key++) {
      delta(first, 5, 3 * key, true);
    }
    assertIntersects(true, first, lookup(bytes(new long[] {3 * 499})));
    assertIntersects(false, first, lookup(bytes(new long[] {3 * 63})));
  }

  private static char[] firstKeys(final int count) {
    final char[] keys = new char[count];
    for (int key = 0; key < count; key++) {
      keys[key] = (char) key;
    }
    return keys;
  }

  @Example
  @Label("a chunk of 64 keys is a plain posting, one without a key is a removal")
  void theFormFollowsTheNumberOfKeys() {
    for (final int count : new int[] {0, 1, 63, 64, 65, 300}) {
      final byte[] payload = new byte[NodeReferencesSerializer.chunkBufferLength(count)];
      final int length = NodeReferencesSerializer.serializeChunk(firstKeys(count), count, payload);
      assertEquals((byte) (count == 0
          ? 0xFE
          : count <= 64
              ? 0
              : 1), payload[0]);
      if (count <= 64) {
        assertEquals(count == 0
            ? 1
            : 2 + 8 * count, length, count + " keys");
      }
      final Roaring64Bitmap set = new Roaring64Bitmap();
      LongStream.range(0, count).forEach(set::addLong);
      final NodeReferences references = new NodeReferences(set);
      assertArrayEquals(Arrays.copyOf(payload, length), NodeReferencesSerializer.serialize(references));
      final byte[] buffer = new byte[NodeReferencesSerializer.bufferLength(references) + 3];
      assertEquals(length, NodeReferencesSerializer.serialize(references, buffer, 3));
      assertArrayEquals(Arrays.copyOf(payload, length), Arrays.copyOfRange(buffer, 3, 3 + length));
      for (int key = 0; key < 70; key++) {
        assertEquals(key < count, NodeReferencesSerializer.chunkContains(payload, 0, length, key));
      }
    }
  }

  @Example
  @Label("a payload with a key that no chunk has, or with a damaged list, is refused")
  void refusesDamagedPayloads() {
    final byte[] posting = bytes(new long[] {3, 70});
    assertArrayEquals(new long[] {3, 70}, NodeReferencesSerializer.deserializeChunk(posting).toSortedArray());
    final byte[] above = bytes(new long[] {3, ORDINALS});
    assertThrows(IllegalArgumentException.class, () -> NodeReferencesSerializer.deserializeChunk(above));
    final byte[] list = bytes(everyThird(100, 0));
    final byte[] behind = new byte[list.length + 5];
    System.arraycopy(list, 0, behind, 5, list.length);
    for (final NodeReferences references : List.of(NodeReferencesSerializer.deserializeChunk(list),
        NodeReferencesSerializer.deserializeChunk(behind, 5, list.length))) {
      assertArrayEquals(everyThird(100, 0), references.sortedKeysOrNull(), "as an array, not a bitmap");
    }
    NodeReferencesSerializer.requireValidChunkPayload(list, 0, list.length);
    list[1]++;
    assertThrows(IllegalArgumentException.class,
        () -> NodeReferencesSerializer.requireValidChunkPayload(list, 0, list.length));
  }

  @Example
  @Label("FMT-290: up to 64 changes leave the other blocks as they are, more pack the chunk again")
  void changesInPlaceUpTo64Keys() {
    final byte[] list = bytes(everyThird(300, 0));
    for (int changes = 1; changes <= 65; changes += 63 + changes % 2) {
      final ChunkScratch scratch = ChunkScratch.ofThread().clear();
      for (int key = 0; key < changes; key++) {
        scratch.change(3 * key, true);
      }
      final int length = scratch.apply(list, 0, list.length);
      assertEquals(300 - changes, NodeReferencesSerializer.chunkCount(scratch.result(), 0, length));
      // The second block begins with its old key, or the first one is full again.
      assertEquals(3 * (changes <= 64
          ? 128
          : 128 + changes), scratch.result()[9] & 0xFF | (scratch.result()[10] & 0xFF) << 8, changes + " changes");
    }
    final ChunkScratch scratch = ChunkScratch.ofThread().clear();
    scratch.change(70, true);
    final byte[] one = bytes(new long[] {70});
    assertEquals(1, scratch.apply(one, 0, one.length));
    assertEquals((byte) 0xFE, scratch.result()[0]);
  }

  @Example
  @Label("a union and a change of many keys allocate nothing once the arrays have their size")
  void unitesWithoutAllocation() {
    final ChunkScratch scratch = new ChunkScratch();
    final ChunkScratch ofTwo = new ChunkScratch();
    final byte[] posting = bytes(everyThird(64, 1));
    final byte[] most = bytes(everyThird(8_192 - 65, 0));
    final byte[] other = bytes(everyThird(65, 1));
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long before = 0;
    for (int operation = -5; operation < 100; operation++) {
      if (operation == 0) {
        before = threads.getCurrentThreadAllocatedBytes();
      }
      assertTrue(scratch.unite(most, most.length, posting, posting.length) > 0);
      assertTrue(scratch.unite(most, most.length, other, other.length) > 0);
      assertEquals(-1, ofTwo.unite(most, most.length, most, most.length));
    }
    final long bytes = (threads.getCurrentThreadAllocatedBytes() - before) / 100;
    assertTrue(bytes < 500, bytes + " bytes for three unions");
  }

  @Example
  @Label("a lookup takes its arrays once, also where a list fills them to the last place")
  void takesItsArraysOnce() {
    final byte[] full = bitmapOf(8_192);
    for (final byte[] list : List.of(full, bytes(everyThird(1_023, 0)), bytes(everyThird(1_024, 0)),
        bytes(everyThird(2_048, 0)))) {
      final HOTLeafPage leaf = leaf(list);
      try {
        final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
        final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = 0;
        for (int operation = -5; operation < 100; operation++) {
          if (operation == 0) {
            before = threads.getCurrentThreadAllocatedBytes();
          }
          lookup.reset();
          lookup.addChunk(leaf, leaf.valueRef(0), HIGH);
          while (lookup.nextRun() != 0) {
            // All runs.
          }
          lookup.reset();
          lookup.addChunk(leaf, leaf.valueRef(0), HIGH);
          lookup.compactKeys();
        }
        final long bytes = (threads.getCurrentThreadAllocatedBytes() - before) / 100;
        assertTrue(bytes < 500, bytes + " bytes for a lookup of " + list.length + " bytes");
      } finally {
        leaf.close();
      }
    }
  }

  /** A list of so many bytes, with two of three ordinals. */
  private static byte[] bitmapOf(final int length) {
    final BitSet keys = new BitSet(ORDINALS);
    final Random random = new Random(length);
    final int last = (length - 3) * Byte.SIZE - 1;
    for (int key = 0; key < last; key++) {
      keys.set(key, random.nextInt(3) != 0);
    }
    keys.set(last);
    final byte[] list = bytes(keys);
    assertEquals(length, list.length);
    return list;
  }

  @Example
  @Label("an array has room for the next power of two")
  void arraysGrowToPowersOfTwo() {
    final int[] sizes = {1, 2, 3, 4, 5, 8, 9, 1_023, 1_024, 1_025, ORDINALS};
    final int[] rooms = {1, 2, 4, 4, 8, 8, 16, 1_024, 1_024, 2_048, ORDINALS};
    assertArrayEquals(rooms, Arrays.stream(sizes).map(ChunkAccumulator::roomFor).toArray());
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
