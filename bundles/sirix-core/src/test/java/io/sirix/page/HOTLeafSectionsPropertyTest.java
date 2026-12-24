package io.sirix.page;

import static io.sirix.page.HOTLeafLayoutConformanceTest.bytes;
import static io.sirix.page.HOTLeafLayoutConformanceTest.posting;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.HOTLeafFrames.Reader;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.page.HOTLeafReferenceCodec.KeyForm;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.BeforeContainer;

/** FMT-227 to FMT-229 for every index kind: a written leaf against the list of its entries. */
final class HOTLeafSectionsPropertyTest {
  private static final IndexType[] KINDS = {IndexType.PATH, IndexType.CAS, IndexType.NAME, IndexType.VALIDTIME,
      IndexType.PROJECTION, IndexType.TEMPORAL_AGGREGATE, IndexType.CHANGE_LOG};
  private static final int SHAPES = 6;

  @BeforeContainer
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  @Property(tries = 240)
  @Verifies("FMT-227")
  @Verifies("FMT-228")
  @Verifies("FMT-229")
  void aWrittenLeafIsTheListOfItsEntries(@ForAll final long seed, @ForAll @IntRange(max = 6) final int kind,
      @ForAll @IntRange(max = SHAPES - 1) final int shape) throws Exception {
    final SplittableRandom random = new SplittableRandom(seed);
    final IndexType type = KINDS[kind];
    final List<Entry> entries = entries(random, type, shape);
    final byte[] image;
    final int prefix;
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(type, entries)) {
      prefix = leaf.getCommonPrefixLen();
      image = HOTLeafFrames.write(HOTLeafFrames.FULL, leaf);
      assertArrayEquals(HOTLeafReferenceCodec.encode(type, 7, 3, prefix, entries, true, new long[0], KeyForm.CHOSEN),
          image, "the writer against the reference codec");
      HOTLeafFrames.assertReads(leaf, entries, "ordinary");
    }
    final List<byte[]> probes = HOTLeafFrames.nearMisses(entries);
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(image)) {
        HOTLeafFrames.assertReads(leaf, entries, reader.name());
        HOTLeafFrames.assertProbes(leaf, entries, probes, reader.name());
        try (HOTLeafPage copy = leaf.copy()) {
          HOTLeafFrames.assertReads(copy, entries, "a copy of " + reader);
          copy.setCompleteDump(true);
          assertArrayEquals(image, HOTLeafFrames.write(HOTLeafFrames.FULL, copy), "written again from " + reader);
        }
        assertArrayEquals(image, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf), "written as read by " + reader);
      }
    }
    if (type == IndexType.PROJECTION) {
      HOTLeafFrames.assertSelects(image, entries, probes);
    }
  }

  @Property(tries = 60)
  @Verifies("FMT-228")
  void bothKeyFormsAnswerAlike(@ForAll final long seed, @ForAll @IntRange(max = SHAPES - 1) final int shape)
      throws Exception {
    final SplittableRandom random = new SplittableRandom(seed);
    final List<Entry> entries = entries(random, IndexType.PROJECTION, shape);
    final List<byte[]> probes = HOTLeafFrames.nearMisses(entries);
    for (final KeyForm form : List.of(KeyForm.SUFFIX_BYTES, KeyForm.BIT_COLUMNS)) {
      // An empty page prefix as well: the writer may keep a shorter one than the keys share.
      final byte[] image =
          HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, entries, true, new long[0], form);
      try (HOTLeafPage leaf = Reader.HEAP.read(image)) {
        HOTLeafFrames.assertReads(leaf, entries, form.name());
        HOTLeafFrames.assertProbes(leaf, entries, probes, form.name());
      }
      HOTLeafFrames.assertSelects(image, entries, probes);
    }
  }

  @Example
  @Verifies("FMT-228")
  void everyCodeWidthFromZeroToSixtyFour() throws Exception {
    for (int width = 0; width <= 64; width++) {
      final SplittableRandom random = new SplittableRandom(width);
      for (final int length : new int[] {8, 11, 24, -8, -16}) {
        // Choose which bits vary; the first and the last entry make sure that each of them does.
        final List<Integer> positions = new ArrayList<>();
        final int bits = Math.abs(length) * 8;
        // Two runs, where the bits between them fit: these widths are the widths of the column.
        final int gap = length < 0 && width > 1 && width < bits
            ? 1 + random.nextInt(bits - width)
            : 0;
        for (int i = 0; length < 0 && i < width; i++) {
          positions.add(i < width / 2
              ? i
              : i + gap);
        }
        while (positions.size() < width) {
          final int bit = random.nextInt(bits);
          if (!positions.contains(bit)) {
            positions.add(bit);
          }
        }
        final byte[] fixed = new byte[bits / 8];
        random.nextBytes(fixed);
        final TreeMap<byte[], byte[]> sorted = new TreeMap<>(Arrays::compareUnsigned);
        final int count = width < 9
            ? 1 << width
            : 512;
        for (int i = 0; i < count; i++) {
          final byte[] key = fixed.clone();
          for (int p = 0; p < width; p++) {
            final boolean set = i < 2
                ? i == 1
                : random.nextBoolean();
            set(key, positions.get(p), set);
          }
          sorted.put(key, bytes(i));
        }
        final List<Entry> entries = toEntries(sorted);
        final byte[] image = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, entries, true, new long[0],
            KeyForm.BIT_COLUMNS);
        for (final Reader reader : List.of(Reader.HEAP, Reader.FRAGMENT)) {
          try (HOTLeafPage leaf = reader.read(image)) {
            HOTLeafFrames.assertReads(leaf, entries, "width " + width);
            HOTLeafFrames.assertProbes(leaf, entries, HOTLeafFrames.nearMisses(entries), "width " + width);
          }
        }
      }
    }
  }

  @Example
  @Verifies("FMT-229")
  void everyOrdinalWidthFromZeroToSixteenAtBothEndsOfTheRange() throws Exception {
    for (int width = 0; width <= 16; width++) {
      final int spread = (1 << width) - 1;
      for (final int base : new int[] {0, 0xffff - spread}) {
        final SplittableRandom random = new SplittableRandom(width);
        final List<Entry> entries = new ArrayList<>();
        entries.add(new Entry(bytes(0, 0), posting(base)));
        entries.add(new Entry(bytes(0, 1), posting(base + spread)));
        for (int i = 2; i < 120; i++) {
          entries.add(new Entry(bytes(i >>> 8, i),
              posting(random.ints(1 + random.nextInt(64), base, base + spread + 1).sorted().distinct().toArray())));
        }
        assertRoundTrip(IndexType.CAS, entries);
      }
    }
  }

  @Example
  @Verifies("FMT-229")
  void leavesOfOneSortOfValue() throws Exception {
    final int[] all = new int[64];
    Arrays.setAll(all, i -> i * 1040);
    final List<Entry> fullPostings = new ArrayList<>();
    final List<Entry> tombstones = new ArrayList<>();
    final List<Entry> carried = new ArrayList<>();
    final List<Entry> singles = new ArrayList<>();
    for (int i = 0; i < 512; i++) {
      final byte[] key = bytes(i >>> 8, i);
      if (i < 126) {
        fullPostings.add(new Entry(key, posting(all)));
      }
      tombstones.add(new Entry(key, bytes(0xfe)));
      carried.add(new Entry(key, bytes(0xff, i, i >>> 8)));
      singles.add(new Entry(key, posting(i * 128)));
    }
    assertRoundTrip(IndexType.CAS, fullPostings);
    assertRoundTrip(IndexType.VALIDTIME, tombstones);
    assertRoundTrip(IndexType.CAS, carried);
    assertRoundTrip(IndexType.NAME, singles);
  }

  @Example
  @Verifies("FMT-229")
  void nearlyPlainPostingsKeepTheirBytes() throws Exception {
    final byte[] tooMany = new byte[2 + 8 * 65];
    tooMany[1] = 65;
    final byte[] large = posting(1);
    large[7] = 1;
    final byte[] negative = posting(1);
    negative[2] = -1;
    final List<byte[]> values = List.of(bytes(), bytes(0), bytes(0, 0), bytes(0, 1), tooMany, posting(3, 3),
        posting(4, 3), large, negative, Arrays.copyOf(posting(1), 9), Arrays.copyOf(posting(1), 11), bytes(1),
        bytes(0xfe, 0), bytes(0xfe, 0xfe), bytes(0xff), bytes(0xfd), new byte[21]);
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      entries.add(new Entry(bytes(2 * i), values.get(i)));
      entries.add(new Entry(bytes(2 * i + 1), i % 2 == 0
          ? bytes(0xfe)
          : posting(i, 65535)));
    }
    assertRoundTrip(IndexType.PATH, entries);
  }

  @Example
  @Verifies("FMT-228")
  void aWordStoresAtMostTwoRunsOfBits() throws Exception {
    // The bits in which two one-byte keys differ, and the bits the leaf stores for them.
    final int[][] cases = {{0x01, 0x01}, {0x80, 0x80}, {0x81, 0x81}, {0xff, 0xff}, {0xf0, 0xf0}, {0x49, 0x4f},
        {0x52, 0x72}, {0xa5, 0xe7}, {0x15, 0x17}, {0xaa, 0xbe}};
    for (final int[] bits : cases) {
      final List<Entry> entries = List.of(new Entry(bytes(0), bytes(1)), new Entry(bytes(bits[0]), bytes(2)));
      try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.PROJECTION, entries)) {
        final byte[] image = HOTLeafFrames.write(HOTLeafFrames.FULL, leaf);
        assertEquals(bits[1], image[18] & 0xff, () -> "stored bits for " + Integer.toBinaryString(bits[0]));
        assertEquals(0, image[19], "constant bits");
      }
      assertRoundTrip(IndexType.PROJECTION, entries);
    }
  }

  @Example
  @Verifies("FMT-228")
  void groupsOfWordsCloseAtSixtyFourBits() throws Exception {
    // 64 stored bits in one word, 32 + 32 in two (one group), 33 + 32 (two groups), eight full words.
    final List<int[]> bitsPerWord = List.of(new int[] {64}, new int[] {32, 32}, new int[] {33, 32},
        new int[] {0, 64, 0, 1}, new int[] {1, 63, 1}, new int[] {64, 64, 64, 64, 64, 64, 64, 64});
    for (final int[] shape : bitsPerWord) {
      final SplittableRandom random = new SplittableRandom(Arrays.hashCode(shape));
      final TreeMap<byte[], byte[]> sorted = new TreeMap<>(Arrays::compareUnsigned);
      for (int i = 0; i < 300; i++) {
        final ByteBuffer key = ByteBuffer.allocate(8 * shape.length);
        for (final int bits : shape) {
          final long mask = bits == 64
              ? -1L
              : (1L << bits) - 1;
          // Few distinct leading words, so that later groups decide.
          final long value = i < 2
              ? -i
              : random.nextInt(3) == 0
                  ? random.nextLong()
                  : random.nextInt(2);
          key.putLong(value & mask | 0x5555_0000_0000_0000L & ~mask);
        }
        sorted.put(key.array(), bytes(i));
      }
      final List<Entry> entries = toEntries(sorted);
      final byte[] image =
          HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, entries, true, new long[0], KeyForm.BIT_COLUMNS);
      for (final Reader reader : Reader.values()) {
        try (HOTLeafPage leaf = reader.read(image)) {
          HOTLeafFrames.assertReads(leaf, entries, Arrays.toString(shape));
          HOTLeafFrames.assertProbes(leaf, entries, HOTLeafFrames.nearMisses(entries), Arrays.toString(shape));
        }
      }
      HOTLeafFrames.assertSelects(image, entries, List.of());
    }
  }

  @Property(tries = 40)
  @Verifies("FMT-217")
  @Verifies("FMT-227")
  void aSparseFragmentHoldsExactlyTheChangedEntries(@ForAll final long seed, @ForAll @IntRange(max = 6) final int kind,
      @ForAll @IntRange(max = SHAPES - 1) final int shape) throws Exception {
    final SplittableRandom random = new SplittableRandom(seed);
    final IndexType type = KINDS[kind];
    final ResourceConfiguration sparse =
        ResourceConfiguration.newBuilder("sparse").versioningApproach(VersioningType.INCREMENTAL).build();
    final List<Entry> entries = entries(random, type, shape);
    final List<Entry> changed = new ArrayList<>();
    try (HOTLeafPage base = HOTLeafFrames.leaf(type, entries); HOTLeafPage leaf = base.copy()) {
      for (int i = 0; i < entries.size(); i++) {
        if (random.nextInt(4) == 0) {
          leaf.markEntryDirty(i);
          changed.add(entries.get(i));
        }
      }
      final byte[] image = HOTLeafFrames.write(sparse, leaf);
      assertArrayEquals(HOTLeafReferenceCodec.encode(type, 7, 3, leaf.getCommonPrefixLen(), changed.isEmpty()
          ? entries
          : changed, false, new long[0], KeyForm.CHOSEN), image);
      try (HOTLeafPage fragment = Reader.FRAGMENT.read(image)) {
        HOTLeafFrames.assertReads(fragment, changed.isEmpty()
            ? entries
            : changed, "fragment");
      }
    }
  }

  @Example
  @Verifies("FMT-229")
  void theTombstoneOfEachKindIsRecognised() throws Exception {
    final List<Entry> entries = List.of(new Entry(bytes(1), bytes(0xfe)), new Entry(bytes(2), posting(1)),
        new Entry(bytes(3), bytes(0xfe, 1)), new Entry(bytes(4), bytes()));
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0, entries, true, new long[0], KeyForm.CHOSEN);
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(image)) {
        for (int i = 0; i < 4; i++) {
          assertEquals(i == 0, NodeReferencesSerializer.isTombstone(leaf, leaf.valueRef(i)));
        }
      }
    }
  }

  @Example
  @Verifies("FMT-227")
  @Verifies("FMT-228")
  @Verifies("FMT-229")
  void damagedHeadersAreRefusedWhenTheLeafIsLoaded() {
    final byte[] bits = HOTLeafLayoutConformanceTest.PROJECTION;
    final int key = 16;
    refuseOnLoad(bits, key, 2, "least above longest");
    refuseOnLoad(bits, key + 1, 65, "longest above 64");
    refuseOnLoad(bits, key + 2, 0x2a, "three runs of stored bits");
    refuseOnLoad(bits, key + 3, 0x0b, "a bit both stored and constant");
    final int value = 21;
    refuseOnLoad(bits, value, 2, "value total below n times least");
    refuseOnLoad(bits, value, 0, "last value end is not the total");
    refuseOnLoad(bits, value + 2, 3, "value total too large");

    final byte[] plain = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0,
        List.of(new Entry(bytes(1), bytes(1)), new Entry(bytes(2, 3), bytes(4, 5))), true, new long[0],
        KeyForm.SUFFIX_BYTES);
    refuseOnLoad(plain, key, 2, "suffix total below n times least");
    refuseOnLoad(plain, key + 2, 2, "suffix total too small");
    refuseOnLoad(plain, key + 4, 0, "last suffix end is not the total");

    final byte[] postings = HOTLeafLayoutConformanceTest.POSTINGS;
    final int section = 25;
    refuseOnLoad(postings, section, 1, "ordinal total below n times least");
    refuseOnLoad(postings, section + 1, 2, "last count end is not the total");
    refuseOnLoad(postings, section + 5, 17, "ordinal width above 16");
    refuseOnLoad(postings, section + 6, 5, "more carried values than entries");
    refuseOnLoad(postings, section + 13, 4, "a carried entry that does not exist");
    refuseOnLoad(postings, section + 15, 1, "carried bytes end early");
    refuseOnLoad(postings, section + 15, 3, "carried bytes end late");
  }

  @Example
  @Verifies("FMT-227")
  @Verifies("FMT-228")
  @Verifies("FMT-229")
  void damagedEntriesAreRefusedWhenTheyAreRead() throws Exception {
    // Three values of lengths 1, 2 and 3: the ends 1, 3 and 6 minus 1, 2 and 3 are 0, 1 and 3.
    final List<Entry> entries =
        List.of(new Entry(bytes(1), bytes(1)), new Entry(bytes(2), bytes(2, 2)), new Entry(bytes(3), bytes(3, 3, 3)));
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, entries, true, new long[0], KeyForm.CHOSEN);
    final int ends = image.length - 7;
    assertEquals(0b11_01_00, image[ends], "the fixture's span column");
    image[ends] = 0b11_00_11; // ends 4, 2, 6
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(image)) {
        assertThrows(IllegalStateException.class, () -> leaf.valueRef(1));
        assertThrows(IllegalStateException.class, () -> leaf.getValue(1));
        assertThrows(IllegalStateException.class, leaf::copyForRead);
      }
    }
    assertThrows(IllegalStateException.class, () -> HOTLeafFrames.select(image, bytes(2), 0, true));

    // One entry of 65 ordinals, and an ordinal of 65,536 behind base 65,535.
    final byte[] single = HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0,
        List.of(new Entry(bytes(1), posting(0xfffe, 0xffff))), true, new long[0], KeyForm.CHOSEN);
    final int base = single.length - 6;
    assertEquals((byte) 0xfe, single[base]);
    single[base] = (byte) 0xff;
    // least 65, total 65, base 0, width 0, nothing carried: no byte follows the header
    final byte[] many = Arrays.copyOf(single, single.length - 1);
    final int section = many.length - 8;
    many[section] = 65;
    many[section + 1] = 65;
    many[section + 3] = 0;
    many[section + 4] = 0;
    many[section + 5] = 0;
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(single)) {
        assertEquals(0xffff, leaf.refLongBEAt(leaf.valueRef(0), 2));
        assertThrows(IllegalStateException.class, () -> leaf.refLongBEAt(leaf.valueRef(0), 10));
        assertThrows(IllegalStateException.class, () -> leaf.copyStoredValue(0));
        assertThrows(IllegalStateException.class, () -> new ChunkAccumulator().addChunk(leaf, leaf.valueRef(0), 0));
      }
      try (HOTLeafPage leaf = reader.read(many)) {
        assertThrows(IllegalStateException.class, () -> leaf.valueRef(0));
      }
    }

    // Lengths 1, 2 and 4 in two bits: the pattern 3 stands for four bytes, 2 for three, none for five.
    final byte[] lengths = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0,
        List.of(new Entry(bytes(1), bytes()), new Entry(bytes(2, 0, 0), bytes())), true, new long[0],
        KeyForm.BIT_COLUMNS);
    final int column = 16 + 2 + 2 * 3;
    assertEquals(0b10_00, lengths[column]);
    lengths[column] = 0b11_00;
    try (HOTLeafPage leaf = Reader.HEAP.read(lengths)) {
      assertEquals(1, leaf.getKeyLength(0));
      assertThrows(IllegalStateException.class, () -> leaf.getKeyLength(1));
      assertThrows(IllegalStateException.class, () -> leaf.getKey(1));
    }
  }

  @Property(tries = 120)
  @Verifies("FMT-229")
  void collectedPostingsAreTheUnionOfTheirOrdinals(@ForAll final long seed,
      @ForAll @IntRange(min = 1, max = 64) final int largest, @ForAll final boolean ordered) throws Exception {
    final SplittableRandom random = new SplittableRandom(seed);
    final List<Entry> entries = new ArrayList<>();
    final List<int[]> postings = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      final int[] ordinals = random.ints(1 + random.nextInt(largest), 0, 0x10000).sorted().distinct().toArray();
      postings.add(ordinals);
      entries.add(new Entry(bytes(i), posting(ordinals)));
    }
    try (HOTLeafPage ordinary = HOTLeafFrames.leaf(IndexType.CAS, entries);
        HOTLeafPage stored = Reader.HEAP.read(HOTLeafFrames.write(HOTLeafFrames.FULL, ordinary))) {
      final ChunkAccumulator accumulator = new ChunkAccumulator();
      for (int round = 0; round < 6; round++) {
        final TreeSet<Long> expected = new TreeSet<>();
        long chunk = 0;
        for (int i = random.nextInt(40); i < 40; i++) {
          // Ascending chunks, as a walk in key order meets them, or chunks that repeat and go back.
          chunk = ordered
              ? chunk + 1 + random.nextInt(3)
              : random.nextInt(4);
          final long high = chunk << 16;
          for (final int ordinal : postings.get(i)) {
            expected.add(high | ordinal);
          }
          final HOTLeafPage leaf = random.nextInt(4) == 0
              ? ordinary
              : stored;
          accumulator.addChunk(leaf, leaf.valueRef(i), high);
        }
        assertArrayEquals(expected.stream().mapToLong(Long::longValue).toArray(),
            accumulator.toNodeReferencesAndReset().getNodeKeys().toArray());
      }
    }
  }

  @Example
  @Verifies("FMT-229")
  void aPostingWhoseOrdinalsDoNotAscendIsNotCollected() throws Exception {
    final byte[] image = HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0,
        List.of(new Entry(bytes(1), posting(0, 1, 2, 3)), new Entry(bytes(2), posting(1, 3))), true, new long[0],
        KeyForm.CHOSEN);
    final int ordinals = image.length - 2;
    assertEquals(0b11_10_01_00, image[ordinals] & 0xff, "the first posting in two bits each");
    for (final int damaged : new int[] {0b11_01_01_00, 0b10_11_01_00, 0b11_10_00_00, 0b11_10_00_01}) {
      image[ordinals] = (byte) damaged;
      for (final Reader reader : Reader.values()) {
        try (HOTLeafPage leaf = reader.read(image)) {
          final ChunkAccumulator accumulator = new ChunkAccumulator();
          assertThrows(IllegalArgumentException.class, () -> accumulator.addChunk(leaf, leaf.valueRef(0), 0));
          accumulator.reset();
          accumulator.addChunk(leaf, leaf.valueRef(1), 1L << 16);
          assertArrayEquals(new long[] {0x10001, 0x10003},
              accumulator.toNodeReferencesAndReset().getNodeKeys().toArray());
        }
      }
    }
  }

  @Property(tries = 60)
  @Verifies("FMT-227")
  void aDamagedByteGivesAnAnswerOrAnException(@ForAll final long seed, @ForAll @IntRange(max = 6) final int kind,
      @ForAll @IntRange(max = SHAPES - 1) final int shape) throws Exception {
    final SplittableRandom random = new SplittableRandom(seed);
    final IndexType type = KINDS[kind];
    final List<Entry> all = entries(random, type, shape);
    final List<Entry> entries = all.subList(0, Math.min(all.size(), 24));
    final byte[] image = HOTLeafReferenceCodec.encode(type, 7, 3, 0, entries, true, new long[0], KeyForm.CHOSEN);
    for (int round = 0; round < 200; round++) {
      final byte[] damaged = image.clone();
      damaged[9 + random.nextInt(image.length - 9)] ^= (byte) (1 << random.nextInt(8));
      final Reader reader = Reader.values()[random.nextInt(4)];
      try (HOTLeafPage leaf = reader.read(damaged)) {
        leaf.findEntry(entries.getFirst().key());
        for (int i = 0; i < leaf.getEntryCount(); i++) {
          leaf.getKey(i);
          leaf.copyStoredValue(i);
        }
        leaf.copyForRead().close();
      } catch (final IllegalStateException | IndexOutOfBoundsException | IllegalArgumentException refused) {
        assertTrue(refused.getMessage() != null);
      }
    }
  }

  private static void refuseOnLoad(final byte[] image, final int at, final int value, final String label) {
    final byte[] damaged = image.clone();
    assertTrue(damaged[at] != (byte) value, label);
    damaged[at] = (byte) value;
    for (final Reader reader : Reader.values()) {
      HOTLeafLayoutConformanceTest.assertRefused(reader, damaged, label);
    }
  }

  private static void assertRoundTrip(final IndexType type, final List<Entry> entries) throws Exception {
    final byte[] image;
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(type, entries)) {
      image = HOTLeafFrames.write(HOTLeafFrames.FULL, leaf);
      assertArrayEquals(HOTLeafReferenceCodec.encode(type, 7, 3, leaf.getCommonPrefixLen(), entries, true, new long[0],
          KeyForm.CHOSEN), image);
    }
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(image); HOTLeafPage copy = leaf.copyForRead()) {
        HOTLeafFrames.assertReads(leaf, entries, reader.name());
        HOTLeafFrames.assertReads(copy, entries, "copy of " + reader);
      }
    }
  }

  // ------------------------------------------------------------------ generated leaves

  private static List<Entry> entries(final SplittableRandom random, final IndexType type, final int shape) {
    final int wanted = switch (random.nextInt(4)) {
      case 0 -> 1 + random.nextInt(3);
      case 1 -> 31 + random.nextInt(4);
      case 2 -> 512;
      default -> 1 + random.nextInt(200);
    };
    final byte[] common = new byte[random.nextInt(12)];
    random.nextBytes(common);
    final int length = 1 + random.nextInt(shape == 4
        ? 90
        : 64);
    final byte[] mask = new byte[length];
    for (int bits = random.nextInt(40) + 1; bits > 0; bits--) {
      mask[random.nextInt(length)] |= (byte) (1 << random.nextInt(8));
    }
    final TreeMap<byte[], byte[]> sorted = new TreeMap<>(Arrays::compareUnsigned);
    final boolean sameLength = random.nextBoolean();
    final int valueLength = random.nextInt(60);
    int size = 0;
    for (int tries = 0; tries < 2 * wanted && sorted.size() < wanted; tries++) {
      final byte[] suffix = suffix(random, shape, length, mask);
      final byte[] key = Arrays.copyOf(common, common.length + suffix.length);
      System.arraycopy(suffix, 0, key, common.length, suffix.length);
      if (sorted.containsKey(key)) {
        continue;
      }
      final byte[] value = type.hasOpaqueValues()
          ? opaque(random, sameLength
              ? valueLength
              : random.nextInt(60))
          : postingValue(random);
      size += 4 + key.length + value.length;
      if (size > 60_000) {
        break;
      }
      sorted.put(key, value);
    }
    return toEntries(sorted);
  }

  private static byte[] suffix(final SplittableRandom random, final int shape, final int length, final byte[] mask) {
    switch (shape) {
      case 0: { // equal lengths, chosen bits vary
        final byte[] suffix = new byte[length];
        for (int i = 0; i < length; i++) {
          suffix[i] = (byte) (0x5a & ~mask[i] | random.nextInt() & mask[i]);
        }
        return suffix;
      }
      case 1: { // short keys over a small alphabet: one is often the start of another
        final byte[] suffix = new byte[random.nextInt(6)];
        for (int i = 0; i < suffix.length; i++) {
          suffix[i] = bytes(0, 1, 0x80, 0xff)[random.nextInt(4)];
        }
        return suffix;
      }
      case 2: // a number and a chunk, as in a value index
        return ByteBuffer.allocate(14)
                         .putLong(random.nextInt(100_000) ^ Long.MIN_VALUE)
                         .putShort((short) 0)
                         .putInt(random.nextInt(3))
                         .array();
      case 3: { // text of different lengths
        final byte[] suffix = new byte[random.nextInt(40)];
        for (int i = 0; i < suffix.length; i++) {
          suffix[i] = (byte) ('a' + random.nextInt(26));
        }
        return suffix;
      }
      case 4: { // around and above the 64 bytes of bit columns
        final byte[] suffix = new byte[Math.max(0, length - random.nextInt(3))];
        Arrays.fill(suffix, (byte) 'x');
        for (int i = 0; i < 4 && suffix.length > 0; i++) {
          suffix[random.nextInt(suffix.length)] = (byte) random.nextInt();
        }
        return suffix;
      }
      default: { // nothing in common
        final byte[] suffix = new byte[random.nextInt(65)];
        random.nextBytes(suffix);
        return suffix;
      }
    }
  }

  private static byte[] opaque(final SplittableRandom random, final int length) {
    final byte[] value = new byte[length];
    random.nextBytes(value);
    return value;
  }

  private static byte[] postingValue(final SplittableRandom random) {
    return switch (random.nextInt(12)) {
      case 0 -> bytes(0xfe);
      case 1 -> {
        final byte[] bitmap = opaque(random, 1 + random.nextInt(200));
        bitmap[0] = -1;
        yield bitmap;
      }
      case 2 -> {
        final byte[] marker = opaque(random, 21);
        marker[0] = (byte) 0xfd;
        yield marker;
      }
      case 3 -> opaque(random, random.nextInt(20));
      case 4 -> posting(random.ints(1 + random.nextInt(64), 0, 65536).sorted().distinct().toArray());
      default -> posting(1000 + random.nextInt(4000));
    };
  }

  private static List<Entry> toEntries(final TreeMap<byte[], byte[]> sorted) {
    final List<Entry> entries = new ArrayList<>();
    sorted.forEach((key, value) -> entries.add(new Entry(key, value)));
    return entries;
  }

  private static void set(final byte[] key, final int bit, final boolean set) {
    final int mask = 0x80 >>> bit % 8;
    key[bit / 8] = (byte) (set
        ? key[bit / 8] | mask
        : key[bit / 8] & ~mask);
  }
}
