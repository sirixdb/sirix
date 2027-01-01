/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafBody;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionImage;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.HOTLeafFrames.Reader;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.page.HOTLeafReferenceCodec.KeyForm;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.stream.IntStream;
import java.util.TreeMap;
import java.util.Random;
import java.util.Collections;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.sirix.page.HOTLeafLayoutConformanceTest.PROJECTION;
import static io.sirix.page.HOTLeafLayoutConformanceTest.PROJECTION_ENTRIES;
import static io.sirix.page.HOTLeafLayoutConformanceTest.assertRefused;
import static io.sirix.page.HOTLeafLayoutConformanceTest.bytes;
import static io.sirix.page.HOTLeafLayoutConformanceTest.posting;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.SPARSE;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Fields around the sections of a kind-12 image, who owns its frame, and how fragments combine. */
@Isolated
final class HOTLeafEnvelopeTest {
  private static final HexFormat HEX = HexFormat.of();

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  // ------------------------------------------------------------------ stop-bit fields

  /** The page key is a stop-bit field of up to ten groups, least significant first. */
  @Test
  @Verifies("FMT-211")
  void thePageKeyDecodesAtEveryGroupCountAndMatchesTheWriter() throws Exception {
    final List<Long> keys = new ArrayList<>(List.of(0L, 1L, Long.MAX_VALUE, (1L << 56) | 1L));
    for (int groups = 1; groups < 9; groups++) {
      keys.add((1L << 7 * groups) - 1);
      keys.add(1L << 7 * groups);
    }
    for (final long key : keys) {
      final byte[] image = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, key, 3, 0, PROJECTION_ENTRIES, false,
          new long[0], KeyForm.CHOSEN);
      for (final Reader reader : Reader.values()) {
        try (HOTLeafPage leaf = reader.read(image)) {
          assertEquals(key, leaf.getPageKey());
          HOTLeafFrames.assertReads(leaf, PROJECTION_ENTRIES, "page key " + key);
        }
      }
      try (HOTLeafPage leaf = new HOTLeafPage(key, 3, IndexType.PROJECTION)) {
        for (final Entry entry : PROJECTION_ENTRIES) {
          assertTrue(leaf.put(entry.key(), entry.value()));
        }
        assertArrayEquals(image, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf), "writer encoding of page key " + key);
      }
    }
  }

  /** A stop-bit field is valid when it ends within its width, the tenth group included. */
  @Test
  @Verifies("FMT-211")
  void stopBitFieldsRefuseMoreThanTheirWidth() throws Exception {
    for (final String padded : new String[] {"8700", "87808080808080808000"}) {
      try (HOTLeafPage leaf = Reader.HEAP.read(withPageKey(padded))) {
        assertEquals(7, leaf.getPageKey());
        HOTLeafFrames.assertReads(leaf, PROJECTION_ENTRIES, padded);
      }
    }
    try (HOTLeafPage leaf = Reader.HEAP.read(withPageKey("ffffffffffffffffff01"))) {
      assertEquals(-1L, leaf.getPageKey(), "the tenth group carries bit 63 of the u64 domain");
    }
    for (final Reader reader : Reader.values()) {
      assertRefused(reader, withPageKey("ffffffffffffffffff02"), "65 bits");
      assertRefused(reader, withPageKey("8780808080808080808000"), "eleven groups");
      assertRefused(reader, withSideMap("818080808000", 123, 888), "six groups of a u32 count");
    }
  }

  // ------------------------------------------------------------------ side references

  @Test
  @Verifies("FMT-211")
  void theSideMapHasAscendingKeysAndPageOffsetsOfAtLeastZero() throws Exception {
    try (HOTLeafPage leaf = Reader.HEAP.read(withSideMap("02", Long.MIN_VALUE, 123, 123, 0))) {
      assertEquals(123, leaf.getPageReference(Long.MIN_VALUE).getKey());
      assertEquals(0, leaf.getPageReference(123).getKey());
    }
    final byte[][] damaged = {withSideMap("02", 123, 888, 123, 999), withSideMap("02", 123, 888, -1, 999),
        withSideMap("01", 123, -1), withSideMap("02", 123, 888), withSideMap("01", 123, 888, 124, 889)};
    for (int i = 0; i < damaged.length; i++) {
      for (final Reader reader : Reader.values()) {
        assertRefused(reader, damaged[i], "side map " + i);
      }
      final byte[] image = damaged[i];
      assertThrows(IllegalStateException.class, () -> HOTLeafFrames.projectionImage(image));
    }
  }

  /**
   * FMT-211 caps the side-reference count at 512 owners times 65,536 sub-ids. A trailer of exactly
   * that many pairs is accepted, and one more pair is refused even with every byte present. The 512
   * MiB trailers live in sparse mapped files, so neither memory nor disk holds their span.
   */
  @Test
  @Verifies("FMT-211")
  void theSideReferenceCountHasAMaximum(@TempDir final Path directory) throws IOException {
    final int maximum = 512 * 65_536;
    assertEquals(maximum, sideReferenceCount(directory.resolve("maximum"), "80808010", maximum));
    final var resolveValue = directory.resolve("over");
    assertThrows(IllegalStateException.class, () -> sideReferenceCount(resolveValue, "81808010", maximum + 1L));
  }

  /** Read the count of a trailer that holds the bytes of {@code pairs} pairs. */
  private static int sideReferenceCount(final Path file, final String count, final long pairs) throws IOException {
    final byte[] header = HEX.parseHex(count);
    final long size = header.length + pairs * 2 * Long.BYTES;
    try (FileChannel channel = FileChannel.open(file, CREATE_NEW, SPARSE, READ, WRITE);
        Arena arena = Arena.ofConfined()) {
      channel.write(ByteBuffer.wrap(header), 0);
      channel.write(ByteBuffer.wrap(new byte[1]), size - 1);
      return HOTLeafBody.readSideReferenceCount(
          new MemorySegmentBytesIn(channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena)));
    }
  }

  /**
   * More pairs than a leaf has entries, on a fresh thread whose reader scratch has its first size.
   */
  @Test
  @Verifies("FMT-211")
  void aSideMapLargerThanTheEntryCountReadsBackInFull() throws Exception {
    final long[] pairs = new long[2 * 513];
    for (int i = 0; i < 513; i++) {
      pairs[2 * i] = i;
      pairs[2 * i + 1] = 1000 + i;
    }
    final byte[] image = withSideMap("8104", pairs);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread reader = new Thread(() -> {
      try (HOTLeafPage leaf = Reader.HEAP.read(image)) {
        assertEquals(513, leaf.overflowPageRefKeysSorted().length);
        assertEquals(1512L, leaf.getPageReference(512).getKey());
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    reader.start();
    reader.join();
    if (failure.get() != null) {
      throw new AssertionError("reading 513 side references failed", failure.get());
    }
  }

  // ------------------------------------------------------------------ sources and owners

  /** Readers accept any {@link BytesIn}, not only the two built-in sources. */
  @Test
  @Verifies("FMT-236")
  void aLeafReadsFromAnyBytesInImplementation() throws Exception {
    try (HOTLeafPage leaf = (HOTLeafPage) new PagePersister().deserializePage(HOTLeafFrames.FULL,
        new ForeignBytesIn(PROJECTION), SerializationType.DATA)) {
      HOTLeafFrames.assertReads(leaf, PROJECTION_ENTRIES, "foreign source");
    }
    final ForeignBytesIn selection = new ForeignBytesIn(PROJECTION);
    selection.position(1);
    assertArrayEquals(bytes(0x33), PageKind.deserializeHOTProjectionEntry(selection, bytes(9), 0).value());
    selection.position(1);
    assertArrayEquals(bytes(0x33), HOTProjectionImage.copyIfFits(selection).select(bytes(9), 0).value());
  }

  /**
   * A stored leaf holds one frame of its own size; a refused image and a closed leaf give it back.
   */
  @Test
  @Verifies("FMT-236")
  void aStoredLeafBindsItsFrameAndReturnsIt() throws Exception {
    final FrameSlotAllocator allocator = FrameSlotAllocator.getInstance();
    final int frameClass = FrameSlotAllocator.indexForSize(PROJECTION.length);
    final long priorAllocations = allocator.allocateCount(frameClass);
    final long priorReleases = allocator.releaseCount(frameClass);
    try (HOTLeafPage leaf = Reader.HEAP.read(PROJECTION)) {
      final long stamp = leaf.readStamp();
      assertTrue(stamp > 0 && (stamp & 1) == 0, "the leaf must use its allocator slot generation");
      assertTrue(leaf.validateStamp(leaf.readStampBinding(), stamp));
    }
    final byte[] trailing = Arrays.copyOf(PROJECTION, PROJECTION.length + 1);
    assertThrows(IllegalStateException.class, () -> Reader.HEAP.read(trailing));
    assertEquals(2, allocator.allocateCount(frameClass) - priorAllocations);
    assertEquals(2, allocator.releaseCount(frameClass) - priorReleases);

    final AtomicInteger releases = new AtomicInteger();
    final MemorySegment segment = MemorySegment.ofArray(trailing);
    final ByteHandler.DecompressionResult frame =
        new ByteHandler.DecompressionResult(segment, segment, releases::incrementAndGet, new AtomicBoolean());
    final var pagePersister = new PagePersister();
    final var memorySegmentBytesIn = new MemorySegmentBytesIn(segment);
    assertThrows(IllegalStateException.class,
        () -> pagePersister.deserializePage(HOTLeafFrames.FULL, memorySegmentBytesIn, SerializationType.DATA, frame));
    assertTrue(frame.ownershipTransferred().get());
    assertEquals(1, releases.get());
    frame.close();
    assertEquals(1, releases.get());
  }

  /** The copy of a stored leaf is a writable leaf of 512 entries; the stored leaf itself is not. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-236")
  void aCopyTakesEntriesUpToTheLimitAndTheStoredLeafNone(final Reader reader) throws Exception {
    try (HOTLeafPage stored = reader.read(PROJECTION)) {
      final Throwable refusal = assertThrows(Throwable.class, () -> stored.put(bytes(10), bytes(1)));
      assertTrue(refusal instanceof IllegalStateException || refusal instanceof AssertionError, refusal.toString());
      try (HOTLeafPage copy = stored.copy()) {
        assertUnchanged(copy);
        for (int i = copy.getEntryCount(); i < HOTLeafPage.MAX_ENTRIES; i++) {
          assertTrue(copy.put(bytes(10, i >>> 8, i), bytes(1)), "insert " + i);
        }
        assertEquals(-1L << PROJECTION_ENTRIES.size(), copy.getDirtyBitmapWord(0), "each inserted entry is changed");
        assertFalse(copy.put(bytes(11), bytes(1)));
        assertArrayEquals(bytes(0x2a), copy.getValue(copy.findEntry(bytes(7))));
      }
      HOTLeafFrames.assertReads(stored, PROJECTION_ENTRIES, "after the copy changed");
      assertUnchanged(stored);
    }
  }

  /** An empty leaf has no sections; what is read of it can be filled. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-210")
  @Verifies("FMT-236")
  void aCopyOfAnEmptyLeafTakesEntries(final Reader reader) throws Exception {
    final byte[] image;
    try (HOTLeafPage empty = new HOTLeafPage(7, 3, IndexType.PROJECTION)) {
      image = HOTLeafFrames.write(HOTLeafFrames.FULL, empty);
    }
    try (HOTLeafPage stored = reader.read(image); HOTLeafPage copy = stored.copy()) {
      assertEquals(0, stored.getEntryCount());
      for (int i = 0; i < HOTLeafPage.MAX_ENTRIES; i++) {
        assertTrue(copy.put(bytes(i >>> 8, i), bytes(i)), "insert " + i);
      }
      assertArrayEquals(bytes(0x12), copy.getValue(copy.findEntry(bytes(0, 0x12))));
      // No stored section describes an empty leaf, so it is an ordinary one from the start.
      if (reader != Reader.FRAGMENT) {
        assertTrue(stored.put(bytes(1), bytes(2)));
        assertArrayEquals(bytes(2), stored.getValue(0));
      }
    }
  }

  /** A merge that needs more entries, or more bytes, than a leaf holds says so. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void aFragmentThatDoesNotFitIsNotMerged(final Reader reader) throws Exception {
    final List<Entry> older = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      older.add(new Entry(bytes(2, i), new byte[1000]));
    }
    try (HOTLeafPage fragment = reader.read(
        HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, older, true, new long[0], KeyForm.CHOSEN))) {
      try (HOTLeafPage newest = new HOTLeafPage(7, 4, IndexType.PROJECTION)) {
        for (int i = 0; i < 510; i++) {
          assertTrue(newest.put(bytes(1, i >>> 8, i), bytes(1)));
        }
        assertTrue(newest.fillProjectionEntry(fragment, 0));
        assertTrue(newest.fillProjectionEntry(fragment, 1));
        assertFalse(newest.fillProjectionEntry(fragment, 2), "entry 513");
        assertTrue(newest.fillProjectionEntry(fragment, 1), "an entry that is there needs no room");
        assertEquals(512, newest.getEntryCount());
      }
      try (HOTLeafPage newest = new HOTLeafPage(7, 4, IndexType.PROJECTION)) {
        assertTrue(newest.put(bytes(1), new byte[60_000]));
        int filled = 0;
        while (newest.fillProjectionEntry(fragment, filled)) {
          filled++;
        }
        assertEquals(5, filled, "of 1006 bytes each in the 5530 that are left");
        assertEquals(6, newest.getEntryCount());
      }
    }
  }

  /** Two keys of twelve bytes that differ in one bit read back whole, wherever the bit lies. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-234")
  void aSingleDifferingKeyBitIsReadAtEveryPosition(final Reader reader) throws Exception {
    for (int bit = 0; bit < 12 * Byte.SIZE; bit++) {
      final byte[] low = bytes(0x91, 0x82, 0x73, 0x64, 0x55, 0x46, 0x37, 0x28, 0x19, 0xa1, 0xb2, 0xc3);
      final byte[] high = low.clone();
      final byte mask = (byte) (0x80 >>> (bit & 7));
      low[bit >>> 3] &= (byte) ~mask;
      high[bit >>> 3] |= mask;
      final List<Entry> entries = List.of(new Entry(low, posting(7)), new Entry(high, posting(7, 9)));
      try (HOTLeafPage leaf = reader.read(
          HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0, entries, true, new long[0], KeyForm.CHOSEN))) {
        HOTLeafFrames.assertReads(leaf, entries, reader + " bit " + bit);
        assertEquals(7, leaf.firstPostingOrdinal(leaf.valueRef(1)));
      }
    }
  }

  /** A merge may use the last byte of a leaf and no more. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void aMergedPostingMayFillTheLeaf(final Reader reader) throws Exception {
    final Entry last = new Entry(bytes(2), posting(1, 2, 3));
    try (HOTLeafPage fragment = reader.read(
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0, List.of(last), true, new long[0], KeyForm.CHOSEN))) {
      for (int over = 0; over < 2; over++) {
        final byte[] large = new byte[HOTLeafPage.DEFAULT_SIZE - 5 - 31 + over];
        large[0] = (byte) 0xff;
        try (HOTLeafPage newest = new HOTLeafPage(7, 4, IndexType.CAS)) {
          assertTrue(newest.put(bytes(1), large));
          assertEquals(over == 0, newest.fillPostingEntry(fragment, 0), over + " bytes too many");
          HOTLeafFrames.assertReads(newest, over == 0
              ? List.of(new Entry(bytes(1), large), last)
              : List.of(new Entry(bytes(1), large)), reader.name());
        }
      }
    }
  }

  /** Only a posting has a first ordinal. */
  @Test
  @Verifies("FMT-235")
  void aTombstoneHasNoFirstOrdinal() throws Exception {
    try (HOTLeafPage leaf = Reader.HEAP.read(HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0,
        List.of(new Entry(bytes(4, 1), bytes(0xfe))), true, new long[0], KeyForm.CHOSEN))) {
      final long tombstone = leaf.valueRef(0);
      assertThrows(IllegalArgumentException.class, () -> leaf.firstPostingOrdinal(tombstone));
    }
  }

  /**
   * Entries of an older fragment land in their place whatever order they come in, and never twice.
   */
  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
  @Verifies("FMT-211")
  void fragmentEntriesAreFilledInAnyOrder(final long seed) throws Exception {
    final Random random = new Random(seed);
    final List<Entry> older = new ArrayList<>();
    final TreeMap<Integer, Entry> expected = new TreeMap<>();
    for (int i = 0; i < 120; i++) {
      final Entry entry = new Entry(bytes(9, i / 7, i), bytes(1, i));
      older.add(entry);
      expected.put(2 * i, entry);
    }
    try (
        HOTLeafPage fragment = Reader.FRAGMENT.read(
            HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, older, true, new long[0], KeyForm.CHOSEN));
        HOTLeafPage newest = new HOTLeafPage(7, 4, IndexType.PROJECTION)) {
      for (int i = 0; i < 120; i++) {
        if (random.nextInt(4) == 0) {
          // The newer fragment holds some of the older keys, and some of its own between them.
          final boolean own = random.nextBoolean();
          final Entry entry = own
              ? new Entry(bytes(9, i / 7, i, 5), bytes(2, i))
              : new Entry(older.get(i).key(), bytes(2, i));
          assertTrue(newest.put(entry.key(), entry.value()));
          expected.put(2 * i + (own
              ? 1
              : 0), entry);
        }
      }
      final List<Integer> rows = new ArrayList<>(IntStream.range(0, 120).boxed().toList());
      if (seed > 1) {
        // Runs of ascending rows with jumps between them, and some rows twice.
        Collections.rotate(rows, random.nextInt(120));
        rows.addAll(rows.subList(10, 30));
        Collections.swap(rows, random.nextInt(120), random.nextInt(120));
      }
      for (final int row : rows) {
        assertTrue(newest.fillProjectionEntry(fragment, row));
      }
      HOTLeafFrames.assertReads(newest, List.copyOf(expected.values()), "seed " + seed);
    }
  }

  /** No entry differs from the stored image, whichever way the leaf is asked. */
  private static void assertUnchanged(final HOTLeafPage leaf) {
    assertFalse(leaf.hasDirty());
    assertEquals(0, leaf.dirtyEntryCount());
    assertEquals(0, leaf.getDirtyEntryCount());
    for (int entry = 0; entry < leaf.getEntryCount(); entry++) {
      assertFalse(leaf.isEntryDirty(entry));
      assertEquals(0L, leaf.getDirtyBitmapWord(entry >>> 6));
    }
  }

  // ------------------------------------------------------------------ fragments

  /** An older complete leaf under a newer fragment, both as stored. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  @Verifies("FMT-235")
  void storedPostingFragmentsCombine(final VersioningType versioning) throws Exception {
    for (final IndexType index : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      final List<Entry> older = List.of(new Entry(bytes(4, 1), posting(1, 2)),
          new Entry(bytes(4, 2), posting(255, 256)), new Entry(bytes(4, 3), posting(0, 65_535)));
      final byte[] newest = HOTLeafReferenceCodec.encode(index, 7, 4, 2, List.of(new Entry(bytes(4, 2), bytes(0xfe))),
          false, new long[0], KeyForm.CHOSEN);
      final byte[] oldest = HOTLeafReferenceCodec.encode(index, 7, 3, 1, older, true, new long[0], KeyForm.CHOSEN);
      try (HOTLeafPage first = Reader.FRAGMENT.read(newest);
          HOTLeafPage second = Reader.FRAGMENT.read(oldest);
          HOTLeafPage result = versioning.combineHOTLeafPages(List.of(first, second), 3, null)) {
        HOTLeafFrames.assertReads(result, List.of(older.get(0), new Entry(bytes(4, 2), bytes(0xfe)), older.get(2)),
            index.toString());
      }
    }
  }

  /** The changed entries of a writer reach the next fragment; older ones are filled from below. */
  @ParameterizedTest
  @ValueSource(ints = {1, 7, 9, 80})
  @Verifies("FMT-217")
  void aSparseFragmentIsCompletedFromTheLeafBelow(final int keyBytes) throws Exception {
    final ResourceConfiguration sliding = ResourceConfiguration.newBuilder("hot-leaf-sliding")
                                                               .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                               .build();
    final byte[] initial = {11, 22, 33, 44, 55, 66, 77};
    final byte[] change = {12, 23, 34, 45, 56, 67, 78};
    final byte[][] keys = new byte[4][keyBytes];
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < keys.length; i++) {
      keys[i][keyBytes - 1] = (byte) (i + 1);
      entries.add(new Entry(keys[i], initial));
    }
    try (HOTLeafPage source = HOTLeafFrames.leaf(IndexType.PROJECTION, entries);
        HOTLeafPage old = Reader.HEAP.read(HOTLeafFrames.write(HOTLeafFrames.FULL, source));
        HOTLeafPage writer = old.copyForRevision(4)) {
      assertTrue(writer.putOrReplace(keys[1], change));
      assertTrue(writer.putOrReplace(keys[3], change));
      try (HOTLeafPage latest = Reader.HEAP.read(HOTLeafFrames.write(sliding, writer));
          HOTLeafPage reconstructed = latest.copy()) {
        assertFalse(latest.isCompleteDump());
        HOTLeafFrames.assertReads(latest, List.of(new Entry(keys[1], change), new Entry(keys[3], change)), "fragment");
        assertTrue(reconstructed.fillProjectionEntry(old, 0));
        assertTrue(reconstructed.fillProjectionEntry(old, 2));
        assertTrue(reconstructed.putOrReplace(keys[1], initial));
        HOTLeafFrames.assertReads(old, entries, "leaf below");
        assertArrayEquals(change, latest.getValue(latest.findEntry(keys[1])));
        HOTLeafFrames.assertReads(reconstructed,
            List.of(entries.get(0), entries.get(1), entries.get(2), new Entry(keys[3], change)), "reconstructed");
      }
    }
  }

  // ------------------------------------------------------------------ fixtures

  /** {@link HOTLeafLayoutConformanceTest#PROJECTION} with its one-byte page key replaced. */
  private static byte[] withPageKey(final String pageKey) {
    final ByteArrayOutputStream image = new ByteArrayOutputStream();
    image.write(PROJECTION, 0, 3);
    image.writeBytes(HEX.parseHex(pageKey));
    image.write(PROJECTION, 4, PROJECTION.length - 4);
    return image.toByteArray();
  }

  private static byte[] withSideMap(final String count, final long... words) {
    final byte[] header = HEX.parseHex(count);
    final ByteBuffer image = ByteBuffer.allocate(PROJECTION.length + header.length + words.length * Long.BYTES);
    image.put(PROJECTION).put(2, (byte) 1).put(header);
    for (final long word : words) {
      image.putLong(Long.reverseBytes(word));
    }
    return image.array();
  }

  /** A third-party {@link BytesIn}: delegates to a heap source without being one. */
  private static final class ForeignBytesIn implements BytesIn<byte[]> {
    private final ByteArrayBytesIn delegate;

    ForeignBytesIn(final byte[] bytes) {
      delegate = new ByteArrayBytesIn(bytes);
    }

    @Override
    public int readInt() {
      return delegate.readInt();
    }

    @Override
    public long readLong() {
      return delegate.readLong();
    }

    @Override
    public byte readByte() {
      return delegate.readByte();
    }

    @Override
    public boolean readBoolean() {
      return delegate.readBoolean();
    }

    @Override
    public double readDouble() {
      return delegate.readDouble();
    }

    @Override
    public float readFloat() {
      return delegate.readFloat();
    }

    @Override
    public short readShort() {
      return delegate.readShort();
    }

    @Override
    public BigInteger readBigInteger() {
      return delegate.readBigInteger();
    }

    @Override
    public String readUtf8() {
      return delegate.readUtf8();
    }

    @Override
    public long readStopBit() {
      return delegate.readStopBit();
    }

    @Override
    public void read(final byte[] bytes) {
      delegate.read(bytes);
    }

    @Override
    public void read(final byte[] bytes, final int offset, final int length) {
      delegate.read(bytes, offset, length);
    }

    @Override
    public long position() {
      return delegate.position();
    }

    @Override
    public void position(final long newPosition) {
      delegate.position(newPosition);
    }

    @Override
    public void skip(final long bytes) {
      delegate.skip(bytes);
    }

    @Override
    public long remaining() {
      return delegate.remaining();
    }

    @Override
    public byte[] getSource() {
      return delegate.getSource();
    }

    @Override
    public byte[] getUnderlying() {
      return delegate.getUnderlying();
    }

    @Override
    public InputStream inputStream() {
      return delegate.inputStream();
    }

    @Override
    public byte[] toByteArray() {
      return delegate.toByteArray();
    }
  }
}
