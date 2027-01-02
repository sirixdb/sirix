package io.sirix.benchmark;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.memorymapped.MMFileReader;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;

/**
 * What the engine does with one HOT leaf page, for leaves of the usual and of the worst shapes. The
 * class uses only what main and a change to the leaf form have in common, so each build runs it
 * over leaves that it wrote itself. Used by {@link HotLeafTimingBenchmark} and
 * {@link HotLeafCountMain}.
 */
public final class HotLeafWork implements AutoCloseable {

  /** The contents of a leaf: the index kind, its keys and its values. */
  public enum Shape {
    /** Numbers of a value index, one posting each: the usual leaf. */
    NUMBERS(IndexType.CAS, 300),
    /** Texts of nearly the same length that differ in few digits. */
    TEXTS(IndexType.CAS, 200),
    /** Texts without any order: every bit of 40 bytes differs somewhere. */
    RANDOM_TEXTS(IndexType.CAS, 200),
    /** Texts of 1 to 48 bytes, so that keys end anywhere. */
    UNEVEN_TEXTS(IndexType.CAS, 200),
    /** Texts of 80 to 120 bytes without order, too long for bit columns. */
    LONG_TEXTS(IndexType.CAS, 120),
    /** Few keys, each with 64 references. */
    MANY_REFERENCES(IndexType.CAS, 100),
    /** Keys whose references are folded bitmaps. */
    BITMAPS(IndexType.CAS, 60),
    /** The leaf of a path or name index: three keys with a large bitmap each. */
    PATHS(IndexType.PATH, 3),
    /** Valid times: 17 key bytes and a chunk number. */
    VALID_TIMES(IndexType.VALIDTIME, 300),
    /** Rows of a projection index: eight key bytes and a value of 100 bytes. */
    ROWS(IndexType.PROJECTION, 300),
    /** Small values of different lengths, as the change log has them. */
    CHANGES(IndexType.CHANGE_LOG, 400),
    /** A leaf with the largest number of entries. */
    FULL_LEAF(IndexType.CAS, 512);

    private final IndexType type;
    private final int entries;

    Shape(final IndexType type, final int entries) {
      this.type = type;
      this.entries = entries;
    }
  }

  /** One operation over the leaf. */
  public enum Operation {
    /** Read a stored leaf into the form a cache keeps. */
    LOAD,
    /** Read a stored leaf and one of its values: a point read that finds nothing cached. */
    LOAD_AND_READ,
    /** Find a key in a cached leaf. */
    FIND,
    /** Look for a key that the cached leaf does not have. */
    MISS,
    /** Find a key in a cached leaf and read its value. */
    READ,
    /** Read the key and the value of every entry of a cached leaf. */
    SCAN,
    /** Combine a stored leaf with two fragments that changed eight entries each. */
    COMBINE,
    /** Copy a cached leaf for a transaction and insert a key: the first change of a leaf. */
    FIRST_CHANGE,
    /** Insert a key into a leaf that the transaction has changed before, and remove it. */
    NEXT_CHANGE,
    /** Write all entries of a changed leaf. */
    WRITE_ALL,
    /** Write the one changed entry of a leaf. */
    WRITE_CHANGE
  }

  private static final int PROBES = 256;

  private final Shape shape;
  private final ResourceConfiguration full = configuration(VersioningType.FULL);
  private final ResourceConfiguration sparse = configuration(VersioningType.INCREMENTAL);
  private final MMFileReader reader = new MMFileReader(MemorySegment.NULL, MemorySegment.NULL,
      new ByteHandlerPipeline(), SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build(), null);
  private final Arena arena = Arena.ofShared();
  private final MemorySegmentBytesOut sink = new MemorySegmentBytesOut(256 * 1024);
  private final byte[][] probes = new byte[PROBES][];
  private final byte[][] absent = new byte[PROBES][];
  private final byte[][] values;
  private final byte[] newKey;
  private final byte[] newValue;
  private final MemorySegment wire;
  private final MemorySegment[] changes = new MemorySegment[2];
  private final HOTLeafPage cached;
  private final HOTLeafPage changed;
  private final HOTLeafPage oneChange;
  private final ChunkAccumulator accumulator = new ChunkAccumulator();
  private final byte[] buffer = new byte[1 << 16];
  private int cursor;

  @SuppressWarnings("MustBeClosedChecker") // The leaves and the arena are closed in close().
  public HotLeafWork(final Shape shape) throws Exception {
    this.shape = shape;
    Allocators.getInstance().init(1L << 30);
    final SplittableRandom random = new SplittableRandom(20261225L + shape.ordinal());
    // Twice as many keys as the leaf holds: every second one is stored, the others are probes.
    final TreeSet<byte[]> keys = new TreeSet<>(Arrays::compareUnsigned);
    for (int i = 0; keys.size() < 2 * shape.entries + 2; i++) {
      keys.add(key(shape, random, i));
    }
    final byte[][] all = keys.toArray(new byte[0][]);
    values = new byte[shape.entries][];
    final HOTLeafPage leaf = new HOTLeafPage(7, 3, shape.type);
    // Insert in random order, as a transaction does, so that the slots are not sorted.
    final List<Integer> order = new ArrayList<>();
    for (int i = 0; i < shape.entries; i++) {
      order.add(i);
      values[i] = value(shape, random, i);
    }
    order.sort(Comparator.comparingInt(i -> Integer.reverse(i * 0x9E3779B9)));
    for (final int i : order) {
      if (!leaf.put(all[2 * i + 1], values[i])) {
        throw new IllegalStateException("The leaf does not hold " + shape.entries + " entries of " + shape);
      }
    }
    for (int i = 0; i < PROBES; i++) {
      probes[i] = all[2 * random.nextInt(shape.entries) + 1];
      absent[i] = all[2 * random.nextInt(shape.entries + 1)];
    }
    // The key goes to the middle, inside the range of the others, so the common prefix stays.
    newKey = all[shape.entries / 2 * 2];
    newValue = values[0];
    leaf.markAllEntriesDirty();
    wire = store(full, leaf);
    cached = read(wire);
    for (int fragment = 0; fragment < changes.length; fragment++) {
      try (HOTLeafPage copy = cached.copy()) {
        for (int i = 0; i < Math.min(8, shape.entries); i++) {
          final int entry = random.nextInt(shape.entries);
          copy.putOrReplace(all[2 * entry + 1], values[random.nextInt(shape.entries)]);
        }
        changes[fragment] = store(sparse, copy);
      }
    }
    changed = leaf;
    oneChange = cached.copy();
    oneChange.putOrReplace(all[1], values[shape.entries - 1]);
  }

  private static ResourceConfiguration configuration(final VersioningType versioning) {
    return new ResourceConfiguration.Builder("hot-leaf-work").versioningApproach(versioning)
                                                             .maxNumberOfRevisionsToRestore(3)
                                                             .build();
  }

  private MemorySegment store(final ResourceConfiguration configuration, final HOTLeafPage leaf) throws Exception {
    sink.clear();
    PageKind.HOT_LEAF_PAGE.serializePage(configuration, sink, leaf, SerializationType.DATA);
    final byte[] bytes = sink.toByteArray();
    final MemorySegment stored = arena.allocate(bytes.length, 64);
    stored.copyFrom(MemorySegment.ofArray(bytes));
    return stored;
  }

  @SuppressWarnings("MustBeClosedChecker") // The caller closes the leaf.
  private HOTLeafPage read(final MemorySegment stored) throws Exception {
    return (HOTLeafPage) reader.deserializeFromSegment(full, stored);
  }

  private static byte[] key(final Shape shape, final SplittableRandom random, final int i) {
    final ByteBuffer key = ByteBuffer.allocate(160);
    switch (shape) {
      case NUMBERS, MANY_REFERENCES, BITMAPS, FULL_LEAF -> {
        key.putLong(0x8000_0000_0000_0011L).put((byte) 21);
        key.putDouble(100_000 + 7 * i).putInt(0);
      }
      case TEXTS -> {
        key.putLong(0x8000_0000_0000_0011L).put((byte) 1);
        key.put(("https://shop.example/item/" + random.nextInt(50_000) + "/detail").getBytes(StandardCharsets.UTF_8));
        key.putInt(0);
      }
      case RANDOM_TEXTS -> {
        key.putLong(0x8000_0000_0000_0011L).put((byte) 1).put(text(random, 40)).putInt(0);
      }
      case UNEVEN_TEXTS -> {
        key.putLong(0x8000_0000_0000_0011L).put((byte) 1).put(text(random, 1 + random.nextInt(48))).putInt(0);
      }
      case LONG_TEXTS -> {
        key.putLong(0x8000_0000_0000_0011L).put((byte) 1).put(text(random, 80 + random.nextInt(41))).putInt(0);
      }
      case PATHS -> key.putLong(0x8000_0000_0000_0000L | 3 * i + 1).putInt(i % 2);
      case VALID_TIMES -> {
        key.put((byte) 0).putLong(0x8000_0000_0000_0000L | 1L << 40 + i % 3);
        key.putLong(0x8000_0000_0000_0000L | 1_767_225_600_000L + 37_017L * i).putInt(0);
      }
      case ROWS -> key.putLong(0x8000_0000_0000_0000L | i);
      case CHANGES -> key.putLong(0x8000_0000_0000_0000L | 4_096 + i / 3).putInt(i % 3);
      default -> throw new IllegalStateException("No keys for " + shape);
    }
    return Arrays.copyOf(key.array(), key.position());
  }

  private static byte[] text(final SplittableRandom random, final int length) {
    final byte[] text = new byte[length];
    for (int i = 0; i < length; i++) {
      text[i] = (byte) (' ' + random.nextInt(95));
    }
    return text;
  }

  private static byte[] value(final Shape shape, final SplittableRandom random, final int i) {
    return switch (shape) {
      case MANY_REFERENCES -> references(random, 64);
      case BITMAPS -> references(random, 300);
      case PATHS -> references(random, 4_000);
      case ROWS -> bytes(random, 100);
      case CHANGES -> bytes(random, 12 + random.nextInt(40));
      default -> references(random, i % 10 == 0
          ? 2
          : 1);
    };
  }

  private static byte[] bytes(final SplittableRandom random, final int length) {
    final byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }

  private static byte[] references(final SplittableRandom random, final int count) {
    final NodeReferences references = new NodeReferences();
    while (references.getNodeKeys().getLongCardinality() < count) {
      references.addNodeKey(random.nextInt(1 << 16));
    }
    return NodeReferencesSerializer.serialize(references);
  }

  /** Bytes of the stored leaf. */
  public long storedBytes() {
    return wire.byteSize();
  }

  /** Bytes of a fragment with at most eight changed entries. */
  public long fragmentBytes() {
    return changes[0].byteSize();
  }

  /**
   * Run {@code operation} once.
   *
   * @return a figure that depends on what was read and is the same for every correct build
   */
  public long run(final Operation operation) throws Exception {
    final int probe = cursor++ & PROBES - 1;
    return switch (operation) {
      case LOAD -> {
        try (HOTLeafPage leaf = read(wire)) {
          yield leaf.getEntryCount();
        }
      }
      case LOAD_AND_READ -> {
        try (HOTLeafPage leaf = read(wire)) {
          yield value(leaf, leaf.findEntry(probes[probe]));
        }
      }
      case FIND -> cached.findEntry(probes[probe]);
      case MISS -> cached.findEntry(absent[probe]);
      case READ -> value(cached, cached.findEntry(probes[probe]));
      case SCAN -> scan(cached);
      case COMBINE -> {
        final HOTLeafPage oldest = read(wire);
        final HOTLeafPage middle = read(changes[0]);
        final HOTLeafPage newest = read(changes[1]);
        final HOTLeafPage combined =
            VersioningType.INCREMENTAL.combineHOTLeafPages(List.of(newest, middle, oldest), 3, null);
        final long entries = combined.getEntryCount();
        combined.close();
        newest.close();
        middle.close();
        oldest.close();
        yield entries;
      }
      case FIRST_CHANGE -> {
        try (HOTLeafPage copy = cached.copy()) {
          yield insert(copy);
        }
      }
      case NEXT_CHANGE -> {
        final long entries = insert(oneChange);
        if (shape.entries < HOTLeafPage.MAX_ENTRIES) {
          oneChange.deleteAt(oneChange.findEntry(newKey));
        }
        yield entries;
      }
      case WRITE_ALL -> write(full, changed);
      case WRITE_CHANGE -> write(sparse, oneChange);
    };
  }

  private long insert(final HOTLeafPage leaf) {
    final byte[] key = shape.entries == HOTLeafPage.MAX_ENTRIES
        ? probes[0]
        : newKey;
    if (!leaf.putOrReplace(key, newValue)) {
      // The slots of removed keys filled the leaf: make room as the writer does.
      leaf.compact();
      if (!leaf.putOrReplace(key, newValue)) {
        throw new IllegalStateException("The leaf of " + shape + " is full");
      }
    }
    return leaf.getEntryCount();
  }

  /** The bytes differ between the forms, so the figure says only that something was written. */
  private long write(final ResourceConfiguration configuration, final HOTLeafPage leaf) throws Exception {
    sink.clear();
    PageKind.HOT_LEAF_PAGE.serializePage(configuration, sink, leaf, SerializationType.DATA);
    return sink.position() > 0
        ? 1
        : 0;
  }

  private long value(final HOTLeafPage leaf, final int entry) {
    final long ref = leaf.valueRef(entry);
    if (shape.type.hasOpaqueValues()) {
      final int length = HOTLeafPage.refLength(ref);
      leaf.copyRefInto(ref, 0, buffer, 0, length);
      return length * 31L + buffer[length - 1];
    }
    accumulator.addChunk(leaf, ref, 0);
    return accumulator.toNodeReferencesAndReset().getNodeKeys().getLongCardinality();
  }

  private long scan(final HOTLeafPage leaf) {
    long sum = 0;
    final int count = leaf.getEntryCount();
    for (int i = 0; i < count; i++) {
      final int length = leaf.getKeyLength(i);
      sum = sum * 31 + leaf.readKeyIntBE(i, length - Integer.BYTES) + value(leaf, i);
    }
    return sum;
  }

  @Override
  public void close() {
    cached.close();
    changed.close();
    oneChange.close();
    reader.close();
    arena.close();
    sink.close();
  }
}
