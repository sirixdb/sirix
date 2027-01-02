package io.sirix.index.aggregate;

import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import io.sirix.index.changelog.ChangeLogGroupKey;
import io.sirix.index.hot.AbstractHOTIndexWriter;
import io.sirix.page.PageReference;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.pax.HeapBits;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import static io.sirix.index.aggregate.TemporalAggregatePacking.bits;
import static io.sirix.index.aggregate.TemporalAggregatePacking.octetAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.unsignedAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.unsignedSize;

/**
 * Small raw HOT slots; all mutation and revision ownership use the standard secondary-index path.
 */
public final class TemporalAggregateStorage extends AbstractHOTIndexWriter<byte[]> implements AutoCloseable {
  private static final boolean WORK_DIAGNOSTICS = Boolean.getBoolean("sirix.hot.mergeDiag");
  private static final LongAdder GROUP_HEADS_VISITED = new LongAdder();
  private static final LongAdder GROUP_HEADS_DECODED = new LongAdder();
  private static final LongAdder PART_CHUNKS_READ = new LongAdder();
  private static final LongAdder SLOTS_WRITTEN = new LongAdder();
  private static final LongAdder HEADS_READ = new LongAdder();

  public static long slotsWritten() {
    return SLOTS_WRITTEN.sum();
  }

  public static long headsRead() {
    return HEADS_READ.sum();
  }

  static final byte[] HEADER = {0};
  /** The weight up to which a part has the lowest tier (FMT-602). */
  private static final int TIER_UNIT = 256;
  /** A full chunk of a part with its lengths and its key. */
  private static final int CHUNK_SLOT_BYTES = TemporalAggregateParts.CHUNK_BYTES + 16;
  /**
   * FMT-604: the slots of a leaf take five full chunks at most. A commit stores again the slots of
   * its leaves that are about to leave the versioning window, so what the publication of one record
   * stores grows with the leaf it ends in; and the smaller the leaves, the more of them and the more
   * nodes above them one publication reads. Five chunks is the smallest limit at which a publication
   * takes no more instructions than without the compact form after 200, 800, 2,000 and 10,000
   * publications. A query of all groups reads every leaf, so a smaller limit costs page reads too. A
   * rule of this writer: a reader takes a leaf of any size.
   */
  static final int LEAF_BYTES = 5 * CHUNK_SLOT_BYTES;
  private byte[] keyBuffer = new byte[32];
  private final Reader reader;
  private long nodesWritten;

  public static boolean workDiagnosticsEnabled() {
    return WORK_DIAGNOSTICS;
  }

  public static long groupHeadsVisited() {
    return GROUP_HEADS_VISITED.sum();
  }

  public static long groupHeadsDecoded() {
    return GROUP_HEADS_DECODED.sum();
  }

  public static long partChunksRead() {
    return PART_CHUNKS_READ.sum();
  }

  public TemporalAggregateStorage(final StorageEngineWriter writer, final int index) {
    this(writer, index, true);
  }

  /**
   * A store whose leaves fill their pages, as the leaves of the other indexes do. No aggregate is
   * stored this way: the tests of the shared index writer build trees of full pages through it.
   */
  public static TemporalAggregateStorage withFullPagesForTesting(final StorageEngineWriter writer, final int index) {
    return new TemporalAggregateStorage(writer, index, false);
  }

  private TemporalAggregateStorage(final StorageEngineWriter writer, final int index, final boolean limited) {
    super(writer, IndexType.TEMPORAL_AGGREGATE, index);
    if (limited) {
      limitLeaves((key, shared) -> LEAF_BYTES);
    }
    initializeTemporalAggregateIndex();
    reader = new Reader(writer, () -> rootReference, false);
  }

  static void resetForBuild(final StorageEngineWriter writer, final int index) {
    final TemporalAggregateIndexPage page = writer.prepareSecondaryIndexPage(IndexType.TEMPORAL_AGGREGATE);
    if (!page.isIndexInitialized(index)) {
      return;
    }
    final List<DerivedRevisionMapping> mappings = index == 0
        ? DerivedRevisionMapping.readAll(writer)
        : List.of();
    page.resetTemporalAggregateIndexTree(writer, index, writer.getLog());
    for (final DerivedRevisionMapping mapping : mappings) {
      mapping.write(writer);
    }
  }

  public long nodesWritten() {
    return nodesWritten;
  }

  public Reader reader() {
    return reader;
  }

  public void put(final byte[] key, final byte[] value) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);
    if (key.length == 0 || key.length > 2048 || value.length > 2048) {
      throw new IllegalArgumentException("Temporal aggregate slot exceeds inline bound");
    }
    doIndex(key, key.length, value, value.length);
    if (WORK_DIAGNOSTICS) {
      SLOTS_WRITTEN.increment();
    }
    if (key[0] == 3) {
      nodesWritten++;
    }
  }

  public void putPart(final long id, final byte[] bytes) {
    final int chunks = TemporalAggregateParts.chunkCount(bytes.length);
    for (int chunk = 0; chunk < chunks; chunk++) {
      put(partKey(id, chunk), TemporalAggregateParts.chunk(bytes, chunk));
    }
  }

  /**
   * The directory entry of one group: its row count and its parts, the checkpoint first (FMT-602).
   */
  public static final class GroupHead {
    private static final VarHandle WORD = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final int TIER_BITS = 3;
    private static final int TIER_MASK = (1 << TIER_BITS) - 1;
    private final long rows;
    private final long[] parts;
    private final byte[] tiers;
    private final long checkpointWeight;
    private final long deltaWeight;

    public GroupHead(final long rows, final int checkpointTier, final long[] parts, final byte[] tiers) {
      this(rows, checkpointTier, parts, tiers, 1, 0);
    }

    public GroupHead(final long rows, final int checkpointTier, final long[] parts, final byte[] tiers,
        final long checkpointWeight, final long deltaWeight) {
      this(rows, checkpointWeight, deltaWeight, parts.clone(), tiers.clone());
      if (checkpointTier != tiers[0]) {
        throw new IllegalArgumentException("The first temporal aggregate part is not of the checkpoint tier");
      }
    }

    /** Takes over both arrays without a copy: a scan of all groups decodes thousands of heads. */
    private GroupHead(final long rows, final long checkpointWeight, final long deltaWeight, final long[] parts,
        final byte[] tiers) {
      if (checkpointWeight < 1 || deltaWeight < 0 || rows < 0 || parts.length == 0
          || parts.length > TemporalAggregateParts.MAX_PARTS || tiers.length != parts.length || tiers[0] < 1
          || tiers[0] > TemporalAggregateParts.MAX_TIERS || parts[0] < 1) {
        throw new IllegalArgumentException("Invalid temporal aggregate group head");
      }
      // Eight bits per tier count its parts, which stay below the fan-in of sixteen.
      long counts = 0;
      for (int index = 1; index < parts.length; index++) {
        final int tier = tiers[index];
        if (parts[index] < 1 || tier < 0 || tier >= tiers[0]) {
          throw new IllegalArgumentException("Invalid temporal aggregate part id/tier");
        }
        counts += 1L << (tier << 3);
        if ((counts >>> (tier << 3) & 0xFF) >= TemporalAggregateParts.FAN_IN) {
          throw new IllegalArgumentException("Too many temporal aggregate parts of one tier");
        }
      }
      this.rows = rows;
      this.checkpointWeight = checkpointWeight;
      this.deltaWeight = deltaWeight;
      this.parts = parts;
      this.tiers = tiers;
    }

    public long rows() {
      return rows;
    }

    public int checkpointTier() {
      return tiers[0];
    }

    public long checkpointWeight() {
      return checkpointWeight;
    }

    public long deltaWeight() {
      return deltaWeight;
    }

    public long[] parts() {
      return parts.clone();
    }

    public byte[] tiers() {
      return tiers.clone();
    }

    /** The bytes of FMT-602. */
    public byte[] encode() {
      long base = parts[0];
      long largest = base;
      for (final long part : parts) {
        base = Math.min(base, part);
        largest = Math.max(largest, part);
      }
      final int width = bits(largest - base);
      // The part count and the width take one byte each.
      final int header =
          2 + unsignedSize(rows) + unsignedSize(checkpointWeight) + unsignedSize(deltaWeight) + unsignedSize(base);
      final Output out = new Output(header, (long) parts.length * (width + TIER_BITS)).octet(parts.length)
                                                                                      .unsigned(rows)
                                                                                      .unsigned(checkpointWeight)
                                                                                      .unsigned(deltaWeight)
                                                                                      .unsigned(base)
                                                                                      .octet(width);
      final HeapBits.Appender packed = out.packed();
      if (width + TIER_BITS < Long.SIZE + 1) {
        for (int index = 0; index < parts.length; index++) {
          packed.append(parts[index] - base | (long) tiers[index] << width, width + TIER_BITS);
        }
      } else {
        for (int index = 0; index < parts.length; index++) {
          packed.append(parts[index] - base, width).append(tiers[index], TIER_BITS);
        }
      }
      packed.finish();
      return out.bytes();
    }

    public static GroupHead decode(final byte[] value) {
      final int count = octetAt(value, 0);
      int at = 1;
      final long rows = unsignedAt(value, at);
      at += unsignedSize(rows);
      final long checkpointWeight = unsignedAt(value, at);
      at += unsignedSize(checkpointWeight);
      final long deltaWeight = unsignedAt(value, at);
      at += unsignedSize(deltaWeight);
      final long base = unsignedAt(value, at);
      at += unsignedSize(base);
      final int width = octetAt(value, at++);
      if (width >= Long.SIZE) {
        throw new IllegalStateException("Temporal aggregate group head has too wide part ids");
      }
      final int bits = count * (width + TIER_BITS);
      final int padding = -bits & 7;
      if (value.length != at + (bits + padding) / Byte.SIZE
          || (value[value.length - 1] & 0xFF) >>> (Byte.SIZE - padding) != 0) {
        throw new IllegalStateException("Invalid temporal aggregate group head length or padding");
      }
      final long[] parts = new long[count];
      final byte[] tiers = new byte[count];
      final long mask = (1L << width) - 1;
      final int step = width + TIER_BITS;
      long position = (long) at << 3;
      // FMT-602: the base is the smallest part id and the width the smallest for the largest one.
      long lowest = Long.MAX_VALUE;
      long all = 0;
      if (step < Long.SIZE - 5 && value.length > Long.BYTES - 1) {
        // Eight bytes hold a field of up to 57 bits wherever it starts, and one of 58 bits, which starts
        // at an even bit. For the last fields the eight bytes end with the head.
        final int last = value.length - Long.BYTES;
        for (int index = 0; index < count; index++, position += step) {
          final int from = Math.min((int) (position >>> 3), last);
          final long field = (long) WORD.get(value, from) >>> (int) position - (from << 3);
          final long above = field & mask;
          lowest = Math.min(lowest, above);
          all |= above;
          parts[index] = base + above;
          tiers[index] = (byte) (field >>> width & TIER_MASK);
        }
      } else {
        for (int index = 0; index < count; index++, position += step) {
          final long above = HeapBits.decodeAt(value, position, width);
          lowest = Math.min(lowest, above);
          all |= above;
          parts[index] = base + above;
          tiers[index] = (byte) HeapBits.decodeAt(value, position + width, TIER_BITS);
        }
      }
      if (lowest != 0 || bits(all) != width) {
        throw new IllegalStateException("Temporal aggregate group head whose base or width is not the smallest");
      }
      try {
        return new GroupHead(rows, checkpointWeight, deltaWeight, parts, tiers);
      } catch (final IllegalArgumentException damaged) {
        throw new IllegalStateException("Invalid temporal aggregate group head", damaged);
      }
    }
  }

  @Override
  protected byte[] getKeyBuffer() {
    return keyBuffer;
  }

  @Override
  protected void setKeyBuffer(final byte[] buffer) {
    keyBuffer = buffer;
  }

  @Override
  protected int serializeKey(final byte[] key, final byte[] buffer, final int offset) {
    System.arraycopy(key, 0, buffer, offset, key.length);
    return key.length;
  }

  @Override
  public void close() {
    reader.close();
  }

  @FunctionalInterface
  public interface GroupConsumer {
    void accept(byte[] key, GroupHead group);
  }

  public static final class Reader implements AutoCloseable {
    /** One object for all callers, by which a builder sees that its next part has the same store. */
    private final TemporalAggregateParts.Store parts = new Lender();
    private final StorageEngineReader storage;
    private final HOTTrieReader trie;
    private long nodesRead;
    private final Supplier<@Nullable PageReference> root;
    /** Whether no commit replaces the pages this reader sees: all of its reads have one root. */
    private final boolean committed;
    private @Nullable PageReference committedRoot;

    public Reader(final StorageEngineReader storage, final int index) {
      this(storage,
          () -> storage.getTemporalAggregateIndexPage(storage.getActualRevisionRootPage()).getIndexReference(index),
          !storage.hasTrxIntentLog());
    }

    private Reader(final StorageEngineReader storage, final Supplier<@Nullable PageReference> root,
        final boolean committed) {
      this.storage = storage;
      trie = new HOTTrieReader(storage);
      this.root = root;
      this.committed = committed;
    }

    /**
     * The root of the tree. A point read asks for it once for the head and once for every chunk of a
     * part, and the way to it leads over the revision root and the page of the aggregate indexes. In a
     * committed revision that way is the same every time, so it is walked once. A reader with an intent
     * log sees pages that its transaction replaces and walks it for every read, the rule of the other
     * index readers ({@code AbstractHOTIndexReader#getRootReference}).
     */
    private @Nullable PageReference root() {
      PageReference reference = committedRoot;
      if (reference == null) {
        reference = root.get();
        if (committed) {
          committedRoot = reference;
        }
      }
      return reference;
    }

    public long nodesRead() {
      return nodesRead;
    }

    public byte @Nullable [] get(final byte[] key) {
      if (WORK_DIAGNOSTICS && key[0] == 1) {
        HEADS_READ.increment();
      }
      if (key[0] == 3) {
        nodesRead++;
        if (WORK_DIAGNOSTICS) {
          PART_CHUNKS_READ.increment();
        }
      }
      final PageReference reference = root();
      if (reference == null) {
        return null;
      }
      for (int attempt = 0; attempt < 16; attempt++) {
        final MemorySegment value = trie.get(reference, key);
        if (value == null) {
          return null;
        }
        try {
          final byte[] copy = value.toArray(ValueLayout.JAVA_BYTE);
          if (trie.validateCurrentLeaf()) {
            return copy.length == 0
                ? null
                : copy;
          }
        } catch (final RuntimeException failure) {
          if (trie.validateCurrentLeaf()) {
            throw failure;
          }
        }
      }
      throw new IllegalStateException("Temporal aggregate leaf did not stabilize");
    }

    /**
     * The chunks of parts. A read of totals borrows the first chunk of a part from its leaf and asks
     * afterwards whether the leaf still held it; every other read gets a copy.
     */
    private final class Lender implements TemporalAggregateParts.LendingStore {
      @Override
      public byte @Nullable [] read(final long part, final int chunk) {
        return get(partKey(part, chunk));
      }

      @Override
      public @Nullable MemorySegment lend(final long part) {
        nodesRead++;
        if (WORK_DIAGNOSTICS) {
          PART_CHUNKS_READ.increment();
        }
        final PageReference reference = root();
        if (reference == null) {
          return null;
        }
        final MemorySegment value = trie.get(reference, partKey(part, 0));
        return value == null || value.byteSize() == 0
            ? null
            : value;
      }

      @Override
      public boolean lentIsStored() {
        return trie.validateCurrentLeaf();
      }
    }

    public boolean groups(final long maximumHeads, final GroupConsumer consumer) {
      if (maximumHeads < 0) {
        throw new IllegalArgumentException("Negative temporal aggregate dictionary bound");
      }
      Objects.requireNonNull(consumer);
      final PageReference reference = root();
      if (reference == null) {
        return true;
      }
      try (HOTTrieReader groupReader = new HOTTrieReader(storage);
          HOTRangeCursor cursor = groupReader.readingSiblingsTogether().range(reference, new byte[] {1}, new byte[] {2})) {
        long heads = 0;
        while (cursor.hasNext()) {
          if (WORK_DIAGNOSTICS) {
            GROUP_HEADS_VISITED.increment();
          }
          if (heads == maximumHeads) {
            return false;
          }
          heads++;
          cursor.advance();
        }
      }
      try (HOTTrieReader groupReader = new HOTTrieReader(storage);
          HOTRangeCursor cursor = groupReader.readingSiblingsTogether().range(reference, new byte[] {1}, new byte[] {2})) {
        while (cursor.hasNext()) {
          final HOTRangeCursor.Entry entry = cursor.next();
          if (WORK_DIAGNOSTICS) {
            GROUP_HEADS_DECODED.increment();
          }
          consumer.accept(entry.keyBytes(), GroupHead.decode(entry.valueBytes()));
        }
      }
      return true;
    }

    /**
     * {@link #groups} for a consumer that reads the first chunk of every part of each group that has
     * records. Once such a read had to go to the file, the pages for the groups that follow are
     * fetched together (FMT-605).
     */
    public boolean groupsWithParts(final long maximumHeads, final GroupConsumer consumer) {
      Objects.requireNonNull(consumer);
      final GroupWindow window = new GroupWindow(consumer);
      if (!groups(maximumHeads, window)) {
        return false;
      }
      window.flush();
      return true;
    }

    /** Holds back the next groups of a scan, so that their pages can be fetched with one request. */
    private final class GroupWindow implements GroupConsumer {
      private static final int MAXIMUM_GROUPS = 1024;
      private static final int MAXIMUM_PARTS = 4096;
      private final GroupConsumer consumer;
      private final byte[][] keys = new byte[MAXIMUM_GROUPS][];
      private final GroupHead[] heads = new GroupHead[MAXIMUM_GROUPS];
      private int size;
      private int partCount;
      /** Whether pages were missing where the scan read last. */
      private boolean missing;

      private GroupWindow(final GroupConsumer consumer) {
        this.consumer = consumer;
      }

      @Override
      public void accept(final byte[] key, final GroupHead group) {
        keys[size] = key;
        heads[size++] = group;
        partCount += group.parts.length;
        if (size == MAXIMUM_GROUPS || partCount >= MAXIMUM_PARTS) {
          flush();
        }
      }

      private void flush() {
        if (missing) {
          missing = fetchFrom(0);
        }
        for (int at = 0; at < size; at++) {
          final long before = storage.hotPagesReadAlone();
          consumer.accept(keys[at], heads[at]);
          if (!missing && storage.hotPagesReadAlone() != before) {
            fetchFrom(at + 1);
            missing = true;
          }
        }
        size = 0;
        partCount = 0;
      }

      /** Returns whether pages were missing. */
      private boolean fetchFrom(final int first) {
        final PageReference reference = root();
        final byte[][] chunks = new byte[partCount][];
        int count = 0;
        for (int at = first; at < size; at++) {
          if (heads[at].rows != 0) {
            for (final long part : heads[at].parts) {
              chunks[count++] = partKey(part, 0);
            }
          }
        }
        return reference != null && trie.loadPathsTogether(reference, chunks, count) > 0;
      }
    }

    public TemporalAggregateParts.Store parts() {
      return parts;
    }

    @Override
    public void close() {
      trie.close();
    }
  }

  private static int significantBytes(final long value) {
    return (bits(value) + 7) >>> 3;
  }

  /**
   * Length, then the significant bytes: the byte order of these forms is the order of the numbers.
   */
  private static void ordered(final byte[] key, final int offset, final long value, final int length) {
    key[offset] = (byte) length;
    ChangeLogGroupKey.putNumber(key, offset + 1, value, length);
  }

  /**
   * A tier follows the content of a part, not its bytes. If it followed the bytes, narrower columns
   * would lower the checkpoint's tier and rewrite the checkpoint after fewer changes.
   */
  static int tierForWeight(final long weight) {
    final long units = (weight + TIER_UNIT - 1) / TIER_UNIT;
    return Math.min(TemporalAggregateParts.MAX_TIERS - 1, (Long.SIZE - 1 - Long.numberOfLeadingZeros(units)) / 4);
  }

  /** The key of FMT-603 for one chunk of a part. */
  static byte[] partKey(final long part, final int chunk) {
    if (part < 0 || chunk < 0) {
      throw new IllegalArgumentException("Negative temporal aggregate part or chunk number");
    }
    final int partBytes = significantBytes(part);
    final int chunkBytes = significantBytes(chunk);
    final byte[] key = new byte[3 + partBytes + chunkBytes];
    key[0] = 3;
    ordered(key, 1, part, partBytes);
    ordered(key, 2 + partBytes, chunk, chunkBytes);
    return key;
  }
}
