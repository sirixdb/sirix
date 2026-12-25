package io.sirix.index.aggregate;

import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import io.sirix.index.hot.AbstractHOTIndexWriter;
import io.sirix.page.PageReference;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.pax.BitUnpackSimd;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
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
    super(writer, IndexType.TEMPORAL_AGGREGATE, index);
    initializeTemporalAggregateIndex();
    reader = new Reader(writer, () -> rootReference);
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

  // Defensive accessors own the primitive arrays; this carrier is not a value-equality key.
  @SuppressWarnings("ArrayRecordComponent")
  public record GroupHead(long rows, int checkpointTier, long[] parts, byte[] tiers, long checkpointWeight,
      long deltaWeight) {
    private static final int TIER_BITS = 3;

    public GroupHead(final long rows, final int checkpointTier, final long[] parts, final byte[] tiers) {
      this(rows, checkpointTier, parts, tiers, 1, 0);
    }

    public GroupHead {
      Objects.requireNonNull(parts);
      Objects.requireNonNull(tiers);
      if (checkpointWeight < 1 || deltaWeight < 0 || rows < 0 || checkpointTier < 1
          || checkpointTier > TemporalAggregateParts.MAX_TIERS || parts.length == 0
          || parts.length > TemporalAggregateParts.MAX_PARTS || tiers.length != parts.length
          || tiers[0] != checkpointTier) {
        throw new IllegalArgumentException("Invalid temporal aggregate group head");
      }
      parts = parts.clone();
      tiers = tiers.clone();
      final int[] counts = new int[checkpointTier];
      for (int index = 0; index < parts.length; index++) {
        if (parts[index] < 1 || (index > 0 && (tiers[index] < 0 || tiers[index] >= checkpointTier
            || ++counts[tiers[index]] >= TemporalAggregateParts.FAN_IN))) {
          throw new IllegalArgumentException("Invalid temporal aggregate part id/tier");
        }
      }
    }

    @Override
    public long[] parts() {
      return parts.clone();
    }

    @Override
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
      final BitUnpackSimd.Appender packed = out.packed();
      for (int index = 0; index < parts.length; index++) {
        packed.append(parts[index] - base, width).append(tiers[index], TIER_BITS);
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
      long position = (long) at << 3;
      for (int index = 0; index < count; index++) {
        parts[index] = base + BitUnpackSimd.decodeAt(value, position, width);
        tiers[index] = (byte) BitUnpackSimd.decodeAt(value, position + width, TIER_BITS);
        position += width + TIER_BITS;
      }
      final int checkpointTier = count == 0
          ? 0
          : tiers[0];
      try {
        return new GroupHead(rows, checkpointTier, parts, tiers, checkpointWeight, deltaWeight);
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
    private final TemporalAggregateParts.Store parts = (part, chunk) -> get(partKey(part, chunk));
    private final StorageEngineReader storage;
    private final HOTTrieReader trie;
    private long nodesRead;
    private final Supplier<@Nullable PageReference> root;

    public Reader(final StorageEngineReader storage, final int index) {
      this(storage,
          () -> storage.getTemporalAggregateIndexPage(storage.getActualRevisionRootPage()).getIndexReference(index));
    }

    private Reader(final StorageEngineReader storage, final Supplier<@Nullable PageReference> root) {
      this.storage = storage;
      trie = new HOTTrieReader(storage);
      this.root = root;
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
      final PageReference reference = root.get();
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

    public boolean groups(final long maximumHeads, final GroupConsumer consumer) {
      if (maximumHeads < 0) {
        throw new IllegalArgumentException("Negative temporal aggregate dictionary bound");
      }
      Objects.requireNonNull(consumer);
      final PageReference reference = root.get();
      if (reference == null) {
        return true;
      }
      try (HOTTrieReader groupReader = new HOTTrieReader(storage);
          HOTRangeCursor cursor = groupReader.range(reference, new byte[] {1}, new byte[] {2})) {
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
          HOTRangeCursor cursor = groupReader.range(reference, new byte[] {1}, new byte[] {2})) {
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
    for (int at = length; at > 0; at--) {
      key[offset + at] = (byte) (value >>> ((length - at) << 3));
    }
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
