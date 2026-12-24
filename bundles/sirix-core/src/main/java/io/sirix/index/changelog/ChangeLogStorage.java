package io.sirix.index.changelog;

import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.hot.AbstractHOTIndexWriter;
import io.sirix.page.PageReference;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;

/**
 * One revision-owned change-log tree per source projection. Values are bounded inline HOT slots.
 */
public final class ChangeLogStorage extends AbstractHOTIndexWriter<byte[]> implements AutoCloseable {
  public static final int CHUNK_BYTES = 2048;
  private static final boolean WORK_DIAGNOSTICS = Boolean.getBoolean("sirix.changelog.workDiag");
  private static final LongAdder CHUNKS_READ = new LongAdder();

  public static long chunksRead() {
    return CHUNKS_READ.sum();
  }

  private static final byte[] HEADER = {0};
  private static final byte FLAG_BLOCKS = 1;
  private static final int FLAG_KEY_BYTES = 10;
  private static final VarHandle KEY_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN).withInvokeExactBehavior();
  /** Changed records, and bytes of their flags, held before their blocks are written (FMT-238). */
  private static final int FLAG_BUFFER = 4096;
  private static final int FLAG_BUFFER_BYTES = 1 << 20;
  private static final int STABLE_READ_ATTEMPTS = 16;
  private static final byte[] REMOVED = {};
  private static final byte[] NEXT_AGGREGATE_ID = {5, -1, -1, -1, -1};
  private byte[] keyBuffer = new byte[16];
  private final HOTTrieReader reader;
  private long slotsWritten;
  private byte @Nullable [] publicationIdentity;
  private byte @Nullable [] header;
  private long exceptionalRows;
  private boolean headerDirty;
  private boolean closed;
  private int columns;
  private long slotsRead;
  // Flag changes of this maintenance: the new flags of a record, or REMOVED. Neighbours share a row.
  private @Nullable Long2ObjectOpenHashMap<byte[]> flagChanges;
  private byte[] lastFlags = REMOVED;
  private long heldFlagBytes;
  private final byte[] flagKey = new byte[FLAG_KEY_BYTES];
  private ChangeLogFlagBlock.@Nullable Index flagIndex;
  private @Nullable ChangeLogFlagBlock flagBlock;
  private byte[] packedRow = {};
  private long[] rowLane = {};
  private static volatile WriteWork lastWrite = new WriteWork(0, 0, 0);

  public record WriteWork(int records, int bytes, long slots) {
  }

  public static WriteWork lastWrite() {
    return lastWrite;
  }

  public ChangeLogStorage(final StorageEngineWriter writer, final int projection) {
    super(writer, IndexType.CHANGE_LOG, projection);
    initializeChangeLogIndex();
    reader = new HOTTrieReader(writer);
    header = get(HEADER);
    if (header != null) {
      if (header.length != 20 || ByteBuffer.wrap(header).getInt() != ChangeLogSlab.FORMAT) {
        throw new IllegalStateException("Invalid change-log header");
      }
      columns = ByteBuffer.wrap(header).getInt(8);
      if (columns < 1 || columns > 65535 || ByteBuffer.wrap(header).getInt(4) < 1) {
        throw new IllegalStateException("Invalid change-log coverage header");
      }
      exceptionalRows = ByteBuffer.wrap(header).getLong(12);
      if (exceptionalRows < 0) {
        throw new IllegalStateException("Negative change-log exceptional row count");
      }
    }
  }

  public long slotsWritten() {
    return slotsWritten;
  }

  long slotsRead() {
    return slotsRead;
  }

  public void initialize(final int firstRevision, final byte[] kinds) {
    if (header == null) {
      if (firstRevision < 1 || kinds.length < 1 || kinds.length > 65535) {
        throw new IllegalArgumentException("Invalid change-log schema");
      }
      columns = kinds.length;
      header = ByteBuffer.allocate(20)
                         .putInt(ChangeLogSlab.FORMAT)
                         .putInt(firstRevision)
                         .putInt(kinds.length)
                         .putLong(0)
                         .array();
      put(HEADER, header);
    }
  }

  public boolean initialized() {
    return header != null;
  }

  /** Remove every flag block before resuming capture after an interval without consumers. */
  public void clearProvenance() {
    if (flagChanges != null) {
      flagChanges.clear();
    }
    if (exceptionalRows == 0) {
      return;
    }
    // Collect before mutating: a cursor must not walk a tree it is simultaneously rewriting.
    final List<byte[]> parts = new ArrayList<>();
    try (HOTRangeCursor cursor = reader.range(rootReference, new byte[] {FLAG_BLOCKS}, new byte[] {FLAG_BLOCKS + 1})) {
      while (cursor.hasNext()) {
        final HOTRangeCursor.Entry entry = cursor.next();
        if (entry.value().byteSize() != 0) {
          parts.add(entry.keyBytes());
        }
      }
    }
    for (final byte[] part : parts) {
      put(part, new byte[0]);
    }
    exceptionalRows = 0;
    headerDirty = true;
  }

  public void write(final ChangeLogSlab slab) {
    final long before = slotsWritten;
    final byte[] bytes = slab.encode();
    final int chunks = (bytes.length + CHUNK_BYTES - 1) / CHUNK_BYTES;
    for (int chunk = 0; chunk < chunks; chunk++) {
      put(slabKey(slab.revision(), chunk),
          Arrays.copyOfRange(bytes, chunk * CHUNK_BYTES, Math.min(bytes.length, (chunk + 1) * CHUNK_BYTES)));
    }
    final ThreadLocalRandom random = ThreadLocalRandom.current();
    final ByteBuffer extent = ByteBuffer.allocate(24)
                                        .putInt(bytes.length)
                                        .putInt(chunks)
                                        .putLong(random.nextLong())
                                        .putLong(random.nextLong());
    put(slabKey(slab.revision(), -1), extent.array());
    publicationIdentity = Arrays.copyOfRange(extent.array(), 8, 24);
    lastWrite = new WriteWork(slab.entries().size(), bytes.length, slotsWritten - before);
  }

  /**
   * Record the flags of {@code record} after a change, or that it is gone. Only a row that is not an
   * object or has a flag besides presence is kept. The change is visible to {@link #provenance(long)}
   * at once and is written with its block, at the latest by {@link #close()}.
   */
  public void provenance(final long record, final ChangeLogSlab.@Nullable Row row) {
    requireInitialized();
    if (row != null && row.flags.length != columns) {
      throw new IllegalArgumentException("Change-log provenance schema mismatch");
    }
    if (row != null && row.exceptional()) {
      changeFlags(record, flags(row));
    } else if (exceptionalRows != 0) {
      changeFlags(record, REMOVED);
    } else if (flagChanges != null) {
      flagChanges.remove(record);
    }
  }

  private void changeFlags(final long record, final byte[] flags) {
    Long2ObjectOpenHashMap<byte[]> changes = flagChanges;
    if (changes == null) {
      changes = new Long2ObjectOpenHashMap<>(4);
      flagChanges = changes;
    }
    changes.put(record, flags);
    if (changes.size() >= FLAG_BUFFER || heldFlagBytes >= FLAG_BUFFER_BYTES) {
      writeFlagBlocks();
    }
  }

  /** The flags of {@code row}; the array of the row before it if they are equal. */
  private byte[] flags(final ChangeLogSlab.Row row) {
    final byte[] flags = row.flags;
    final byte[] last = lastFlags;
    final byte kind = row.object
        ? ChangeLogFlagBlock.OBJECT
        : ChangeLogFlagBlock.NOT_AN_OBJECT;
    boolean equal = last.length != 0 && last[0] == kind;
    int all = 0;
    for (int column = 0; column < flags.length; column++) {
      all |= flags[column];
      equal = equal && last[column + 1] == (flags[column] & ~ChangeLogSlab.PRESENT);
    }
    if ((all & ~15) != 0) {
      throw new IllegalArgumentException("Unknown change-log cell flags");
    }
    if (equal) {
      return last;
    }
    final byte[] copy = new byte[flags.length + 1];
    copy[0] = kind;
    for (int column = 0; column < flags.length; column++) {
      copy[column + 1] = (byte) (flags[column] & ~ChangeLogSlab.PRESENT);
    }
    heldFlagBytes += copy.length;
    lastFlags = copy;
    return copy;
  }

  /**
   * The flags of an exceptional record: a kind byte, 1 for an object and 2 for anything else, then
   * the flags of each column without presence. Null for every other record.
   */
  public byte @Nullable [] provenance(final long record) {
    if (flagChanges != null) {
      final byte[] change = flagChanges.get(record);
      if (change != null) {
        return change.length == 0
            ? null
            : change.clone();
      }
    }
    if (exceptionalRows == 0) {
      return null;
    }
    ChangeLogFlagBlock.Index index = flagIndex;
    if (index == null) {
      index = new ChangeLogFlagBlock.Index(columns);
      flagIndex = index;
      packedRow = new byte[ChangeLogFlagBlock.rowBytes(columns)];
      rowLane = new long[columns + 1];
    }
    final long block = record >>> ChangeLogFlagBlock.SHIFT;
    final int row = locateFlags(index, block, (int) record & (ChangeLogFlagBlock.RECORDS - 1));
    if (row == ChangeLogFlagBlock.ABSENT) {
      return null;
    }
    if (!index.rowsInside()) {
      ChangeLogFlagBlock.copyRow(part -> get(flagKey(block, part)), ChangeLogFlagBlock.firstPart(row, columns),
          packedRow);
    }
    return ChangeLogFlagBlock.decodeRow(packedRow, 0, columns, rowLane);
  }

  /** Search part 0 of a block in place. A row found inside it is copied to {@link #packedRow}. */
  private int locateFlags(final ChangeLogFlagBlock.Index index, final long block, final int offset) {
    final byte[] key = flagKey(block);
    for (int attempt = 0; attempt < STABLE_READ_ATTEMPTS; attempt++) {
      slotsRead++;
      final MemorySegment part = reader.get(rootReference, key);
      if (part == null) {
        return ChangeLogFlagBlock.ABSENT;
      }
      try {
        int row = ChangeLogFlagBlock.ABSENT;
        if (part.byteSize() != 0) {
          row = index.locate(part, offset);
          if (row != ChangeLogFlagBlock.ABSENT && index.rowsInside()) {
            MemorySegment.copy(part, ValueLayout.JAVA_BYTE, index.rowAt(row), packedRow, 0, packedRow.length);
          }
        }
        if (reader.validateCurrentLeaf()) {
          return row;
        }
      } catch (final RuntimeException failure) {
        if (reader.validateCurrentLeaf()) {
          throw failure;
        }
      }
    }
    throw new IllegalStateException("Change-log leaf did not stabilize");
  }

  /** Apply the held changes block by block, in key order. */
  private void writeFlagBlocks() {
    final Long2ObjectOpenHashMap<byte[]> changes = flagChanges;
    if (changes == null || changes.isEmpty()) {
      return;
    }
    final long[] records = changes.keySet().toLongArray();
    Arrays.sort(records);
    if (flagBlock == null) {
      flagBlock = new ChangeLogFlagBlock(columns);
    }
    final ChangeLogFlagBlock flags = flagBlock;
    for (int from = 0; from < records.length;) {
      final long block = records[from] >>> ChangeLogFlagBlock.SHIFT;
      loadFlagBlock(flags, block);
      final int before = flags.records();
      for (; from < records.length && records[from] >>> ChangeLogFlagBlock.SHIFT == block; from++) {
        final byte[] change = changes.get(records[from]);
        flags.set((int) records[from] & (ChangeLogFlagBlock.RECORDS - 1), change.length == 0
            ? null
            : change);
      }
      final int parts = flags.parts();
      for (int part = 0; part < parts; part++) {
        if (flags.changed(part)) {
          put(flagKey(block, part), flags.part(part));
        }
      }
      for (int part = parts; part < flags.storedParts(); part++) {
        put(flagKey(block, part), new byte[0]);
      }
      if (flags.records() != before) {
        exceptionalRows = Math.addExact(exceptionalRows, flags.records() - before);
        headerDirty = true;
      }
    }
    changes.clear();
    lastFlags = REMOVED;
    heldFlagBytes = 0;
  }

  private void loadFlagBlock(final ChangeLogFlagBlock flags, final long block) {
    flags.clear();
    if (exceptionalRows == 0) {
      return;
    }
    final byte[] key = flagKey(block);
    for (int attempt = 0; attempt < STABLE_READ_ATTEMPTS; attempt++) {
      slotsRead++;
      final MemorySegment part = reader.get(rootReference, key);
      if (part == null) {
        return;
      }
      try {
        final boolean present = part.byteSize() != 0;
        if (present) {
          flags.loadIndex(part);
        }
        if (reader.validateCurrentLeaf()) {
          if (present) {
            flags.loadRows(number -> get(flagKey(block, number)));
          }
          return;
        }
      } catch (final RuntimeException failure) {
        if (reader.validateCurrentLeaf()) {
          throw failure;
        }
      }
    }
    throw new IllegalStateException("Change-log leaf did not stabilize");
  }

  private void requireInitialized() {
    if (header == null) {
      throw new IllegalStateException("Change log is not initialized");
    }
  }

  /** The key of part 0 in the array that every search for a part 0 uses. */
  private byte[] flagKey(final long block) {
    KEY_LONG.set(flagKey, 0, (long) FLAG_BLOCKS << 56 | block);
    return flagKey;
  }

  private static byte[] flagKey(final long block, final int part) {
    final byte[] key = new byte[FLAG_KEY_BYTES];
    KEY_LONG.set(key, 0, (long) FLAG_BLOCKS << 56 | block);
    key[8] = (byte) (part >>> 8);
    key[9] = (byte) part;
    return key;
  }

  static byte[] slabKey(final int revision, final int chunk) {
    return ByteBuffer.allocate(9).put((byte) 2).putInt(revision).putInt(chunk).array();
  }

  public static ChangeLogSlab read(final StorageEngineReader storage, final int projection, final int revision) {
    final PageReference root =
        storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(projection);
    if (root == null) {
      throw new IllegalStateException("Missing change log");
    }
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      final byte[] header = Objects.requireNonNull(read(reader, root, slabKey(revision, -1)), "Missing change slab");
      if (header.length != 24) {
        throw new IllegalStateException("Invalid change-log chunk directory");
      }
      final ByteBuffer buffer = ByteBuffer.wrap(header);
      final int length = buffer.getInt();
      final int chunks = buffer.getInt();
      if (length < ChangeLogSlab.MIN_BYTES || chunks != (length + (long) CHUNK_BYTES - 1) / CHUNK_BYTES) {
        throw new IllegalStateException("Invalid change-log chunk count");
      }
      final byte[] bytes = new byte[length];
      for (int chunk = 0; chunk < chunks; chunk++) {
        if (WORK_DIAGNOSTICS) {
          CHUNKS_READ.increment();
        }
        final byte[] part =
            Objects.requireNonNull(read(reader, root, slabKey(revision, chunk)), "Missing change-log chunk");
        final int expected = Math.min(CHUNK_BYTES, length - chunk * CHUNK_BYTES);
        if (part.length != expected) {
          throw new IllegalStateException("Invalid change-log chunk length");
        }
        System.arraycopy(part, 0, bytes, chunk * CHUNK_BYTES, part.length);
      }
      final ChangeLogSlab slab = ChangeLogSlab.decode(bytes);
      if (slab.projection() != projection || slab.revision() != revision) {
        throw new IllegalStateException("Change-log identity mismatch");
      }
      return slab;
    }
  }

  static void recordChunkRead() {
    if (WORK_DIAGNOSTICS) {
      CHUNKS_READ.increment();
    }
  }

  /** A slab directory identifies a publication even if truncate reuses its revision and timestamp. */
  public static byte @Nullable [] identity(final StorageEngineReader storage, final int projection,
      final int revision) {
    final PageReference root =
        storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(projection);
    if (root == null) {
      return null;
    }
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      final byte[] directory = read(reader, root, slabKey(revision, -1));
      if (directory == null) {
        return null;
      }
      if (directory.length != 24) {
        throw new IllegalStateException("Invalid change-log identity");
      }
      return Arrays.copyOfRange(directory, 8, 24);
    }
  }

  /** Aggregate declaration reservations live with the log, never in source aggregate pages. */
  public static int nextAggregateId(final StorageEngineReader storage) {
    final PageReference root = storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0);
    if (root == null) {
      return 0;
    }
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      final byte[] next = read(reader, root, NEXT_AGGREGATE_ID);
      return next == null
          ? 0
          : ByteBuffer.wrap(next).getInt();
    }
  }

  public static boolean aggregateIdReserved(final StorageEngineReader storage, final int index) {
    final PageReference root = storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0);
    if (root == null) {
      return false;
    }
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      return read(reader, root, ByteBuffer.allocate(5).put((byte) 5).putInt(index).array()) != null;
    }
  }

  public static void reserveAggregateId(final StorageEngineWriter writer, final int index) {
    if (index < 0 || index == Integer.MAX_VALUE || aggregateIdReserved(writer, index)) {
      throw new IllegalArgumentException("Temporal aggregate id has already been reserved or is invalid: " + index);
    }
    final int next = Math.max(nextAggregateId(writer), index + 1);
    try (ChangeLogStorage storage = new ChangeLogStorage(writer, 0)) {
      storage.put(ByteBuffer.allocate(5).put((byte) 5).putInt(index).array(), new byte[] {1});
      storage.put(NEXT_AGGREGATE_ID, ByteBuffer.allocate(4).putInt(next).array());
    }
  }

  private byte @Nullable [] get(final byte[] key) {
    slotsRead++;
    return read(reader, rootReference, key);
  }

  static byte @Nullable [] read(final HOTTrieReader reader, final PageReference root, final byte[] key) {
    for (int attempt = 0; attempt < 16; attempt++) {
      final MemorySegment value = reader.get(root, key);
      if (value == null) {
        return null;
      }
      try {
        final byte[] copy = value.toArray(ValueLayout.JAVA_BYTE);
        if (reader.validateCurrentLeaf()) {
          return copy.length == 0
              ? null
              : copy;
        }
      } catch (final RuntimeException failure) {
        if (reader.validateCurrentLeaf()) {
          throw failure;
        }
      }
    }
    throw new IllegalStateException("Change-log leaf did not stabilize");
  }

  byte[] publicationIdentity() {
    return Objects.requireNonNull(publicationIdentity, "Write the raw slab before its summaries");
  }

  void put(final byte[] key, final byte[] value) {
    if (value.length > CHUNK_BYTES) {
      throw new IllegalArgumentException("Change-log slot exceeds inline bound");
    }
    doIndex(key, key.length, value, value.length);
    storePassedLeafAsFragment();
    slotsWritten++;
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
    if (closed) {
      return;
    }
    closed = true;
    try {
      writeFlagBlocks();
      if (headerDirty) {
        ByteBuffer.wrap(Objects.requireNonNull(header)).putLong(12, exceptionalRows);
        put(HEADER, header);
      }
    } finally {
      reader.close();
    }
  }
}
