package io.sirix.index.changelog;

import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTReadIntent;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.hot.AbstractHOTIndexWriter;
import io.sirix.page.PageReference;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrays;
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
  private static final byte SLABS = 2;
  static final int FLAG_KEY_BYTES = 10;
  private static final VarHandle KEY_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN).withInvokeExactBehavior();
  /**
   * Changed records, and packed bytes of their flags, held before their blocks are written (FMT-238).
   */
  private static final int FLAG_BUFFER = 4096;
  private static final int FLAG_BUFFER_BYTES = 1 << 20;
  private static final int STABLE_READ_ATTEMPTS = 16;
  private static final byte[] REMOVED = {};
  /** A full chunk with its lengths and the longest key. */
  private static final int CHUNK_SLOT_BYTES = CHUNK_BYTES + 16;
  /** FMT-237: about as many slabs as a full page held as stored rows. */
  static final int LEAF_BYTES = 8 * CHUNK_SLOT_BYTES;
  /**
   * FMT-237: for a leaf that holds chunks of one slab only. No later commit adds a slot to it, and a
   * reader needs all of them, as many as a leaf without a limit gets of full chunks.
   */
  static final int SLAB_LEAF_BYTES = 16 * CHUNK_SLOT_BYTES;
  /** The kind and the revision that begin the keys of one slab. */
  private static final int SLAB_PREFIX_BYTES = 1 + Integer.BYTES;
  /** The change log keeps nothing beside its leaves. */
  private static final long NO_SIDE_REFERENCE = -1;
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
  // Flag changes of this maintenance and what it needs to apply them. Neighbours share a row.
  private @Nullable ChangeLogFlagWork flagWork;
  private byte[] lastFlags = REMOVED;
  private long heldFlagBytes;
  // The part outside part 0 that the work area holds, so that comparing and changing a row read it
  // once.
  private long heldBlock = -1;
  private int heldNumber;
  private static volatile WriteWork lastWrite = new WriteWork(0, 0, 0);

  public record WriteWork(int records, int bytes, long slots) {
  }

  public static WriteWork lastWrite() {
    return lastWrite;
  }

  public ChangeLogStorage(final StorageEngineWriter writer, final int projection) {
    super(writer, IndexType.CHANGE_LOG, projection);
    limitLeaves(ChangeLogStorage::leafByteLimit);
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
    if (flagWork != null) {
      flagWork.clearChanges();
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

  /**
   * The chunks of a slab. Adding to its length first would leave the int range below the limit of
   * FMT-237.
   */
  static int chunks(final int slabBytes) {
    return Math.ceilDiv(slabBytes, CHUNK_BYTES);
  }

  /** The bytes of one chunk of a slab; the last one may be shorter. */
  static int chunkBytes(final int slabBytes, final int chunk) {
    return Math.min(CHUNK_BYTES, slabBytes - chunk * CHUNK_BYTES);
  }

  public void write(final ChangeLogSlab slab) {
    final long before = slotsWritten;
    final byte[] bytes = slab.encode();
    final int chunks = chunks(bytes.length);
    for (int chunk = 0; chunk < chunks; chunk++) {
      final int from = chunk * CHUNK_BYTES;
      put(slabKey(slab.revision(), chunk), Arrays.copyOfRange(bytes, from, from + chunkBytes(bytes.length, chunk)));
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
    } else if (flagWork != null) {
      flagWork.changes.remove(record);
    }
  }

  private void changeFlags(final long recordKey, final byte[] flags) {
    final Long2ObjectOpenHashMap<byte[]> changes = flagWork().changes;
    changes.put(recordKey, flags);
    if (changes.size() >= FLAG_BUFFER || heldFlagBytes >= FLAG_BUFFER_BYTES) {
      writeFlagBlocks();
    }
  }

  /** The packed flags of {@code row}; the array of the row before it if they are equal. */
  private byte[] flags(final ChangeLogSlab.Row row) {
    int all = 0;
    for (final byte flags : row.flags) {
      all |= flags;
    }
    if ((all & ~15) != 0) {
      throw new IllegalArgumentException("Unknown change-log cell flags");
    }
    final ChangeLogFlagWork work = flagWork();
    ChangeLogFlagBlock.packRow(row.object, row.flags, work.lane, work.row);
    if (Arrays.equals(work.row, lastFlags)) {
      return lastFlags;
    }
    final byte[] copy = work.row.clone();
    heldFlagBytes += copy.length;
    lastFlags = copy;
    return copy;
  }

  private ChangeLogFlagWork flagWork() {
    ChangeLogFlagWork work = flagWork;
    if (work == null) {
      if (closed) {
        throw new IllegalStateException("Change log is closed");
      }
      work = ChangeLogFlagWork.take(columns);
      flagWork = work;
    }
    return work;
  }

  /**
   * The flags of an exceptional record: a kind byte, 1 for an object and 2 for anything else, then
   * the flags of each column without presence. Null for every other record.
   */
  public byte @Nullable [] provenance(final long record) {
    final ChangeLogFlagWork held = flagWork;
    if (held != null) {
      final byte[] change = held.changes.get(record);
      if (change != null) {
        return change.length == 0
            ? null
            : ChangeLogFlagBlock.decodeRow(change, 0, columns);
      }
    }
    if (exceptionalRows == 0) {
      return null;
    }
    final int row = locateFlags(record);
    if (row == ChangeLogFlagBlock.ABSENT) {
      return null;
    }
    readFlags(record, row);
    return ChangeLogFlagBlock.decodeRow(flagWork().row, 0, columns);
  }

  /** The number of the flag row of {@code recordKey}, or {@link ChangeLogFlagBlock#ABSENT}. */
  private int locateFlags(final long recordKey) {
    return locateFlags(flagWork(), recordKey >>> ChangeLogFlagBlock.SHIFT,
        (int) recordKey & (ChangeLogFlagBlock.RECORDS - 1));
  }

  /** Copy the row that was located last to the work area, unless it is there already. */
  private void readFlags(final long recordKey, final int row) {
    final ChangeLogFlagWork work = flagWork();
    final ChangeLogFlagBlock.Index index = work.index;
    if (index.rowsInside()) {
      return;
    }
    final long block = recordKey >>> ChangeLogFlagBlock.SHIFT;
    final int stored = ChangeLogFlagBlock.groupBytes(row, index.rows(), columns);
    final int first = ChangeLogFlagBlock.partOfRow(row, columns);
    // Either the rows share one part, or a row begins its parts and fills all but the last.
    final int from = ChangeLogFlagBlock.rowInGroup(row, columns);
    for (int at = 0, part = first; at < work.row.length; at += CHUNK_BYTES, part++) {
      holdFlagPart(work, block, part, Math.min(CHUNK_BYTES, stored - at));
      System.arraycopy(work.part, from, work.row, at, Math.min(CHUNK_BYTES, work.row.length - at));
    }
  }

  /** Search part 0 of a block in place. A row found inside it is copied to the work area. */
  private int locateFlags(final ChangeLogFlagWork work, final long block, final int offset) {
    final ChangeLogFlagBlock.Index index = work.index;
    final byte[] key = flagKey(block, 0);
    for (int attempt = 0; attempt < STABLE_READ_ATTEMPTS; attempt++) {
      slotsRead++;
      final HOTLeafPage leaf = reader.navigateToLeaf(rootReference, key);
      try {
        int row = ChangeLogFlagBlock.ABSENT;
        final long part = slot(leaf, key);
        final int size = HOTLeafPage.refLength(part);
        if (size > 0) {
          final MemorySegment slots = leaf.slots();
          row = index.locate(slots, (int) (part >>> Integer.SIZE), size, offset);
          if (row != ChangeLogFlagBlock.ABSENT && index.rowsInside()) {
            MemorySegment.copy(slots, ValueLayout.JAVA_BYTE, index.rowAt(row), work.row, 0, work.row.length);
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

  /**
   * Where the value of {@code key} lies in the slots of its leaf, as {@link HOTLeafPage#valueRef}, or
   * {@link HOTLeafPage#NO_VALUE_REF}. Unlike a slice this needs no object.
   */
  private static long slot(final HOTLeafPage leaf, final byte[] key) {
    final int entry = leaf.findEntry(key);
    return entry < 0
        ? HOTLeafPage.NO_VALUE_REF
        : leaf.valueRef(entry);
  }

  /**
   * Copy a part of a block outside part 0, which must have {@code length} bytes, to the work area.
   */
  private void holdFlagPart(final ChangeLogFlagWork work, final long block, final int number, final int length) {
    if (block == heldBlock && number == heldNumber) {
      return;
    }
    final byte[] key = flagKey(block, number);
    for (int attempt = 0; attempt < STABLE_READ_ATTEMPTS; attempt++) {
      slotsRead++;
      final HOTLeafPage leaf = reader.navigateToLeaf(rootReference, key);
      try {
        final long part = slot(leaf, key);
        if (HOTLeafPage.refLength(part) != length) {
          throw new IllegalStateException("Malformed change-log flag block");
        }
        MemorySegment.copy(leaf.slots(), ValueLayout.JAVA_BYTE, part >>> Integer.SIZE, work.part, 0, length);
        if (reader.validateCurrentLeaf()) {
          heldBlock = block;
          heldNumber = number;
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

  /** A copy of a part of a block outside part 0. */
  private byte[] flagPart(final long block, final int number, final int length) {
    final ChangeLogFlagWork work = flagWork();
    holdFlagPart(work, block, number, length);
    return Arrays.copyOf(work.part, length);
  }

  /**
   * Whether every record from {@code from} has the flags it is about to get. Ends at the first other.
   */
  private boolean flagsStay(final Long2ObjectOpenHashMap<byte[]> changes, final long[] records, final int from,
      final int to) {
    for (int i = from; i < to; i++) {
      final byte[] change = changes.get(records[i]);
      final int row = locateFlags(records[i]);
      if ((row == ChangeLogFlagBlock.ABSENT) != (change.length == 0)) {
        return false;
      }
      if (row != ChangeLogFlagBlock.ABSENT) {
        readFlags(records[i], row);
        if (!Arrays.equals(flagWork().row, change)) {
          return false;
        }
      }
    }
    return true;
  }

  /** Apply the held changes block by block, in key order. */
  // Sonar S127: the loop moves its own position by what it consumed. A second variable would add a
  // store to every step.
  @SuppressWarnings("java:S127")
  private void writeFlagBlocks() {
    final ChangeLogFlagWork work = flagWork;
    if (work == null || work.changes.isEmpty()) {
      return;
    }
    final Long2ObjectOpenHashMap<byte[]> changes = work.changes;
    final int count = changes.size();
    work.records = LongArrays.ensureCapacity(work.records, count, 0);
    final long[] records = work.records;
    changes.keySet().toArray(records);
    Arrays.sort(records, 0, count);
    for (int from = 0, to; from < count; from = to) {
      final long block = records[from] >>> ChangeLogFlagBlock.SHIFT;
      to = from + 1;
      while (to < count && records[to] >>> ChangeLogFlagBlock.SHIFT == block) {
        to++;
      }
      if (exceptionalRows == 0 || !flagsStay(changes, records, from, to)) {
        writeFlagBlock(work, from, to);
      }
    }
    work.clearChanges();
    lastFlags = REMOVED;
    heldFlagBytes = 0;
  }

  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private void writeFlagBlock(final ChangeLogFlagWork work, final int from, final int to) {
    final ChangeLogFlagBlock flags = work.block;
    final long[] records = work.records;
    final long block = records[from] >>> ChangeLogFlagBlock.SHIFT;
    loadFlagBlock(flags, block);
    final int before = flags.records();
    for (int i = from; i < to; i++) {
      final byte[] change = work.changes.get(records[i]);
      flags.set((int) records[i] & (ChangeLogFlagBlock.RECORDS - 1), change.length == 0
          ? null
          : change);
    }
    final int parts = flags.parts();
    for (int part = 0; part < parts; part++) {
      if (flags.changed(part)) {
        put(flagKey(block, part), work.slot, flags.part(part, work.slot));
      }
    }
    for (int part = parts, stored = flags.storedParts(); part < stored; part++) {
      put(flagKey(block, part), REMOVED);
    }
    if (flags.records() != before) {
      exceptionalRows = Math.addExact(exceptionalRows, flags.records() - before);
      headerDirty = true;
    }
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void loadFlagBlock(final ChangeLogFlagBlock flags, final long block) {
    flags.clear();
    if (exceptionalRows == 0) {
      return;
    }
    final byte[] key = flagKey(block, 0);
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
            flags.loadRows(flags.storedRowsInside()
                ? ChangeLogFlagBlock.NO_PARTS
                : (number, length) -> flagPart(block, number, length));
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

  /** The key of a part in the array that every use of such a key shares. Index writes copy it. */
  private byte[] flagKey(final long block, final int part) {
    final byte[] key = flagWork().key;
    KEY_LONG.set(key, 0, (long) FLAG_BLOCKS << 56 | block);
    key[8] = (byte) (part >>> 8);
    key[9] = (byte) part;
    return key;
  }

  static byte[] slabKey(final int revision, final int chunk) {
    return ByteBuffer.allocate(9).put(SLABS).putInt(revision).putInt(chunk).array();
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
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
      if (length < ChangeLogSlab.MIN_BYTES || chunks != chunks(length)) {
        throw new IllegalStateException("Invalid change-log chunk count");
      }
      byte[] bytes = null;
      for (int chunk = 0; chunk < chunks; chunk++) {
        if (WORK_DIAGNOSTICS) {
          CHUNKS_READ.increment();
        }
        final byte[] part =
            Objects.requireNonNull(read(reader, root, slabKey(revision, chunk)), "Missing change-log chunk");
        final int expected = chunkBytes(length, chunk);
        if (part.length != expected) {
          throw new IllegalStateException("Invalid change-log chunk length");
        }
        if (bytes == null) {
          bytes = chunks == 1
              ? part
              : new byte[length];
        }
        if (bytes != part) {
          System.arraycopy(part, 0, bytes, chunk * CHUNK_BYTES, part.length);
        }
      }
      final ChangeLogSlab slab = ChangeLogSlab.decode(Objects.requireNonNull(bytes));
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

  /**
   * One slot, or {@code null} if it is absent or removed. Outside a write transaction it comes from
   * the newest fragment that holds it; a leaf holds many revisions, and merging its fragments for one
   * slot would load up to a whole versioning window (FMT-237).
   */
  static byte @Nullable [] read(final HOTTrieReader reader, final PageReference root, final byte[] key) {
    final HOTLeafEntry entry = reader.readProjectionEntry(root, key, NO_SIDE_REFERENCE, HOTReadIntent.POINT);
    return entry == null || entry.value().length == 0
        ? null
        : entry.value();
  }

  byte[] publicationIdentity() {
    return Objects.requireNonNull(publicationIdentity, "Write the raw slab before its summaries");
  }

  void put(final byte[] key, final byte[] value) {
    put(key, value, value.length);
  }

  /** Store the first {@code length} bytes of {@code value}, which are copied. */
  private void put(final byte[] key, final byte[] value, final int length) {
    if (length > CHUNK_BYTES) {
      throw new IllegalArgumentException("Change-log slot exceeds inline bound");
    }
    heldBlock = -1;
    doIndex(key, key.length, value, length);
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

  private static int leafByteLimit(final byte[] key, final int shared) {
    return shared >= SLAB_PREFIX_BYTES && key[0] == SLABS
        ? SLAB_LEAF_BYTES
        : LEAF_BYTES;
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
      if (flagWork != null) {
        // Not after a failure, when something may still refer to it.
        flagWork.release();
        flagWork = null;
      }
    } finally {
      reader.close();
    }
  }
}
