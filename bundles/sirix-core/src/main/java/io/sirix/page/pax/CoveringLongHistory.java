package io.sirix.page.pax;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.PostCommitHook;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.index.IndexType;
import io.sirix.io.RevisionFileData;
import io.sirix.io.StorageType;
import io.sirix.node.DeletedNode;
import io.sirix.node.NodeKind;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.settings.Constants;
import it.unimi.dsi.fastutil.HashCommon;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Set;
import java.util.zip.CRC32C;
import org.jspecify.annotations.Nullable;

/**
 * Session-local covering index for a caller-selected set of JSON integer identities. File order
 * follows the supplied keys. Group replacement identities together. The file contains application
 * data. Protect it like the database and delete it when no longer needed. Register as a hook or
 * refresh explicitly. A sealed snapshot may be reopened for the same committed pin.
 */
public final class CoveringLongHistory implements PostCommitHook, AutoCloseable {
  private static final int SIZE = 4096, SLOTS = 30, HEADER = 8, START = HEADER + SLOTS * Short.BYTES;
  private static final int STRIDE = Integer.BYTES + Long.BYTES;
  private static final int DIGEST_BYTES = 32;
  private final FileChannel file;
  private final long maxBytes;
  private boolean sealed;
  private final long[] keys;
  private final long[] sorted;
  private final int[] ordinals;
  private final int[] checks;
  private final boolean[] dirty;
  private final long[] leaves;
  private final ByteBuffer old = buffer();
  private final ByteBuffer next = buffer();
  private final CRC32C crc = new CRC32C();
  private final Object updates = new Object();
  private @Nullable InternalResourceSession<?, ?> owner;
  private volatile @Nullable Snapshot published;

  private record Snapshot(int revision, RevisionFileData stamp, long document, long documentHash, long history,
      long historyHash, @Nullable Packed packed) {
    boolean matches(final StorageEngineReader pin) {
      if (pin.getRevisionNumber() != revision) {
        return false;
      }
      final var root = pin.getActualRevisionRootPage();
      final var doc = root.getIndirectDocumentIndexPageReference();
      final var index = root.getIndirectRecordToRevisionsIndexPageReference();
      return doc.hasHash() && doc.getKey() == document && doc.getHashAsLong() == documentHash && index.hasHash()
          && index.getKey() == history && index.getHashAsLong() == historyHash;
    }
  }

  public CoveringLongHistory(final Path path, final long maxBytes, final long... nodeKeys) throws IOException {
    this(path, maxBytes, nodeKeys, false);
  }

  private CoveringLongHistory(final Path path, final long maxBytes, final long[] nodeKeys, final boolean sealed)
      throws IOException {
    this.maxBytes = maxBytes;
    this.sealed = sealed;
    final int count = (int) ((nodeKeys.length + SLOTS - 1L) / SLOTS);
    if (count == 0 || maxBytes < (sealed
        ? SIZE
        : (long) count * SIZE)) {
      throw new IllegalArgumentException("Expected keys and sufficient covering file budget");
    }
    keys = nodeKeys.clone();
    // Store only ordinal + 1 in the hash table. The caller-ordered keys resolve collisions.
    ordinals = new int[HashCommon.arraySize(keys.length, 0.75f)];
    for (int i = 0; i < keys.length; i++) {
      final int slot = findSlot(keys[i]);
      if (keys[i] < 0 || ordinals[slot] != 0) {
        throw new IllegalArgumentException("Expected distinct nonnegative keys");
      }
      ordinals[slot] = i + 1;
    }
    sorted = sealed
        ? new long[0]
        : keys.clone();
    Arrays.sort(sorted);
    checks = new int[count];
    dirty = new boolean[sealed
        ? 0
        : count];
    int pages = sealed
        ? 0
        : 1;
    for (int i = 1; i < sorted.length; i++) {
      if ((sorted[i] >>> Constants.NDP_NODE_COUNT_EXPONENT) != (sorted[i - 1] >>> Constants.NDP_NODE_COUNT_EXPONENT)) {
        pages++;
      }
    }
    leaves = new long[Math.multiplyExact(pages, 2)];
    file = sealed
        ? FileChannel.open(path, StandardOpenOption.READ)
        : createFile(path);
  }

  private int findSlot(final long key) {
    final int mask = ordinals.length - 1;
    int slot = (int) HashCommon.mix(key) & mask;
    while (ordinals[slot] != 0 && keys[ordinals[slot] - 1] != key) {
      slot = (slot + 1) & mask;
    }
    return slot;
  }

  /**
   * Freeze this projection for later reuse. Call only when it is no longer registered as a hook. The
   * trailer binds the block checksums to the key order and committed revision history.
   */
  public void seal(final StorageEngineReader pin) throws IOException {
    synchronized (updates) {
      final Snapshot current = published;
      if (sealed || current == null || pin.isClosed() || pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()
          || pin.getResourceSession() != owner || !current.matches(pin)) {
        throw new IllegalStateException("Expected a complete projection for this pin");
      }
      final Packed packed = planPacking();
      final long offset = (long) packed.checks.length * SIZE;
      final long length = offset + trailerSize(packed.checks.length);
      if (length > maxBytes) {
        throw new IllegalArgumentException("Insufficient budget for the history trailer");
      }
      // Drain in-flight reads. Old readers can keep their detached blocks, but must never
      // load a packed page using the mutable offsets. A failed rewrite requires a full refresh.
      synchronized (this) {
        published = null;
      }
      writePacked(packed);
      final ByteBuffer trailer = ByteBuffer.allocate(trailerSize(packed.checks.length));
      for (final short start : packed.offsets) {
        trailer.putShort(start);
      }
      for (final int check : packed.checks) {
        trailer.putInt(check);
      }
      trailer.put(fingerprint(pin, current, packed)).flip();
      writeFully(trailer, offset);
      file.truncate(length);
      file.force(true);
      sealed = true;
      published = new Snapshot(current.revision, current.stamp, current.document, current.documentHash, current.history,
          current.historyHash, packed);
    }
  }

  // Each group starts at an even byte offset. A zero starts a new physical block.
  // Expanding the directory once avoids a search or a second disk read on each lookup.
  private record Packed(short[] offsets, int[] blocks, int[] checks) {
  }

  private void readSource(final int group) throws IOException {
    if (!load(group, old, crc, checks) || old.getInt(0) != group) {
      throw new IOException("Invalid mutable history block");
    }
  }

  private static int packedStride(final ByteBuffer source) {
    final int end = offset(source, SLOTS);
    int width = Short.BYTES;
    for (int pos = START; pos < end; pos += STRIDE) {
      final long value = source.getLong(pos + Integer.BYTES);
      if (value != (int) value) {
        return STRIDE;
      }
      if (value != (short) value) {
        width = Integer.BYTES;
      }
    }
    return Integer.BYTES + width;
  }

  // Preflight every checksum and the exact budget before modifying the mutable file.
  private Packed planPacking() throws IOException {
    final short[] offsets = new short[checks.length];
    final int[] blocks = new int[checks.length];
    int block = 0, used = 0;
    for (int group = 0; group < checks.length; group++) {
      readSource(group);
      final int length = START + (offset(old, SLOTS) - START) / STRIDE * packedStride(old);
      if (used + length > SIZE) {
        block++;
        used = 0;
      }
      offsets[group] = (short) used;
      blocks[group] = block;
      used += length;
    }
    return new Packed(offsets, blocks, new int[block + 1]);
  }

  // A group never expands. Flush only after reading all source groups for that output
  // block, so writing in place cannot overwrite an unread source.
  private void writePacked(final Packed packed) throws IOException {
    int group = 0;
    for (int block = 0; block < packed.checks.length; block++) {
      Arrays.fill(next.array(), (byte) 0);
      next.clear();
      do {
        readSource(group);
        final int base = packed.offsets[group];
        final int stride = packedStride(old);
        next.position(base).putInt(group).putInt(stride).position(base + START);
        int pos = START;
        for (int slot = 0; slot < SLOTS; slot++) {
          final int end = offset(old, slot + 1);
          for (; pos < end; pos += STRIDE) {
            next.putInt(old.getInt(pos));
            final long value = old.getLong(pos + Integer.BYTES);
            switch (stride - Integer.BYTES) {
              case Short.BYTES -> next.putShort((short) value);
              case Integer.BYTES -> next.putInt((int) value);
              default -> next.putLong(value);
            }
          }
          next.putShort(base + HEADER + slot * Short.BYTES, (short) (next.position() - base));
        }
        group++;
      } while (group < checks.length && packed.blocks[group] == block);
      packed.checks[block] = checksum(next, crc);
      writeFully(next.clear(), (long) block * SIZE);
    }
  }

  private void writeFully(final ByteBuffer data, final long offset) throws IOException {
    while (data.hasRemaining()) {
      if (file.write(data, offset + data.position()) <= 0) {
        throw new IOException("Incomplete history write");
      }
    }
  }

  /** Reopen a trusted private file. The digest checks consistency, not authenticity. */
  public static CoveringLongHistory open(final StorageEngineReader pin, final Path path, final long maxBytes,
      final long... nodeKeys) throws IOException {
    final var index = new CoveringLongHistory(path, maxBytes, nodeKeys, true);
    try {
      index.restore(pin);
      return index;
    } catch (IOException | RuntimeException | Error failure) {
      try {
        index.close();
      } catch (IOException suppressed) {
        failure.addSuppressed(suppressed);
      }
      throw failure;
    }
  }

  private int trailerSize(final int blocks) {
    return Math.addExact(DIGEST_BYTES + checks.length * Short.BYTES, Math.multiplyExact(Integer.BYTES, blocks));
  }

  private void restore(final StorageEngineReader pin) throws IOException {
    final long length = file.size();
    final long payload = length - trailerSize(0);
    final long count = payload / (SIZE + Integer.BYTES);
    if (count < 1 || count > checks.length || payload % (SIZE + Integer.BYTES) != 0 || length > maxBytes
        || pin.isClosed() || pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()
        || !(pin.getResourceSession() instanceof JsonResourceSession)) {
      throw new IOException("Invalid snapshot size or pin");
    }
    final long offset = count * SIZE;
    final var config = pin.getResourceSession().getResourceConfig();
    final var root = pin.getActualRevisionRootPage();
    final var doc = root.getIndirectDocumentIndexPageReference();
    final var history = root.getIndirectRecordToRevisionsIndexPageReference();
    if (!config.storeNodeHistory() || !config.verifyChecksumsOnRead || root.getLastRevertRevision() != 0
        || !doc.hasHash() || !history.hasHash()) {
      throw new IOException("Unverifiable history");
    }
    owner = (InternalResourceSession<?, ?>) pin.getResourceSession();
    final int revision = pin.getRevisionNumber();
    owner.assertAccess(revision);
    final Packed packed = new Packed(new short[checks.length], new int[checks.length], new int[(int) count]);
    final Snapshot current = new Snapshot(revision, pin.getReader().getRevisionFileData(revision), doc.getKey(),
        doc.getHashAsLong(), history.getKey(), history.getHashAsLong(), packed);
    final ByteBuffer trailer = ByteBuffer.allocate(trailerSize((int) count));
    while (trailer.hasRemaining()) {
      if (file.read(trailer, offset + trailer.position()) <= 0) {
        throw new IOException("Truncated history trailer");
      }
    }
    trailer.flip();
    int block = -1;
    for (int group = 0; group < checks.length; group++) {
      final short start = trailer.getShort();
      if (start == 0) {
        block++;
      } else if (group == 0 || start < packed.offsets[group - 1] + START || start > SIZE - START || (start & 1) != 0) {
        throw new IOException("Invalid packed history offset");
      }
      packed.offsets[group] = start;
      packed.blocks[group] = block;
    }
    if (block + 1 != count) {
      throw new IOException("Invalid packed history block count");
    }
    for (int i = 0; i < count; i++) {
      packed.checks[i] = trailer.getInt();
    }
    final byte[] expected = new byte[DIGEST_BYTES];
    trailer.get(expected);
    if (!MessageDigest.isEqual(expected, fingerprint(pin, current, packed))) {
      throw new IOException("Snapshot does not match the ordered keys and revision history");
    }
    published = current;
  }

  // A tip can share the same latest values with a different past. Include every persisted
  // revision stamp in bounded batches. No document or history blocks are read at open.
  private byte[] fingerprint(final StorageEngineReader pin, final Snapshot snapshot, final Packed packed)
      throws IOException {
    final MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
    final ByteBuffer bytes = ByteBuffer.allocate(8192);
    bytes.putInt(0x53434802).putInt(keys.length).putInt(SLOTS).putInt(SIZE);
    bytes.putLong(pin.getResourceSession().getResourceConfig().getIncarnationId());
    bytes.putInt(snapshot.revision)
         .putLong(snapshot.document)
         .putLong(snapshot.documentHash)
         .putLong(snapshot.history)
         .putLong(snapshot.historyHash);
    for (final long key : keys) {
      if (bytes.remaining() < Long.BYTES) {
        digest.update(bytes.flip());
        bytes.clear();
      }
      bytes.putLong(key);
    }
    for (final short start : packed.offsets) {
      if (bytes.remaining() < Short.BYTES) {
        digest.update(bytes.flip());
        bytes.clear();
      }
      bytes.putShort(start);
    }
    for (final int check : packed.checks) {
      if (bytes.remaining() < Integer.BYTES) {
        digest.update(bytes.flip());
        bytes.clear();
      }
      bytes.putInt(check);
    }
    digest.update(bytes.flip());
    for (long first = 1; first <= snapshot.revision; first += 256) {
      final int count = (int) Math.min(256, snapshot.revision - first + 1);
      final var stamps = pin.getReader().getRevisionFileData((int) first, count);
      if (stamps.length != count) {
        throw new IOException("Missing revision metadata");
      }
      bytes.clear();
      for (final var stamp : stamps) {
        if (stamp.isPruned() || stamp.pageHash() == 0) {
          throw new IOException("Incomplete revision metadata");
        }
        bytes.putLong(stamp.offset())
             .putLong(stamp.pageHash())
             .putLong(stamp.timestamp().getEpochSecond())
             .putInt(stamp.timestamp().getNano());
      }
      digest.update(bytes.flip());
    }
    return digest.digest();
  }

  private static FileChannel createFile(final Path path) throws IOException {
    final var options = Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
    if (path.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      return FileChannel.open(path, options,
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }
    return FileChannel.open(path, options);
  }

  private static ByteBuffer buffer() {
    return ByteBuffer.allocate(SIZE).order(ByteOrder.LITTLE_ENDIAN);
  }

  @Override
  public void postCommit(final NodeReadOnlyTrx committed) {
    try {
      refresh(committed.getStorageEngineReader());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Return the number of blocks written. A skipped notification forces a rebuild. */
  public int refresh(final StorageEngineReader pin) throws IOException {
    synchronized (updates) {
      if (sealed) {
        throw new IllegalStateException("Sealed history is immutable");
      }
      if (!file.isOpen() || pin.isClosed() || pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()
          || !(pin.getResourceSession() instanceof JsonResourceSession)
          || (owner != null && owner != pin.getResourceSession())) {
        throw new IllegalArgumentException("Expected an open committed JSON pin for the bound session");
      }
      final int revision = pin.getRevisionNumber();
      final Snapshot previous = published;
      if (previous != null && (revision < previous.revision || previous.matches(pin))) {
        return 0;
      }
      final var root = pin.getActualRevisionRootPage();
      final var doc = root.getIndirectDocumentIndexPageReference();
      final var index = root.getIndirectRecordToRevisionsIndexPageReference();
      final var config = pin.getResourceSession().getResourceConfig();
      // Drain any current file read before reusing a block. Existing readers keep only
      // their own detached snapshot data and cannot fetch new blocks from another tip.
      synchronized (this) {
        published = null;
      }
      if (!config.storeNodeHistory() || !config.verifyChecksumsOnRead || pin.getReader().returnsSharedPages()
          || (config.storageType != StorageType.FILE_CHANNEL && config.storageType != StorageType.MEMORY_MAPPED)
          || root.getLastRevertRevision() != 0 || !doc.hasHash() || !index.hasHash() || doc.getKey() < 0
          || index.getKey() < 0)
        return 0;
      owner = (InternalResourceSession<?, ?>) pin.getResourceSession();
      owner.assertAccess(revision);
      final boolean adjacent = previous != null && revision - 1 == previous.revision
          && previous.stamp.equals(pin.getReader().getRevisionFileData(previous.revision));
      final long last = root.getMaxNodeKeyInDocumentIndex();
      markChanged(pin, adjacent, last);
      int written = 0;
      for (int block = 0; block < checks.length; block++) {
        if (!dirty[block]) {
          continue;
        }
        final boolean reuse = adjacent && load(block, old, crc, checks) && old.getInt(0) == block;
        encode(pin, block, last, reuse);
        if (reuse && Arrays.equals(old.array(), next.array())) {
          continue;
        }
        checks[block] = checksum(next, crc);
        writeFully(next.clear(), (long) block * SIZE);
        written++;
      }
      published = new Snapshot(revision, pin.getReader().getRevisionFileData(revision), doc.getKey(),
          doc.getHashAsLong(), index.getKey(), index.getHashAsLong(), null);
      return written;
    }
  }

  private void markChanged(final StorageEngineReader pin, final boolean adjacent, final long last) {
    Arrays.fill(dirty, !adjacent);
    long page = -1;
    int address = 0;
    boolean changed = false;
    for (int i = 0; i < sorted.length; i++) {
      final long key = sorted[i];
      if (key > last) {
        break;
      }
      final long id = pin.pageKey(key, IndexType.RECORD_TO_REVISIONS);
      if (id != page) {
        page = id;
        final var head = pin.getLeafPageReference(page, 0, IndexType.RECORD_TO_REVISIONS);
        final boolean valid = head != null && head.hasHash() && head.getKey() >= 0;
        changed = !valid || leaves[address] != head.getKey() || leaves[address + 1] != head.getHashAsLong();
        leaves[address++] = valid
            ? head.getKey()
            : -1;
        leaves[address++] = valid
            ? head.getHashAsLong()
            : 0;
      }
      if (changed) {
        dirty[(ordinals[findSlot(key)] - 1) / SLOTS] = true;
      }
    }
  }

  private void encode(final StorageEngineReader pin, final int block, final long last, final boolean reuse) {
    Arrays.fill(next.array(), (byte) 0);
    next.clear().putInt(block).putInt(1).position(START);
    for (int slot = 0; slot < SLOTS; slot++) {
      final int ordinal = block * SLOTS + slot;
      if (ordinal < keys.length && keys[ordinal] <= last) {
        final long key = keys[ordinal];
        final int[] events = RecordRevisionsLookup.revisionsFor(pin, key);
        if (events != null && events.length <= next.remaining() / STRIDE) {
          final int start = next.position();
          if (!append(pin, key, events, slot, reuse)) {
            Arrays.fill(next.array(), start, next.position(), (byte) 0);
            next.position(start);
          }
        }
      }
      next.putShort(HEADER + slot * 2, (short) next.position());
    }
  }

  private boolean append(final StorageEngineReader pin, final long key, final int[] events, final int slot,
      final boolean reuse) {
    int pos = reuse
        ? offset(old, slot)
        : START;
    final int end = reuse
        ? offset(old, slot + 1)
        : START;
    int last = 0;
    for (final int event : events) {
      if (event <= last || event > pin.getRevisionNumber()) {
        return false;
      }
      last = event;
      if (pos < end && Math.abs(old.getInt(pos)) == event) {
        next.putInt(old.getInt(pos)).putLong(old.getLong(pos + 4));
      } else {
        try {
          if (!appendVerifiedEvent(pin, key, event)) {
            return false;
          }
        } catch (SirixRevisionPrunedException _) {
          return false;
        }
      }
      pos += STRIDE;
    }
    return true;
  }

  // The event root selects the physical page. A different fragment can have the same logical
  // page number. A new page can carry the preceding revision in its header during bulk import.
  private boolean appendVerifiedEvent(final StorageEngineReader pin, final long key, final int revision) {
    ((InternalResourceSession<?, ?>) pin.getResourceSession()).assertAccess(revision);
    final var root = revision == pin.getRevisionNumber()
        ? pin.getActualRevisionRootPage()
        : pin.loadRevRoot(revision);
    final long pageKey = pin.pageKey(key, IndexType.DOCUMENT);
    final var head = pin.getReferenceToLeafOfSubtree(root.getIndirectDocumentIndexPageReference(), pageKey, -1,
        IndexType.DOCUMENT, root);
    if (head == null || head.getKey() < 0 || !head.hasHash()) {
      return false;
    }
    try (var image = pin.getReader().readRecordPageLazily(head, pin.getResourceSession().getResourceConfig())) {
      final int slot = StorageEngineReader.recordPageOffset(key);
      if (!(image instanceof KeyValueLeafPage page) || page.getIndexType() != IndexType.DOCUMENT
          || page.getPageKey() != pageKey || page.getRevision() < 0 || page.getRevision() > revision
          || !page.hasSlot(slot)) {
        return false;
      }
      final var record = pin.getValue(page, key);
      if (record == null || record.getNodeKey() != key) {
        return false;
      }
      if (record instanceof DeletedNode && page.getRevision() == revision) {
        next.putInt(-revision).putLong(0);
        return true;
      }
      if (page.getInlineSlotNodeKindId(slot) != NodeKind.OBJECT_NAMED_NUMBER.getId()
          || record.getLastModifiedRevisionNumber() != revision) {
        return false;
      }
      page.ensureChunkFor(slot);
      final long value = page.getFusedObjectNamedNumberValueLongFromSlot(slot);
      if (value == Long.MIN_VALUE) {
        return false;
      }
      next.putInt(revision).putLong(value);
      return true;
    }
  }

  private static int offset(final ByteBuffer data, final int slot) {
    return slot == 0
        ? START
        : data.getShort(HEADER + 2 * (slot - 1));
  }

  private static int checksum(final ByteBuffer data, final CRC32C crc) {
    crc.reset();
    crc.update(data.array(), 0, SIZE);
    return (int) crc.getValue();
  }

  private boolean load(final int block, final ByteBuffer data, final CRC32C crc, final int[] expected)
      throws IOException {
    data.clear();
    while (data.hasRemaining()) {
      if (file.read(data, (long) block * SIZE + data.position()) <= 0) {
        return false;
      }
    }
    return checksum(data, crc) == expected[block];
  }

  /** Create a thread-confined reader. The budget covers lazily allocated 4 KiB block payloads. */
  public Reader reader(final StorageEngineReader pin, final long budget) {
    return new Reader(pin, budget);
  }

  public final class Reader {
    private final StorageEngineReader pin;
    private final InternalResourceSession<?, ?> session;
    private final @Nullable Snapshot snapshot;
    private final @Nullable Packed packed;
    private final int[] expected;
    private final PreparedLongReader exact;
    private final ByteBuffer[] pages;
    private final int[] tags;
    private final CRC32C verifier = new CRC32C();
    private long reads, misses, value;
    private boolean available;

    private Reader(final StorageEngineReader pin, final long budget) {
      if (pin.isClosed() || budget < 0) {
        throw new IllegalArgumentException("Expected an open pin and nonnegative budget");
      }
      this.pin = pin;
      exact = new PreparedLongReader(pin);
      session = (InternalResourceSession<?, ?>) pin.getResourceSession();
      final Snapshot current = published;
      snapshot = current != null && owner == session && current.matches(pin)
          ? current
          : null;
      packed = snapshot == null
          ? null
          : snapshot.packed;
      expected = packed == null
          ? checks
          : packed.checks;
      pages = new ByteBuffer[(int) Math.min(budget / SIZE, expected.length)];
      tags = new int[pages.length];
    }

    private @Nullable ByteBuffer page(final int block) {
      final int slot = block % pages.length;
      ByteBuffer data = pages[slot];
      if (tags[slot] == block + 1) {
        return data;
      }
      if (data == null) {
        data = buffer();
        pages[slot] = data;
      }
      tags[slot] = 0;
      synchronized (CoveringLongHistory.this) {
        if (published != snapshot) {
          return null;
        }
        try {
          if (!load(block, data, verifier, expected)) {
            return null;
          }
        } catch (IOException _) {
          return null;
        }
      }
      reads++;
      tags[slot] = block + 1;
      return data;
    }

    public boolean tryRead(final long key, final int revision) {
      available = false;
      if (pin.isClosed()) {
        throw new IllegalStateException("Closed read pin");
      }
      if (key < 0 || revision > pin.getRevisionNumber()) {
        throw new IllegalArgumentException("Invalid key or revision");
      }
      session.assertAccess(revision);
      if (snapshot != null && pages.length > 0) {
        final int ordinal = ordinals[findSlot(key)] - 1;
        if (ordinal >= 0) {
          final int group = ordinal / SLOTS;
          final int block = packed == null
              ? group
              : packed.blocks[group];
          final int base = packed == null
              ? 0
              : packed.offsets[group];
          final var data = page(block);
          if (data != null && data.getInt(base) == group) {
            final int stride = packed == null
                ? STRIDE
                : data.getInt(base + Integer.BYTES);
            final int slot = ordinal % SLOTS;
            final int start = base + (slot == 0
                ? START
                : data.getShort(base + HEADER + (slot - 1) * Short.BYTES));
            final int end = base + data.getShort(base + HEADER + slot * Short.BYTES);
            if (start >= base + START && end > start && end <= SIZE && (stride == 6 || stride == 8 || stride == STRIDE)
                && (end - start) % stride == 0) {
              int low = 0, high = (end - start) / stride;
              while (low < high) {
                final int middle = (low + high) >>> 1;
                if (Math.abs(data.getInt(start + middle * stride)) <= revision) {
                  low = middle + 1;
                } else {
                  high = middle;
                }
              }
              if (low == 0) {
                return false;
              }
              final int pos = start + (low - 1) * stride;
              final int event = data.getInt(pos);
              try {
                if (Math.abs(event) != revision) {
                  session.assertAccess(Math.abs(event));
                }
                if (event < 0) {
                  return false;
                }
                value = switch (stride - Integer.BYTES) {
                  case Short.BYTES -> data.getShort(pos + Integer.BYTES);
                  case Integer.BYTES -> data.getInt(pos + Integer.BYTES);
                  default -> data.getLong(pos + Integer.BYTES);
                };
                available = true;
                return true;
              } catch (SirixRevisionPrunedException _) {
                // Only the requested snapshot may still be accessible.
              }
            }
          }
        }
      }
      misses++;
      available = exact.tryRead(key, revision);
      if (available) {
        value = exact.value();
      }
      return available;
    }

    public long value() {
      if (!available) {
        throw new IllegalStateException("No successful read");
      }
      return value;
    }

    public long blocksRead() {
      return reads;
    }

    public long fallbacks() {
      return misses;
    }
  }

  @Override
  public void close() throws IOException {
    synchronized (updates) {
      synchronized (this) {
        published = null;
        file.close();
      }
    }
  }
}
