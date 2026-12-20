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
  private final int[] positions;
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
      long historyHash) {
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
    if (count == 0 || maxBytes < (long) count * SIZE) {
      throw new IllegalArgumentException("Expected keys and sufficient covering file budget");
    }
    keys = nodeKeys.clone();
    sorted = keys.clone();
    Arrays.sort(sorted);
    positions = new int[keys.length];
    for (int i = 0; i < keys.length; i++) {
      if (sorted[i] < 0 || (i > 0 && sorted[i] == sorted[i - 1])) {
        throw new IllegalArgumentException("Expected distinct nonnegative keys");
      }
      positions[Arrays.binarySearch(sorted, keys[i])] = i;
    }
    checks = new int[count];
    dirty = new boolean[count];
    int pages = 1;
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
      final long offset = (long) checks.length * SIZE;
      if (offset + trailerSize() > maxBytes) {
        throw new IllegalArgumentException("Insufficient budget for the history trailer");
      }
      final ByteBuffer trailer = ByteBuffer.allocate(trailerSize());
      for (final int check : checks) {
        trailer.putInt(check);
      }
      trailer.put(fingerprint(pin, current)).flip();
      while (trailer.hasRemaining()) {
        if (file.write(trailer, offset + trailer.position()) <= 0) {
          throw new IOException("Incomplete history trailer");
        }
      }
      file.force(true);
      sealed = true;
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

  private int trailerSize() {
    return Math.addExact(DIGEST_BYTES, Math.multiplyExact(Integer.BYTES, checks.length));
  }

  private void restore(final StorageEngineReader pin) throws IOException {
    final long offset = (long) checks.length * SIZE;
    if (file.size() != offset + trailerSize() || file.size() > maxBytes || pin.isClosed()
        || pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()
        || !(pin.getResourceSession() instanceof JsonResourceSession)) {
      throw new IOException("Invalid snapshot size or pin");
    }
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
    final Snapshot current = new Snapshot(revision, pin.getReader().getRevisionFileData(revision), doc.getKey(),
        doc.getHashAsLong(), history.getKey(), history.getHashAsLong());
    final ByteBuffer trailer = ByteBuffer.allocate(trailerSize());
    while (trailer.hasRemaining()) {
      if (file.read(trailer, offset + trailer.position()) <= 0) {
        throw new IOException("Truncated history trailer");
      }
    }
    trailer.flip();
    for (int i = 0; i < checks.length; i++) {
      checks[i] = trailer.getInt();
    }
    final byte[] expected = new byte[DIGEST_BYTES];
    trailer.get(expected);
    if (!MessageDigest.isEqual(expected, fingerprint(pin, current))) {
      throw new IOException("Snapshot does not match the ordered keys and revision history");
    }
    published = current;
  }

  // A tip can share the same latest values with a different past. Include every persisted
  // revision stamp in bounded batches. No document or history blocks are read at open.
  private byte[] fingerprint(final StorageEngineReader pin, final Snapshot snapshot) throws IOException {
    final MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
    final ByteBuffer bytes = ByteBuffer.allocate(8192);
    bytes.putInt(0x53434801).putInt(keys.length).putInt(SLOTS).putInt(SIZE);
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
    for (final int check : checks) {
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
        final boolean reuse = adjacent && load(block, old, crc);
        encode(pin, block, last, reuse);
        if (reuse && Arrays.equals(old.array(), next.array())) {
          continue;
        }
        checks[block] = checksum(next, crc);
        next.clear();
        while (next.hasRemaining()) {
          if (file.write(next, (long) block * SIZE + next.position()) <= 0) {
            throw new IOException("Incomplete history block");
          }
        }
        written++;
      }
      published = new Snapshot(revision, pin.getReader().getRevisionFileData(revision), doc.getKey(),
          doc.getHashAsLong(), index.getKey(), index.getHashAsLong());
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
        dirty[positions[i] / SLOTS] = true;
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

  private boolean load(final int block, final ByteBuffer data, final CRC32C crc) throws IOException {
    data.clear();
    while (data.hasRemaining()) {
      if (file.read(data, (long) block * SIZE + data.position()) <= 0) {
        return false;
      }
    }
    return data.getInt(0) == block && checksum(data, crc) == checks[block];
  }

  /** Create a thread-confined reader. The budget covers lazily allocated 4 KiB block payloads. */
  public Reader reader(final StorageEngineReader pin, final long budget) {
    return new Reader(pin, budget);
  }

  public final class Reader {
    private final StorageEngineReader pin;
    private final InternalResourceSession<?, ?> session;
    private final @Nullable Snapshot snapshot;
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
      pages = new ByteBuffer[(int) Math.min(budget / SIZE, checks.length)];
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
          if (!load(block, data, verifier)) {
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
        final int index = Arrays.binarySearch(sorted, key);
        if (index >= 0) {
          final int ordinal = positions[index];
          final var data = page(ordinal / SLOTS);
          if (data != null) {
            final int slot = ordinal % SLOTS;
            final int start = offset(data, slot), end = offset(data, slot + 1);
            if (start >= START && end > start && end <= SIZE && (end - start) % STRIDE == 0) {
              int low = 0, high = (end - start) / STRIDE;
              while (low < high) {
                final int middle = (low + high) >>> 1;
                if (Math.abs(data.getInt(start + middle * STRIDE)) <= revision) {
                  low = middle + 1;
                } else {
                  high = middle;
                }
              }
              if (low == 0) {
                return false;
              }
              final int pos = start + (low - 1) * STRIDE;
              final int event = data.getInt(pos);
              try {
                if (Math.abs(event) != revision) {
                  session.assertAccess(Math.abs(event));
                }
                if (event < 0) {
                  return false;
                }
                value = data.getLong(pos + 4);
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
