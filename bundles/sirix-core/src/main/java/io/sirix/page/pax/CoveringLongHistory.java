package io.sirix.page.pax;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.io.filechannel.FileChannelReader.FrameSize;
import io.sirix.page.interfaces.Page;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/**
 * Thread-confined integer lookup over the node history owned by a committed JSON read transaction.
 * Reads the versioned index lazily. No writer, file or post-commit callback belongs to this reader.
 * The caller owns the pin and must keep it open. A new pin needs its own reader.
 */
public final class CoveringLongHistory {
  private final StorageEngineReader pin;
  private final InternalResourceSession<?, ?> session;
  private final PreparedLongReader exact;
  private final long budget;
  private final boolean enabled;
  private final Long2ObjectOpenHashMap<RevisionReferencesNode> histories = new Long2ObjectOpenHashMap<>();
  private final Long2ObjectOpenHashMap<Owner> owners = new Long2ObjectOpenHashMap<>();
  private long bytes, loads, misses, value, fragmentReads, inlineReads;
  private boolean available;
  private boolean deleted;

  /** The budget covers retained revision and value arrays, excluding map and object overhead. */
  public CoveringLongHistory(final StorageEngineReader pin, final long budget) {
    if (pin.isClosed() || pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()
        || !(pin.getResourceSession() instanceof JsonResourceSession) || budget < 0) {
      throw new IllegalArgumentException("Expected a committed JSON pin and nonnegative budget");
    }
    this.pin = pin;
    this.budget = budget;
    exact = new PreparedLongReader(pin);
    session = (InternalResourceSession<?, ?>) pin.getResourceSession();
    enabled = session.getResourceConfig().storeIntegerHistory()
        && pin.getActualRevisionRootPage().getLastRevertRevision() == 0;
  }

  /**
   * Optionally resolve physical owners for a batch of keys on this pin. Keeps only checked page
   * addresses, frame lengths and creation revisions. This scans the selected history pages once,
   * discarding decoded values. A one-off lookup can skip this.
   */
  public void prepare(final long... nodeKeys) {
    if (pin.isClosed())
      throw new IllegalStateException("Closed read pin");
    final var config = session.getResourceConfig();
    if (!enabled || config.versioningType != VersioningType.SLIDING_SNAPSHOT || !config.verifyChecksumsOnRead
        || pin.getReader().returnsSharedPages())
      return;
    final long[] keys = nodeKeys.clone();
    Arrays.sort(keys);
    if (keys.length != 0 && keys[0] < 0)
      throw new IllegalArgumentException("Invalid node key");
    int first = 0;
    while (first < keys.length && keys[first] <= pin.getActualRevisionRootPage().getMaxNodeKeyInDocumentIndex()) {
      final long page = pin.pageKey(keys[first], IndexType.RECORD_TO_REVISIONS);
      int end = first + 1;
      while (end < keys.length && pin.pageKey(keys[end], IndexType.RECORD_TO_REVISIONS) == page)
        end++;
      preparePage(page, keys, first, end);
      first = end;
    }
  }

  private record Owner(PageReference reference, int revision, FrameSize size, int firstChange) {
  }

  private Page readFragment(final PageReference reference, final FrameSize size) {
    final var io = pin.getReader();
    final var config = session.getResourceConfig();
    return io instanceof FileChannelReader channel
        ? channel.readRecordPageLazily(reference, config, size)
        : io.readRecordPageLazily(reference, config);
  }

  private void preparePage(final long pageKey, final long[] keys, final int first, final int end) {
    final IndexType type = IndexType.RECORD_TO_REVISIONS;
    final var head = pin.getLeafPageReference(pageKey, 0, type);
    if (head == null || head.getKey() < IOStorage.DATA_REGION_START || IOStorage.isSpillKey(head.getKey())
        || !head.hasHash())
      return;
    final var chain = head.getPageFragments();
    // Walk newest first. Even a tombstone or an unsupported slot shadows every older version.
    // Check the older reference against its own revision root before trusting a fragment address.
    int ceiling = pin.getRevisionNumber();
    long address = Long.MAX_VALUE;
    for (int i = 0; i <= chain.size(); i++) {
      final PageReference reference;
      final int revision;
      if (i == 0) {
        reference = head;
        revision = ceiling;
      } else {
        final var older = chain.get(i - 1);
        revision = older.revision();
        if (revision < 1 || revision >= ceiling || older.key() < IOStorage.DATA_REGION_START || older.key() >= address)
          return;
        try {
          // loadRevRoot checks access before consulting the revision-root cache.
          final var root = pin.loadRevRoot(revision);
          reference = pin.getReferenceToLeafOfSubtree(root.getIndirectRecordToRevisionsIndexPageReference(), pageKey, 0,
              type, root);
        } catch (SirixRevisionPrunedException _) {
          return;
        }
        if (reference == null || reference.getKey() != older.key() || !reference.hasHash())
          return;
      }
      final var size = new FrameSize();
      try (var raw = readFragment(reference, size)) {
        if (!(raw instanceof KeyValueLeafPage page) || page.getIndexType() != type || page.getPageKey() != pageKey
            || page.getRevision() <= 0 || page.getRevision() > revision || (i != 0 && page.getRevision() != revision))
          return;
        final var stable = new PageReference(reference);
        for (int k = first; k < end; k++) {
          final long key = keys[k];
          final int slot = StorageEngineReader.recordPageOffset(key);
          if (page.hasSlot(slot) || page.hasSideSlot(slot) || page.getPageReference(key) != null) {
            if (owners.containsKey(key))
              continue;
            final var record = page.hasSlot(slot)
                ? pin.getValue(page, key)
                : null;
            final int firstChange = record instanceof RevisionReferencesNode history && history.getNodeKey() == key
                && history.hasIntegerHistory()
                    ? history.getRevisions()[0]
                    : 0;
            owners.put(key, new Owner(stable, page.getRevision(), size, firstChange));
          }
        }
        ceiling = page.getRevision();
        address = reference.getKey();
      }
    }
  }

  private @Nullable DataRecord load(final long key, final @Nullable Owner owner) {
    if (owner != null) {
      if (pin.getReader() instanceof FileChannelReader channel) {
        final var record =
            channel.readHistory(owner.reference, session.getResourceConfig(), owner.size, key, owner.revision);
        if (record != null) {
          inlineReads++;
          fragmentReads++;
          return record;
        }
      }
      try (var raw = readFragment(owner.reference, owner.size)) {
        if (raw instanceof KeyValueLeafPage page && page.getIndexType() == IndexType.RECORD_TO_REVISIONS
            && page.getPageKey() == pin.pageKey(key, IndexType.RECORD_TO_REVISIONS)
            && page.getRevision() == owner.revision && page.hasSlot(StorageEngineReader.recordPageOffset(key))) {
          final var record = pin.getValue(page, key);
          if (record instanceof RevisionReferencesNode history && history.getNodeKey() == key) {
            fragmentReads++;
            return record;
          }
        }
      }
    }
    return pin.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
  }

  /** Release decoded values while retaining only the routing metadata for this pin. */
  public void clearValues() {
    histories.clear();
    bytes = 0;
    available = false;
    deleted = false;
  }

  /** Direct lookups that avoided materializing a record leaf. */
  public long inlineReads() {
    return inlineReads;
  }

  public long fragmentReads() {
    return fragmentReads;
  }

  /** Return false for a missing or nonintegral value. Read value() only after success. */
  public boolean tryRead(final long key, final int revision) {
    available = false;
    deleted = false;
    if (pin.isClosed())
      throw new IllegalStateException("Closed read pin");
    if (key < 0 || revision > pin.getRevisionNumber())
      throw new IllegalArgumentException("Invalid key or revision");
    session.assertAccess(revision);
    if (enabled && key <= pin.getActualRevisionRootPage().getMaxNodeKeyInDocumentIndex()) {
      RevisionReferencesNode history = histories.get(key);
      if (history == null) {
        final Owner owner = owners.get(key);
        if (owner != null && revision < owner.firstChange)
          return false;
        final var record = load(key, owner);
        if (record instanceof RevisionReferencesNode entry && entry.getNodeKey() == key && entry.hasIntegerHistory()) {
          history = entry;
          loads++;
          final long size = (long) entry.getRevisions().length * (Integer.BYTES + Long.BYTES);
          if (size <= budget - bytes) {
            histories.put(key, entry);
            bytes += size;
          }
        }
      }
      if (history != null) {
        final int[] changes = history.getRevisions();
        // A transaction may edit a field repeatedly. Arrays.binarySearch can return any tie.
        final int match = Arrays.binarySearch(changes, revision);
        int low = match < 0
            ? ~match
            : match + 1;
        while (low < changes.length && changes[low] == revision)
          low++;
        if (low == 0)
          return false;
        try {
          if (changes[low - 1] != revision)
            session.assertAccess(changes[low - 1]);
          if (low == changes.length && history.endsWithDeletion()) {
            deleted = true;
            return false;
          }
          value = history.integerAt(low - 1);
          available = true;
          return true;
        } catch (SirixRevisionPrunedException _) {
          // A retained revision may still contain the value after the source event was pruned.
        }
      }
    }
    misses++;
    available = exact.tryRead(key, revision);
    if (available)
      value = exact.value();
    return available;
  }

  /**
   * True only if the last lookup proved a terminal deletion from this ID's visible history. A miss
   * before creation or a document fallback supplies no such proof. Only callers that know the IDs
   * have successive, non-overlapping lifetimes can stop searching older IDs here.
   */
  public boolean deletionConfirmed() {
    return deleted;
  }

  public long value() {
    if (!available)
      throw new IllegalStateException("No successful read");
    return value;
  }

  public long historiesLoaded() {
    return loads;
  }

  public long historyBytes() {
    return bytes;
  }

  public long fallbacks() {
    return misses;
  }
}
