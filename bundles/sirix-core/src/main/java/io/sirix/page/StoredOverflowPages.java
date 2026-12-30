package io.sirix.page;

import io.sirix.io.IOStorage;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.LinkedHashMap;

/**
 * JVM-wide FIFO account for immutable document overflow payloads swizzled on durable references.
 * Hits read the reference directly. Only admission and retirement acquire this account's lock.
 */
public final class StoredOverflowPages {
  public static final StoredOverflowPages GLOBAL = new StoredOverflowPages(Runtime.getRuntime().maxMemory() / 8);

  // Conservative allowance for the page, array header, native mirror bookkeeping, reference,
  // entry and hash table storage. The payload is charged separately by its exact byte length.
  static final long ENTRY_BYTES = 512;

  private record Entry(PageReference reference, long databaseId, long resourceId) {
  }

  private final LinkedHashMap<OverflowPage, Entry> entries = new LinkedHashMap<>();
  private final long maxBytes;
  private long retainedBytes;

  StoredOverflowPages(final long maxBytes) {
    this.maxBytes = maxBytes;
  }

  public synchronized OverflowPage retain(final PageReference reference, final OverflowPage loaded,
      final KeyValueLeafPage owner, final long recordKey, final long databaseId, final long resourceId) {
    if (reference.getPage() instanceof OverflowPage existing) {
      return existing;
    }
    final long key = reference.getKey();
    final long weight = weight(loaded);
    if (key < 0 || IOStorage.isSpillKey(key) || reference.hasPendingPageWrite()
        || reference.getLogKey() != Constants.NULL_ID_INT || !loaded.isHeapBacked()
        || !ownsReference(owner, recordKey, reference) || weight > maxBytes) {
      return loaded;
    }
    if (weight > maxBytes - retainedBytes) {
      final var iterator = entries.entrySet().iterator();
      while (weight > maxBytes - retainedBytes) {
        final var oldest = iterator.next();
        detach(oldest.getKey(), oldest.getValue());
        iterator.remove();
      }
    }
    entries.put(loaded, new Entry(reference, databaseId, resourceId));
    retainedBytes += weight;
    reference.setPage(loaded);
    // Retirement can run between the ownership check and publication, seeing an empty reference.
    if (!ownsReference(owner, recordKey, reference)) {
      detach(loaded, entries.remove(loaded));
    }
    return loaded;
  }

  private static boolean ownsReference(final KeyValueLeafPage owner, final long recordKey,
      final PageReference reference) {
    return !owner.isClosed() && !owner.isOrphaned() && owner.getPageReference(recordKey) == reference;
  }

  /** Release a retained carrier, leaving writer-owned carriers untouched. */
  public void release(final @Nullable PageReference reference) {
    if (reference != null && reference.getPage() instanceof OverflowPage page && reference.getKey() >= 0) {
      synchronized (this) {
        final Entry entry = entries.get(page);
        if (entry != null && entry.reference == reference) {
          entries.remove(page);
          detach(page, entry);
        }
      }
    }
  }

  /** A null-id sentinel matches every database or resource, respectively. */
  public synchronized void clear(final long databaseId, final long resourceId) {
    final var iterator = entries.entrySet().iterator();
    while (iterator.hasNext()) {
      final var retained = iterator.next();
      final Entry entry = retained.getValue();
      if ((databaseId == Constants.NULL_ID_LONG || databaseId == entry.databaseId)
          && (resourceId == Constants.NULL_ID_LONG || resourceId == entry.resourceId)) {
        detach(retained.getKey(), entry);
        iterator.remove();
      }
    }
  }

  private void detach(final OverflowPage page, final Entry entry) {
    // The heap-backed page and its native mirror are GC-owned; a reader may still hold either.
    entry.reference.clearPageIfSame(page);
    retainedBytes -= weight(page);
  }

  private static long weight(final OverflowPage page) {
    return ENTRY_BYTES + page.dataLength();
  }

  synchronized long retainedBytes() {
    return retainedBytes;
  }
}
