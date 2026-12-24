package io.sirix.axis.temporal;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Completes the stored record-to-revisions entries of one pinned revision across reverts (VER-207).
 *
 * <p>
 * A revert republishes the entries of its target. The entry stored in revision n therefore names
 * the writes on the line of commits n descends from, and omits both the revisions between a
 * revert's target and the revert and the revert itself. This class walks the reverts at or before
 * the pin, newest first. For each revert {@code L} it keeps the stored entries after {@code L},
 * decides from the entry just before the revert whether {@code L} changed the node, and continues
 * with the history of revision {@code L - 1}, which the same step completes in turn.
 *
 * <p>
 * It exists only for a pin whose revision root carries a last-revert revision; {@link #of} returns
 * {@code null} otherwise and the stored entry is the history. An instance opens one reader per
 * revert it walks and keeps it until {@link #close()}, so that many keys of one pin share them. Not
 * thread-safe.
 */
public final class RevertLineage implements AutoCloseable {

  /** The caller's reader; never closed here. */
  private final StorageEngineReader pin;

  /**
   * Readers this lineage opened. {@code readers[i]} reads the revision just before the revert that is
   * the last one of the revision read by {@code readers[i - 1]}, or by the pin for {@code i == 0}.
   */
  private StorageEngineReader[] readers = new StorageEngineReader[4];

  private int opened;

  /** The history under construction, newest revision first; reused across keys. */
  private final IntArrayList descending = new IntArrayList();

  private RevertLineage(final StorageEngineReader pin) {
    this.pin = pin;
  }

  /**
   * The lineage of the revision {@code pin} reads, or {@code null} when no revert was published at or
   * before it. The check reads one field of the revision root the reader already holds.
   */
  public static @Nullable RevertLineage of(final StorageEngineReader pin) {
    return requireNonNull(pin).getActualRevisionRootPage().getLastRevertRevision() == 0
        ? null
        : new RevertLineage(pin);
  }

  /**
   * The history of {@code nodeKey} at the pinned revision.
   *
   * @param nodeKey the node key
   * @param stored the record-to-revisions entry of the node at the pinned revision, {@code null} when
   *        it has none
   * @return a new ascending array, or {@code null} when the node changed in no revision
   */
  public int @Nullable [] complete(final long nodeKey, final int @Nullable [] stored) {
    descending.clear();
    StorageEngineReader reader = pin;
    int[] entries = stored;
    int level = 0;
    while (true) {
      final int revert = reader.getActualRevisionRootPage().getLastRevertRevision();
      int index = entries == null
          ? -1
          : entries.length - 1;
      if (revert == 0) {
        // No revert at or before this revision: its stored entry is its history.
        while (index >= 0) {
          descending.add(entries[index--]);
        }
        break;
      }
      // Entries after the revert were written on the line the reader's revision descends from.
      while (index >= 0 && entries[index] > revert) {
        descending.add(entries[index--]);
      }
      final boolean writtenLater = entries != null && index < entries.length - 1;
      // The write the revert republished, or its own; 0 when the node has none at the revert.
      final int republished = index >= 0
          ? entries[index]
          : 0;
      final StorageEngineReader before = revert == 1
          ? null
          : readerOf(level++, revert - 1);
      final int[] entriesBefore = before == null
          ? null
          : RecordRevisionsLookup.storedRevisions(before, nodeKey);
      final int shownBefore = entriesBefore == null
          ? 0
          : entriesBefore[entriesBefore.length - 1];
      if (republished != shownBefore) {
        // Two different last writes are two states, unless both of them removed the node.
        final boolean existedBefore = shownBefore != 0 && exists(before, nodeKey);
        // A later write proves the node was there; without one the reader's revision still shows it.
        if (existedBefore || (republished != 0 && (writtenLater || exists(reader, nodeKey)))) {
          descending.add(revert);
        }
      }
      if (before == null) {
        break;
      }
      reader = before;
      entries = entriesBefore;
    }
    final int size = descending.size();
    if (size == 0) {
      return null;
    }
    final int[] history = new int[size];
    for (int i = 0; i < size; i++) {
      history[i] = descending.getInt(size - 1 - i);
    }
    return history;
  }

  private static boolean exists(final StorageEngineReader reader, final long nodeKey) {
    return reader.getRecord(nodeKey, IndexType.DOCUMENT, -1) != null;
  }

  private StorageEngineReader readerOf(final int level, final int revision) {
    if (level < opened) {
      return readers[level];
    }
    if (level == readers.length) {
      final StorageEngineReader[] grown = new StorageEngineReader[level << 1];
      System.arraycopy(readers, 0, grown, 0, level);
      readers = grown;
    }
    final StorageEngineReader reader = pin.getResourceSession().beginStorageEngineReader(revision);
    readers[opened++] = reader;
    return reader;
  }

  @Override
  public void close() {
    while (opened > 0) {
      final StorageEngineReader reader = readers[--opened];
      readers[opened] = null;
      reader.close();
    }
  }
}
