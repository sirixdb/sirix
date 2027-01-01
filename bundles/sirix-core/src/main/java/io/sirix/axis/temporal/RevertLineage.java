package io.sirix.axis.temporal;

import io.sirix.api.StorageEngineReader;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.index.IndexType;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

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
 * with the history of revision {@code L - 1}, which the same step completes in turn. It ends at the
 * revision that created the node, which is the first entry stored: older reverts cost nothing.
 *
 * <p>
 * It exists only for a pin whose revision root carries a last-revert revision; {@link #of} returns
 * {@code null} otherwise and the stored entry is the history. An instance opens one reader per
 * revert it walks; one for many keys keeps them until {@link #close()}, so that the keys share
 * them. A revision that retention has pruned is asked for once. Not thread-safe.
 */
public final class RevertLineage implements AutoCloseable {

  /** The caller's reader; never closed here. */
  private final StorageEngineReader pin;

  /** Whether the readers stay open for further keys, or each is closed once it has been read. */
  private final boolean shared;

  /**
   * Readers this lineage opened. {@code readers[i]} reads the revision just before the revert that is
   * the last one of the revision read by {@code readers[i - 1]}, or by the pin for {@code i == 0}.
   */
  private @Nullable StorageEngineReader[] readers = new StorageEngineReader[4];

  private int opened;

  /**
   * The refusal of the revision that the next reader would read, once retention has pruned it
   * (VER-303). It holds for every key, so a key that needs the revision is refused without asking the
   * session again.
   */
  private @Nullable SirixRevisionPrunedException refused;

  /** The history under construction, newest revision first; reused across keys. */
  private final IntArrayList descending = new IntArrayList();

  private RevertLineage(final StorageEngineReader pin, final boolean shared) {
    this.pin = pin;
    this.shared = shared;
  }

  /**
   * The lineage of the revision {@code pin} reads, for many keys, or {@code null} when no revert was
   * published at or before it. The check reads one field of the revision root the reader already
   * holds.
   */
  public static @Nullable RevertLineage of(final StorageEngineReader pin) {
    return of(pin, true);
  }

  /**
   * As {@link #of}, for a single {@link #complete}: it holds at most two readers at a time, because
   * an open reader takes one of a limited number of slots and there can be many reverts.
   */
  static @Nullable RevertLineage forOneKey(final StorageEngineReader pin) {
    return of(pin, false);
  }

  private static @Nullable RevertLineage of(final StorageEngineReader pin, final boolean shared) {
    return requireNonNull(pin).getActualRevisionRootPage().getLastRevertRevision() == 0
        ? null
        : new RevertLineage(pin, shared);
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
      if (entries != null && entries[0] >= revert) {
        // The first entry created the node (VER-104), here or later: no older revision held it.
        if (index >= 0 && (writtenLater || exists(reader, nodeKey))) {
          descending.add(revert);
        }
        break;
      }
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
      if (!shared && level > 1) {
        // The reader above has been read for the last time.
        reader.close();
        readers[level - 2] = null;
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
      return requireNonNull(readers[level]);
    }
    if (level == readers.length) {
      readers = Arrays.copyOf(readers, level << 1);
    }
    if (refused != null) {
      throw refused;
    }
    final StorageEngineReader reader;
    try {
      reader = pin.getResourceSession().beginStorageEngineReader(revision);
    } catch (final SirixRevisionPrunedException pruned) {
      refused = pruned;
      throw pruned;
    }
    readers[opened++] = reader;
    return reader;
  }

  @Override
  public void close() {
    while (opened > 0) {
      final StorageEngineReader reader = readers[--opened];
      readers[opened] = null;
      if (reader != null) {
        reader.close();
      }
    }
  }
}
