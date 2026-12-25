package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * The record-to-revisions entries of a history copy that starts after source revision 1 (TXN-406).
 *
 * <p>
 * A state written before the first copied revision has no revision of its own in the copy. It comes
 * into the copy where the copy first shows it: in its first revision, or in the copy of a revert
 * that brought the state back. Both are read from the source, so the entry of a state is the same
 * in every commit of the copy, and two states never share a last write.
 *
 * <p>
 * An instance serves one imported commit. It opens the first copied revision when an entry reaches
 * back before it, and the reverts only for a state that revision does not show. Not thread-safe.
 */
final class JsonReplayEarlierStates implements AutoCloseable {

  /** The source commit being imported; owned by the caller, whose cursor stays where it is. */
  private final JsonNodeReadOnlyTrx source;

  /** The first copied source revision. */
  private final int start;

  private final int offset;

  /**
   * The source revisions in which the copy can come to show a state from before {@link #start}, in
   * ascending order: {@code start} and every revert after it. Only {@code start} until a state asks
   * for the reverts.
   */
  private int[] entrances;

  /** The cursors of {@link #entrances}, opened on demand. */
  private @Nullable JsonNodeReadOnlyTrx[] cursors = new JsonNodeReadOnlyTrx[1];

  JsonReplayEarlierStates(final JsonNodeReadOnlyTrx source, final int start) {
    this.source = requireNonNull(source);
    this.start = start;
    offset = start - 1;
    entrances = new int[] {start};
  }

  /**
   * The entry of the copy for the source entry {@code revisions} of the imported commit.
   *
   * @return the ascending revisions, or {@code null} when the copy has never held the node
   */
  int @Nullable [] map(final long key, final int[] revisions) {
    int copied = 0;
    while (copied < revisions.length && revisions[copied] < start) {
      copied++;
    }
    final IntArrayList mapped = new IntArrayList(revisions.length - copied + 2);
    if (copied > 0 && !addEntrance(key, revisions[copied - 1], copied == revisions.length
        ? Integer.MAX_VALUE
        : revisions[copied], mapped)) {
      return null;
    }
    for (int index = copied; index < revisions.length; index++) {
      mapped.add(revisions[index] - offset);
    }
    return mapped.toIntArray();
  }

  /**
   * Add the first copied revision that holds the node and the one that first shows the state written
   * by {@code lastWrite}, as far as they lie before {@code end}, the first copied write on top of
   * that state; without such a write {@code end} is the greatest integer.
   *
   * @return {@code false} when no copied revision up to {@code end} holds the node or the state is
   *         that of a node removed before the copy held it
   */
  private boolean addEntrance(final long key, final int lastWrite, final int end, final IntArrayList mapped) {
    final JsonNodeReadOnlyTrx first = cursorAt(0);
    int held = first.moveTo(key)
        ? start
        : 0;
    if (lastRevert(source) <= start) {
      // No revert follows the first copied revision: it shows every older state the copy can show.
      if (held != 0 && start < end) {
        mapped.add(1);
      }
      return held != 0;
    }
    for (int index = 0; index < entrances.length || knowReverts(); index++) {
      final int entrance = entrances[index];
      if (entrance > end) {
        break;
      }
      final JsonNodeReadOnlyTrx cursor = cursorAt(index);
      if (held == 0 && cursor.moveTo(key)) {
        held = entrance;
      }
      if (lastWrite(cursor.getStorageEngineReader(), key) == lastWrite) {
        if (held == 0) {
          return false;
        }
        if (held < entrance) {
          mapped.add(held - offset);
        }
        mapped.add(entrance - offset);
        return true;
      }
    }
    // The commit that brought the state back wrote the node as well: the write stands for both.
    if (held == 0) {
      return false;
    }
    if (held < end) {
      mapped.add(held - offset);
    }
    return true;
  }

  private static int lastWrite(final StorageEngineReader reader, final long key) {
    if (!(reader.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0) instanceof RevisionReferencesNode entry)) {
      return 0;
    }
    final int[] revisions = entry.getRevisions();
    return revisions == null || revisions.length == 0
        ? 0
        : revisions[revisions.length - 1];
  }

  /**
   * Append the reverts after the first copied revision, of which there is one; {@code false} when
   * done.
   */
  private boolean knowReverts() {
    if (entrances.length > 1) {
      return false;
    }
    final IntArrayList descending = new IntArrayList();
    final StorageEngineReader reader = source.getStorageEngineReader();
    int revert = lastRevert(source);
    while (revert > start) {
      descending.add(revert);
      revert = reader.loadRevRoot(revert - 1).getLastRevertRevision();
    }
    final int found = descending.size();
    entrances = new int[found + 1];
    entrances[0] = start;
    for (int index = 0; index < found; index++) {
      entrances[index + 1] = descending.getInt(found - 1 - index);
    }
    cursors = Arrays.copyOf(cursors, entrances.length);
    return true;
  }

  private static int lastRevert(final JsonNodeReadOnlyTrx cursor) {
    return cursor.getStorageEngineReader().getActualRevisionRootPage().getLastRevertRevision();
  }

  private JsonNodeReadOnlyTrx cursorAt(final int index) {
    JsonNodeReadOnlyTrx cursor = cursors[index];
    if (cursor == null) {
      cursor = source.getResourceSession().beginNodeReadOnlyTrx(entrances[index]);
      cursors[index] = cursor;
    }
    return cursor;
  }

  @Override
  public void close() {
    for (int index = 0; index < cursors.length; index++) {
      final JsonNodeReadOnlyTrx cursor = cursors[index];
      cursors[index] = null;
      if (cursor != null) {
        cursor.close();
      }
    }
  }
}
