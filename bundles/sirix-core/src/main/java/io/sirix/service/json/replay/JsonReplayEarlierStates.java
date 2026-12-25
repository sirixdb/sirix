package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.RevisionRootPage;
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
    final int position = Arrays.binarySearch(revisions, start);
    final int copied = position < 0
        ? ~position
        : position;
    final IntArrayList mapped = new IntArrayList(revisions.length);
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
   * @return {@code false} when no copied revision up to {@code end}, or up to the one that shows the
   *         state, holds the node
   */
  private boolean addEntrance(final long key, final int lastWrite, final int end, final IntArrayList mapped) {
    // Without a revert after the first copied revision, that one shows every older state the copy
    // can show: no history is read.
    final boolean onlyStart = lastEntrance(source.getStorageEngineReader().getActualRevisionRootPage()) == start;
    int held = 0;
    int shown = 0;
    for (int index = 0; shown == 0 && (index < entrances.length || knowReverts()); index++) {
      final int entrance = entrances[index];
      if (entrance > end) {
        // The commit that brought the state back wrote the node as well: the write stands for both.
        break;
      }
      final JsonNodeReadOnlyTrx cursor = cursorAt(index);
      if (held == 0 && cursor.moveTo(key)) {
        held = entrance;
      }
      if (onlyStart || lastWrite(cursor.getStorageEngineReader(), key) == lastWrite) {
        shown = entrance;
      }
    }
    if (held == 0) {
      return false;
    }
    if (held != end) {
      mapped.add(held - offset);
    }
    if (shown != 0 && shown != held) {
      mapped.add(shown - offset);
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
    int entrance = lastEntrance(reader.getActualRevisionRootPage());
    while (entrance != start) {
      descending.add(entrance);
      entrance = lastEntrance(reader.loadRevRoot(entrance - 1));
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

  /** The last of {@link #entrances} at or before the revision of {@code root}. */
  private int lastEntrance(final RevisionRootPage root) {
    return Math.max(root.getLastRevertRevision(), start);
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
