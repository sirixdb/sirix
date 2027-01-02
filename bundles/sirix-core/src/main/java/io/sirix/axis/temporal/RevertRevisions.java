package io.sirix.axis.temporal;

import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.page.StoreFeatures;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

/**
 * What a temporal axis needs to know about reverts (VER-208). Within one resource incarnation a
 * node key is allocated once (VER-104), so a node that is absent in one revision can be present in
 * a later one only if a revert brought it back: the revisions that published a revert are the only
 * places where a gap in a node's presence can open or close.
 *
 * <p>
 * An instance serves one walk forward in time. It finds the reverts at the first gap and keeps
 * them, so a walk over many gaps reads the root of each revert once and not once per gap. An axis
 * that meets no gap never reads one. Not thread-safe.
 */
final class RevertRevisions {

  /** The answer of {@link #nextAfter} when no revert follows. */
  static final int NONE = -1;

  /**
   * The reverts at or before {@link #bound}, newest first; those passed already are dropped. Null
   * until a walk has met a gap on a resource with a revert.
   */
  private @Nullable IntArrayList descending;

  /** The greatest revision {@link #descending} was filled for. */
  private int bound;

  /**
   * The first revision after {@code after} and at most {@code maxRevision} that published a revert,
   * or {@link #NONE} when there is none. Neither argument may decrease from one call to the next.
   *
   * <p>
   * A resource that never published a revert answers from the store features in memory, without
   * reading a page. Otherwise a call loads one revision root for each revert between {@code after}
   * and {@code maxRevision} that no earlier call has seen: every root names the last revert at or
   * before its revision. A greater {@code maxRevision} than the one of the last call extends the
   * reverts it found by those above it; the earlier ones are kept.
   *
   * @param rtx a transaction opened after the caller fixed {@code maxRevision}; its store features
   *        are then at least as new as that revision
   */
  int nextAfter(final NodeReadOnlyTrx rtx, final int after, final int maxRevision) {
    IntArrayList reverts = descending;
    if (reverts == null || maxRevision > bound) {
      final StorageEngineReader reader = rtx.getStorageEngineReader();
      if ((reader.getUberPage().getFeatures().readOnlyCompat() & StoreFeatures.CONDITIONAL_WRITE_METADATA) == 0) {
        return NONE;
      }
      if (reverts == null) {
        reverts = between(reader, after, maxRevision);
        descending = reverts;
      } else {
        reverts.addAll(0, between(reader, Math.max(bound, after), maxRevision));
      }
      bound = maxRevision;
    }
    while (!reverts.isEmpty()) {
      final int next = reverts.getInt(reverts.size() - 1);
      if (next > after) {
        return next;
      }
      reverts.removeInt(reverts.size() - 1);
    }
    return NONE;
  }

  /**
   * The revisions after {@code after} and at most {@code maxRevision} that published a revert, newest
   * first. The root of a revert at {@code after + 1} ends the walk: the root below it is the one of
   * {@code after}, whose last revert cannot lie after {@code after}.
   */
  private static IntArrayList between(final StorageEngineReader reader, final int after, final int maxRevision) {
    final IntArrayList found = new IntArrayList();
    int revert = reader.loadRevRoot(maxRevision).getLastRevertRevision();
    while (revert > after + 1) {
      found.add(revert);
      revert = reader.loadRevRoot(revert - 1).getLastRevertRevision();
    }
    if (revert == after + 1) {
      found.add(revert);
    }
    return found;
  }
}
