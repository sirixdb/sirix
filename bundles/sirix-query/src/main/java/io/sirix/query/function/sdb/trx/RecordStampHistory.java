package io.sirix.query.function.sdb.trx;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;

import static java.util.Objects.requireNonNull;

/**
 * The history of one node on a resource that stores none (VER-207), read from the node's own
 * record: its last-modified and previous revision (VER-206) name the last two commits that wrote
 * it.
 *
 * <p>
 * Without a revert the previous revision of a record is the next older revision to report, and
 * {@link #olderThan} is two field reads. A revert republishes a record with the stamps it carried
 * in the revert's target, so after one the stamps follow the line of commits and not the order of
 * the revisions. This class then walks the reverts below the reported revision, newest first, and
 * compares the record a revert published with the one of the revision before it. Not thread-safe.
 */
final class RecordStampHistory {

  /** The answer when no older revision has to be reported. */
  static final int NONE = 0;

  private final ResourceSession<?, ?> session;

  private final long nodeKey;

  /** The last revert at or before the revision {@link #changeOf} answered. */
  private int lastRevert;

  RecordStampHistory(final ResourceSession<?, ?> session, final long nodeKey) {
    this.session = requireNonNull(session);
    this.nodeKey = nodeKey;
  }

  /**
   * The newest revision below the change that led to the state {@code at} shows, in which another
   * state of the node came about; {@link #NONE} when there is none.
   *
   * @param at a transaction positioned on the node
   */
  int olderThan(final NodeReadOnlyTrx at) {
    // A node its last write created names no previous revision.
    final int previous = Math.max(at.getPreviousRevisionNumber(), NONE);
    lastRevert = lastRevertOf(at);
    if (lastRevert == 0) {
      return previous;
    }
    final int written = at.getLastModifiedRevisionNumber();
    if (written == 0) {
      // The document node carries no stamps and never changes.
      return NONE;
    }
    final int changed = changeOf(written);
    if (previous == NONE && changed == written) {
      // The commit that wrote the record created the node (VER-104): nothing is older.
      return NONE;
    }
    // Written by an ordinary commit: the record before it is the one its stamps name. Published by a
    // revert: the revision before the revert decides.
    return changed > lastRevert
        ? changeOf(previous)
        : newestAtOrBelow(changed - 1);
  }

  /**
   * The revision in which the record that commit {@code written} wrote came to be shown, seen from a
   * revision whose last revert is {@link #lastRevert}. The field moves down to the last revert at or
   * before the answer.
   */
  private int changeOf(final int written) {
    while (written < lastRevert) {
      final int revert = lastRevert;
      try (final NodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(revert - 1)) {
        if (!holds(before) || before.getLastModifiedRevisionNumber() != written) {
          return revert;
        }
        lastRevert = lastRevertOf(before);
      }
    }
    return written;
  }

  /**
   * The change that led to the state of the newest revision at or below {@code from} with the node.
   * The walk ends at the frontier: revision 0 has allocated no key but the document node's.
   */
  private int newestAtOrBelow(final int from) {
    for (int revision = from;; revision--) {
      try (final NodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(revision)) {
        if (holds(at)) {
          lastRevert = lastRevertOf(at);
          return changeOf(at.getLastModifiedRevisionNumber());
        }
        if (notYetAllocated(at, nodeKey)) {
          break;
        }
      }
    }
    return NONE;
  }

  private boolean holds(final NodeReadOnlyTrx at) {
    return ((NodeCursor) at).moveTo(nodeKey);
  }

  /**
   * Whether the key lies above the node-key frontier of the revision {@code at} reads: no revision up
   * to that one can hold the node (VER-104).
   */
  static boolean notYetAllocated(final NodeReadOnlyTrx at, final long nodeKey) {
    return nodeKey > at.getMaxNodeKey();
  }

  private static int lastRevertOf(final NodeReadOnlyTrx at) {
    return at.getStorageEngineReader().getActualRevisionRootPage().getLastRevertRevision();
  }
}
