package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;

import static java.util.Objects.requireNonNull;

/**
 * Retrieve a node by node key in all revisions that hold it, oldest first (VER-208). In each such
 * revision a read-only transaction is opened and moved to the node. A run of revisions without the
 * node between two revisions with it, which only a revert can cause, does not end the axis.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class AllTimeAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  /** The revision number. */
  private int revision;

  /** Sirix {@link ResourceSession}. */
  private final ResourceSession<R, W> resourceSession;

  /** What the walk asks for, which an update of its items starts from. */
  private final HistoryWalk walk;

  /** Node key to lookup and retrieve. */
  private final long nodeKey;

  private final RevertRevisions reverts = new RevertRevisions();

  /** Whether the node was found in a revision already; a later miss is then a gap or the end. */
  private boolean hasMoved;

  /** Upper bound for the walk: the most recent revision when the axis was created. */
  private final int maxRevision;

  /**
   * Constructor.
   *
   * @param resourceSession the resource session
   * @param rtx the read only transactional cursor
   */
  public AllTimeAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this.resourceSession = requireNonNull(resourceSession);
    nodeKey = rtx.getNodeKey();
    maxRevision = resourceSession.getMostRecentRevisionNumber();
    walk = new HistoryWalk(rtx, maxRevision);
    // Fast path: when storeNodeHistory is on, the RECORD_TO_REVISIONS index tells us
    // the first revision in which this node existed. Skipping the prefix below it
    // avoids opening one NodeReadOnlyTrx (UberPage navigation, RevisionRootPage load,
    // indirect-page traversal) per useless revision.
    revision = RecordRevisionsLookup.firstRevisionOf(rtx, nodeKey, 1);
  }

  @Override
  protected R computeNext() {
    while (revision <= maxRevision) {
      final R rtx = walk.reached(resourceSession.beginNodeReadOnlyTrx(revision));
      if (movedTo(rtx, nodeKey)) {
        revision++;
        hasMoved = true;
        return rtx;
      }
      // The revision does not hold the node, so the reader is closed here on every way out.
      final int next;
      try (rtx) {
        // Before the first hit the index might be missing (storeNodeHistory off): keep scanning.
        // After it, only a revert can bring the node back (VER-208), so the walk continues at the
        // next revision that published one. A resource without a revert ends here, as it always did.
        next = hasMoved
            ? reverts.nextAfter(rtx, revision, maxRevision)
            : revision + 1;
      }
      if (next == RevertRevisions.NONE) {
        break;
      }
      revision = next;
    }

    return endOfData();
  }

  @Override
  public ResourceSession<R, W> getResourceSession() {
    return resourceSession;
  }
}
