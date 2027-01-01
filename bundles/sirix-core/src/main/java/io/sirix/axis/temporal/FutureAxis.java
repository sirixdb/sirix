package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;

import static java.util.Objects.requireNonNull;

/**
 * Retrieve a node by node key in all future revisions that hold it, oldest first (VER-208). In each
 * such revision a read-only transaction is opened and moved to the node. A run of revisions without
 * the node between two revisions with it, which only a revert can cause, does not end the axis.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class FutureAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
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

  /**
   * Constructor.
   *
   * @param resourceSession the resource session
   * @param rtx the transactional read only cursor
   */
  public FutureAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    // Using telescope pattern instead of builder (only one optional parameter).
    this(resourceSession, rtx, IncludeSelf.NO);
  }

  /**
   * Constructor.
   *
   * @param resourceSession the resource session
   * @param rtx the transactional read only cursor
   * @param includeSelf determines if current revision must be included or not
   */
  public FutureAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf) {
    this.resourceSession = requireNonNull(resourceSession);
    nodeKey = rtx.getNodeKey();
    walk = new HistoryWalk(rtx, resourceSession.getMostRecentRevisionNumber());
    revision = requireNonNull(includeSelf) == IncludeSelf.YES
        ? rtx.getRevisionNumber()
        : rtx.getRevisionNumber() + 1;
  }

  @Override
  protected R computeNext() {
    // One revision per pass; without a revert there is one pass. The bound is fixed before the
    // revision is opened, so that the transaction knows every revert up to it.
    int maxRevision = resourceSession.getMostRecentRevisionNumber();
    while (revision <= maxRevision) {
      final R rtx = walk.reached(resourceSession.beginNodeReadOnlyTrx(revision));
      if (movedTo(rtx, nodeKey)) {
        revision++;
        return rtx;
      }
      // VER-208: only a revert can bring the node back, so the walk continues at the next revision
      // that published one. A resource without a revert ends here, as it always did.
      final int next;
      try (rtx) {
        next = reverts.nextAfter(rtx, revision, maxRevision);
      }
      if (next == RevertRevisions.NONE) {
        break;
      }
      revision = next;
      maxRevision = resourceSession.getMostRecentRevisionNumber();
    }
    return endOfData();
  }

  @Override
  public ResourceSession<R, W> getResourceSession() {
    return resourceSession;
  }
}
