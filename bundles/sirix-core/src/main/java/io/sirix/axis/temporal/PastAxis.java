package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;

import static java.util.Objects.requireNonNull;

/**
 * Retrieve a node by node key in all earlier revisions that hold it, newest first (VER-208). In
 * each such revision a read-only transaction is opened and moved to the node. A run of revisions
 * without the node between two revisions with it, which only a revert can cause, does not end the
 * axis.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class PastAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  /** Sirix {@link ResourceSession}. */
  private final ResourceSession<R, W> resourceSession;

  /** The revision number. */
  private int revision;

  /** Node key to lookup and retrieve. */
  private final long nodeKey;

  /**
   * Whether the revision above the next one to open published a revert. Only then can a revision
   * without the node be a gap with older revisions that hold it (VER-208).
   */
  private boolean aboveIsRevert;

  /**
   * Constructor.
   *
   * @param resourceSession the resource session
   * @param rtx the transactional read only cursor
   */
  public PastAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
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
  public PastAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf) {
    this.resourceSession = requireNonNull(resourceSession);
    nodeKey = rtx.getNodeKey();
    revision = requireNonNull(includeSelf) == IncludeSelf.YES
        ? rtx.getRevisionNumber()
        : rtx.getRevisionNumber() - 1;
    aboveIsRevert = RevertRevisions.publishedBy(rtx);
  }

  @Override
  protected R computeNext() {
    while (revision > 0) {
      final R rtx = resourceSession.beginNodeReadOnlyTrx(revision);
      revision--;
      if (rtx.moveTo(nodeKey)) {
        aboveIsRevert = RevertRevisions.publishedBy(rtx);
        return rtx;
      }
      final boolean allocated = nodeKey <= rtx.getMaxNodeKey();
      rtx.close();
      if (!aboveIsRevert || !allocated) {
        // The node is in the revision above and not here, and that revision published no revert: it
        // created the node. Or the key lies above the frontier of this revision (VER-104). Either
        // way no older revision can hold it.
        break;
      }
      // VER-208: a revert brought the node back above this gap, so older revisions may hold it.
    }
    return endOfData();
  }

  @Override
  public ResourceSession<R, W> getResourceSession() {
    return resourceSession;
  }
}
