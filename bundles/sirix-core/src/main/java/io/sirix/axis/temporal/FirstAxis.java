package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;

import static java.util.Objects.requireNonNull;

/**
 * Open the first revision and try to move to the node with the given node key.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class FirstAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  /** Sirix {@link ResourceSession}. */
  private final ResourceSession<R, W> resourceSession;

  /** What the walk asks for, which an update of its items starts from. */
  private final HistoryWalk walk;

  /** Node key to lookup and retrieve. */
  private final long nodeKey;

  /** Determines if it's the first call. */
  private boolean first;

  /**
   * Constructor.
   *
   * @param resourceSession the resource session
   * @param rtx the transactional cursor
   */
  public FirstAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this.resourceSession = requireNonNull(resourceSession);
    nodeKey = rtx.getNodeKey();
    walk = new HistoryWalk(rtx, resourceSession.getMostRecentRevisionNumber());
    first = true;
  }

  @Override
  protected R computeNext() {
    if (first) {
      first = false;
      final R rtx = walk.reached(resourceSession.beginNodeReadOnlyTrx(1));
      return movedToOrClosed(rtx, nodeKey)
          ? rtx
          : endOfData();
    } else {
      return endOfData();
    }
  }

  @Override
  public ResourceSession<R, W> getResourceSession() {
    return resourceSession;
  }
}
