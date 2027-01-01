package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.temporal.RevisionPrefetcher.RtxResult;

import static java.util.Objects.requireNonNull;

/**
 * Look-ahead-prefetch variant of {@link AllTimeAxis}. Yields the same sequence of read-only
 * transactions but overlaps the per-revision {@link ResourceSession#beginNodeReadOnlyTrx} cost with
 * consumer-side work via a fixed-depth virtual-thread pipeline. See {@link RevisionPrefetcher}.
 *
 * <p>
 * Iteration semantics match {@link AllTimeAxis} byte-for-byte:
 * <ul>
 * <li>Walks the revisions up to the most-recent one in ascending order, from the one that created
 * the node when the resource stores node histories, else from revision 1.</li>
 * <li>Yields the rtx for each revision in which {@code moveTo(nodeKey)} succeeds.</li>
 * <li>A revision without the node after one with it does not end the axis when a later revision
 * published a revert: the axis continues at that revision (VER-208). Without one it ends there; the
 * consumer keeps the previously-yielded rtxs.</li>
 * <li>Closes any rtx it opened that is not yielded to the consumer (no leak).</li>
 * </ul>
 *
 * <p>
 * This class additionally avoids a pre-existing leak in the original {@link AllTimeAxis}: the
 * prefix of revisions before the node is created used to leak the opened-but-not-yielded rtx —
 * here, every rtx whose {@code moveTo} fails is closed.
 */
public final class PrefetchedAllTimeAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  private final ResourceSession<R, W> resourceSession;
  private final long nodeKey;
  private final int maxRevision;
  private RevisionPrefetcher<R, W> prefetcher;

  /** What the walk asks for, which an update of its items starts from. */
  private final HistoryWalk walk;
  private boolean hasMoved;
  private final RevertRevisions reverts = new RevertRevisions();
  private boolean drained;

  public PrefetchedAllTimeAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this(resourceSession, rtx, resourceSession.getMostRecentRevisionNumber());
  }

  public PrefetchedAllTimeAxis(final ResourceSession<R, W> resourceSession, final R rtx, final int maxRevision) {
    if (maxRevision < 0) {
      throw new IllegalArgumentException("maxRevision must be nonnegative");
    }
    this.resourceSession = requireNonNull(resourceSession);
    this.nodeKey = rtx.getNodeKey();
    this.maxRevision = maxRevision;
    walk = new HistoryWalk(rtx, maxRevision);
    // VER-207: the stored history names the revision that created the node, in one lookup. Opening
    // the revisions before it costs a transaction each and finds nothing.
    this.prefetcher = ascendingFrom(RecordRevisionsLookup.firstRevisionOf(rtx, nodeKey, 1));
  }

  /** A prefetcher over {@code startRevision}, {@code startRevision + 1}, ... up to the bound. */
  private RevisionPrefetcher<R, W> ascendingFrom(final int startRevision) {
    final int[] cursor = {startRevision};
    return new RevisionPrefetcher<>(resourceSession, nodeKey, () -> {
      final int next = cursor[0];
      if (next > maxRevision) {
        return -1;
      }
      cursor[0] = next + 1;
      return next;
    }, RevisionPrefetcher.DEFAULT_DEPTH);
  }

  @Override
  protected R computeNext() {
    while (!drained) {
      final RtxResult<R> result = prefetcher.poll();
      if (result == null) {
        break;
      }
      if (result.nodeFound) {
        hasMoved = true;
        return walk.reached(result.rtx);
      }
      if (!hasMoved) {
        // Still in the prefix before the node was created.
        result.rtx.close();
        continue;
      }
      // VER-208: the node was there and is gone. Only a revert can bring it back, so the walk
      // continues at the next revision that published one; without a revert it ends here.
      final int next;
      try (result.rtx) {
        // What was fetched ahead lies inside the gap or past the end: release it first, so that a
        // failure below leaves nothing open.
        prefetcher.close();
        next = reverts.nextAfter(result.rtx, result.rtx.getRevisionNumber(), maxRevision);
      }
      if (next == RevertRevisions.NONE) {
        break;
      }
      prefetcher = ascendingFrom(next);
    }
    // The end: nothing is fetched ahead any more, or it was released at the gap.
    drained = true;
    return endOfData();
  }

  @Override
  public ResourceSession<R, W> getResourceSession() {
    return resourceSession;
  }

  @Override
  public void close() {
    drained = true;
    prefetcher.close();
  }
}
