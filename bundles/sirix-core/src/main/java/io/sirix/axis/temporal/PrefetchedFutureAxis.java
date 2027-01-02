package io.sirix.axis.temporal;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.RevisionPrefetcher.RtxResult;

import static java.util.Objects.requireNonNull;

/**
 * Look-ahead-prefetch variant of {@link FutureAxis}. Walks revisions ascending from
 * (currentRevision + 1) (or currentRevision when {@code includeSelf == YES}) up to the most-recent
 * revision, yielding the rtx in each revision in which {@code moveTo(nodeKey)} succeeds. A revision
 * without the node does not end the axis when a later revision published a revert: the axis
 * continues at that revision (VER-208). Without one it ends there.
 *
 * <p>
 * The look-ahead overlaps the per-revision trx-open cost with consumer-side work via
 * {@link RevisionPrefetcher}.
 */
public final class PrefetchedFutureAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  private final ResourceSession<R, W> resourceSession;
  private final long nodeKey;
  private final int maxRevision;
  private RevisionPrefetcher<R, W> prefetcher;
  private final RevertRevisions reverts = new RevertRevisions();

  /** What the walk asks for, which an update of its items starts from. */
  private final HistoryWalk walk;
  private boolean drained;

  public PrefetchedFutureAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this(resourceSession, rtx, IncludeSelf.NO);
  }

  public PrefetchedFutureAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf) {
    this(resourceSession, rtx, includeSelf, resourceSession.getMostRecentRevisionNumber());
  }

  public PrefetchedFutureAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf,
      final int maxRevision) {
    if (maxRevision < 0) {
      throw new IllegalArgumentException("maxRevision must be nonnegative");
    }
    this.resourceSession = requireNonNull(resourceSession);
    this.nodeKey = rtx.getNodeKey();
    this.maxRevision = maxRevision;
    walk = new HistoryWalk(rtx, maxRevision);
    final int startRevision = requireNonNull(includeSelf) == IncludeSelf.YES
        ? rtx.getRevisionNumber()
        : rtx.getRevisionNumber() + 1;
    this.prefetcher = ascendingFrom(startRevision);
  }

  /** A prefetcher over {@code startRevision}, {@code startRevision + 1}, ... up to the bound. */
  private RevisionPrefetcher<R, W> ascendingFrom(final int startRevision) {
    final int[] cursor = new int[] {startRevision};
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
        return walk.reached(result.rtx);
      }
      // VER-208: only a revert can bring the node back, so the walk continues at the next revision
      // that published one. A resource without a revert ends here, as it always did.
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
