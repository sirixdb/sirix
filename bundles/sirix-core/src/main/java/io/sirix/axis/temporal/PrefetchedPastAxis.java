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
 * Look-ahead-prefetch variant of {@link PastAxis}. Walks revisions descending from (currentRevision
 * − 1) (or currentRevision when {@code includeSelf == YES}) down to revision 1, yielding the rtx in
 * each revision in which {@code moveTo(nodeKey)} succeeds. A revision without the node does not end
 * the axis when the revision above it published a revert: older revisions may hold the node
 * (VER-208). Otherwise it ends there.
 *
 * <p>
 * The look-ahead overlaps the per-revision trx-open cost with consumer-side work via
 * {@link RevisionPrefetcher}.
 */
public final class PrefetchedPastAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  private final ResourceSession<R, W> resourceSession;
  private final long nodeKey;
  private final RevisionPrefetcher<R, W> prefetcher;

  /** What the walk asks for, which an update of its items starts from. */
  private final HistoryWalk walk;
  private boolean drained;

  public PrefetchedPastAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this(resourceSession, rtx, IncludeSelf.NO);
  }

  public PrefetchedPastAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf) {
    this.resourceSession = requireNonNull(resourceSession);
    this.nodeKey = rtx.getNodeKey();
    walk = new HistoryWalk(rtx, resourceSession.getMostRecentRevisionNumber());
    final int startRevision = requireNonNull(includeSelf) == IncludeSelf.YES
        ? rtx.getRevisionNumber()
        : rtx.getRevisionNumber() - 1;
    final int[] cursor = new int[] {startRevision};
    this.prefetcher = new RevisionPrefetcher<>(resourceSession, nodeKey, () -> {
      final int next = cursor[0];
      if (next < 1) {
        return -1;
      }
      cursor[0] = next - 1;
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
      if (!allocatedIn(result.rtx)) {
        // The key lies above the frontier of this revision (VER-104): a revision above created
        // the node and no older one can hold it.
        break;
      }
      // VER-208: the key was allocated already, so a revert brought the node back above this gap and
      // older revisions may hold it.
    }
    // The end: release what was fetched ahead and not consumed.
    drained = true;
    prefetcher.close();
    return endOfData();
  }

  /** Whether the key lies at or below the frontier of the revision {@code rtx} reads; closes it. */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private boolean allocatedIn(final R rtx) {
    try (rtx) {
      return nodeKey <= rtx.getMaxNodeKey();
    } catch (final RuntimeException | Error failure) {
      prefetcher.close();
      throw failure;
    }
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
