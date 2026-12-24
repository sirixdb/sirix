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
 * each revision in which {@code moveTo(nodeKey)} succeeds. Terminates on the first failure.
 *
 * <p>
 * The look-ahead overlaps the per-revision trx-open cost with consumer-side work via
 * {@link RevisionPrefetcher}.
 */
public final class PrefetchedPastAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractTemporalAxis<R, W> {

  private final ResourceSession<R, W> resourceSession;
  private final RevisionPrefetcher<R, W> prefetcher;
  private boolean drained;

  /**
   * Whether the revision above the next one to poll published a revert. Only then can a revision
   * without the node be a gap with older revisions that hold it (VER-208).
   */
  private boolean aboveIsRevert;

  public PrefetchedPastAxis(final ResourceSession<R, W> resourceSession, final R rtx) {
    this(resourceSession, rtx, IncludeSelf.NO);
  }

  public PrefetchedPastAxis(final ResourceSession<R, W> resourceSession, final R rtx, final IncludeSelf includeSelf) {
    this.resourceSession = requireNonNull(resourceSession);
    final long nodeKey = rtx.getNodeKey();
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
    aboveIsRevert = RevertRevisions.publishedBy(rtx);
  }

  @Override
  protected R computeNext() {
    while (!drained) {
      final RtxResult<R> result = prefetcher.poll();
      if (result == null) {
        drained = true;
        prefetcher.close();
        return endOfData();
      }
      if (result.nodeFound) {
        aboveIsRevert = RevertRevisions.publishedBy(result.rtx);
        return result.rtx;
      }
      result.rtx.close();
      if (!aboveIsRevert) {
        // The revision above created the node: no older revision can hold it. Release the rest.
        prefetcher.close();
        drained = true;
        return endOfData();
      }
      // VER-208: a revert brought the node back above this gap, so older revisions may hold it.
    }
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
