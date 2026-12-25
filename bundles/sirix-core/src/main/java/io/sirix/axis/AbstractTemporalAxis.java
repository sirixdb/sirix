package io.sirix.axis;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.cache.ShardedPageCache;
import io.sirix.utils.AbstractComputingIterator;

/**
 * TemporalAxis abstract class.
 *
 * <p>
 * Implements {@link AutoCloseable} so consumers (typically a wrapping {@code TemporalSirix*Stream})
 * can release any resources the axis holds — most importantly, prefetched read-only transactions
 * held by look-ahead variants. The default {@link #close()} is a no-op for axes that hold no
 * per-iteration resources.
 *
 * @author Johannes Lichtenberger
 */
public abstract class AbstractTemporalAxis<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractComputingIterator<R> implements AutoCloseable {

  public abstract ResourceSession<R, W> getResourceSession();

  /**
   * Move {@code reader} to {@code nodeKey}, or close it. A reader this leaves open reads that node
   * and belongs to the caller, who hands it out or closes it; a reader of a revision that does not
   * hold the node, or that cannot be moved to it, is closed here, so nothing the caller never
   * receives stays open (QRY-804).
   *
   * @param reader the reader to move, which this closes when the move does not reach the node
   * @param nodeKey the node to move to
   * @return whether the reader now reads that node and is still open
   */
  public static <T extends NodeReadOnlyTrx & NodeCursor> boolean movedToOrClosed(final T reader,
      final long nodeKey) {
    if (movedTo(reader, nodeKey)) {
      return true;
    }
    reader.close();
    return false;
  }

  /**
   * Move {@code reader} to {@code nodeKey}. A move that throws closes the reader before the failure
   * leaves, so a caller that never receives the reader has nothing left to close (QRY-804).
   *
   * @param reader the reader to move, which this closes when the move throws
   * @param nodeKey the node to move to
   * @return whether the reader now reads that node
   */
  private static <T extends NodeReadOnlyTrx & NodeCursor> boolean movedTo(final T reader, final long nodeKey) {
    try {
      return reader.moveTo(nodeKey);
    } catch (final RuntimeException | Error failure) {
      try {
        reader.close();
      } catch (final RuntimeException | Error closeFailure) {
        ShardedPageCache.retainCleanupFailure(failure, closeFailure);
      }
      throw failure;
    }
  }

  /**
   * Release any resources this axis holds. Safe to call multiple times. The default implementation
   * does nothing; look-ahead axes override to cancel pending prefetches.
   */
  @Override
  public void close() {
    // no-op default
  }
}
