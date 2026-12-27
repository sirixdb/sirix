package io.sirix.query;

import io.sirix.cache.ShardedPageCache;

/**
 * Closes what a lookup opened before it failed (QRY-801). The caller must learn why the lookup
 * failed, so an error reported while closing is attached to that failure and never replaces it.
 */
public final class FailedLookupCleanup {

  private FailedLookupCleanup() {
    throw new AssertionError("no instances");
  }

  /**
   * @param failure why the lookup failed; the caller throws it afterwards
   * @param close closes one reader the lookup opened
   */
  public static void closeAfter(final Throwable failure, final Runnable close) {
    try {
      close.run();
    } catch (final RuntimeException | Error closeFailure) {
      ShardedPageCache.retainCleanupFailure(failure, closeFailure);
    }
  }
}
