package io.sirix.query;

import io.sirix.api.NodeTrx;

/** Gives up the writer of a query that failed. */
public final class WriterRelease {

  private WriterRelease() {}

  /**
   * Rolls back and closes {@code writer}. A failure to release is attached to the original failure,
   * which stays the one reported.
   *
   * @param writer the writer to give up
   * @param failure why it is given up
   */
  public static void rollbackAndClose(final NodeTrx writer, final Throwable failure) {
    try {
      writer.rollback();
    } catch (final RuntimeException releaseFailure) {
      // A refused rollback (spec: TXN-705: the commit outcome is unknown) must not leave the writer
      // open on its session.
      failure.addSuppressed(releaseFailure);
    }
    try {
      writer.close();
    } catch (final RuntimeException releaseFailure) {
      failure.addSuppressed(releaseFailure);
    }
  }
}
