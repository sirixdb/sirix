package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.sirix.exception.CommitOutcomeUnknownException;

/**
 * Turns a store failure into the document failure the query runtime expects.
 *
 * <p>
 * A store failure is reported by its cause. One failure is the exception: the report of a commit
 * whose outcome is unknown ({@code spec: TXN-705}) is itself what the caller must learn, and its
 * cause alone would read as an ordinary I/O failure that may be retried.
 */
public final class DocumentFailures {

  private DocumentFailures() {
    throw new AssertionError("static utility");
  }

  /**
   * Wraps a store failure.
   *
   * @param failure the failure a store operation raised
   * @return the document failure to throw: caused by {@code failure} itself if it reports an unknown
   *         commit outcome, and by the cause of {@code failure} otherwise
   */
  public static DocumentException of(final Throwable failure) {
    return new DocumentException(failure instanceof CommitOutcomeUnknownException
        ? failure
        : failure.getCause());
  }
}
