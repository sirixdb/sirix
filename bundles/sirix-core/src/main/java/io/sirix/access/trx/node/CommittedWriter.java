package io.sirix.access.trx.node;

import io.sirix.api.NodeTrx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Closes a write transaction for a call that commits and closes on behalf of its caller
 * ({@code spec: TXN-307}).
 *
 * <p>
 * Once the commit returned, the revision is stored whatever the close does. A close that fails is
 * therefore no failure of such a call: its caller would store the same content a second time.
 */
public final class CommittedWriter {

  private static final Logger LOGGER = LoggerFactory.getLogger(CommittedWriter.class);

  private CommittedWriter() {
    throw new AssertionError("no instances");
  }

  /**
   * Closes a writer whose last commit returned and that has no changes since. A failure is logged
   * with the number of the stored revision; the close has flagged the resource for repair.
   *
   * @param writer the writer; it is closed when this method returns
   * @return the revision its last commit stored
   * @throws RuntimeException if the close was refused and the writer is still open, for example
   *         because changes are pending
   */
  // An Error of the close, too, must not hide that the revision is stored; see commitInternal.
  @SuppressWarnings("java:S1181")
  public static int close(final NodeTrx writer) {
    // The writer admits no other one before it is closed, so the newest revision is its own.
    final int revision = writer.getResourceSession().getMostRecentRevisionNumber();
    try {
      writer.close();
    } catch (final RuntimeException | Error failure) {
      if (!writer.isClosed()) {
        throw failure;
      }
      LOGGER.error("Revision {} is stored, but its write transaction could not be closed cleanly.", revision, failure);
    }
    return revision;
  }
}
