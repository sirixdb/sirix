package io.sirix.query;

import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;

import java.util.Arrays;
import java.util.Optional;

/**
 * Truncates while queries of the same process still hold readers. The refusal names those of
 * removed revisions (TXN-404); exactly they are closed, and everything else the process keeps stays
 * as it is.
 */
final class TruncationBesideReaders {
  private TruncationBesideReaders() {}

  /**
   * @param sessions those that may have opened a reader: the one of the writer, and the one through
   *        which the store answers queries
   */
  static void truncate(final NodeTrx writer, final int revision, final ResourceSession<?, ?>... sessions) {
    try {
      writer.truncateTo(revision);
    } catch (final SirixRevisionInUseException refusal) {
      for (final OpenReader reader : refusal.getReaders()) {
        readerOf(reader, sessions).close();
      }
      writer.truncateTo(revision);
    }
  }

  private static NodeReadOnlyTrx readerOf(final OpenReader reader, final ResourceSession<?, ?>... sessions) {
    return Arrays.stream(sessions)
                 .<Optional<? extends NodeReadOnlyTrx>>map(session -> session.getNodeReadTrxByTrxId(reader.id()))
                 .flatMap(Optional::stream)
                 .findFirst()
                 .orElseThrow(() -> new AssertionError("no session knows " + reader));
  }
}
