package io.sirix.query;

import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.query.json.BasicJsonDBStore;

import java.io.IOException;
import java.nio.file.Files;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** Finish asynchronous fixture setup before assertions that require the aggregate route. */
final class TemporalAggregateTestSupport {
  private TemporalAggregateTestSupport() {}

  /**
   * Truncate while documents that queries opened with {@code jn:doc} still hold later revisions: the
   * refusal names them (TXN-404), and closing exactly those makes the same call succeed.
   */
  static void truncateAfterClosingQueryReaders(final JsonResourceSession session, final JsonNodeTrx writer,
      final int revision) {
    final SirixRevisionInUseException refusal =
        assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(revision));
    for (final OpenReader reader : refusal.getReaders()) {
      session.getNodeReadTrxByTrxId(reader.id()).orElseThrow().close();
    }
    writer.truncateTo(revision);
  }

  static void await(final SirixQueryContext context) throws IOException {
    if (context.getJsonItemStore() instanceof BasicJsonDBStore store) {
      try (var paths = Files.list(store.getLocation())) {
        for (final var path : paths.toList()) {
          if (Databases.existsDatabase(path)) {
            DerivedIndexTestSupport.await(store.lookup(path.getFileName().toString()).getDatabase());
          }
        }
      }
    }
  }
}
