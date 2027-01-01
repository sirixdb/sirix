package io.sirix.index.path.summary;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** Path summaries describe paths, not a document node's VER-206 modification chain. */
final class PathSummaryRevisionContractTest {
  @TempDir
  Path directory;

  @Test
  void pathSummaryHistoryIsUnsupportedThroughBothReaderInterfaces() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":1}"));
          writer.commit();
        }
        try (final var reader = session.openPathSummary()) {
          final var forwarding = new AbstractForwardingPathSummaryReader() {
            @Override
            protected PathSummaryReader delegate() {
              return reader;
            }
          };
          assertThrows(UnsupportedOperationException.class, reader::getPreviousRevisionNumber);
          assertThrows(UnsupportedOperationException.class, reader::getLastModifiedRevisionNumber);
          assertThrows(UnsupportedOperationException.class, forwarding::getPreviousRevisionNumber);
          assertThrows(UnsupportedOperationException.class, forwarding::getLastModifiedRevisionNumber);
          // QRY-814: no change starts from a path summary.
          assertThrows(UnsupportedOperationException.class, reader::isRevisionRequested);
          assertThrows(UnsupportedOperationException.class, reader::markRevisionRequested);
          assertThrows(UnsupportedOperationException.class, forwarding::isRevisionRequested);
          assertThrows(UnsupportedOperationException.class, forwarding::markRevisionRequested);
        }
      }
    }
  }
}
