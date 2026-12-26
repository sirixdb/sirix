package io.sirix.damage;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-701: opening a path summary with an unreadable page ends, and ends with the page's name. */
@Verifies("FMT-701")
final class UnreadablePathSummaryTest {

  private static final String RESOURCE = UnreadablePageConformanceTest.RESOURCE;
  private static final Duration NO_END = Duration.ofSeconds(5);

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @ValueSource(ints = {24, 26, 29, 30, 31})
  void pathSummaryOnADamagedPageEndsWithTheError(final int bit) throws IOException {
    // Statistics of long values outgrow a slot, so path nodes are stored on overflow pages too.
    final Path database = UnreadablePageConformanceTest.store(directory, manyPathsWithStatistics(), true);
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    final List<Frame> overflowPages = StoredPageDamage.frames(data, StoredPageDamage.OVERFLOW_PAGE);
    assertFalse(overflowPages.isEmpty(), "the fixture needs path nodes on overflow pages");
    for (final Frame page : overflowPages) {
      StoredPageDamage.flipBit(data, page, bit);
    }

    // The time limit covers the store as well: closing it would wait for a read that does not end.
    for (int i = 0; i < 2; i++) {
      final Throwable failure = assertThrows(RuntimeException.class, () -> assertTimeoutPreemptively(NO_END, () -> {
        try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
            JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
          session.openPathSummary().close();
        }
      }));
      UnreadablePageConformanceTest.assertNames(failure, overflowPages);
    }
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      assertTrue(rtx.moveToFirstChild(), "the document does not need the damaged pages");
    }
  }

  private static String manyPathsWithStatistics() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 300; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"name\":\"value-").append(i * 7919).append("\",\"n\":").append(i * 31).append('}');
    }
    return json.append(']').toString();
  }
}
