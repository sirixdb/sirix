package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** FMT-237: the limit at which an index splits its leaves lies within a page. */
@Verifies("FMT-237")
final class HOTLeafLimitTest {
  @Test
  void onlyALimitWithinAPageIsTaken(@TempDir final Path directory) {
    final Path path = directory.resolve("log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx();
          ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        log.limitLeafBytes(1);
        log.limitLeafBytes(HOTLeafPage.DEFAULT_SIZE);
        assertThrows(IllegalArgumentException.class, () -> log.limitLeafBytes(0));
        assertThrows(IllegalArgumentException.class, () -> log.limitLeafBytes(HOTLeafPage.DEFAULT_SIZE + 1));
      }
    }
  }
}
