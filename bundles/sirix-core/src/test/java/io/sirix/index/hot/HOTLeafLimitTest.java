package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** FMT-237: the limit at which an index splits its leaves lies within a page. */
@Verifies("FMT-237")
final class HOTLeafLimitTest {
  /** Bytes of replaced slots are given up before a page that has no other limit is split. */
  @Test
  void aPageFullOfReplacedSlotsIsNotSplit(@TempDir final Path directory) {
    final Path path = directory.resolve("log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx();
          ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
          HOTTrieReader reader = new HOTTrieReader(writer.getStorageEngineWriter())) {
        log.limitLeafBytes(HOTLeafPage.DEFAULT_SIZE);
        final int slots = 20;
        for (int length = 100; length <= 2_000; length += 100) {
          for (int slot = 0; slot < slots; slot++) {
            log.doIndex(key(slot), 2, new byte[length], length);
          }
        }
        final PageReference root =
            writer.getStorageEngineWriter()
                  .getChangeLogIndexPage(writer.getStorageEngineWriter().getActualRevisionRootPage())
                  .getIndexReference(0);
        final HOTLeafPage leaf = reader.navigateToLeaf(root, key(0));
        assertEquals(slots, leaf.getEntryCount(), "all slots are in one leaf");
        for (int slot = 0; slot < slots; slot++) {
          assertEquals(2_000, HOTLeafPage.refLength(leaf.valueRef(leaf.findEntry(key(slot)))));
        }
      }
    }
  }

  private static byte[] key(final int slot) {
    return new byte[] {9, (byte) slot};
  }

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
