package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.Cache;
import io.sirix.cache.RevisionRootPageCacheKey;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.roaringbitmap.RoaringBitmap;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: after a truncation no reader opens with the identity of the history before it. What the
 * process still holds under that identity is memory that nobody can use.
 */
@Isolated("counts what the caches of the process hold")
@Verifies("TXN-404")
final class TruncationReleasesCachesTest {

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private long databaseId;
  private long identity;

  /** Three revisions. */
  @BeforeEach
  void open() {
    final Path path = directory.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
    session = database.beginResourceSession("r");
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      writer.commit();
      for (int i = 0; i < 2; i++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNullValueAsFirstChild();
        writer.commit();
      }
    }
    databaseId = session.getResourceConfig().getDatabaseId();
    identity = session.getResourceConfig().getCacheIdentity();
  }

  @AfterEach
  void close() {
    database.close();
    Databases.clearGlobalCaches();
  }

  private void truncateToTheFirstRevision() {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(1);
    }
  }

  private long pagesUnderTheIdentity() {
    return pagesUnder(identity);
  }

  private long pagesUnder(final long identity) {
    final BufferManager caches = Databases.getGlobalBufferManager();
    long pages = caches.getRevisionRootPageCache()
                       .asMap()
                       .keySet()
                       .stream()
                       .filter(key -> key.databaseId() == databaseId && key.resourceId() == identity)
                       .count();
    for (final Cache<PageReference, ?> cache : List.of(caches.getRecordPageCache(), caches.getPageCache())) {
      pages += cache.asMap()
                    .keySet()
                    .stream()
                    .filter(key -> key.getDatabaseId() == databaseId && key.getResourceId() == identity)
                    .count();
    }
    return pages;
  }

  @Test
  @DisplayName("the pages of the removed history and its page lists are released")
  void nothingStaysUnderTheOldIdentity() {
    for (int revision = 1; revision <= 3; revision++) {
      try (var reader = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(reader.moveToFirstChild());
      }
    }
    final String resource = session.getResourceConfig().getResource().toAbsolutePath().toString();
    PageSkipRegistry.handleFor(resource)
                    .record(1, 3, session.getResourceConfig().getIncarnationId(), RoaringBitmap.bitmapOf(0));
    assertTrue(pagesUnderTheIdentity() > 0);

    truncateToTheFirstRevision();

    assertEquals(0, pagesUnderTheIdentity());
    assertNull(PageSkipRegistry.lookup(resource));
  }

  /** Pages it read from the old history must not wait for a reader of the new one. */
  @Test
  @DisplayName("a reader that stays open keeps its pages under the identity it opened with")
  void anOpenReaderKeepsItsIdentity() {
    final int records = 5_000;
    truncateToTheFirstRevision();
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      for (int i = 0; i < records; i++) {
        writer.insertNullValueAsFirstChild();
        writer.moveToParent();
      }
      writer.commit();
      writer.insertNullValueAsFirstChild();
      writer.commit();
    }
    final long opened = session.getResourceConfig().getCacheIdentity();
    Databases.clearGlobalCaches();
    try (var reader = session.beginNodeReadOnlyTrx(2)) {
      assertTrue(reader.moveToFirstChild());
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(2);
      }
      final long present = session.getResourceConfig().getCacheIdentity();
      assertNotEquals(opened, present);
      final long before = pagesUnder(present);

      assertTrue(reader.moveToFirstChild());
      int read = 1;
      while (reader.moveToRightSibling()) {
        read++;
      }

      assertEquals(records, read);
      assertTrue(pagesUnder(opened) > 2, "the pages were read after the truncation");
      assertEquals(before, pagesUnder(present));
    }
  }

  /**
   * A reader that stays open at revision 1 can ask for the root of a later revision while the
   * truncation runs, and the sweep of a cache passes an entry that is still loading.
   */
  @Test
  @Timeout(60)
  @DisplayName("roots that load meanwhile stay for the kept revision only")
  void aRootThatLoadsMeanwhileIsRemovedWithItsRevision() throws Exception {
    final Cache<RevisionRootPageCacheKey, RevisionRootPage> roots =
        Databases.getGlobalBufferManager().getRevisionRootPageCache();
    final RevisionRootPageCacheKey[] keys = new RevisionRootPageCacheKey[3];
    final RevisionRootPage[] pages = new RevisionRootPage[3];
    for (int i = 0; i < 3; i++) {
      keys[i] = new RevisionRootPageCacheKey(databaseId, identity, i + 1);
      try (var reader = session.beginNodeReadOnlyTrx(i + 1)) {
        pages[i] = reader.getStorageEngineReader().getActualRevisionRootPage();
      }
      roots.remove(keys[i]);
    }
    final CountDownLatch loading = new CountDownLatch(3);
    final Thread truncation = Thread.ofPlatform().name("truncation").unstarted(this::truncateToTheFirstRevision);
    try (ExecutorService readers = Executors.newFixedThreadPool(3)) {
      final Future<?>[] loads = new Future<?>[3];
      for (int i = 0; i < 3; i++) {
        final int index = i;
        loads[i] = readers.submit(() -> roots.get(keys[index], (_, _) -> {
          loading.countDown();
          while (!hasSweptTheCaches(truncation)) {
            Thread.onSpinWait();
          }
          return pages[index];
        }));
      }
      assertTrue(loading.await(30, TimeUnit.SECONDS));
      truncation.start();
      for (final Future<?> load : loads) {
        load.get();
      }
      truncation.join();
    }
    assertEquals(1, session.getMostRecentRevisionNumber());
    assertNotNull(roots.get(keys[0]), "revision 1 stays, and so does its root for the readers that are open");
    assertNull(roots.get(keys[1]));
    assertNull(roots.get(keys[2]));
  }

  /**
   * Whether the truncation waits for one of the loads, which it does behind the sweep, or has ended.
   */
  private boolean hasSweptTheCaches(final Thread truncation) {
    return switch (truncation.getState()) {
      case TERMINATED -> true;
      case BLOCKED, WAITING -> session.getMostRecentRevisionNumber() == 1;
      default -> false;
    };
  }
}
