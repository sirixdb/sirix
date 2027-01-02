/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineReader.RecordPageGuard;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.page.RevisionRootPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page that a transaction reads is guarded, and each guard is given back when the transaction
 * goes to another page or is closed. A guard that stays keeps its page in memory until the process
 * ends.
 */
final class RecordPageGuardOwnershipTest {

  /** Fills four record pages; the node of value {@code n} has the key {@code n + 3}. */
  private static final int VALUES = 4_000;
  private static final long ON_FIRST_PAGE = 6;
  private static final long ON_SECOND_PAGE = 1_500;
  private static final long ON_THIRD_PAGE = 2_500;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.clearGlobalCaches();
    database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    session = database.beginResourceSession(JsonTestHelper.RESOURCE);
    final StringBuilder json = new StringBuilder("[{\"name\":0}");
    for (int value = 1; value < VALUES; value++) {
      json.append(',').append(value);
    }
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
      wtx.commit();
    }
    Databases.clearGlobalCaches();
  }

  @AfterEach
  void tearDown() {
    session.close();
    JsonTestHelper.closeEverything();
    Databases.clearGlobalCaches();
    JsonTestHelper.deleteEverything();
  }

  @Test
  @Verifies("MEM-104")
  @Verifies("MEM-108")
  @DisplayName("the path summary page that is read again is guarded, and free after the close")
  void aPathSummaryPageReadAgainIsGuardedUntilTheClose() {
    final KeyValueLeafPage page;
    try (StorageEngineReader reader = session.beginStorageEngineReader(1)) {
      for (int read = 0; read < 2; read++) {
        assertNotNull(reader.getRecord(0, IndexType.PATH_SUMMARY, 0));
      }
      page = ((NodeStorageEngineReader) reader).getCurrentPage();
      assertNotNull(page, "the page that was read last is held");
      assertEquals(1, page.getGuardCount());
    }
    assertEquals(0, page.getGuardCount());
  }

  @Test
  @Verifies("MEM-108")
  @DisplayName("a reader goes on to the next path summary page after its last one was evicted and loaded by another reader")
  void aPathSummaryPageLeftBehindMayBeEvictedAndLoadedAgain() {
    addMorePathsThanAPageHolds();
    final long onSecondPage = PageLayout.SLOT_COUNT + 1;
    try (StorageEngineReader reader = session.beginStorageEngineReader(); StorageEngineReader other =
        session.beginStorageEngineReader()) {
      assertNotNull(reader.getRecord(1, IndexType.PATH_SUMMARY, 0));
      final KeyValueLeafPage left = ((NodeStorageEngineReader) reader).getCurrentPage();
      assertNotNull(left, "the page that was read last is held");
      assertNotNull(reader.getRecord(ON_FIRST_PAGE, IndexType.DOCUMENT, 0));
      assertEquals(0, left.getGuardCount(), "the reader has gone on to another page");

      Databases.getGlobalBufferManager().getRecordPageCache().clear();
      assertTrue(left.isClosed(), "nobody held the page");
      assertNotNull(other.getRecord(1, IndexType.PATH_SUMMARY, 0), "another reader loads the page again");

      final DataRecord path = reader.getRecord(onSecondPage, IndexType.PATH_SUMMARY, 0);
      assertNotNull(path);
      assertEquals(onSecondPage, path.getNodeKey());
      assertEquals(1, reader.getRecord(1, IndexType.PATH_SUMMARY, 0).getNodeKey(), "and the first page again");
    }
    assertEquals(0, guards());
  }

  private void addMorePathsThanAPageHolds() {
    final StringBuilder json = new StringBuilder("{");
    for (int field = 0; field <= PageLayout.SLOT_COUNT; field++) {
      json.append(field == 0
          ? "\"f"
          : ",\"f").append(field).append("\":0");
    }
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      assertTrue(wtx.moveToFirstChild());
      wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(json.append('}').toString()));
      wtx.commit();
    }
  }

  @Test
  @Verifies("MEM-201")
  @DisplayName("the path summary page that a writer loads for itself is freed when the writer closes")
  void aPathSummaryPageLoadedByAWriterIsFreedWithIt() {
    final KeyValueLeafPage page;
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      final NodeStorageEngineReader reader = readerOf(wtx.getStorageEngineWriter());
      assertNotNull(reader.getRecord(0, IndexType.PATH_SUMMARY, 0));
      page = reader.getCurrentPage();
      assertNotNull(page, "the page that was read last is held");
      assertFalse(page.isClosed());
    }
    assertEquals(0, page.getGuardCount());
    assertTrue(page.isClosed(), "no cache owns the page, so nobody else would free it");
  }

  @Test
  @Verifies("MEM-104")
  @DisplayName("no reader gets the path summary page that a writer has loaded for itself")
  void aPathSummaryPageOfAWriterIsNoReadersPage() {
    addMorePathsThanAPageHolds();
    Databases.clearGlobalCaches();
    try (JsonNodeTrx wtx = session.beginNodeTrx(); StorageEngineReader reader = session.beginStorageEngineReader()) {
      final NodeStorageEngineReader writers = readerOf(wtx.getStorageEngineWriter());
      assertNotNull(writers.getRecord(1, IndexType.PATH_SUMMARY, 0));
      final KeyValueLeafPage ofWriter = writers.getCurrentPage();
      assertNotNull(reader.getRecord(1, IndexType.PATH_SUMMARY, 0));
      assertNotSame(ofWriter, ((NodeStorageEngineReader) reader).getCurrentPage());
    }
    assertEquals(0, guards());
  }

  @Test
  @Verifies("MEM-104")
  @DisplayName("a writer that reads the path summary leaves the pages of the readers to the cache")
  void aWriterLeavesThePathSummaryPagesOfReadersAlone() {
    addMorePathsThanAPageHolds();
    Databases.clearGlobalCaches();
    try (JsonNodeTrx wtx = session.beginNodeTrx(); StorageEngineReader reader = session.beginStorageEngineReader()) {
      final long[] keys = {1, PageLayout.SLOT_COUNT + 1};
      final KeyValueLeafPage[] ofReaders = new KeyValueLeafPage[keys.length];
      for (int i = 0; i < keys.length; i++) {
        assertNotNull(reader.getRecord(keys[i], IndexType.PATH_SUMMARY, 0));
        ofReaders[i] = ((NodeStorageEngineReader) reader).getCurrentPage();
      }
      assertNotNull(reader.getRecord(ON_FIRST_PAGE, IndexType.DOCUMENT, 0));

      // There and back: wherever the writer stood before, it comes to each of the two pages from the other one.
      final NodeStorageEngineReader writers = readerOf(wtx.getStorageEngineWriter());
      for (int step = 0; step < 4; step++) {
        assertNotNull(writers.getRecord(keys[step % 2], IndexType.PATH_SUMMARY, 0));
        assertNotSame(ofReaders[step % 2], writers.getCurrentPage());
        assertEquals(1, writers.getCurrentPage().getGuardCount(), "what the writer reads is held");
        assertEquals(0, ofReaders[step % 2].getGuardCount(), "the reader has gone on to another page");
      }
      for (int i = 0; i < keys.length; i++) {
        assertFalse(ofReaders[i].isClosed(), "the page is the cache's");
        assertNotNull(reader.getRecord(keys[i], IndexType.PATH_SUMMARY, 0));
        assertSame(ofReaders[i], ((NodeStorageEngineReader) reader).getCurrentPage());
      }
    }
    assertEquals(0, guards());
  }

  @Test
  @Verifies("MEM-104")
  @DisplayName("a path is there for a reader that loads its page while a writer loads the same page for itself")
  void aPathIsThereWhileAWriterLoadsItsPage() throws InterruptedException {
    addMorePathsThanAPageHolds();
    final AtomicBoolean ended = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      final Thread other = Thread.ofPlatform().start(() -> {
        try {
          for (int load = 0; load < 3_000; load++) {
            Databases.getGlobalBufferManager().getRecordPageCache().clear();
            try (StorageEngineReader reader = session.beginStorageEngineReader()) {
              assertNotNull(reader.getRecord(1, IndexType.PATH_SUMMARY, 0), "load " + load);
            }
          }
        } catch (final Throwable e) {
          failure.set(e);
        } finally {
          ended.set(true);
        }
      });
      final NodeStorageEngineReader writers = readerOf(wtx.getStorageEngineWriter());
      try {
        while (!ended.get()) {
          assertNotNull(writers.getRecord(1, IndexType.PATH_SUMMARY, 0));
          assertNotNull(writers.getRecord(PageLayout.SLOT_COUNT + 1, IndexType.PATH_SUMMARY, 0));
        }
      } finally {
        other.join();
      }
    }
    assertNull(failure.get(), () -> "the reader failed: " + failure.get());
    assertEquals(0, guards());
  }

  @Test
  @Verifies("MEM-104")
  @Verifies("MEM-108")
  @DisplayName("a guard that was set aside for other reads is held again afterwards")
  void aPreservedGuardIsHeldAgain() {
    final KeyValueLeafPage page;
    try (StorageEngineReader reader = session.beginStorageEngineReader(1)) {
      page = readFirstPage(reader);
      try (RecordPageGuard preserved = reader.preserveRecordPageGuard()) {
        assertNotNull(preserved);
        reader.getRecord(ON_THIRD_PAGE, IndexType.DOCUMENT, 0);
        assertEquals(1, page.getGuardCount());
      }
      assertEquals(page, ((NodeStorageEngineReader) reader).getCurrentPage());
      assertEquals(1, page.getGuardCount());
      assertEquals(1, guards(), "the other page is given back");
    }
    assertEquals(0, guards());
  }

  @Test
  @Verifies("JAPI-103")
  @DisplayName("a guard that was set aside is given back when the reader is closed in between")
  void aPreservedGuardIsGivenBackAfterAClose() {
    final StorageEngineReader reader = session.beginStorageEngineReader(1);
    final KeyValueLeafPage page = readFirstPage(reader);
    try (RecordPageGuard preserved = reader.preserveRecordPageGuard()) {
      assertNotNull(preserved);
      reader.close();
    }
    assertEquals(0, page.getGuardCount());
  }

  @Test
  @Verifies("MEM-108")
  @DisplayName("a cursor on a record that is an object of its page gives the page back when it leaves")
  void aCursorOnARecordObjectGivesItsPageBack() {
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = rtx.getStorageEngineReader();
      final DataRecord record = reader.getRecord(ON_FIRST_PAGE, IndexType.DOCUMENT, 0);
      ((NodeStorageEngineReader) reader).getCurrentPage().setRecord(record);
      assertTrue(rtx.moveTo(ON_THIRD_PAGE));
      assertTrue(rtx.moveTo(ON_FIRST_PAGE));
      assertEquals(3, rtx.getNumberValue());
      assertTrue(rtx.moveTo(ON_THIRD_PAGE));
      assertEquals(0, guards(0), "nobody reads the first page any more");
    }
    assertEquals(0, guards());
  }

  @Test
  @Verifies("MEM-108")
  @DisplayName("a writer that goes from a page it reads to a page it has changed gives the first back")
  void aWriterThatGoesToAChangedPageGivesTheOtherBack() {
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      assertTrue(wtx.moveTo(ON_THIRD_PAGE));
      wtx.setNumberValue(7);
      assertTrue(wtx.moveTo(ON_FIRST_PAGE));
      assertTrue(guards(0) > 0, "precondition: the writer reads the first page from the cache");
      assertTrue(wtx.moveTo(ON_THIRD_PAGE));
      assertTrue(wtx.moveTo(ON_SECOND_PAGE), "the storage reader holds the page it read last");
      assertEquals(0, guards(0), "nobody reads the first page any more");
      wtx.rollback();
    }
    assertEquals(0, guards());
  }

  @Test
  @Verifies("MEM-201")
  @DisplayName("a changed page that is guarded when its writer closes is freed at the last release")
  void aChangedPageGuardedAtTheCloseIsFreedAtTheLastRelease() {
    final KeyValueLeafPage page;
    try (StorageEngineWriter writer = session.beginStorageEngineWriter()) {
      assertNotNull(writer.prepareRecordForModification(ON_FIRST_PAGE, IndexType.DOCUMENT, 0));
      page = changedFirstPage(writer);
      assertTrue(page.tryAcquireGuard());
    }
    assertFalse(page.isClosed(), "a guarded page is not freed");
    page.releaseGuard();
    assertTrue(page.isClosed());
  }

  private static KeyValueLeafPage changedFirstPage(final StorageEngineWriter writer) {
    final NodeStorageEngineReader reader = readerOf(writer);
    final RevisionRootPage root = writer.getActualRevisionRootPage();
    return (KeyValueLeafPage) writer.getLogRecord(reader.getReferenceToLeafOfSubtree(
        reader.getPageReference(root, IndexType.DOCUMENT, 0), 0, 0, IndexType.DOCUMENT, root)).getModified();
  }

  private static NodeStorageEngineReader readerOf(final StorageEngineWriter writer) {
    return (NodeStorageEngineReader) ((NodeStorageEngineWriter) writer).delegate();
  }

  private static KeyValueLeafPage readFirstPage(final StorageEngineReader reader) {
    assertNotNull(reader.getRecord(ON_FIRST_PAGE, IndexType.DOCUMENT, 0));
    final KeyValueLeafPage page = ((NodeStorageEngineReader) reader).getCurrentPage();
    assertNotNull(page, "the page that was read last is held");
    assertEquals(1, page.getGuardCount());
    return page;
  }

  private static int guards() {
    return guards(-1);
  }

  /** The guards on the cached record pages, or on those with one page key. */
  private static int guards(final long pageKey) {
    int guards = 0;
    for (final KeyValueLeafPage page : Databases.getGlobalBufferManager().getRecordPageCache().asMap().values()) {
      if (pageKey < 0 || page.getPageKey() == pageKey) {
        guards += page.getGuardCount();
      }
    }
    return guards;
  }
}
