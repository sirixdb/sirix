package io.sirix.access.trx.page;

import com.google.gson.stream.JsonReader;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.PageContainer;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.StoredPageCensus;
import io.sirix.page.StoredPageCensus.StoredPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314: what an import with asynchronous flushes leaves in the data file. The pages are counted
 * in the closed file, so the counts hold whatever the writer thinks it wrote.
 */
@Verifies("TXN-314")
final class FlushWrittenPagesTest {

  private static final String RESOURCE = "flushed";

  /** Changes to a flush; small, so that a short import makes many flushes. */
  private static final int CHANGES_PER_FLUSH = 1_024;

  private static final int FIELDS = 100;

  /**
   * Enough rows for 80 flushes that each meet every path: 100 paths fill a page heap in half of them.
   */
  private static final int ROWS = 800;

  /**
   * The first pages of the document, of the names, of the path summary and of the record revisions
   * are written by the first flush and change later; no other page comes back.
   */
  private static final int FIRST_PAGES = 4;

  @TempDir
  Path directory;

  @AfterEach
  void tearDown() {
    NodeStorageEngineWriter.asyncFlushFaultHook = null;
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aJsonImportStoresEveryPageAtMostTwice(final VersioningType versioning) throws IOException {
    assertStoredAtMostTwice(importJson(versioning, ROWS, 0));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void anXmlImportStoresEveryPageAtMostTwice(final VersioningType versioning) throws IOException {
    assertStoredAtMostTwice(importXml(versioning, ROWS));
  }

  @Test
  void pagesWithoutAReaderDoNotGrowWithTheImport() throws IOException {
    final StoredPageCensus shorter = importJson(VersioningType.SLIDING_SNAPSHOT, ROWS / 2, 0);
    final StoredPageCensus longer = importJson(VersioningType.SLIDING_SNAPSHOT, ROWS * 2, 0);

    assertTrue(dead(shorter) <= FIRST_PAGES, () -> "a short import left " + dead(shorter));
    assertTrue(dead(longer) <= FIRST_PAGES, () -> "a long import left " + dead(longer));
  }

  @Test
  void anOverflowPageIsWrittenOnce() throws IOException {
    // The page of the first record changes at every flush: it holds the root of the document.
    final int largeValues = 7;
    final StoredPageCensus census = importJson(VersioningType.SLIDING_SNAPSHOT, ROWS, largeValues);

    assertEquals(largeValues, census.pages().stream().filter(page -> page.kind == PageKind.OVERFLOWPAGE).count());
  }

  /** A cursor reads the held page before the transaction changes it, as every update does. */
  @Test
  void aHeldPageThatIsReadFirstAndThenChangedIsHeldAgain() {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      // Without the list of the revisions of each node only the page of the document changes.
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(false).build());
      try (final var session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final long text = wtx.insertArrayAsFirstChild().insertStringValueAsFirstChild("a").getNodeKey();
        final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) wtx.getStorageEngineWriter();
        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();

        for (int flush = 0; flush < 3; flush++) {
          final PageContainer held = documentPage(writer);
          assertEquals(1, writer.getLog().heldEntryCount());
          final int entries = writer.getLog().liveEntryCount();
          assertTrue(wtx.moveTo(text));
          assertEquals(flush == 0
              ? "a"
              : "b" + (flush - 1), wtx.getValue());
          assertEquals(1, writer.getLog().heldEntryCount(), "a read is no change");

          wtx.setStringValue("b" + flush);

          assertEquals(0, writer.getLog().heldEntryCount());
          assertEquals(entries + 1, writer.getLog().liveEntryCount(), "the changed page counts for the next flush");
          writer.asyncFlush();
          writer.awaitPendingAsyncFlush();
          assertSame(held, documentPage(writer), "the page goes on changing and is not written");
        }
        wtx.commit();
      }
    }
  }

  /**
   * The next inserts change the last two pages of the document and the last page of the revisions.
   * They also change the array on the first page: the second flush writes that page, and from the
   * third on it is one that was written before and has changed again.
   */
  @Test
  void aFlushHoldsThePagesTheInsertsGoOnWith() {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(configuration(VersioningType.SLIDING_SNAPSHOT));
      try (final var session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) wtx.getStorageEngineWriter();
        wtx.insertArrayAsFirstChild();
        wtx.insertStringValueAsFirstChild("a");
        long inserted = 0;
        for (final int pages : new int[] {1, 3, 2}) {
          for (int i = 0; i < pages * Constants.NDP_NODE_COUNT; i++) {
            inserted = wtx.insertStringValueAsRightSibling("a").getNodeKey();
          }
          writer.asyncFlush();
          writer.awaitPendingAsyncFlush();

          final long last = inserted / Constants.NDP_NODE_COUNT;
          assertEquals(last == 6
              ? List.of(0L, last - 1, last)
              : List.of(last - 1, last), pages(writer, IndexType.DOCUMENT), "document, last page " + last);
          assertEquals(List.of(last), pages(writer, IndexType.RECORD_TO_REVISIONS), "revisions, last page " + last);
        }
        wtx.commit();
      }
    }
  }

  /** A page in the middle rests, is written, and comes back: from then on it is held. */
  @Test
  void aPageThatIsReadBackAndChangedIsHeld() {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(false).build());
      try (final var session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) wtx.getStorageEngineWriter();
        wtx.insertArrayAsFirstChild();
        final long text = wtx.insertStringValueAsFirstChild("a").getNodeKey();
        for (int i = 0; i < 4 * Constants.NDP_NODE_COUNT; i++) {
          wtx.insertStringValueAsRightSibling("a");
        }
        // Two flushes without a change: the first page is in the file and no longer in the log.
        for (int flush = 0; flush < 2; flush++) {
          writer.asyncFlush();
          writer.awaitPendingAsyncFlush();
        }
        assertEquals(List.of(), pages(writer, IndexType.DOCUMENT));

        assertTrue(wtx.moveTo(text));
        wtx.setStringValue("b");
        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();
        assertEquals(List.of(0L), pages(writer, IndexType.DOCUMENT), "written before and changed again");

        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();
        assertEquals(List.of(), pages(writer, IndexType.DOCUMENT), "it rested and was written");
        assertTrue(wtx.moveTo(text));
        assertEquals("b", wtx.getValue());
        wtx.commit();
      }
    }
  }

  /**
   * Records out of line do not keep their page in the log up to the commit. The flush that takes the
   * page writes their overflow pages, and the page follows with the next one at the latest.
   */
  @Test
  void aPageWithRecordsOutOfLineIsWritten() {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    final String large = "0123456789".repeat(300);
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(false).build());
      try (final var session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) wtx.getStorageEngineWriter();
        wtx.insertArrayAsFirstChild();
        final long text = wtx.insertStringValueAsFirstChild(large + 0).getNodeKey();
        for (int i = 1; i <= 4 * Constants.NDP_NODE_COUNT; i++) {
          wtx.insertStringValueAsRightSibling(i % 100 == 0
              ? large + i
              : "a");
        }
        // Page 3 is at the end: held, put back while its overflow pages are written, held, written.
        for (int flush = 0; flush < 4; flush++) {
          writer.asyncFlush();
          writer.awaitPendingAsyncFlush();
        }
        assertEquals(List.of(), pages(writer, IndexType.DOCUMENT));

        assertTrue(wtx.moveTo(text));
        assertEquals(large + 0, wtx.getValue());
        wtx.commit();
      }
    }
  }

  private static List<Long> pages(final NodeStorageEngineWriter writer, final IndexType index) {
    return writer.getLog()
                 .getList()
                 .stream()
                 .filter(container -> container != null && container.getModified() instanceof KeyValueLeafPage page
                     && page.getIndexType() == index)
                 .map(container -> ((KeyValueLeafPage) container.getModified()).getPageKey())
                 .sorted()
                 .toList();
  }

  private static PageContainer documentPage(final NodeStorageEngineWriter writer) {
    for (final PageContainer container : writer.getLog().getList()) {
      if (container != null && container.getModified() instanceof KeyValueLeafPage page
          && page.getIndexType() == IndexType.DOCUMENT) {
        return container;
      }
    }
    return null;
  }

  private static void assertStoredAtMostTwice(final StoredPageCensus census) {
    final Map<String, Integer> images = new TreeMap<>();
    int nameLeaves = 0;
    int deadNameLeaves = 0;
    for (final StoredPage page : census.pages()) {
      assertNotSame(PageKind.OVERFLOWPAGE, page.kind, () -> "a short record on an overflow page at " + page.offset);
      if (page.kind != PageKind.KEYVALUELEAFPAGE || page.commit == 0) {
        continue;
      }
      if (page.index == IndexType.NAME) {
        // Name pages do not say which kind of name they belong to: they share the key.
        nameLeaves++;
        deadNameLeaves += page.isLive()
            ? 0
            : 1;
      } else {
        images.merge(page.index + " " + page.pageKey, 1, Integer::sum);
      }
    }
    assertTrue(deadNameLeaves <= nameLeaves - deadNameLeaves, deadNameLeaves + " of " + nameLeaves + " name leaves");
    long again = 0;
    for (final Map.Entry<String, Integer> page : images.entrySet()) {
      assertTrue(page.getValue() <= 2, () -> "images of " + page.getKey() + ": " + page.getValue());
      again += page.getValue() - 1;
    }
    assertTrue(images.size() > 50 && again + deadNameLeaves <= FIRST_PAGES,
        again + " of " + images.size() + " pages came back");
  }

  private static long dead(final StoredPageCensus census) {
    return census.pages().stream().filter(page -> !page.isLive()).count();
  }

  private StoredPageCensus importJson(final VersioningType versioning, final int rows, final int largeValues)
      throws IOException {
    final Path database = directory.resolve("json-" + rows + "-" + largeValues);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(configuration(versioning));
      try (final var session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(CHANGES_PER_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
          final JsonReader reader = JsonShredder.createStringReader(json(rows, largeValues))) {
        final int flushes = countFlushes(() -> wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO));
        assertTrue(flushes >= rows / 20, flushes + " flushes");
        wtx.commit();
      }
    }
    return StoredPageCensus.of(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE));
  }

  private StoredPageCensus importXml(final VersioningType versioning, final int rows) throws IOException {
    final Path database = directory.resolve("xml-" + rows);
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openXmlDatabase(database)) {
      db.createResource(configuration(versioning));
      try (final var session = db.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = session.beginNodeTrx(CHANGES_PER_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final int flushes = countFlushes(
            () -> wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml(rows)), XmlNodeTrx.Commit.No));
        assertTrue(flushes >= rows / 20, flushes + " flushes");
        wtx.commit();
      }
    }
    return StoredPageCensus.of(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE));
  }

  private static int countFlushes(final Runnable load) {
    final int[] flushes = new int[1];
    NodeStorageEngineWriter.asyncFlushFaultHook = (writer, site) -> {
      if ("prepare".equals(site)) {
        flushes[0]++;
      }
    };
    load.run();
    NodeStorageEngineWriter.asyncFlushFaultHook = null;
    return flushes[0];
  }

  private static ResourceConfiguration configuration(final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).versioningApproach(versioning).build();
  }

  private static String json(final int rows, final int largeValues) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < largeValues; i++) {
      json.append('"').append((char) ('a' + i)).append("0123456789".repeat(300)).append("\",");
    }
    for (int row = 0; row < rows; row++) {
      json.append(row == 0
          ? "{"
          : ",{");
      for (int field = 0; field < FIELDS; field++) {
        json.append(field == 0
            ? ""
            : ",").append("\"field").append(field).append("\":").append(row * 31 + field);
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private static String xml(final int rows) {
    final StringBuilder xml = new StringBuilder("<rows>");
    for (int row = 0; row < rows; row++) {
      xml.append("<row>");
      for (int field = 0; field < FIELDS; field++) {
        xml.append("<f").append(field).append('>').append(row * 31 + field).append("</f").append(field).append('>');
      }
      xml.append("</row>");
    }
    return xml.append("</rows>").toString();
  }
}
