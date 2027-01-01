package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * {@link StorageEngineWriter#getChangedDocumentPage}: only what this transaction changed and still
 * holds.
 */
final class ChangedDocumentPageTest {

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("changed-page");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("resource").build());
    session = database.beginResourceSession("resource");
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private static String document() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 3_000; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"a\":").append(i).append('}');
    }
    return json.append(']').toString();
  }

  private static final class Forwarding extends AbstractForwardingStorageEngineWriter {
    private final StorageEngineWriter writer;

    private Forwarding(final StorageEngineWriter writer) {
      this.writer = writer;
    }

    @Override
    protected StorageEngineWriter delegate() {
      return writer;
    }
  }

  @Test
  void onlyAChangedPageIsGiven() {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document()));
      wtx.commit();
      final StorageEngineWriter writer = wtx.getStorageEngineWriter();
      assertNull(writer.getChangedDocumentPage(1), "stored and not changed");

      wtx.moveTo(1_500);
      while (!wtx.isObject()) {
        wtx.moveToParent();
      }
      final long object = wtx.getNodeKey();
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(1));
      final long page = object >> Constants.NDP_NODE_COUNT_EXPONENT;
      final PageContainer changed = writer.getChangedDocumentPage(page);
      assertNotNull(changed);
      assertEquals(page, ((KeyValueLeafPage) changed.getModified()).getPageKey());
      assertEquals(page, ((KeyValueLeafPage) changed.getComplete()).getPageKey());
      assertSame(changed, new Forwarding(writer).getChangedDocumentPage(page));
      assertNull(writer.getChangedDocumentPage(page + 1), "the next page was not changed");
      wtx.rollback();
      assertNull(wtx.getStorageEngineWriter().getChangedDocumentPage(page), "nothing is changed after a rollback");
    }
  }

  /** A flush in the background writes pages out and closes them while the transaction goes on. */
  @Test
  void aPageThatWasFlushedIsNotGivenClosed() {
    try (final JsonNodeTrx wtx = session.beginNodeTrx(1_024, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document()), JsonNodeTrx.Commit.NO);
      final StorageEngineWriter writer = wtx.getStorageEngineWriter();
      final long last = wtx.getMaxNodeKey() >> Constants.NDP_NODE_COUNT_EXPONENT;
      for (long page = 0; page <= last; page++) {
        final PageContainer changed = writer.getChangedDocumentPage(page);
        if (changed != null) {
          assertFalse(((KeyValueLeafPage) changed.getModified()).isClosed());
          assertEquals(page, ((KeyValueLeafPage) changed.getModified()).getPageKey());
        }
      }
      assertNotNull(writer.getChangedDocumentPage(last), "the page that is being filled");
      wtx.rollback();
    }
  }
}
