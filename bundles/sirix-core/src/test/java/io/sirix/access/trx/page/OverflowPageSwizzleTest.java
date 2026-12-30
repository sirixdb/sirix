package io.sirix.access.trx.page;

import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.GlobalValueDictionaryWriter;
import io.sirix.node.ValueDictionaryValueBlockNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Document overflow pages stay on their references within the shared budget. The dictionary has its
 * own weighed record cache and reads index pages unpinned.
 */
@Verifies("MEM-204")
@Isolated
final class OverflowPageSwizzleTest {

  private static final String RESOURCE_NAME = "overflowSwizzleResource";
  private static final Path DATABASE_PATH = JsonTestHelper.PATHS.PATH1.getFile();

  /** Enough dictionary entries for several 64 KiB value blocks, every one an overlong NAME record. */
  private static final int ENTRIES = 3_000;

  /** A string value far past the inline record limit, so the DOCUMENT record is overlong too. */
  private static final int BIG_VALUE_CHARS = 8_000;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.createJsonDatabase(new DatabaseConfiguration(DATABASE_PATH));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(DATABASE_PATH)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE_NAME).build());
    }
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  private static String valueOf(final int id) {
    return "value-" + id + "-" + "x".repeat(20 + id % 37);
  }

  /** One document with an over-long string plus a global dictionary of {@link #ENTRIES} values. */
  private static long build(final JsonResourceSession session) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("{\"big\":\"" + "b".repeat(BIG_VALUE_CHARS) + "\",\"k\":\"v\"}"),
          JsonNodeTrx.Commit.NO);
      final GlobalValueDictionaryWriter dictionary = new GlobalValueDictionaryWriter();
      for (int i = 1; i <= ENTRIES; i++) {
        final byte[] utf8 = valueOf(i).getBytes(StandardCharsets.UTF_8);
        dictionary.intern(utf8, 0, utf8.length);
      }
      final var writer = wtx.getStorageEngineWriter();
      final NamePage namePage = writer.getNamePage(writer.getActualRevisionRootPage());
      final long headerKey = dictionary.flush(namePage, DatabaseType.JSON, writer, writer.getLog());
      wtx.commit();
      return headerKey;
    }
  }

  @Test
  @DisplayName("dictionary reads are unpinned and document overflow reads reuse their payload")
  void documentOverflowPagesReuseTheirPayload() {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE_NAME)) {
      final long headerKey = build(session);
      try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        final var reader = rtx.getStorageEngineReader();

        // Every dictionary value, so every value block (an overlong NAME record) is read from storage
        // at least once — through the bounded record cache, never pinned on the page's reference.
        final long unpinnedBefore = NodeStorageEngineReader.overflowPagesReadUnpinned();
        long totalBytes = 0;
        for (int id = 1; id <= ENTRIES; id++) {
          final String value = GlobalValueDictionary.value(headerKey, id, reader);
          assertEquals(valueOf(id), value, "dictionary value of id " + id);
          totalBytes += value.length();
        }
        assertTrue(totalBytes > ValueDictionaryValueBlockNode.MAX_BLOCK_BYTES,
            "the fixture must span more than one value block: " + totalBytes + " B");
        final long unpinnedByDictionary = NodeStorageEngineReader.overflowPagesReadUnpinned() - unpinnedBefore;
        assertTrue(unpinnedByDictionary >= 1,
            "dictionary blocks are overlong NAME records and must have been read unpinned: " + unpinnedByDictionary);
        // Document reads can retain the carrier within the byte budget.
        final long unpinnedBeforeDocument = NodeStorageEngineReader.overflowPagesReadUnpinned();
        rtx.moveToDocumentRoot();
        assertTrue(rtx.moveToFirstChild(), "object");
        assertTrue(rtx.moveToFirstChild(), "object key");
        // A fused key+string record answers getValue on the key itself; an unfused one has the string
        // as its child. Either way the record carrying the value is the overlong one.
        rtx.moveToFirstChild();
        assertEquals(BIG_VALUE_CHARS, rtx.getValue().length(), "the over-long value round-trips");
        assertEquals(unpinnedBeforeDocument, NodeStorageEngineReader.overflowPagesReadUnpinned());
        final long nodeKey = rtx.getNodeKey();
        final var pageKey = new IndexLogKey(IndexType.DOCUMENT, reader.pageKey(nodeKey, IndexType.DOCUMENT), -1,
            rtx.getRevisionNumber());
        final var page = (KeyValueLeafPage) ((NodeStorageEngineReader) reader).getRecordPage(pageKey, true).page();
        final var reference = page.getPageReference(nodeKey);
        assertNotNull(reference, "the fixture uses an overflow reference");
        assertTrue(reference.getKey() >= 0, "the overflow record is stored");
        final OverflowPage payload = assertInstanceOf(OverflowPage.class, reference.getPage());
        rtx.moveToDocumentRoot();
        assertTrue(rtx.moveTo(nodeKey));
        assertEquals(BIG_VALUE_CHARS, rtx.getValue().length());
        assertSame(payload, reference.getPage());
        final var manager = reader.getBufferManager();
        assertTrue(page.tryAcquireGuard());
        try {
          manager.getRecordPageCache().clear();
          manager.getRecordPageFragmentCache().clear();
          assertFalse(page.isClosed());
          assertNull(reference.getPage(), "eviction releases the retained carrier even with a guard");
          assertEquals(BIG_VALUE_CHARS, rtx.getValue().length());
        } finally {
          page.releaseGuard();
        }
      }
    }
  }

  @Test
  void closingLastResourceSessionDetachesStoredPayload() {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH)) {
      final String value = "x".repeat(BIG_VALUE_CHARS);
      final long nodeKey;
      final PageReference reference;
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE_NAME)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          nodeKey = writer.insertStringValueAsFirstChild(value).getNodeKey();
          writer.commit();
        }
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertTrue(reader.moveTo(nodeKey));
          assertEquals(value, reader.getValue());
          final var storage = reader.getStorageEngineReader();
          final var key = new IndexLogKey(IndexType.DOCUMENT, storage.pageKey(nodeKey, IndexType.DOCUMENT), -1,
              reader.getRevisionNumber());
          final var page = (KeyValueLeafPage) ((NodeStorageEngineReader) storage).getRecordPage(key, true).page();
          reference = page.getPageReference(nodeKey);
          assertNotNull(reference);
          assertInstanceOf(OverflowPage.class, reference.getPage());
        }
      }
      assertNull(reference.getPage());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE_NAME);
          final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.moveTo(nodeKey));
        assertEquals(value, reader.getValue());
      }
    }
  }

}
