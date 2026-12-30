/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-204 for pages of rows: a stored value on a page of its own is kept within the budget while the page of rows that refers to it is,
 * goes with that page, and is there again for who reads it later, in every revision.
 */
@Isolated
@Verifies("MEM-204")
final class LargeValuesOfRowPagesTest {

  private static final String RESOURCE = "r";
  private static final int RECORDS = 200;
  private static final int CHANGED = 50;

  @TempDir
  private Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLargeValueGoesWithItsPageOfRowsAndComesBack(final VersioningType versioning) {
    final Path file = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      final List<List<String>> revisions = new ArrayList<>();
      final long rowPages;
      try (final ForcedForms _ = ForcedForms.rows(); final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        revisions.add(load(session));
        revisions.add(change(session, revisions.getFirst()));
        rowPages = ForcedForms.rowPages();
      }
      assertTrue(rowPages > 0, "fixture: pages of rows were written");
      Databases.clearGlobalCaches();
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        for (int revision = 1; revision <= revisions.size(); revision++) {
          checkRevision(session, revision, revisions.get(revision - 1));
        }
      }
    }
  }

  private static String large(final int record, final int version) {
    return ("large " + record + " of " + version + ", ").repeat(2_000);
  }

  private static List<String> load(final JsonResourceSession session) {
    final List<String> texts = new ArrayList<>(RECORDS);
    final StringBuilder document = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      texts.add(record % CHANGED == 10
          ? large(record, 1)
          : "text " + record);
      document.append(record == 0
          ? ""
          : ",").append("{\"id\":").append(record).append(",\"text\":\"").append(texts.get(record)).append("\"}");
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
    }
    return texts;
  }

  /** A number beside the large values changes, and one of the large values. The others are only carried over. */
  private static List<String> change(final JsonResourceSession session, final List<String> before) {
    final List<String> texts = new ArrayList<>(before);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      int record = 0;
      for (long key = 1; record <= CHANGED + 10; key++) {
        assertTrue(writer.moveTo(key), "node " + key);
        if (record == CHANGED && writer.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
          writer.setNumberValue(-1);
        }
        if (writer.getKind() == NodeKind.OBJECT_NAMED_STRING) {
          if (record == CHANGED + 10) {
            texts.set(record, large(record, 2));
            writer.setStringValue(texts.get(record));
          }
          record++;
        }
      }
      writer.commit();
    }
    return texts;
  }

  private static void checkRevision(final JsonResourceSession session, final int revision, final List<String> texts) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final NodeStorageEngineReader engine = (NodeStorageEngineReader) reader.getStorageEngineReader();
      final BufferManager buffers = engine.getBufferManager();
      int record = 0;
      int large = 0;
      for (long key = 1; key <= reader.getMaxNodeKey(); key++) {
        assertTrue(reader.moveTo(key), "node " + key);
        if (reader.getKind() != NodeKind.OBJECT_NAMED_STRING) {
          continue;
        }
        final String text = texts.get(record++);
        assertEquals(text, reader.getValue(), "text of node " + key + " in revision " + revision);
        final KeyValueLeafPage page = (KeyValueLeafPage) engine.getRecordPage(
            new IndexLogKey(IndexType.DOCUMENT, engine.pageKey(key, IndexType.DOCUMENT), -1, revision), true).page();
        assertTrue(page.holdsRows(), "fixture: the page of node " + key + " has rows");
        final PageReference reference = page.getPageReference(key);
        if (reference == null) {
          assertTrue(text.length() < 100, "only a small text is within the page");
          continue;
        }
        large++;
        final OverflowPage kept = assertInstanceOf(OverflowPage.class, reference.getPage(), "the value is kept");
        assertTrue(reader.moveToDocumentRoot());
        assertTrue(reader.moveTo(key));
        assertEquals(text, reader.getValue());
        assertSame(kept, reference.getPage(), "the second read does not load the value again");

        assertTrue(page.tryAcquireGuard());
        try {
          buffers.getRecordPageCache().clear();
          buffers.getRecordPageFragmentCache().clear();
          assertFalse(page.isClosed(), "a guard keeps the page");
          assertNull(reference.getPage(), "the value goes with the page that the cache gives up");
          assertEquals(text, reader.getValue(), "and can be read again");
        } finally {
          page.releaseGuard();
        }
        assertTrue(reader.moveTo(key));
        assertEquals(text, reader.getValue());
        assertNotNull(kept.getDataBytes(), "who has the value already may go on with it");
      }
      assertEquals(texts.size(), record);
      assertEquals(texts.size() / CHANGED, large, "large values on a page of their own");
    }
  }
}
