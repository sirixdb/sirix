package io.sirix.access.trx.page;

import io.sirix.access.DatabaseType;
import io.sirix.access.trx.node.CursorStore;
import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.PageGuard;
import io.sirix.index.IndexType;
import io.sirix.node.json.StringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114, the page half of a move: the page a lookup returns carries exactly one guard, which is
 * the caller's; a lookup that finds nothing takes none; and the page of the record this reader
 * handed out last is given up only for a page that was found.
 */
final class DocumentPageLookupTest {

  private static final long ON_A = CursorStore.PAGE_SPAN + 7;
  private static final long ON_B = 2 * CursorStore.PAGE_SPAN + 7;

  @TempDir
  Path directory;

  private static KeyValueLeafPage recordPage(final NodeStorageEngineReader reader, final long nodeKey) {
    return (KeyValueLeafPage) reader.getRecordPage(
        new IndexLogKey(IndexType.DOCUMENT, nodeKey / CursorStore.PAGE_SPAN, -1, reader.getRevisionNumber())).page();
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theCallerGetsOneGuardAndTheReaderKeepsNone(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage a = recordPage(reader, ON_A);
      assertEquals(1, a.getGuardCount(), "the reader holds the page it handed out");

      final KeyValueLeafPage b = reader.acquireDocumentPage(ON_B);
      assertNotNull(b);
      assertEquals(ON_B / CursorStore.PAGE_SPAN, b.getPageKey());
      assertEquals(1, b.getGuardCount(), "one guard, for the caller");
      assertEquals(0, a.getGuardCount(), "the reader gave its own page up");
      assertNull(reader.getCurrentPage(), "the reader holds nothing");

      assertSame(b, reader.acquireDocumentPage(ON_B + 1), "the page found last is found again");
      assertEquals(2, b.getGuardCount(), "every lookup takes a guard of its own");
      assertTrue(PageGuard.release(b));
      assertTrue(PageGuard.release(b));
      assertEquals(0, b.getGuardCount());

      b.close();
      final KeyValueLeafPage again = reader.acquireDocumentPage(ON_B);
      assertNotNull(again, "a page found last that is closed since is looked up again");
      assertNotSame(b, again);
      assertFalse(again.isClosed());
      assertEquals(1, again.getGuardCount());
      assertTrue(PageGuard.release(again));
    }
  }

  /** A page somebody holds stays the page of its records, also when the cache has let go of it. */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aHeldPageIsFoundAgainAfterItLeftTheCache(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage b = reader.acquireDocumentPage(ON_B);
      assertNotNull(b);
      store.evictEverything();
      assertSame(b, reader.acquireDocumentPage(ON_B + 1), "the page is alive and need not be loaded again");
      assertEquals(2, b.getGuardCount());
      assertTrue(PageGuard.release(b));
      assertFalse(b.isClosed(), "one holder is left");
      assertTrue(PageGuard.release(b));
      assertTrue(b.isClosed(), "nobody holds the page the cache let go of");
    }
  }

  /** The reader holds the page of the record it hands out, whoever looked the page up before. */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRecordReadAfterALookupHoldsItsPage(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage b = reader.acquireDocumentPage(ON_B);
      assertNotNull(b);
      assertTrue(PageGuard.release(b));
      assertSame(b, recordPage(reader, ON_B));
      assertEquals(1, b.getGuardCount(), "the reader holds the page of the record it handed out");
      assertSame(b, reader.getCurrentPage());

      b.retire();
      assertSame(b, recordPage(reader, ON_B + 1), "the next record of a held page is read from it");
      assertFalse(b.isClosed(), "a record handed out before stays readable");
      assertEquals(1, b.getGuardCount());
      recordPage(reader, ON_A);
      assertTrue(b.isClosed(), "the reader held it last");
    }
  }

  /**
   * What the reader read last from an index is found again while it is alive, whichever index it is;
   * a transaction that has replaced such a page says so, and then the page is looked up anew.
   */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void eachIndexRemembersThePageItWasReadFromLast(final VersioningType versioning) throws Exception {
    final StringBuilder document = new StringBuilder("<r>");
    for (int i = 0; i < 2 * CursorStore.PAGE_SPAN; i++) {
      document.append("<e").append(i % 7).append(" a='").append(i).append("'/>");
    }
    try (CursorStore store = CursorStore.createXml(directory, versioning, StringCompressionType.NONE,
        document.append("</r>").toString())) {
      try (NodeCursor writer = store.writer()) {
        final StorageEngineWriter engine = ((NodeTrx) writer).getStorageEngineWriter();
        engine.getNamePage(engine.getActualRevisionRootPage())
              .setFsstSymbolTable(new byte[] {1, 2, 3}, DatabaseType.XML, engine, engine.getLog());
        CursorStore.commit(writer);
      }
      eachIndexRemembersItsPage(store);
    }
  }

  private static void eachIndexRemembersItsPage(final CursorStore store) throws Exception {
    try (NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      for (final IndexLogKey key : new IndexLogKey[] {
          new IndexLogKey(IndexType.DOCUMENT, 1, -1, reader.getRevisionNumber()),
          new IndexLogKey(IndexType.NAME, 0, NamePage.ATTRIBUTES_REFERENCE_OFFSET, reader.getRevisionNumber()),
          new IndexLogKey(IndexType.NAME, 0, NamePage.ELEMENTS_REFERENCE_OFFSET, reader.getRevisionNumber())}) {
        final KeyValueLeafPage page = (KeyValueLeafPage) reader.getRecordPage(key).page();
        store.evictEverything();
        assertSame(page, reader.getRecordPage(key).page(), "the reader holds the page and finds it again: " + key);

        reader.invalidateMostRecentlyReadRecordPage(key.getIndexType(), key.getIndexNumber());
        final KeyValueLeafPage anew = (KeyValueLeafPage) reader.getRecordPage(key).page();
        assertNotSame(page, anew, "a page that was replaced is not served again: " + key);
        assertTrue(page.isClosed(), "nobody holds the replaced page: " + key);
      }

      // The fifth dictionary of an XML resource holds its symbol tables.
      final KeyValueLeafPage tables = (KeyValueLeafPage) reader.getRecordPage(
          new IndexLogKey(IndexType.NAME, 0, NamePage.XML_FSST_SYMBOL_TABLE_REFERENCE_OFFSET,
              reader.getRevisionNumber())).page();
      assertEquals(IndexType.NAME, tables.getIndexType());
      assertEquals(1, tables.getGuardCount());
    }
  }

  /**
   * Fragments are combined while the page is loaded, and combining reads their compressed strings: a
   * reader that has read nothing yet needs its symbol tables before that.
   */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theFirstLookupOfAReaderFindsAPageOfCompressedStrings(final VersioningType versioning) throws Exception {
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < 3 * CursorStore.PAGE_SPAN; i++) {
      document.append(i == 0
          ? "\""
          : ",\"").append(CursorStore.longTextOf(i)).append('"');
    }
    try (CursorStore store =
        CursorStore.createJson(directory, versioning, StringCompressionType.FSST, document.append(']').toString())) {
      for (int revision = 2; revision <= 3; revision++) {
        try (NodeCursor writer = store.writer()) {
          store.setText(writer, ON_B + revision, CursorStore.longTextOf(10_000 * revision));
          CursorStore.commit(writer);
        }
      }
      try (NodeCursor first = store.reader(1)) {
        assertTrue(store.pageOf(first, ON_B).getFsstSymbolTableId() > 0, "the strings of the page are compressed");
      }
      store.evictEverything();
      try (NodeStorageEngineReader reader = (NodeStorageEngineReader) store.engineReader()) {
        final KeyValueLeafPage page = reader.acquireDocumentPage(ON_B);
        assertNotNull(page);
        for (int revision = 2; revision <= 3; revision++) {
          final StringNode changed = (StringNode) reader.getRecord(ON_B + revision, IndexType.DOCUMENT, -1);
          assertEquals(CursorStore.longTextOf(10_000 * revision), changed.getValue());
        }
        assertTrue(PageGuard.release(page));
      }
    }
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLookupThatFindsNothingHoldsNothingAndKeepsTheReadersPage(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000)) {
      final NodeCursor transaction = store.reader();
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage a = recordPage(reader, ON_A);

      assertNull(reader.acquireDocumentPage(
          CursorStore.transaction(transaction).getMaxNodeKey() + 5L * CursorStore.PAGE_SPAN));
      assertNull(reader.acquireDocumentPage(Long.MAX_VALUE));
      assertThrows(IllegalArgumentException.class, () -> reader.acquireDocumentPage(-1));
      assertEquals(1, a.getGuardCount(), "the record handed out before is still readable");
      assertSame(a, reader.getCurrentPage());

      transaction.close();
      assertEquals(0, a.getGuardCount());
    }
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL")
  void aGuardWithoutAnObjectIsReleasedOnceAndNeverForSomeoneElse(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage page = reader.acquireDocumentPage(ON_B);
      assertNotNull(page);
      final long reported = PageGuard.getUnguardedReleaseCount();
      assertTrue(PageGuard.release(page));
      assertEquals(reported, PageGuard.getUnguardedReleaseCount());
      assertFalse(PageGuard.release(page), "nobody holds the page");
      assertEquals(0, page.getGuardCount(), "the count does not go below zero");
      assertEquals(reported + 1, PageGuard.getUnguardedReleaseCount(), "the slip is reported");
      page.close();
      assertFalse(PageGuard.release(page), "a closed page has no guard to release");
      assertEquals(reported + 2, PageGuard.getUnguardedReleaseCount());
    }
  }
}
