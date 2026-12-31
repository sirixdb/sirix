package io.sirix.access.trx.page;

import io.sirix.access.trx.node.CursorStore;
import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.PageGuard;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.SlottedPages;
import io.sirix.page.ValuePage;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-119, the page half of a move: the page a lookup returns carries exactly one guard, which is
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

  @Verifies("JAPI-119")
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
  @Verifies("JAPI-119")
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
  @Verifies("JAPI-119")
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
  @Verifies("JAPI-119")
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
        ValuePage.addSymbolTable(new byte[] {1, 2, 3}, engine);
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
          new IndexLogKey(IndexType.NAME, 0, NamePage.ELEMENTS_REFERENCE_OFFSET, reader.getRevisionNumber()),
          new IndexLogKey(IndexType.VALUE, 0, ValuePage.SYMBOL_TABLES, reader.getRevisionNumber())}) {
        final KeyValueLeafPage page = (KeyValueLeafPage) reader.getRecordPage(key).page();
        store.evictEverything();
        assertSame(page, reader.getRecordPage(key).page(), "the reader holds the page and finds it again: " + key);

        reader.invalidateMostRecentlyReadRecordPage(key.getIndexType(), key.getIndexNumber());
        final KeyValueLeafPage anew = (KeyValueLeafPage) reader.getRecordPage(key).page();
        assertNotSame(page, anew, "a page that was replaced is not served again: " + key);
        assertTrue(page.isClosed(), "nobody holds the replaced page: " + key);
      }

      final KeyValueLeafPage tables = (KeyValueLeafPage) reader.getRecordPage(
          new IndexLogKey(IndexType.VALUE, 0, ValuePage.SYMBOL_TABLES, reader.getRevisionNumber())).page();
      assertEquals(IndexType.VALUE, tables.getIndexType());
      assertEquals(1, tables.getGuardCount());
    }
  }

  /**
   * Fragments are combined while the page is loaded, and combining reads their compressed strings: a
   * reader that has read nothing yet needs its symbol tables before that.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @SlottedPages("only a slotted page has compressed strings")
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

  @Verifies("JAPI-119")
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

  @Verifies("JAPI-119")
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

  /**
   * A page the caches dropped stays whole for whoever holds it. A reader that resolved it last goes
   * on reading that page, and gives the page of a record up only for the page of another.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void thePageResolvedLastIsReadOnThoughTheCachesDroppedIt(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      store.evictEverything();
      final KeyValueLeafPage a = recordPage(reader, ON_A);
      store.evictEverything();
      assertFalse(a.isClosed(), "the reader holds the page of the record it handed out");
      assertSame(a, recordPage(reader, ON_A + 1), "the page is still the page of its neighbours");
      assertEquals(1, a.getGuardCount(), "and is held once");

      final KeyValueLeafPage b = recordPage(reader, ON_B);
      assertTrue(a.isClosed(), "the reader gave the page up, and nobody else held it");
      assertEquals(1, b.getGuardCount());

      store.evictEverything();
      assertSame(b, reader.acquireDocumentPage(ON_B), "a move goes to the page the reader has resolved");
      assertEquals(1, b.getGuardCount(), "the caller holds it now, the reader no longer");
      assertSame(b, recordPage(reader, ON_B), "a record read goes to the page a move has resolved");
      assertTrue(PageGuard.release(b));

      final KeyValueLeafPage c = reader.acquireDocumentPage(ON_A);
      assertNotNull(c);
      store.evictEverything();
      assertSame(c, recordPage(reader, ON_A), "also when the reader resolved nothing but the move's page");
      assertTrue(PageGuard.release(c));
    }
  }

  /**
   * The writer drops the page a reader resolved last when it replaces it, though the old one lives
   * on.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aForgottenPageIsResolvedAgain(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final KeyValueLeafPage a = recordPage(reader, ON_A);
      store.evictEverything();
      assertSame(a, recordPage(reader, ON_A));
      reader.invalidateMostRecentlyReadRecordPage(IndexType.DOCUMENT, -1);
      assertNotSame(a, recordPage(reader, ON_A));
    }
  }

  /**
   * Strings are encoded against a table of the revision that wrote them. A reader whose very first
   * page is one of encoded strings has the tables before it puts the page together.
   */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theFirstPageAReaderResolvesCanHoldEncodedStrings(final VersioningType versioning) throws Exception {
    try (CursorStore store =
        CursorStore.create(directory, Format.JSON, versioning, 4_000, false, StringCompressionType.FSST)) {
      final List<Long> leaves = new ArrayList<>();
      try (NodeCursor writer = store.writer()) {
        for (long key = ON_B; leaves.size() < 300; key++) {
          if (writer.moveTo(key) && store.onTextLeaf(writer)) {
            leaves.add(key);
          }
        }
        for (final long leaf : leaves) {
          store.setText(writer, leaf, longText(leaf));
        }
        CursorStore.commit(writer);
        store.setText(writer, leaves.getFirst(), "changed once more");
        CursorStore.commit(writer);
      }
      store.evictEverything();
      try (NodeStorageEngineReader reader = store.engineReader()) {
        final KeyValueLeafPage page = reader.acquireDocumentPage(ON_B);
        assertNotNull(page);
        assertTrue(PageGuard.release(page));
        final ValuePage values = reader.getValuePage(reader.getActualRevisionRootPage());
        assertTrue(ValuePage.latestSymbolTable(values) > 0, "the strings of the store are encoded");
      }
      store.evictEverything();
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(leaves.getFirst()));
        assertEquals("changed once more", store.recordAt(cursor).getLast());
        for (final long leaf : leaves.subList(1, leaves.size())) {
          assertTrue(cursor.moveTo(leaf));
          assertEquals(longText(leaf), store.recordAt(cursor).getLast());
        }
      }
    }
  }

  private static String longText(final long leaf) {
    return "the quick brown fox jumps over the lazy dog, says the text of node " + leaf;
  }

  /** The names of a resource have pages of their own, which the reader remembers in the same way. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theNamePageResolvedLastIsReadOnThoughTheCachesDroppedIt(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.XML, versioning, 10);
        NodeCursor transaction = store.reader()) {
      final NodeStorageEngineReader reader =
          (NodeStorageEngineReader) CursorStore.transaction(transaction).getStorageEngineReader();
      final IndexLogKey names =
          new IndexLogKey(IndexType.NAME, 0, NamePage.ELEMENTS_REFERENCE_OFFSET, reader.getRevisionNumber());
      store.evictEverything();
      final var page = (KeyValueLeafPage) reader.getRecordPage(names).page();
      store.evictEverything();
      assertSame(page, reader.getRecordPage(names).page());
      assertEquals(1, page.getGuardCount());
    }
  }

  /** A resource has dictionaries that hold no names; a reader reads those as well. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aDictionaryPastTheNamesIsReadToo(final VersioningType versioning) throws Exception {
    final byte[] table = "symbols".getBytes(StandardCharsets.UTF_8);
    try (CursorStore store = CursorStore.create(directory, Format.XML, versioning, 10)) {
      final long id;
      try (NodeCursor writer = store.writer()) {
        final StorageEngineWriter engine = ((XmlNodeTrx) writer).getStorageEngineWriter();
        id = ValuePage.addSymbolTable(table, engine);
        CursorStore.commit(writer);
      }
      store.evictEverything();
      try (NodeStorageEngineReader reader = store.engineReader()) {
        assertArrayEquals(table, ValuePage.symbolTable(id, reader));
        assertArrayEquals(table, ValuePage.symbolTable(id, reader), "and once more");
      }
    }
  }

  /** Records of pages in memory: the reader holds the page of the one it read last, and no other. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRecordOfAPageInMemoryGivesThePageBeforeBack(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeStorageEngineReader first = store.engineReader()) {
      final KeyValueLeafPage a = recordPage(first, ON_A);
      final KeyValueLeafPage b = recordPage(first, ON_B);
      final long absent = first.getActualRevisionRootPage().getMaxNodeKeyInDocumentIndex() + 5L * CursorStore.PAGE_SPAN;
      try (NodeStorageEngineReader reader = store.engineReader()) {
        // A lookup without a result leaves nothing to come back to.
        assertNull(reader.acquireDocumentPage(absent));
        assertNotNull(reader.getRecord(ON_A, IndexType.DOCUMENT, -1));
        assertEquals(1, a.getGuardCount());
        assertNotNull(reader.getRecord(ON_B, IndexType.DOCUMENT, -1));
        assertEquals(0, a.getGuardCount(), "the page of the record before");
        assertEquals(2, b.getGuardCount(), "held by both readers");
        assertNotNull(reader.getRecord(ON_A, IndexType.DOCUMENT, -1));
        assertEquals(1, b.getGuardCount(), "the page of the record before");
      }
      assertEquals(0, a.getGuardCount());
    }
  }

  /** A page that its reference has is the page of the reader, also if no cache knows it. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void thePageOfAReferenceIsTakenAsItIs(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeStorageEngineReader reader = store.engineReader()) {
      final IndexLogKey summary = new IndexLogKey(IndexType.PATH_SUMMARY, 0, 0, reader.getRevisionNumber());
      for (final IndexLogKey key : new IndexLogKey[] {
          new IndexLogKey(IndexType.DOCUMENT, 1, -1, reader.getRevisionNumber()), summary}) {
        store.evictEverything();
        final PageReference reference =
            reader.getLeafPageReference(key.getRecordPageKey(), key.getIndexNumber(), key.getIndexType());
        final KeyValueLeafPage own = reader.readRecordPageForRewrite(reference);
        reference.setPage(own);
        assertSame(own, reader.getRecordPage(key).page(), "the first read: " + key);
        assertEquals(1, own.getGuardCount());
        reference.setPage(null);
        assertSame(own, reader.getRecordPage(key).page(), "the page read last: " + key);
        assertEquals(1, own.getGuardCount());
        final KeyValueLeafPage other = recordPage(reader, ON_B);
        assertEquals(0, own.getGuardCount(), "given back for the next page: " + key);
        assertEquals(1, other.getGuardCount());
        if (key == summary) {
          assertSame(own, reader.getRecordPage(key).page(), "the summary remembers its page beside those of others");
          recordPage(reader, ON_B);
          assertEquals(0, own.getGuardCount());
        }
        own.close();
        final KeyValueLeafPage anew = (KeyValueLeafPage) reader.getRecordPage(key).page();
        assertNotSame(own, anew, "a closed page is not served: " + key);
        assertFalse(anew.isClosed());
      }
    }
  }

  /** Who looks a page up gets it with the strings that it has only the numbers of. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @SlottedPages("only a slotted page has numbers of strings from outside")
  void aPageThatIsLookedUpHasItsStrings(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeStorageEngineReader reader = store.engineReader()) {
      final KeyValueLeafPage page = recordPage(reader, ON_B);
      assertFalse(page.needsGlobalStringResolution());
      assertNull(page.resolvedGlobalStrings());
      try (NodeStorageEngineReader other = store.engineReader()) {
        assertSame(page, other.acquireDocumentPage(ON_B));
        assertNull(page.resolvedGlobalStrings(), "a page without such strings is not asked for them");
        assertTrue(PageGuard.release(page));
      }
      page.setHasGlobalStringTags(true);
      assertTrue(page.needsGlobalStringResolution());
      try (NodeStorageEngineReader other = store.engineReader()) {
        assertSame(page, other.acquireDocumentPage(ON_B));
        assertFalse(page.needsGlobalStringResolution());
        assertTrue(PageGuard.release(page));
      }
    }
  }

  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL")
  void aClosedReaderHasNoShapes(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 10)) {
      final NodeStorageEngineReader reader = store.engineReader();
      reader.close();
      assertThrows(AssertionError.class, reader::shapes);
    }
  }

  /** What a record says is asked after its page is gone, in each form of the page. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @SlottedPages("the page of rows has a test of its own")
  void aDetachedRecordOfASlottedPageNeedsNoPage(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeStorageEngineReader reader = store.engineReader()) {
      final KeyValueLeafPage page = recordPage(reader, ON_B);
      int records = 0;
      for (int slot = 0; slot < CursorStore.PAGE_SPAN; slot++) {
        final DataRecord dataRecord = reader.readDetachedRecord(page, 2 * CursorStore.PAGE_SPAN + slot);
        if (dataRecord != null) {
          records++;
          assertFalse(dataRecord instanceof FlyweightNode node && node.isBound(), "slot " + slot);
        }
      }
      assertTrue(records > 0);
    }
  }

  /** The first node of a document has the key 0. */
  @Verifies("JAPI-119")
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theFirstPageIsLookedUpByItsFirstKey(final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, Format.JSON, versioning, 4_000);
        NodeStorageEngineReader reader = store.engineReader()) {
      final KeyValueLeafPage page = reader.acquireDocumentPage(0);
      assertNotNull(page);
      assertEquals(0, page.getPageKey());
      assertTrue(PageGuard.release(page));
    }
  }
}
