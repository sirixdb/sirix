package io.sirix.access.trx.page;

import io.sirix.access.trx.node.CursorStore;
import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.PageGuard;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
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

  /**
   * A page the caches dropped stays whole for whoever holds it. A reader that resolved it last goes
   * on reading that page, and gives the page of a record up only for the page of another.
   */
  @Verifies("JAPI-114")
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

  /** The names of a resource have pages of their own, which the reader remembers in the same way. */
  @Verifies("JAPI-114")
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
