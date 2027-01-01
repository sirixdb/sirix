package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.IOStorage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Public recursive-commit contracts: durable references, ownership release and failure before
 * write.
 */
final class PageReferenceCommitTest {
  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private StorageEngineWriter writer;

  @BeforeEach
  void openWriter() {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("commit"))));
    database = Databases.openJsonDatabase(directory.resolve("commit"));
    database.createResource(ResourceConfiguration.newBuilder("r").storeDiffs(false).build());
    session = database.beginResourceSession("r");
    writer = session.beginStorageEngineWriter();
  }

  @AfterEach
  void closeWriter() {
    try {
      writer.close();
    } finally {
      try {
        session.close();
      } finally {
        database.close();
        Databases.clearGlobalCaches();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, Integer.MAX_VALUE})
  void staleClaimWithoutAnyBackingPageCannotBecomeADanglingCommittedChild(final int logKey) {
    final PageReference stale = new PageReference();
    stale.setLogKey(logKey).setActiveTilGeneration(Integer.MAX_VALUE);
    assertThrows(SirixIOException.class, () -> writer.commit(stale));
    assertEquals(Constants.NULL_ID_LONG, stale.getKey());
  }

  @Test
  void pendingSidePageCannotBeSerializedBeforeItsBackgroundWriteCompletes() {
    final OverflowPage page = new OverflowPage(new byte[] {3, 1, 4});
    final PageReference reference = new PageReference();
    reference.setPage(page);
    reference.bindPendingPageWrite(page);
    try {
      assertThrows(SirixIOException.class, () -> writer.commit(reference));
      assertTrue(reference.hasPendingPageWrite());
      assertEquals(Constants.NULL_ID_LONG, reference.getKey());
      assertSame(page, reference.getPage());
    } finally {
      reference.cancelPendingPageWrite();
    }
  }

  @Test
  void unloggedSidePageGetsAResolvableOffsetAndReleasesItsSwizzle() {
    final PageReference reference = new PageReference();
    reference.setPage(new OverflowPage(new byte[] {3, 1, 4}));
    writer.commit(reference);
    assertTrue(reference.getKey() >= 0, "a parent must be able to serialize a resolvable child offset");
    assertNull(reference.getPage());
    final long durableKey = reference.getKey();
    writer.commit(reference);
    assertEquals(durableKey, reference.getKey(), "an already durable side page must not be rewritten");
  }

  @ParameterizedTest
  @CsvSource({"0,true", "43,true", "43,false"})
  void closedCowCopyInheritsItsOwnersOffsetAndHashPresence(final long key, final boolean hashed) {
    // Start a fresh log region so the valid zero log-key boundary is exercised too.
    writer.getLog().clear();
    final KeyValueLeafPage page = page(41);
    final PageReference original = new PageReference();
    writer.getLog().put(original, PageContainer.getInstance(page, page));
    assertEquals(0, original.getLogKey(), "fixture must exercise the valid zero log key");
    final PageReference copy = new PageReference(original);
    page.close();
    original.setKey(key);
    if (hashed) {
      original.setHash(0L); // A present zero hash is distinct from no hash.
    }
    copy.setKey(Constants.NULL_ID_LONG);
    copy.setHash(99L);
    writer.commit(copy);
    assertEquals(key, copy.getKey());
    assertEquals(hashed, copy.hasHash());
    assertEquals(0L, copy.getHashAsLong());
    assertTrue(page.isClosed());
  }

  @Test
  void liveCommitClosesBothOwnedImagesAndDetachesTheReference() {
    final KeyValueLeafPage complete = page(41);
    final KeyValueLeafPage modified = page(41);
    final PageReference reference = new PageReference();
    writer.getLog().put(reference, PageContainer.getInstance(complete, modified));
    reference.setPage(modified);
    assertFalse(complete.isClosed());
    assertFalse(modified.isClosed());
    writer.commit(reference);
    assertTrue(reference.getKey() >= 0);
    assertTrue(complete.isClosed());
    assertTrue(modified.isClosed());
    assertNull(reference.getPage());
  }

  @Test
  void spillFragmentCannotReachSerialization() {
    final KeyValueLeafPage page = page(41);
    final PageReference reference = new PageReference();
    writer.getLog().put(reference, PageContainer.getInstance(page, page));
    reference.addPageFragment(new PageFragmentKeyImpl(1, IOStorage.spillKey(0, 64)));
    assertThrows(SirixIOException.class, () -> writer.commit(reference));
    assertEquals(Constants.NULL_ID_LONG, reference.getKey());
    assertFalse(page.isClosed(), "refusal must happen before serialization releases the page");
  }

  /** Nobody could read such a page again: the reader wants one checksum for each older fragment. */
  @Test
  @Verifies("FMT-249")
  void aPageWithoutTheChecksumsOfItsOlderFragmentsIsNotStored() {
    final KeyValueLeafPage page = page(41);
    final PageReference reference = new PageReference();
    writer.getLog().put(reference, PageContainer.getInstance(page, page));
    reference.addPageFragment(new PageFragmentKeyImpl(1, 4_096));
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> writer.commit(reference));
    assertTrue(refusal.getMessage().contains("missing: 0 checksums for 1"), refusal.getMessage());
    assertEquals(Constants.NULL_ID_LONG, reference.getKey());
    assertFalse(page.isClosed(), "refusal must happen before serialization releases the page");
  }

  /**
   * The same for a page that waits in the spill file and is encoded again for the commit; it has one
   * older fragment.
   */
  @Test
  @Verifies("FMT-249")
  void aSpilledPageWithoutAllChecksumsOfItsOlderFragmentsIsNotStored() {
    writer.close();
    try (final JsonNodeTrx nodes = session.beginNodeTrx()) {
      // Too long for its slot: the page names a side page in the spill file and cannot be copied.
      nodes.insertStringValueAsFirstChild("spilled ".repeat(4_096));
      final StorageEngineWriter engine = nodes.getStorageEngineWriter();
      final RevisionRootPage root = engine.getActualRevisionRootPage();
      final PageReference spilled = engine.getReferenceToLeafOfSubtree(root.getIndirectDocumentIndexPageReference(), 0,
          -1, IndexType.DOCUMENT, root);
      // The first epoch writes the side page, a later one the page that names it.
      for (int epoch = 0; epoch < 4 && engine.getLog().get(spilled) != null; epoch++) {
        engine.asyncFlushStorageEpoch();
        engine.awaitPendingAsyncFlush();
      }
      assertNull(engine.getLog().get(spilled), "the page has left the log");
      assertTrue(IOStorage.isSpillKey(spilled.getKey()), "fixture must have spilled the page: " + spilled);

      final PageReference withOlder = new PageReference(spilled);
      withOlder.addPageFragment(new PageFragmentKeyImpl(1, 4_096));
      final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> engine.commit(withOlder));
      assertTrue(refusal.getMessage().contains("too short: 1 checksums for 2"), refusal.getMessage());
      assertEquals(spilled.getKey(), withOlder.getKey());

      engine.commit(spilled);
      assertTrue(spilled.getKey() >= 0 && !IOStorage.isSpillKey(spilled.getKey()));
      nodes.rollback();
    }
    writer = session.beginStorageEngineWriter();
  }

  /**
   * The same for pages that a long transaction writes ahead of its commit, on this thread or another.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  // Sonar S5778: either flush, or the wait for it, may be the one that refuses.
  @SuppressWarnings("java:S5778")
  @Verifies("FMT-249")
  void aPageWithoutTheChecksumsOfItsOlderFragmentsIsNotWrittenAhead(final boolean indexLeaf) {
    final PageReference reference = new PageReference();
    final Page page = indexLeaf
        ? new HOTLeafPage(41, writer.getRevisionNumber(), IndexType.CAS)
        : page(41);
    writer.getLog().put(reference, PageContainer.getInstance(page, page));
    reference.addPageFragment(new PageFragmentKeyImpl(1, 4_096));

    Throwable refusal = assertThrows(RuntimeException.class, () -> {
      // A record page is written by the first flush, a page of a trie by the one after it.
      for (int flush = 0; flush < 2; flush++) {
        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();
      }
    });
    while (refusal.getCause() != null) {
      refusal = refusal.getCause();
    }
    assertEquals(IllegalStateException.class, refusal.getClass());
    assertTrue(refusal.getMessage().contains("missing: 0 checksums for 1"), refusal.getMessage());
    assertEquals(Constants.NULL_ID_LONG, reference.getKey());
  }

  private KeyValueLeafPage page(final long key) {
    return new KeyValueLeafPage(key, IndexType.DOCUMENT, session.getResourceConfig(), writer.getRevisionNumber(), null,
        null, false);
  }
}
