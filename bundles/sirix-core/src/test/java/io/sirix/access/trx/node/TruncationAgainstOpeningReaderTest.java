/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.cache.BufferManager;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reader opens a revision while a truncation removes it, and a commit issues the number again.
 * What the reader loaded must not stay behind in a cache of the process.
 */
@Isolated
final class TruncationAgainstOpeningReaderTest {

  /** The common pool has one thread on a machine with two processors, and the reader that waits would hold it. */
  private static final Executor OWN_THREAD = task -> Thread.ofPlatform().daemon().start(task);

  private static final int REISSUED = 2;

  private final CountDownLatch loaded = new CountDownLatch(1);

  private final CountDownLatch goOn = new CountDownLatch(1);

  private final AtomicBoolean armed = new AtomicBoolean();

  private Predicate<Object> pauseAfter = _ -> false;

  @AfterEach
  void tearDown() throws ReflectiveOperationException {
    goOn.countDown();
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  /**
   * The reader has read the root of revision 2 when the truncation to revision 1 runs. A commit then
   * writes a new revision 2, and every reader that opens it afterwards sees what the commit wrote.
   */
  @Test
  @Verifies("TXN-404")
  void aReissuedRevisionNeverAnswersWithTheRemovedOne(@TempDir final Path root) throws Exception {
    pauseAfter = RevisionRootPage.class::isInstance;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      truncateUnderTheLateReader(session);
      commit(session, 99);
      assertEquals("[99]", answer(session, REISSUED));
    }
  }

  /** The same with a reader that has read the page of the records: its root is already in use. */
  @Test
  @Verifies("TXN-404")
  void aReissuedRevisionNeverShowsTheRecordsOfTheRemovedOne(@TempDir final Path root) throws Exception {
    pauseAfter = KeyValueLeafPage.class::isInstance;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      truncateUnderTheLateReader(session);
      commit(session, 99);
      assertEquals("[99]", answer(session, REISSUED));
    }
  }

  /**
   * A commit on top of the reissued revision stores what the user wrote, and nothing that was
   * removed.
   */
  @Test
  @Verifies("TXN-404")
  void aCommitDoesNotStoreTheRecordsOfTheRemovedRevision(@TempDir final Path root) throws Exception {
    pauseAfter = KeyValueLeafPage.class::isInstance;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      truncateUnderTheLateReader(session);
      commit(session, 99);
      commit(session, 98);
    }
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals("[99]", answer(session, REISSUED));
      assertEquals("[98,99]", answer(session, REISSUED + 1));
    }
  }

  /** A revert copies the content of the reissued revision, which is what its number names now. */
  @Test
  @Verifies("TXN-403")
  void aRevertCopiesTheReissuedRevision(@TempDir final Path root) throws Exception {
    pauseAfter = KeyValueLeafPage.class::isInstance;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      truncateUnderTheLateReader(session);
      commit(session, 99);
      commit(session, 98);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(REISSUED);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals("[99]", answer(session, REISSUED + 2));
    }
  }

  /**
   * The session of the late reader is closed by another thread, so its reader no longer holds the
   * revision while it still loads the page. The truncation then goes through, and the page must not
   * answer for the reissued revision.
   */
  @Test
  @Verifies("TXN-404")
  void aPageLoadedForAClosedSessionAnswersForNoReissuedRevision(@TempDir final Path root) throws Exception {
    pauseAfter = KeyValueLeafPage.class::isInstance;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final Database<? extends ResourceSession<?, ?>> other = FaultedStore.open(store, Flavor.JSON)) {
        final ResourceSession<?, ?> closing = other.beginResourceSession(FaultedStore.RESOURCE);
        final CompletableFuture<Void> late = readLate(() -> {
          try (final var reader = closing.beginNodeReadOnlyTrx(REISSUED)) {
            reader.moveToDocumentRoot();
          }
        });
        closing.close();
        truncate(session);
        letTheLateReaderEnd(late);
      }
      commit(session, 99);
      assertEquals("[99]", answer(session, REISSUED));
      commit(session, 98);
      assertEquals("[98,99]", answer(session, REISSUED + 1));
    }
  }

  /**
   * A reader of a revision that stays asks for the root of the one that goes, as the axes over later
   * revisions do. Asked again after the number was issued again, it gets the root of the new commit.
   */
  @Test
  @Verifies("TXN-404")
  void aReaderOfAKeptRevisionSeesTheRootOfTheReissuedOne(@TempDir final Path root) throws Exception {
    pauseAfter = result -> result instanceof final RevisionRootPage page && page.getRevision() == REISSUED;
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
        final StorageEngineReader kept = session.beginStorageEngineReader(REISSUED - 1)) {
      final StorageEngineWriter writer = session.beginStorageEngineWriter();
      // Nothing but the late reader loads the root from here on.
      Databases.clearGlobalCaches();
      final CompletableFuture<Void> late = readLate(() -> kept.loadRevRoot(REISSUED));
      final CompletableFuture<Void> truncation = CompletableFuture.runAsync(() -> {
        writer.truncateTo(REISSUED - 1);
        writer.close();
      }, OWN_THREAD);
      // The truncation may wait for the load that is in flight, so the load ends whether or not it is
      // done.
      awaitQuietly(truncation);
      letTheLateReaderEnd(late);
      truncation.get(20, TimeUnit.SECONDS);
      commit(session, 99);
      final long stored =
          kept.getReader().readRevisionRootPage(REISSUED, session.getResourceConfig()).getRevisionTimestampMicros();
      assertEquals(stored, kept.loadRevRoot(REISSUED).getRevisionTimestampMicros());
    }
  }

  /**
   * The reader loads the path summary of revision 2 while its session is closed and the truncation
   * runs. The summary it builds from the pages it had must not answer for the reissued revision.
   */
  @Test
  @Verifies("TXN-404")
  void aPathSummaryLoadedForAClosedSessionAnswersForNoReissuedRevision(@TempDir final Path root) throws Exception {
    pauseAfter = TruncationAgainstOpeningReaderTest::isPathSummaryPage;
    final Path store = storeWithTwoRevisions(root, session -> commitMember(session, "removed"));
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final Database<? extends ResourceSession<?, ?>> other = FaultedStore.open(store, Flavor.JSON)) {
        final ResourceSession<?, ?> closing = other.beginResourceSession(FaultedStore.RESOURCE);
        final CompletableFuture<Void> late = readLate(() -> {
          // Not openPathSummary: that one holds the session, so the close would wait for it.
          try (final StorageEngineReader reader = closing.beginStorageEngineReader(REISSUED)) {
            PathSummaryReader.getInstance(reader, closing);
          }
        });
        closing.close();
        truncate(session);
        letTheLateReaderEnd(late);
      }
      commitMember(session, "written");
      assertEquals("/[]/written=1 /[]=1", paths(session));
    }
  }

  /**
   * The same while the session stays open: the truncation has to wait until the summary is closed.
   */
  @Test
  @Verifies("TXN-404")
  void aReissuedRevisionNeverShowsThePathSummaryOfTheRemovedOne(@TempDir final Path root) throws Exception {
    pauseAfter = TruncationAgainstOpeningReaderTest::isPathSummaryPage;
    final Path store = storeWithTwoRevisions(root, session -> commitMember(session, "removed"));
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      truncateUnderTheLateReader(session, () -> paths(session));
      commitMember(session, "written");
      assertEquals("/[]/written=1 /[]=1", paths(session));
    }
  }

  /**
   * A reader keeps the cache identity it was opened with. What it reads again after the truncation
   * points into the history it was opened on, while a reader opened later points into the new one.
   */
  @Test
  @Verifies("TXN-404")
  void aReaderKeepsTheHistoryItWasOpenedOn(@TempDir final Path root) throws Exception {
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
        final StorageEngineReader before = session.beginStorageEngineReader(REISSUED - 1)) {
      final RevisionRootPage first = before.loadRevRoot(REISSUED - 1);
      final long removed = session.getResourceConfig().getCacheIdentity();
      truncate(session);

      final RevisionRootPage again = before.loadRevRoot(REISSUED - 1);
      assertNotSame(first, again, "the truncation dropped the cached root");
      assertEquals(Set.of(removed), identities(again));
      try (final StorageEngineReader after = session.beginStorageEngineReader(REISSUED - 1)) {
        final long present = session.getResourceConfig().getCacheIdentity();
        assertNotEquals(removed, present);
        assertEquals(Set.of(present), identities(after.loadRevRoot(REISSUED - 1)));
      }
    }
  }

  /** A truncation leaves no page of the history it ended in the memory of the process. */
  @Test
  @Verifies("TXN-404")
  void aTruncationReleasesTheCachedPagesOfTheRemovedHistory(@TempDir final Path root) throws Exception {
    final Path store = storeWithTwoRevisions(root);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals("[]", answer(session, REISSUED - 1));
      assertEquals("[11]", answer(session, REISSUED));
      final long removed = session.getResourceConfig().getCacheIdentity();
      assertTrue(cachedPages(removed) > 0, "the readers left pages behind");
      assertTrue(cachedRoots(removed) > 0, "the readers left roots behind");

      truncate(session);

      assertEquals(0, cachedPages(removed));
      assertEquals(0, cachedRoots(removed));
    }
  }

  /** Only the roots that go are waited for: a load of a root that stays holds up no truncation. */
  @Test
  @Verifies("TXN-404")
  void aTruncationDoesNotWaitForTheRootOfAKeptRevision(@TempDir final Path root) throws Exception {
    pauseAfter = result -> result instanceof final RevisionRootPage page && page.getRevision() == 1;
    final Path store = storeWithTwoRevisions(root, session -> commit(session, 11));
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      commit(session, 12);
      try (final StorageEngineReader kept = session.beginStorageEngineReader(2);
          final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
        Databases.clearGlobalCaches();
        final CompletableFuture<Void> late = readLate(() -> kept.loadRevRoot(1));

        CompletableFuture.runAsync(() -> writer.truncateTo(2), OWN_THREAD).get(20, TimeUnit.SECONDS);

        assertFalse(late.isDone(), "the root of revision 1 is still being loaded");
        letTheLateReaderEnd(late);
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals("[11]", answer(session, 2));
    }
  }

  private static Set<Long> identities(final RevisionRootPage root) {
    return Stream.of(root.getNamePageReference(), root.getPathSummaryPageReference(), root.getPathPageReference(),
        root.getCASPageReference(), root.getIndirectDocumentIndexPageReference())
                 .map(PageReference::getResourceId)
                 .collect(Collectors.toSet());
  }

  private static long cachedPages(final long identity) {
    final BufferManager buffers = Databases.getGlobalBufferManager();
    return Stream.of(buffers.getRecordPageCache(), buffers.getRecordPageFragmentCache(), buffers.getPageCache(),
        buffers.getHOTLeafPageCache(), buffers.getHOTLeafFragmentCache())
                 .flatMap(cache -> cache.asMap().keySet().stream())
                 .filter(reference -> reference.getResourceId() == identity)
                 .count();
  }

  private static long cachedRoots(final long identity) {
    return Databases.getGlobalBufferManager()
                    .getRevisionRootPageCache()
                    .asMap()
                    .keySet()
                    .stream()
                    .filter(root -> root.resourceId() == identity)
                    .count();
  }

  private static boolean isPathSummaryPage(final Object result) {
    return result instanceof final KeyValueLeafPage page && page.getIndexType() == IndexType.PATH_SUMMARY;
  }

  /** The paths of the reissued revision with the number of records on each, by path. */
  private static String paths(final ResourceSession<?, ?> session) {
    try (final PathSummaryReader summary = session.openPathSummary(REISSUED)) {
      return PathSummaryOracle.snapshot(summary)
                              .entrySet()
                              .stream()
                              .map(entry -> entry.getKey().substring(entry.getKey().indexOf('/')) + '='
                                  + entry.getValue().references())
                              .sorted()
                              .collect(Collectors.joining(" "));
    }
  }

  private static void commitMember(final ResourceSession<?, ?> session, final String name) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      json.moveToDocumentRoot();
      assertTrue(json.moveToFirstChild(), "the array of the first revision");
      json.insertObjectAsFirstChild();
      json.insertObjectRecordAsFirstChild(name, new StringValue("value"));
      json.commit();
    }
  }

  private Path storeWithTwoRevisions(final Path root) throws Exception {
    return storeWithTwoRevisions(root, session -> commit(session, 11));
  }

  private Path storeWithTwoRevisions(final Path root, final Consumer<ResourceSession<?, ?>> second) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      second.accept(session);
      assertEquals(REISSUED, session.getMostRecentRevisionNumber());
    }
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (_, _, result) -> {
      if (isReadOfAPageToStopAt(result) && armed.compareAndSet(true, false)) {
        loaded.countDown();
        goOn.await();
      }
      return result;
    }, (_, _, result) -> result);
    Databases.clearGlobalCaches();
    return store;
  }

  /** A reader gets a page alone or together with its neighbours. */
  private boolean isReadOfAPageToStopAt(final Object result) {
    return result instanceof final Page[] pages
        ? Stream.of(pages).anyMatch(pauseAfter)
        : pauseAfter.test(result);
  }

  private void truncateUnderTheLateReader(final ResourceSession<?, ?> session) throws Exception {
    truncateUnderTheLateReader(session, () -> {
      try (final var reader = session.beginNodeReadOnlyTrx(REISSUED)) {
        reader.moveToDocumentRoot();
      }
    });
  }

  private void truncateUnderTheLateReader(final ResourceSession<?, ?> session, final Read read) throws Exception {
    final CompletableFuture<Void> late = readLate(read);
    final CompletableFuture<Void> truncation = CompletableFuture.runAsync(() -> {
      try {
        truncate(session);
      } catch (final SirixRevisionInUseException refused) {
        // The reader is open: the truncation succeeds as soon as it is not.
        goOn.countDown();
        late.join();
        truncate(session);
      }
    }, OWN_THREAD);
    awaitQuietly(truncation);
    letTheLateReaderEnd(late);
    truncation.get(20, TimeUnit.SECONDS);
  }

  @FunctionalInterface
  private interface Read {
    void run() throws Exception;
  }

  /** Starts {@code read} on its own thread and returns when it has loaded the page to stop at. */
  private CompletableFuture<Void> readLate(final Read read) throws Exception {
    armed.set(true);
    final CompletableFuture<Void> late = CompletableFuture.runAsync(() -> {
      try {
        read.run();
      } catch (final Exception | AssertionError refused) {
        // The late reader may be refused: its revision or its session is gone.
      }
    }, OWN_THREAD);
    assertTrue(loaded.await(20, TimeUnit.SECONDS), "the reader loads");
    return late;
  }

  private void letTheLateReaderEnd(final CompletableFuture<Void> late) throws Exception {
    goOn.countDown();
    late.get(20, TimeUnit.SECONDS);
  }

  private static void truncate(final ResourceSession<?, ?> session) {
    try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
      writer.truncateTo(REISSUED - 1);
    }
  }

  /**
   * Gives {@code truncation} the time to end before the late reader goes on. One that waits for the
   * reader does not end here, which is right as well; the verdict does not depend on this wait.
   */
  private static void awaitQuietly(final CompletableFuture<Void> truncation) throws Exception {
    try {
      truncation.get(2, TimeUnit.SECONDS);
    } catch (final TimeoutException stillWaiting) {
      assertFalse(truncation.isDone(), "the truncation waits");
    }
  }

  private static void commit(final ResourceSession<?, ?> session, final int value) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, value);
      writer.commit();
    }
  }

  private static String answer(final ResourceSession<?, ?> session, final int revision) {
    try {
      return FaultedStore.content(session, revision);
    } catch (final RuntimeException | Error failure) {
      return failure.toString();
    }
  }
}
