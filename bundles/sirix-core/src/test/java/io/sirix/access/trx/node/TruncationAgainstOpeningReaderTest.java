/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reader opens a revision while a truncation removes it, and a commit issues the number again.
 * What the reader loaded must not stay behind in a cache of the process.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open fault, see docs/model-checking/README.md")
final class TruncationAgainstOpeningReaderTest {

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

  private Path storeWithTwoRevisions(final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      commit(session, 11);
      assertEquals(REISSUED, session.getMostRecentRevisionNumber());
    }
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (_, _, result) -> {
      if (pauseAfter.test(result) && armed.compareAndSet(true, false)) {
        loaded.countDown();
        goOn.await();
      }
      return result;
    }, (_, _, result) -> result);
    Databases.clearGlobalCaches();
    return store;
  }

  private void truncateUnderTheLateReader(final ResourceSession<?, ?> session) throws Exception {
    armed.set(true);
    final CompletableFuture<Void> late = CompletableFuture.runAsync(() -> {
      try (final var reader = session.beginNodeReadOnlyTrx(REISSUED)) {
        reader.moveToDocumentRoot();
      } catch (final Exception refused) {
        // The late reader may be refused: its revision is gone.
      }
    });
    assertTrue(loaded.await(20, TimeUnit.SECONDS), "the reader loads");
    try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
      writer.truncateTo(REISSUED - 1);
    }
    goOn.countDown();
    late.get(20, TimeUnit.SECONDS);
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
