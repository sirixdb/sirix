/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringReader;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The successor of a revision that is still hardened knows only the frontier of the revision before
 * it. A page that it wrote now would lie on the pages of the hardening one, so it writes none,
 * values with pages of their own included (TXN-703).
 */
@Isolated
final class SuccessorOfHardeningCommitTest {

  private static final String RESOURCE = "resource";

  private static final int NODES_PER_COMMIT = 32;

  private static final int VALUES = 100;

  /** Enough to fill the batch of values that are written early. */
  private static final int LOADED_VALUES = 300;

  /** Longer than any record page holds inline. */
  private static final int VALUE_LENGTH = 300_000;

  private final CountDownLatch goOn = new CountDownLatch(1);

  @AfterEach
  void tearDown() {
    goOn.countDown();
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
  }

  @Test
  @Verifies("TXN-703")
  void theSuccessorWritesNothingWhileItsPredecessorHardens(@TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForceFaults files = ForceFaults.install(store); final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .storeDiffs(false)
                                                   .storeNodeHistory(false)
                                                   .build());
      final CountDownLatch successorFull = new CountDownLatch(1);
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicInteger hardened = new AtomicInteger();
      final AtomicInteger writesBefore = new AtomicInteger();
      final AtomicInteger writesAfter = new AtomicInteger(-1);
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("attempt".equals(stage)) {
          attempts.incrementAndGet();
        } else if ("predecessor-wait".equals(stage) && attempts.get() == 2) {
          writesAfter.set(files.modifications());
          successorFull.countDown();
        } else if ("before-harden".equals(stage) && hardened.getAndIncrement() == 0) {
          writesBefore.set(files.modifications());
          awaitUninterrupted();
        }
      };
      final CompletableFuture<Void> writes = CompletableFuture.runAsync(() -> {
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer =
                session.beginNodeTrx(NODES_PER_COMMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          final long array = writer.insertArrayAsFirstChild().getNodeKey();
          for (int value = 0; value < VALUES; value++) {
            writer.moveTo(array);
            writer.insertStringValueAsFirstChild(text(value));
          }
          writer.commit();
        }
      });
      assertTrue(successorFull.await(30, TimeUnit.SECONDS), "the successor reaches its own commit");
      goOn.countDown();
      writes.get(60, TimeUnit.SECONDS);
      assertEquals(writesBefore.get(), writesAfter.get(), "writes of the successor");
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          reader.moveToFirstChild();
          final long children = reader.getChildCount();
          reader.moveToFirstChild();
          for (long value = children - 1; value >= 0; value--) {
            assertTrue(text((int) value).equals(reader.getValue()), "value " + value + " of revision " + revision);
            reader.moveToRightSibling();
          }
          if (revision == session.getMostRecentRevisionNumber()) {
            assertEquals(VALUES, children);
          }
        }
      }
    }
  }

  /**
   * A bulk load writes its long values before the commit. One that starts while the revision before
   * it is hardened must not write them over the pages of that revision.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("TXN-703")
  void aBulkLoadKeepsThePagesOfTheHardeningRevision(final boolean parallel, @TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForceFaults files = ForceFaults.install(store); final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .storeDiffs(false)
                                                   .storeNodeHistory(false)
                                                   .build());
      final CountDownLatch hardening = new CountDownLatch(1);
      final AtomicInteger hardened = new AtomicInteger();
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicInteger writesBefore = new AtomicInteger();
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("attempt".equals(stage)) {
          attempts.incrementAndGet();
        } else if ("before-harden".equals(stage) && hardened.getAndIncrement() == 0) {
          writesBefore.set(files.modifications());
          hardening.countDown();
          awaitUninterrupted();
        }
      };
      final StringBuilder json = new StringBuilder("[");
      for (int value = 0; value < LOADED_VALUES; value++) {
        json.append(value == 0
            ? "\""
            : ",\"").append(text(value).replace('"', '_').replace('\\', '_').replace('/', '_')).append('"');
      }
      final String loaded = json.append(']').toString();
      final CompletableFuture<Void> load = CompletableFuture.runAsync(() -> {
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer =
                session.beginNodeTrx(NODES_PER_COMMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          final long array = writer.insertArrayAsFirstChild().getNodeKey();
          for (int value = 0; attempts.get() == 0; value++) {
            writer.moveTo(array);
            writer.insertNumberValueAsFirstChild(value);
          }
          writer.moveTo(array);
          writer.remove();
          if (parallel) {
            ParallelBulkJsonImporter.assemble(writer, new StringReader(loaded));
          } else {
            BulkJsonTreeAssembler.assemble(writer, new StringReader(loaded));
          }
          writer.commit();
        }
      });
      assertTrue(hardening.await(30, TimeUnit.SECONDS), "a commit is hardened in the background");
      // A load that waits for the hardening does not end here, which is right as well; the verdict does
      // not depend on this wait.
      try {
        load.get(3, TimeUnit.SECONDS);
      } catch (final TimeoutException stillWaiting) {
        assertEquals(1, attempts.get(), "the load runs in the successor of the hardening revision");
      }
      assertEquals(writesBefore.get(), files.modifications(), "writes over the hardening revision");
      goOn.countDown();
      load.get(60, TimeUnit.SECONDS);

      Databases.clearGlobalCaches();
      try (final var session = database.beginResourceSession(RESOURCE)) {
        final int newest = session.getMostRecentRevisionNumber();
        final String stored = FaultedStore.content(session, newest);
        // Not assertEquals, whose message would hold both documents.
        final int difference = Arrays.mismatch(loaded.toCharArray(), stored.toCharArray());
        assertEquals(-1, difference,
            () -> "the loaded document, "
                + stored.substring(Math.max(0, difference - 20), Math.min(stored.length(), difference + 20)) + " for "
                + loaded.substring(Math.max(0, difference - 20), Math.min(loaded.length(), difference + 20)));
        assertTrue(newest > 1, "the revision before the load is there");
        for (int revision = 1; revision < newest; revision++) {
          final String content = FaultedStore.content(session, revision);
          assertTrue(content.length() < 2 * NODES_PER_COMMIT * 3, () -> "a small array: " + content.substring(0, 100));
        }
      }
    }
  }

  /** The writer keeps a page that is handed to it too early, whoever hands it over. */
  @Test
  @Verifies("TXN-703")
  void aPageHandedOverTooEarlyStaysInMemory(@TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForceFaults files = ForceFaults.install(store); final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .build());
      final CountDownLatch hardening = new CountDownLatch(1);
      final AtomicInteger attempts = new AtomicInteger();
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("attempt".equals(stage)) {
          attempts.incrementAndGet();
        } else if ("before-harden".equals(stage)) {
          hardening.countDown();
          awaitUninterrupted();
        }
      };
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx(NODES_PER_COMMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
        final long array = writer.insertArrayAsFirstChild().getNodeKey();
        for (int value = 0; attempts.get() == 0; value++) {
          writer.moveTo(array);
          writer.insertNumberValueAsFirstChild(value);
        }
        assertTrue(hardening.await(30, TimeUnit.SECONDS));
        final int before = files.modifications();
        final PageReference early = page();
        assertFalse(writer.getStorageEngineWriter().stageUncommittedOverflowPage(early), "taken while N hardens");
        assertInstanceOf(OverflowPage.class, early.getPage());
        assertEquals(before, files.modifications());
        goOn.countDown();
        writer.awaitPendingAsyncCommit();
        assertTrue(writer.getStorageEngineWriter().stageUncommittedOverflowPage(page()), "taken when N is durable");
        writer.rollback();
      }
    }
  }

  /**
   * The hardening of the revision before failed. A beacon may name it all the same, and a reopen finds
   * it then, so its pages stay as they are (TXN-705).
   */
  @Test
  @Verifies("TXN-703")
  void aPageHandedOverAfterAFailedHardeningStaysInMemory(@TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForceFaults files = ForceFaults.install(store); final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .build());
      final CountDownLatch ended = new CountDownLatch(1);
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("before-harden".equals(stage)) {
          awaitUninterrupted();
          files.arm(1, Loss.KEPT);
        } else if ("part-finished".equals(stage)) {
          ended.countDown();
        }
      };
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final JsonNodeTrx writer = session.beginNodeTrx(NODES_PER_COMMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
        final long array = writer.insertArrayAsFirstChild().getNodeKey();
        for (int value = 0; value < NODES_PER_COMMIT + 1; value++) {
          writer.moveTo(array);
          writer.insertNumberValueAsFirstChild(value);
        }
        goOn.countDown();
        assertTrue(ended.await(30, TimeUnit.SECONDS));
        assertTrue(files.fired());
        final int before = files.modifications();
        final PageReference early = page();
        assertFalse(writer.getStorageEngineWriter().stageUncommittedOverflowPage(early), "taken after N has failed");
        assertInstanceOf(OverflowPage.class, early.getPage());
        assertEquals(before, files.modifications());
        assertThrows(CommitOutcomeUnknownException.class, writer::awaitPendingAsyncCommit);
        writer.close();
      }
    }
  }

  private static PageReference page() {
    final PageReference reference = new PageReference();
    reference.setPage(new OverflowPage(new byte[VALUE_LENGTH]));
    return reference;
  }

  private void awaitUninterrupted() {
    try {
      assertTrue(goOn.await(60, TimeUnit.SECONDS));
    } catch (final InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(interrupted);
    }
  }

  /** Does not compress to a short value: every character depends on the ones before it. */
  private static String text(final int value) {
    final StringBuilder text = new StringBuilder(VALUE_LENGTH);
    long state = value + 1L;
    while (text.length() < VALUE_LENGTH) {
      state = state * 6_364_136_223_846_793_005L + 1_442_695_040_888_963_407L;
      text.append((char) ('!' + (state >>> 33) % 90));
    }
    return text.toString();
  }
}
