/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A {@code revertTo} that fails at any of its reads (TXN-403). It has given up the staged state of
 * the transaction by then, so nothing is left to commit, and a rollback brings back a usable
 * writer.
 */
@Isolated
final class FailedRevertConformanceTest {

  private static final int NEWEST = 4;

  private static final int TARGET = 2;

  /** Counts down with each read; the read that reaches zero fails. Not armed when negative. */
  private final AtomicInteger readsUntilFailure = new AtomicInteger(-1);

  private boolean failed;

  @AfterEach
  void tearDown() throws ReflectiveOperationException {
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  /** What the owner does after the failure. */
  private enum Then {
    ROLLBACK {
      @Override
      void run(final ResourceSession<?, ?> session, final NodeTrx writer) {
        writer.rollback();
        commit(writer);
        writer.close();
      }
    },
    REVERT_AFTER_ROLLBACK {
      @Override
      void run(final ResourceSession<?, ?> session, final NodeTrx writer) {
        writer.rollback();
        writer.revertTo(NEWEST);
        commit(writer);
        writer.close();
      }
    },
    CLOSE {
      @Override
      void run(final ResourceSession<?, ?> session, final NodeTrx writer) {
        writer.close();
        try (final NodeTrx next = session.beginNodeTrx()) {
          commit(next);
        }
      }
    };

    abstract void run(ResourceSession<?, ?> session, NodeTrx writer);

    private static void commit(final NodeTrx writer) {
      FaultedStore.insert(writer, 99);
      writer.commit();
    }
  }

  @ParameterizedTest
  @EnumSource(Then.class)
  @Verifies("TXN-403")
  void aFailedRevertLeavesNothingToCommit(final Then then, @TempDir final Path root) throws Exception {
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (method, _, result) -> read(method.getName(), result),
        (method, _, result) -> read(method.getName(), result));
    int failures = 0;
    for (final Flavor flavor : Flavor.values()) {
      final List<String> contents = withoutARevert(root.toRealPath().resolve(flavor + "-reference"), flavor);
      for (int failing = 1;; failing++) {
        failed = false;
        failOneRead(root.toRealPath().resolve(flavor + "-" + failing), flavor, failing, then, contents);
        if (!failed) {
          break;
        }
        failures++;
      }
    }
    assertTrue(failures > Flavor.values().length, "a revert reads more than one page");
  }

  private void failOneRead(final Path store, final Flavor flavor, final int failing, final Then then,
      final List<String> contents) {
    final String when = flavor + ", read " + failing;
    FaultedStore.create(store, flavor, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      fill(session);
      final NodeTrx writer = session.beginNodeTrx();
      Databases.clearGlobalCaches();
      readsUntilFailure.set(failing);
      try {
        writer.revertTo(TARGET);
      } catch (final RuntimeException refused) {
        assertTrue(failed, () -> when + ": " + refused);
      } finally {
        readsUntilFailure.set(-1);
      }
      if (!failed) {
        writer.rollback();
        writer.close();
        return;
      }
      assertThrows(RuntimeException.class, writer::commit, when);
      assertThrows(Throwable.class, () -> FaultedStore.insert(writer, 98), when);
      assertThrows(RuntimeException.class, writer::commit, when);
      assertEquals(NEWEST, session.getMostRecentRevisionNumber(), when);
      assertTrue(Files.exists(((InternalResourceSession<?, ?>) session).getCommitFile()),
          () -> when + ": the next writer has to look for what this one left in the files");
      then.run(session, writer);
      assertHistory(session, contents, when);
    }
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertHistory(session, contents, when + ", reopened");
    }
  }

  private static void assertHistory(final ResourceSession<?, ?> session, final List<String> contents,
      final String when) {
    assertEquals(NEWEST + 1, session.getMostRecentRevisionNumber(), when);
    for (int revision = 1; revision <= NEWEST; revision++) {
      assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision), when);
    }
    assertEquals(contents.get(NEWEST), FaultedStore.content(session, NEWEST + 1), when);
  }

  /** The contents of the revisions of a store whose owner never tried to revert. */
  private static List<String> withoutARevert(final Path store, final Flavor flavor) {
    final List<String> contents = new ArrayList<>();
    FaultedStore.create(store, flavor, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      fill(session);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, 99);
        writer.commit();
      }
      for (int revision = 1; revision <= NEWEST + 1; revision++) {
        contents.add(FaultedStore.content(session, revision));
      }
    }
    return contents;
  }

  private static void fill(final ResourceSession<?, ?> session) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      for (int revision = session.getMostRecentRevisionNumber() + 1; revision <= NEWEST; revision++) {
        FaultedStore.insert(writer, revision);
        writer.commit();
      }
    }
  }

  private Object read(final String method, final Object result) {
    if (method.startsWith("read") && readsUntilFailure.get() > 0 && readsUntilFailure.decrementAndGet() == 0) {
      failed = true;
      throw new SirixIOException("injected failure of " + method);
    }
    return result;
  }
}
