/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.Query;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.jdm.Sequence;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-914 beside a timed commit: the first check of a live writer's root moves the writer's cursor,
 * and a timed commit replaces what that cursor reads from without a new mutation sequence. The
 * check has to wait for the commit, and neither fails nor keeps an answer that it read in between.
 */
@Isolated
@Verifies("TXN-914")
final class TimedCommitRootCheckTest {

  private static final String[] SOURCE = {"[]"};
  /** Left to the document if the root is an array; an answer of its own means that it is none. */
  private static final PredicateNode COMPARISON = new PredicateNode.NumCmp("a", "eq", 1L);

  @TempDir
  private Path directory;

  @AfterEach
  void removeHook() {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
  }

  @Test
  @Timeout(60)
  void theFirstRootCheckWaitsForATimedCommit() throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','[{\"a\":1},{\"a\":2}]')").evaluate(context);
      final CountDownLatch replacing = new CountDownLatch(1);
      final CountDownLatch resume = new CountDownLatch(1);
      final AtomicBoolean held = new AtomicBoolean();
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if (stage.equals("before-successor") && held.compareAndSet(false, true)) {
          replacing.countDown();
          awaitUninterrupted(resume);
        }
      };
      try (
          final JsonResourceSession session =
              ((JsonDBCollection) store.lookup("db")).getDatabase().beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx(20, TimeUnit.MILLISECONDS)) {
        final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(writer, 1);
        final FutureTask<Sequence> check =
            new FutureTask<>(() -> executor.executePredicateCount(null, SOURCE, COMPARISON));
        final Thread caller = new Thread(check, "root-check");
        try {
          final long cursor = writer.getNodeKey();
          final long state = writer.getMutationSequence();
          assertTrue(replacing.await(30, TimeUnit.SECONDS), "fixture: no timed commit");
          caller.start();
          // The lock of a transaction is waited for with a time limit.
          while (!check.isDone() && caller.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
          }
          final boolean early = check.isDone();
          resume.countDown();
          assertNull(check.get(30, TimeUnit.SECONDS), "the root is an array");
          assertFalse(early, "the check read the writer in the middle of its commit");
          assertEquals(cursor, writer.getNodeKey());
          assertEquals(state, writer.getMutationSequence(), "fixture: a timed commit is no change");
          assertNull(executor.executePredicateCount(null, SOURCE, COMPARISON), "the answer that was kept");
        } finally {
          resume.countDown();
          caller.join();
          executor.close();
        }
      }
    }
  }

  @Test
  void anAnswerReadAcrossAChangeIsNotKept() throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','[{\"a\":1}]')").evaluate(context);
      try (
          final JsonResourceSession session =
              ((JsonDBCollection) store.lookup("db")).getDatabase().beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final AtomicInteger roots = new AtomicInteger();
        final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(changingAtItsFirstRoot(writer, roots), 1);
        try {
          final int[] expectedRoots = {1, 2, 2};
          for (final int expected : expectedRoots) {
            assertNull(executor.executePredicateCount(null, SOURCE, COMPARISON));
            assertEquals(expected, roots.get(), "moves to the document root so far");
          }
        } finally {
          executor.close();
        }
      }
    }
  }

  /** The writer, whose sequence goes on while it is at the document root for the first time. */
  private static JsonNodeTrx changingAtItsFirstRoot(final JsonNodeTrx writer, final AtomicInteger roots) {
    return (JsonNodeTrx) Proxy.newProxyInstance(JsonNodeTrx.class.getClassLoader(), new Class<?>[] {JsonNodeTrx.class},
        (_, method, arguments) -> {
          if (method.getName().equals("moveToDocumentRoot")) {
            roots.incrementAndGet();
          }
          final Object result = method.invoke(writer, arguments);
          return method.getName().equals("getMutationSequence")
              ? (Long) result + Math.min(roots.get(), 1)
              : result;
        });
  }

  private static void awaitUninterrupted(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(50, TimeUnit.SECONDS));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
