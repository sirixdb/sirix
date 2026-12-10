/*
 * Copyright (c) 2024, SirixDB Contributors
 * All rights reserved.
 */
package io.sirix.service.json.shredder;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.service.json.serialize.JsonSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Corner-case coverage for {@link ParallelJsonShredder}: ordering, the all-or-nothing rollback
 * contract, fail-fast collision detection, reader lifecycle, and argument validation. The
 * happy-path test also exercises real concurrency (many partitions, default pool).
 */
final class ParallelJsonShredderTest {

  private static final Path DB_PATH = JsonTestHelper.PATHS.PATH1.getFile();
  private static final String BASE = "records";

  private static final Function<String, ResourceConfiguration> CONFIG =
      name -> ResourceConfiguration.newBuilder(name).build();

  private Database<JsonResourceSession> database;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.createJsonDatabase(new DatabaseConfiguration(DB_PATH));
    database = Databases.openJsonDatabase(DB_PATH);
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.close();
    }
    JsonTestHelper.deleteEverything();
  }

  // ---------------------------------------------------------------------------------------------
  // Happy path + ordering
  // ---------------------------------------------------------------------------------------------

  @Test
  void shardsEachPartitionIntoItsOwnResourceInOrder() {
    final int n = 17; // > cores, so the pool actually queues/parallelises and order can't be luck
    final List<Callable<JsonReader>> parts = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      parts.add(readerOf("[{\"shard\":" + i + "}]"));
    }

    final List<String> names = ParallelJsonShredder.shredPartitioned(database, parts, BASE, CONFIG, 1024, 0);

    assertEquals(n, names.size());
    assertEquals(n, database.listResources().size());
    for (int i = 0; i < n; i++) {
      assertEquals(BASE + "-" + i, names.get(i), "partition i must map to resource baseName-i");
      assertEquals("[{\"shard\":" + i + "}]", serialize(names.get(i)),
          "resource baseName-i must hold exactly partition i's content (order preserved)");
    }
  }

  @Test
  void singlePartitionProducesOneResource() {
    final List<String> names =
        ParallelJsonShredder.shredPartitioned(database, List.of(readerOf("[1,2,3]")), BASE, CONFIG, 0, 1);
    assertEquals(List.of("records-0"), names);
    assertEquals("[1,2,3]", serialize("records-0"));
  }

  @Test
  void emptyPartitionsIsANoOp() {
    final List<String> names = ParallelJsonShredder.shredPartitioned(database, List.of(), BASE, CONFIG, 0, 4);
    assertTrue(names.isEmpty());
    assertEquals(0, database.listResources().size());
  }

  @Test
  void concurrencyOverridesAreClamped() {
    // maxConcurrency far above the partition count, and the <=0 "use all cores" path, must both work.
    // Distinct base names keep the two runs on the same database without interfering.
    assertEquals(
        3, ParallelJsonShredder
                               .shredPartitioned(database, List.of(readerOf("[1]"), readerOf("[2]"), readerOf("[3]")),
                                   "hi", CONFIG, 0, 9999)
                               .size());
    assertEquals(
        3, ParallelJsonShredder
                               .shredPartitioned(database, List.of(readerOf("[1]"), readerOf("[2]"), readerOf("[3]")),
                                   "lo", CONFIG, 0, -5)
                               .size());
    assertEquals(6, database.listResources().size());
  }

  // ---------------------------------------------------------------------------------------------
  // Atomicity / rollback
  // ---------------------------------------------------------------------------------------------

  @Test
  void anyPartitionFailureRollsBackEveryCreatedResource() {
    final List<Callable<JsonReader>> parts = Arrays.asList(readerOf("[{\"shard\":0}]"), () -> {
      throw new IOException("boom in partition 1");
    }, // worker-time failure
        readerOf("[{\"shard\":2}]"));

    final SirixException ex = assertThrows(SirixException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, parts, BASE, CONFIG, 0, 4));
    // original cause is preserved
    assertInstanceOf(IOException.class, rootCause(ex));

    // All-or-nothing: not a single resource survives — including the partitions that DID shred fine.
    assertFalse(database.existsResource("records-0"), "successfully-shredded shard must be rolled back");
    assertFalse(database.existsResource("records-1"));
    assertFalse(database.existsResource("records-2"));
    assertEquals(0, database.listResources().size());
  }

  @Test
  void nullReaderFromPartitionRollsBack() {
    final List<Callable<JsonReader>> parts = Arrays.asList(readerOf("[1]"), () -> null);
    assertThrows(SirixException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, parts, BASE, CONFIG, 0, 2));
    assertEquals(0, database.listResources().size());
  }

  @Test
  void interruptionWaitsForWorkerTerminationBeforeRollback() throws Exception {
    final CountDownLatch workerEntered = new CountDownLatch(1);
    final CountDownLatch workerWasInterrupted = new CountDownLatch(1);
    final CountDownLatch releaseWorker = new CountDownLatch(1);
    final AtomicReference<Throwable> callerFailure = new AtomicReference<>();
    final AtomicBoolean callerInterruptRestored = new AtomicBoolean();
    final AtomicReference<Boolean> rollbackInterruptStatus = new AtomicReference<>();
    final Database<JsonResourceSession> interruptObservingDatabase =
        observeRemoveInterruptStatus(database, rollbackInterruptStatus);

    final Callable<JsonReader> interruptionIgnoringPartition = () -> {
      workerEntered.countDown();
      boolean released = false;
      while (!released) {
        try {
          released = releaseWorker.await(5, TimeUnit.SECONDS);
        } catch (final InterruptedException ignored) {
          workerWasInterrupted.countDown();
        }
      }
      return new JsonReader(new StringReader("[1]"));
    };

    final Thread caller = new Thread(() -> {
      try {
        ParallelJsonShredder.shredPartitioned(interruptObservingDatabase, List.of(interruptionIgnoringPartition), BASE,
            CONFIG, 0, 1);
      } catch (final Throwable failure) {
        callerFailure.set(failure);
      } finally {
        callerInterruptRestored.set(Thread.currentThread().isInterrupted());
      }
    }, "parallel-shred-interrupted-caller");

    caller.start();
    try {
      assertTrue(workerEntered.await(5, TimeUnit.SECONDS), "worker did not enter its partition factory");
      caller.interrupt();
      assertTrue(workerWasInterrupted.await(5, TimeUnit.SECONDS), "worker did not receive cancellation");

      // The caller must remain inside the executor-termination ownership fence while the worker is
      // live. In particular, the resource must not be removed before the worker relinquishes it.
      assertTrue(waitForThreadState(caller, Thread.State.TIMED_WAITING, TimeUnit.SECONDS.toMillis(5)),
          "caller never waited for executor termination while an interruption-ignoring worker was live");
      assertTrue(database.existsResource("records-0"), "rollback removed a resource underneath a live worker");
    } finally {
      releaseWorker.countDown();
    }

    caller.join(TimeUnit.SECONDS.toMillis(5));
    assertFalse(caller.isAlive(), "caller did not finish after the worker was released");
    assertInstanceOf(SirixException.class, callerFailure.get());
    assertInstanceOf(InterruptedException.class, rootCause(callerFailure.get()));
    assertEquals(Boolean.FALSE, rollbackInterruptStatus.get(),
        "rollback must run with interruption consumed so database cleanup cannot abort early");
    assertTrue(callerInterruptRestored.get(), "caller interrupt status must be restored after safe rollback");
    assertFalse(database.existsResource("records-0"), "resource must be rolled back after the worker terminates");
    assertEquals(0, database.listResources().size());
  }

  // ---------------------------------------------------------------------------------------------
  // Fail-fast: collision + config integrity (no mutation)
  // ---------------------------------------------------------------------------------------------

  @Test
  void existingResourceNameFailsFastWithoutTouchingAnything() {
    // Pre-existing resource that collides with records-1.
    database.createResource(ResourceConfiguration.newBuilder("records-1").build());

    final List<Callable<JsonReader>> parts = List.of(readerOf("[0]"), readerOf("[1]"), readerOf("[2]"));
    assertThrows(IllegalStateException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, parts, BASE, CONFIG, 0, 4));

    // No new resources, and the pre-existing one is untouched.
    assertFalse(database.existsResource("records-0"));
    assertFalse(database.existsResource("records-2"));
    assertTrue(database.existsResource("records-1"));
    assertEquals(1, database.listResources().size());
  }

  @Test
  void configFactoryNameMismatchFailsAndRollsBack() {
    // A config whose name does not match the requested resource would silently write the wrong files.
    final Function<String, ResourceConfiguration> badConfig =
        name -> ResourceConfiguration.newBuilder("totally-different").build();
    final List<Callable<JsonReader>> parts = List.of(readerOf("[1]"), readerOf("[2]"));
    assertThrows(SirixException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, parts, BASE, badConfig, 0, 2));
    assertEquals(0, database.listResources().size());
  }

  // ---------------------------------------------------------------------------------------------
  // Argument validation
  // ---------------------------------------------------------------------------------------------

  @Test
  void nullArgumentsRejected() {
    final List<Callable<JsonReader>> ok = List.of(readerOf("[1]"));
    assertThrows(NullPointerException.class, () -> ParallelJsonShredder.shredPartitioned(null, ok, BASE, CONFIG, 0, 1));
    assertThrows(NullPointerException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, null, BASE, CONFIG, 0, 1));
    assertThrows(NullPointerException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, ok, null, CONFIG, 0, 1));
    assertThrows(NullPointerException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, ok, BASE, null, 0, 1));
  }

  @Test
  void nullPartitionEntryRejected() {
    final List<Callable<JsonReader>> parts = Arrays.asList(readerOf("[1]"), null);
    assertThrows(NullPointerException.class,
        () -> ParallelJsonShredder.shredPartitioned(database, parts, BASE, CONFIG, 0, 2));
    assertEquals(0, database.listResources().size(), "a null entry must abort before any resource is created");
  }

  // ---------------------------------------------------------------------------------------------
  // Reader lifecycle
  // ---------------------------------------------------------------------------------------------

  @Test
  void partitionReadersAreClosed() {
    final AtomicBoolean closed = new AtomicBoolean(false);
    final Callable<JsonReader> tracked = () -> new JsonReader(new StringReader("[1]") {
      @Override
      public void close() {
        closed.set(true);
        super.close();
      }
    });
    ParallelJsonShredder.shredPartitioned(database, List.of(tracked), BASE, CONFIG, 0, 1);
    assertTrue(closed.get(), "the partition's JsonReader must be closed by the shredder");
  }

  @Test
  void configuredAutoCommitThresholdPublishesIntermediateRevisions() {
    ParallelJsonShredder.shredPartitioned(database, List.of(readerOf("[1,2,3,4]")), BASE, CONFIG, 1, 1);
    assertEquals("[1,2,3,4]", serialize("records-0"));
    try (final JsonResourceSession session = database.beginResourceSession("records-0")) {
      assertTrue(session.getMostRecentRevisionNumber() > 1,
          "a positive node threshold must publish intermediate revisions before the final commit");
    }
  }

  @Test
  void interruptedWorkerReleasesItsSessionAfterFactoryOrReaderFailure() {
    for (final boolean factoryFailure : new boolean[] {true, false}) {
      final IOException injected = new IOException("cancelled input");
      final AtomicBoolean readerClosed = new AtomicBoolean();
      final Callable<JsonReader> partition = () -> {
        if (factoryFailure) {
          Thread.currentThread().interrupt();
          throw injected;
        }
        return new JsonReader(new StringReader("[1]")) {
          @Override
          public JsonToken peek() throws IOException {
            Thread.currentThread().interrupt();
            throw injected;
          }

          @Override
          public void close() throws IOException {
            readerClosed.set(true);
            super.close();
          }
        };
      };
      final RuntimeException failure = assertThrows(RuntimeException.class,
          () -> ParallelJsonShredder.shredPartitioned(database, List.of(partition), BASE, CONFIG, 0, 1));
      if (factoryFailure) {
        assertInstanceOf(SirixException.class, failure);
      } else {
        assertInstanceOf(UncheckedIOException.class, failure);
      }
      assertSame(injected, failure.getCause(), "cancellation must preserve the input failure");
      assertEquals(0, injected.getSuppressed().length, "interruption must not prevent session retirement");
      assertFalse(database.existsResource("records-0"), "terminated workers must permit resource removal");
      assertEquals(!factoryFailure, readerClosed.get());
      assertFalse(Thread.currentThread().isInterrupted(), "worker cancellation must not interrupt the caller");
    }
  }

  @Test
  void workerOwnsItsResourceWhileOpeningTheInput() {
    final Callable<JsonReader> partition = () -> {
      assertThrows(IllegalStateException.class, () -> database.removeResource("records-0"),
          "a resource must remain protected while its worker opens an input");
      return new JsonReader(new StringReader("[1]"));
    };
    ParallelJsonShredder.shredPartitioned(database, List.of(partition), BASE, CONFIG, 0, 1);
    assertEquals("[1]", serialize("records-0"));
  }

  // ---------------------------------------------------------------------------------------------
  // Before-final-commit hook
  // ---------------------------------------------------------------------------------------------

  @Test
  void aBeforeCommitHookWritesIntoEachShardsOnlyRevision() {
    final AtomicInteger calls = new AtomicInteger();
    final List<String> names = List.of("records-0", "records-1");
    ParallelJsonShredder.shred(database, names, List.of(readerOf("[1]"), readerOf("[2]")), CONFIG, 0, 2,
        AfterCommitState.KEEP_OPEN, wtx -> {
          calls.incrementAndGet();
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          wtx.insertNumberValueAsLastChild(99);
        });

    assertEquals(2, calls.get(), "the hook runs once per resource");
    for (int i = 0; i < names.size(); i++) {
      assertEquals("[" + (i + 1) + ",99]", serialize(names.get(i)),
          "the hook's write is in the resource with the shard's content");
      try (final JsonResourceSession session = database.beginResourceSession(names.get(i))) {
        assertEquals(1, session.getMostRecentRevisionNumber(), "content and hook write share the one commit");
      }
    }
  }

  @Test
  void aFailingBeforeCommitHookRollsBackEveryCreatedResource() {
    // A runtime failure keeps its type (the first worker failure is rethrown as-is).
    final IllegalStateException ex = assertThrows(IllegalStateException.class,
        () -> ParallelJsonShredder.shred(database, List.of("records-0", "records-1"),
            List.of(readerOf("[1]"), readerOf("[2]")), CONFIG, 0, 2, AfterCommitState.KEEP_OPEN, wtx -> {
              throw new IllegalStateException("hook failed");
            }));

    assertEquals("hook failed", ex.getMessage());
    assertEquals(0, database.listResources().size(), "a failing hook rolls back every created resource");
  }

  @Test
  void aNullHookIsRefusedBeforeAnyResourceIsCreated() {
    assertThrows(NullPointerException.class, () -> ParallelJsonShredder.shred(database, List.of("records-0"),
        List.of(readerOf("[1]")), CONFIG, 0, 1, AfterCommitState.KEEP_OPEN, null));
    assertEquals(0, database.listResources().size());
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private static Callable<JsonReader> readerOf(final String json) {
    return () -> new JsonReader(new StringReader(json));
  }

  @SuppressWarnings("unchecked")
  private static Database<JsonResourceSession> observeRemoveInterruptStatus(
      final Database<JsonResourceSession> delegate, final AtomicReference<Boolean> observedStatus) {
    return (Database<JsonResourceSession>) Proxy.newProxyInstance(Database.class.getClassLoader(),
        new Class<?>[] {Database.class}, (proxy, method, args) -> {
          if ("removeResource".equals(method.getName())) {
            observedStatus.compareAndSet(null, Thread.currentThread().isInterrupted());
          }
          try {
            return method.invoke(delegate, args);
          } catch (final InvocationTargetException invocationFailure) {
            throw invocationFailure.getCause();
          }
        });
  }

  private static boolean waitForThreadState(final Thread thread, final Thread.State expected,
      final long timeoutMillis) {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    while (thread.isAlive() && System.nanoTime() < deadline) {
      if (thread.getState() == expected) {
        return true;
      }
      Thread.onSpinWait();
    }
    return thread.isAlive() && thread.getState() == expected;
  }

  private String serialize(final String resourceName) {
    try (final JsonResourceSession session = database.beginResourceSession(resourceName)) {
      final StringWriter writer = new StringWriter();
      new JsonSerializer.Builder(session, writer).build().call();
      return writer.toString();
    }
  }

  private static Throwable rootCause(Throwable t) {
    while (t.getCause() != null && t.getCause() != t) {
      t = t.getCause();
    }
    return t;
  }
}
