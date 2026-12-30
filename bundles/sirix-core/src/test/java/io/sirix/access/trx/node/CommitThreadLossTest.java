/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinPool.ForkJoinWorkerThreadFactory;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A pool that cannot start a thread, or loses one, below a commit (TXN-307, TXN-504, TXN-703).
 *
 * <p>
 * The counterexamples come from {@code docs/model-checking/pipeline/Pipeline.tla} and
 * {@code docs/model-checking/flush/Flush.tla}. Each case runs in its own JVM, because the pools of
 * a JVM keep their threads. Each test states the requirement and fails on the present code; set
 * {@code SIRIX_OPEN_FAULTS=true} to run them.
 */
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open faults, see docs/model-checking/README.md")
final class CommitThreadLossTest {

  private static final String RESOURCE = "resource";

  private static final String DONE = "case complete";

  /**
   * The pool queues the hardening of a revision and then fails to start a thread for it, so the
   * writer hardens the revision itself. Something else uses the pool, which runs the queued task at
   * the same time: both succeed. The pool thread is then descheduled until the next writer has
   * committed. What it publishes afterwards must not take the acknowledged revision back.
   */
  @Test
  @Verifies("TXN-703")
  void aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack(@TempDir final Path root) throws Exception {
    runWithFailedThreadStart(root, "overlapping-hardening");
  }

  /**
   * The submission fails in the same way, and the next writer commits in the background. A pool
   * starts a thread for a task only when the queue was empty before, and the task of the failed
   * submission is still there. The writer must not wait for a thread that nobody starts.
   */
  @Test
  @Verifies("TXN-703")
  void aCommitAfterAFailedSubmissionEnds(@TempDir final Path root) throws Exception {
    runWithFailedThreadStart(root, "next-hardening");
  }

  private static void runWithFailedThreadStart(final Path root, final String name) throws Exception {
    runInOwnJvm(root, name,
        List.of(
            "-Djava.util.concurrent.ForkJoinPool.common.threadFactory=" + ThreadOfFirstHardeningFails.class.getName(),
            "-Djava.util.concurrent.ForkJoinPool.common.parallelism=2"));
  }

  /**
   * A thread of the serializer pool dies before it takes its task. The writer reports the stalled
   * flush, and after its rollback and close another writer can commit.
   */
  @Test
  @Verifies("TXN-504")
  void aDeadSerializerDoesNotKeepTheWriter(@TempDir final Path root) throws Exception {
    runInOwnJvm(root, "serializer", List.of("--add-opens", "java.base/java.util.concurrent=ALL-UNNAMED",
        "-Dsirix.asyncFlush.stallTimeoutMillis=2000", "-Dsirix.asyncFlush.parallelism=2"));
  }

  private static void runInOwnJvm(final Path root, final String name, final List<String> options) throws Exception {
    final Path output = root.resolve("output.log");
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx1g", "-ea",
            "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens", "java.base/java.nio=ALL-UNNAMED"));
    command.addAll(options);
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), Child.class.getName(), name,
        root.toRealPath().resolve("db").toString()));
    final Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
    try {
      final boolean ended = child.waitFor(30, TimeUnit.SECONDS);
      final String log = Files.readString(output);
      assertTrue(ended, () -> "the case hangs: " + log);
      assertTrue(child.exitValue() == 0 && log.contains(DONE), () -> log);
    } finally {
      child.destroyForcibly();
      child.waitFor(10, TimeUnit.SECONDS);
    }
  }

  /**
   * Fails to start the thread for the first submitted hardening, as a JVM without memory for one
   * does. The pool starts no thread before that, so that no idle one takes the task.
   */
  public static final class ThreadOfFirstHardeningFails implements ForkJoinWorkerThreadFactory {

    private static final AtomicBoolean FAILED = new AtomicBoolean();

    @Override
    public @Nullable ForkJoinWorkerThread newThread(final ForkJoinPool pool) {
      if (FAILED.get()) {
        return ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
      }
      final boolean hardening =
          StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("runAsync")));
      if (hardening) {
        FAILED.set(true);
        throw new OutOfMemoryError("injected: unable to create native thread");
      }
      return null;
    }
  }

  /** A pool thread that ends before it registers with its pool. */
  private static final class DeadThread extends ForkJoinWorkerThread {

    private DeadThread(final ForkJoinPool pool) {
      super(pool);
    }

    @Override
    public void run() {
      // As after an OutOfMemoryError in the first allocation of the thread.
    }
  }

  /** The program of the own JVM. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] arguments) throws Exception {
      final Path store = Path.of(arguments[1]);
      createStore(store);
      if (arguments[0].equals("overlapping-hardening")) {
        hardeningsOverlap(store);
      } else if (arguments[0].equals("next-hardening")) {
        submissionFails(store);
      } else {
        serializerDies(store);
      }
      System.out.println(DONE);
      // The pool of a dead thread must not keep the process alive.
      Runtime.getRuntime().halt(0);
    }

    private static void submissionFails(final Path store) {
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if (stage.equals("before-submission") && !ThreadOfFirstHardeningFails.FAILED.get()) {
          // Runs what the caches submitted, so that the hardening finds an empty queue.
          assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
        }
      };
      try (final var database = Databases.openJsonDatabase(store);
          final var session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx(4, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          writer.insertArrayAsFirstChild();
          assertThrows(IllegalStateException.class, () -> insert(writer, 20), "the failure makes the writer terminal");
        }
        assertTrue(ThreadOfFirstHardeningFails.FAILED.get(), "the thread start failed");
        final long children = children(session);

        try (final JsonNodeTrx next = session.beginNodeTrx(4, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          insert(next, 20);
          next.commit();
        }
        assertEquals(children + 20, children(session));
      }
    }

    private static void hardeningsOverlap(final Path store) {
      final CountDownLatch hardened = new CountDownLatch(1);
      final CountDownLatch goOn = new CountDownLatch(1);
      pauseAfterTheHardeningOfAPoolThread(hardened, goOn);
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if (Thread.currentThread() instanceof ForkJoinWorkerThread) {
          return;
        }
        final boolean failed = ThreadOfFirstHardeningFails.FAILED.get();
        if (stage.equals("before-submission") && !failed) {
          assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
        } else if (stage.equals("before-harden") && failed && hardened.getCount() > 0) {
          Thread.ofPlatform().start(() -> ForkJoinPool.commonPool().execute(() -> {
          }));
          await(hardened);
        }
      };
      try (final var database = Databases.openJsonDatabase(store);
          final var session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx(4, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          writer.insertArrayAsFirstChild();
          assertThrows(IllegalStateException.class, () -> insert(writer, 20), "the failure makes the writer terminal");
        }
        final long children = children(session);
        try (final JsonNodeTrx next = session.beginNodeTrx()) {
          insert(next, 1);
          next.commit();
        }
        final int acknowledged = session.getMostRecentRevisionNumber();
        assertEquals(children + 1, children(session));
        goOn.countDown();
        assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
        System.out.println("acknowledged " + acknowledged + ", newest " + session.getMostRecentRevisionNumber());
        try (final JsonNodeTrx last = session.beginNodeTrx()) {
          insert(last, 1);
          last.commit();
        }
        assertEquals(children + 2, children(session), "both acknowledged commits are there");
      }
    }

    /** The last step of a hardening is a debug message; the pool thread stops in it. */
    private static void pauseAfterTheHardeningOfAPoolThread(final CountDownLatch hardened, final CountDownLatch goOn) {
      final var appender = new UnsynchronizedAppenderBase<ILoggingEvent>() {
        @Override
        protected void append(final ILoggingEvent event) {
          if (event.getMessage().endsWith("revision durable; cleanup finished")
              && Thread.currentThread() instanceof ForkJoinWorkerThread && hardened.getCount() > 0) {
            hardened.countDown();
            await(goOn);
          }
        }
      };
      appender.start();
      final Logger logger = (Logger) LoggerFactory.getLogger("io.sirix.access.trx.page.NodeStorageEngineWriter");
      logger.setLevel(Level.DEBUG);
      logger.setAdditive(false);
      logger.addAppender(appender);
    }

    private static void await(final CountDownLatch latch) {
      try {
        assertTrue(latch.await(20, TimeUnit.SECONDS));
      } catch (final InterruptedException interrupted) {
        throw new IllegalStateException(interrupted);
      }
    }

    private static void insert(final JsonNodeTrx writer, final int count) {
      for (int value = 0; value < count; value++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsFirstChild(value);
      }
    }

    private static void serializerDies(final Path store) throws Exception {
      final Field poolField =
          Class.forName("io.sirix.access.trx.page.NodeStorageEngineWriter").getDeclaredField("SNAPSHOT_FLUSH_POOL");
      poolField.setAccessible(true);
      final ForkJoinPool pool = (ForkJoinPool) poolField.get(null);
      final Field factory = ForkJoinPool.class.getDeclaredField("factory");
      factory.setAccessible(true);
      final Object healthy = factory.get(pool);
      final AtomicInteger requests = new AtomicInteger();
      factory.set(pool, (ForkJoinWorkerThreadFactory) owner -> requests.getAndIncrement() == 0
          ? new DeadThread(owner)
          : ((ForkJoinWorkerThreadFactory) healthy).newThread(owner));
      try (final var database = Databases.openJsonDatabase(store);
          final var session = database.beginResourceSession(RESOURCE)) {
        final JsonNodeTrx writer = session.beginNodeTrx(2_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
        Throwable reported = null;
        try {
          final long array = writer.insertArrayAsFirstChild().getNodeKey();
          for (int value = 0; value < 20_000; value++) {
            writer.moveTo(array);
            writer.insertNumberValueAsFirstChild(value);
          }
          writer.commit();
        } catch (final RuntimeException | Error stalled) {
          reported = stalled;
        }
        System.out.println("requests " + requests.get() + ", reported " + reported);
        for (int attempt = 0; attempt < 3 && !writer.isClosed(); attempt++) {
          try {
            writer.rollback();
          } catch (final RuntimeException | Error refused) {
            System.out.println("rollback: " + refused);
          }
          try {
            writer.close();
          } catch (final RuntimeException | Error refused) {
            System.out.println("close: " + refused);
          }
        }
        assertTrue(writer.isClosed(), "the writer cannot be closed");
        final CompletableFuture<Void> next = CompletableFuture.runAsync(() -> {
          try (final JsonNodeTrx successor = session.beginNodeTrx()) {
            successor.moveToDocumentRoot();
            if (successor.hasFirstChild()) {
              successor.moveToFirstChild();
              successor.remove();
            }
            successor.insertArrayAsFirstChild();
            successor.commit();
          }
        });
        next.get(20, TimeUnit.SECONDS);
      }
    }

    private static long children(final JsonResourceSession session) {
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        return reader.getChildCount();
      }
    }

    private static void createStore(final Path store) {
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final var database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .hashType(HashType.NONE)
                                                     .storeDiffs(false)
                                                     .buildPathSummary(false)
                                                     .build());
      }
    }
  }
}
