package io.sirix.access.trx.node;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.CommitStallTime;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.DurabilityFence;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ModelTrace;
import io.sirix.io.fault.OwnJvm;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinPool.ForkJoinWorkerThreadFactory;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes the traces against which {@code docs/model-checking/pipeline/Pipeline.tla} is checked: a
 * writer that commits three revisions in the background, its end, and an ordinary commit of the
 * next writer, with threads of the common pool that fail to start or die. Each case has its own
 * JVM, because the pool takes its thread factory from a system property.
 */
@EnabledIfEnvironmentVariable(named = "SIRIX_MODEL_TRACES", matches = ".+",
    disabledReason = "writes traces for docs/model-checking")
final class PipelineModelTraceTest {

  private static final String RESOURCE = "resource";

  private static final int BACKGROUND_COMMITS = 3;

  @ParameterizedTest
  @ValueSource(strings = {"ordinary", "start-fails", "start-fails-overlap", "worker-dies", "force-fails",
      "stands-before", "stands-hardening", "goes-on-hardened", "goes-on-published"})
  void trace(final String name, @TempDir final Path root) throws Exception {
    OwnJvm.run(root, 60,
        OwnJvm.command(Child.class,
            List.of("-Djava.util.concurrent.ForkJoinPool.common.threadFactory=" + FaultyThreads.class.getName(),
                "-Djava.util.concurrent.ForkJoinPool.common.parallelism=2",
                "-D" + CommitStallTime.PROPERTY + "=" + (name.startsWith("stands") || name.startsWith("goes-on")
                    ? 1_500
                    : 30_000)),
            name, root.toRealPath().resolve("db").toString()));
  }

  /** Starts, refuses or loses the thread of the first submitted hardening. */
  public static final class FaultyThreads implements ForkJoinWorkerThreadFactory {

    private static volatile String next = "";

    @Override
    public @Nullable ForkJoinWorkerThread newThread(final ForkJoinPool pool) {
      final String fault = next;
      if (fault.equals("none") || (fault.equals("fail") || fault.equals("die")) && !isSubmission()) {
        // An idle thread of earlier work would take the hardening and hide the fault.
        return null;
      }
      if (fault.isEmpty()) {
        return ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
      }
      next = "up";
      return switch (fault) {
        case "fail" -> {
          Child.emit("StartFails");
          throw new OutOfMemoryError("injected: unable to create native thread");
        }
        case "die" -> new ForkJoinWorkerThread(pool) {
          @Override
          public void run() {
            Child.emit("WorkerDies");
          }
        };
        default -> ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
      };
    }

    private static boolean isSubmission() {
      return StackWalker.getInstance()
                        .walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("runAsync")));
    }
  }

  /** The program of the own JVM. */
  public static final class Child {

    private static final List<Map<String, Object>> EVENTS = new ArrayList<>();

    private static Path dataFile;

    private static JsonResourceSession session;

    private static Semaphore permit;

    private static boolean writerIsOpen;

    private static final AtomicBoolean STANDS = new AtomicBoolean();

    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private static final CountDownLatch PART_FINISHED = new CountDownLatch(1);

    private static final CountDownLatch LOOKED_AGAIN = new CountDownLatch(1);

    private Child() {}

    /** Appends one event with what the session, the writer and the file hold now. */
    static synchronized void emit(final String name) {
      if (session == null) {
        return;
      }
      final Map<String, Object> state = new LinkedHashMap<>();
      state.put("who", Thread.currentThread() instanceof ForkJoinWorkerThread
          ? "pool"
          : "user");
      state.put("permit", permit.availablePermits());
      state.put("head", session.getMostRecentRevisionNumber() - 1);
      state.put("beacon", ModelTrace.newestBeacon(session.getResourceConfig()) - 1);
      state.put("fenced", DurabilityFence.ofFile(dataFile).isFenced());
      EVENTS.add(ModelTrace.event(name, state));
    }

    public static void main(final String[] arguments) throws Exception {
      final String name = arguments[0];
      final Path store = Path.of(arguments[1]);
      FaultyThreads.next = name.equals("ordinary") || name.equals("force-fails") || name.startsWith("stands")
          || name.startsWith("goes-on")
              ? ""
              : "none";
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final var database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .storeDiffs(true)
                                                     .buildPathSummary(false)
                                                     .build());
        try (final var opened = database.beginResourceSession(RESOURCE); final var writer = opened.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          writer.commit();
          dataFile = ModelTrace.dataFile(opened.getResourceConfig());
        }
      }
      final ForceFaults faults = name.equals("force-fails")
          ? ForceFaults.install(store)
          : null;
      final CountDownLatch hardened = new CountDownLatch(name.equals("start-fails-overlap")
          ? 1
          : 0);
      final CountDownLatch goOn = new CountDownLatch(1);
      if (name.equals("start-fails-overlap")) {
        pausePoolThreadAfterHardening(hardened, goOn);
      }
      assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
      try (final var database = Databases.openJsonDatabase(store);
          final var opened = database.beginResourceSession(RESOURCE)) {
        final int[] submissions = new int[1];
        final boolean[] published = new boolean[1];
        // The thread goes on between the look of a waiting call and its decision to give the part up.
        final boolean goesOn = name.startsWith("goes-on");
        AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
          final boolean pool = Thread.currentThread() instanceof ForkJoinWorkerThread;
          switch (stage) {
            case "attempt" -> emit("Write");
            case "before-submission" -> {
              if (submissions[0] == 0) {
                assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
              }
              emit("Phase1");
              if (++submissions[0] == 1) {
                if (name.startsWith("start-fails")) {
                  FaultyThreads.next = "fail";
                } else if (name.equals("worker-dies")) {
                  FaultyThreads.next = "die";
                } else if (faults != null) {
                  faults.arm(1, ForceFaults.Loss.LOST);
                }
              }
            }
            case "before-harden" -> {
              published[0] = false;
              emit(pool
                  ? "Take"
                  : "Foreground");
              if (!pool && hardened.getCount() > 0) {
                emit("OtherStartsWorker");
                final CountDownLatch used = new CountDownLatch(1);
                Thread.ofPlatform().start(() -> ForkJoinPool.commonPool().execute(used::countDown));
                await(used);
                awaitTheQueuedTask(hardened);
              }
              standStillOnce(pool && name.equals("stands-before"));
            }
            case "hardened" ->
              standStillOnce(pool && (name.equals("stands-hardening") || name.equals("goes-on-hardened")));
            case "after-publication" -> {
              published[0] = true;
              emit(writerIsOpen
                  ? "Published"
                  : "SecondCommit");
              standStillOnce(pool && name.equals("goes-on-published"));
            }
            case "before-pending-root-cleanup" -> {
              if (!published[0]) {
                emit("HardenFailed");
              }
            }
            case "before-diff-publication" -> {
              if (writerIsOpen || pool) {
                emit("WriterClosed");
              }
            }
            case "part-finished" -> {
              if (pool) {
                emit("PartFinished");
              }
              PART_FINISHED.countDown();
              if (goesOn) {
                // The slot comes back after the call has looked again.
                await(LOOKED_AGAIN);
              }
            }
            case "slot-give-up" -> {
              if (goesOn) {
                emit("GoesOn");
                RELEASE.countDown();
                await(PART_FINISHED);
              }
            }
            case "slot-look" -> {
              if (RELEASE.getCount() == 0) {
                LOOKED_AGAIN.countDown();
              }
            }
            default -> {
            }
          }
        };
        final JsonNodeTrx writer = opened.beginNodeTrx(4, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
        final Field field = AbstractNodeTrxImpl.class.getDeclaredField("asyncCommitPermit");
        field.setAccessible(true);
        permit = (Semaphore) field.get(writer);
        writerIsOpen = true;
        session = opened;
        try {
          int value = 0;
          while (submissions[0] < BACKGROUND_COMMITS) {
            insert(writer, value++);
          }
          insert(writer, value);
          emit("Write");
        } catch (final RuntimeException | Error reported) {
          System.out.println("reported: " + reported);
          if (name.startsWith("stands")) {
            emit("GivenUp");
          }
        }
        end(writer);
        if (!writer.isClosed()) {
          emit("CloseRefused");
          emit("GoesOn");
          RELEASE.countDown();
          while (!writer.isClosed()) {
            TimeUnit.MILLISECONDS.sleep(20);
            end(writer);
          }
        }
        writerIsOpen = false;
        emit("Closed");
        final JsonNodeTrx second;
        try {
          second = opened.beginNodeTrx();
        } catch (final RuntimeException refused) {
          System.out.println("refused: " + refused);
          emit("Refused");
          finish(name);
          return;
        }
        emit("NewWriter");
        insert(second, 0);
        second.commit();
        writerIsOpen = true;
        if (goOn.getCount() > 0 && name.equals("start-fails-overlap")) {
          goOn.countDown();
          assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
        }
        finish(name);
      }
    }

    private static void finish(final String name) throws IOException {
      ModelTrace.write("pipeline", name, EVENTS);
      Runtime.getRuntime().halt(0);
    }

    /** Until a pool thread stands behind its hardening or the pool has nothing left to run. */
    private static void awaitTheQueuedTask(final CountDownLatch hardened) {
      final ForkJoinPool pool = ForkJoinPool.commonPool();
      while (hardened.getCount() > 0 && (pool.hasQueuedSubmissions() || !pool.isQuiescent())) {
        Thread.onSpinWait();
      }
    }

    private static void standStillOnce(final boolean stands) {
      if (stands && STANDS.compareAndSet(false, true)) {
        emit("Stands");
        await(RELEASE);
      }
    }

    private static void end(final JsonNodeTrx writer) {
      try {
        writer.rollback();
      } catch (final RuntimeException | Error reported) {
        System.out.println("rollback: " + reported);
      }
      try {
        writer.close();
      } catch (final RuntimeException | Error reported) {
        System.out.println("close: " + reported);
      }
    }

    private static void insert(final JsonNodeTrx writer, final int value) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertNumberValueAsFirstChild(value);
    }

    /** The last step of a hardening is a debug message; the pool thread stops in it. */
    private static void pausePoolThreadAfterHardening(final CountDownLatch hardened, final CountDownLatch goOn) {
      final var appender = new UnsynchronizedAppenderBase<ILoggingEvent>() {
        @Override
        protected void append(final ILoggingEvent event) {
          if (event.getMessage().endsWith("revision durable; cleanup finished")
              && Thread.currentThread() instanceof ForkJoinWorkerThread && FaultyThreads.next.equals("up")
              && hardened.getCount() > 0) {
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
  }
}
