package io.sirix.access.trx.page;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.NodeStorageEngineWriter.SnapshotAppendExecutor;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ModelTrace;
import io.sirix.io.fault.ObservedHandler;
import io.sirix.io.fault.OwnJvm;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Writes the traces against which {@code docs/model-checking/flush/Flush.tla} is checked: the
 * background flushes of one writer with threads that fail to start or die, then its rollback and
 * close. Each case has its own JVM, because it damages the pools that all writers share.
 */
@EnabledIfEnvironmentVariable(named = "SIRIX_MODEL_TRACES", matches = ".+",
    disabledReason = "writes traces for docs/model-checking")
final class FlushModelTraceTest {

  private static final int EPOCHS = 3;

  @ParameterizedTest
  @ValueSource(strings = {"ordinary", "coordinator-fails", "write-fails", "serializer-dies", "serializer-dies-helped",
      "serializer-stands", "coordinator-dies", "no-place"})
  void trace(final String name, @TempDir final Path root) throws Exception {
    OwnJvm.run(root, 60,
        OwnJvm.command(Child.class, List.of("-Dsirix.asyncFlush.stallTimeoutMillis=" + (name.equals("serializer-stands")
            ? 1_500
            : 20_000), "-Dsirix.asyncFlush.parallelism=2"), name, root.toRealPath().resolve("db").toString()));
  }

  /** The program of the own JVM. */
  public static final class Child {

    private static final List<Map<String, Object>> EVENTS = new ArrayList<>();

    private static volatile NodeStorageEngineWriter writer;

    private static final CountDownLatch DEAD = new CountDownLatch(1);

    private static final AtomicBoolean STANDS = new AtomicBoolean();

    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private Child() {}

    private static synchronized void emit(final String name) {
      final Map<String, Object> state = new LinkedHashMap<>();
      state.put("permit", writer.availableFlushPermits());
      state.put("running", (boolean) read("asyncFlushWorkerRunning"));
      state.put("task", List.of("idle", "enqueued", "running", "completed", "cancelled")
                            .get((int) read("asyncSnapshotWriteTaskState")));
      EVENTS.add(ModelTrace.event(name, state));
    }

    private static Object read(final String field) {
      try {
        final Field declared = NodeStorageEngineWriter.class.getDeclaredField(field);
        declared.setAccessible(true);
        return declared.get(writer);
      } catch (final ReflectiveOperationException absent) {
        throw new IllegalStateException(absent);
      }
    }

    public static void main(final String[] arguments) throws Exception {
      final String name = arguments[0];
      final Path store = Path.of(arguments[1]);
      FaultedStore.create(store, Flavor.JSON,
          ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                               .storageType(StorageType.FILE_CHANNEL)
                               .byteHandlerPipeline(ObservedHandler.pipeline()));
      if (name.startsWith("serializer-dies")) {
        firstSerializerDies();
      } else if (name.equals("coordinator-fails")) {
        firstCoordinatorFails();
      } else if (name.equals("coordinator-dies")) {
        firstCoordinatorDies();
      } else if (name.equals("no-place")) {
        takeEveryPlace();
      }
      final int[] prepared = new int[1];
      NodeStorageEngineWriter.asyncFlushFaultHook = (flushing, site) -> {
        writer = flushing;
        switch (site) {
          case "prepare" -> {
            prepared[0]++;
            emit("AcquireStart");
          }
          case "write" -> emit("Claim");
          case "before-flush" -> {
            if (name.equals("write-fails") && prepared[0] == 2) {
              emit("JoinFails");
              throw new IllegalStateException("injected: the write fails");
            }
            emit("Join");
          }
          default -> {
          }
        }
      };
      if (name.equals("serializer-dies-helped")) {
        Thread.ofPlatform().daemon().start(Child::useThePoolOnceTheThreadIsDead);
      }
      try (final var database = Databases.openJsonDatabase(store);
          final var session = database.beginResourceSession(FaultedStore.RESOURCE)) {
        if (name.equals("serializer-stands")) {
          ObservedHandler.observe(session, Child::firstSerializerStands);
        }
        final JsonNodeTrx transaction = session.beginNodeTrx(2_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
        try {
          transaction.moveToDocumentRoot();
          transaction.moveToFirstChild();
          final long array = transaction.getNodeKey();
          for (int value = 0; prepared[0] < EPOCHS; value++) {
            transaction.moveTo(array);
            transaction.insertNumberValueAsFirstChild(value);
          }
        } catch (final RuntimeException | Error failed) {
          System.out.println("reported: " + failed);
          emit("Reported");
        }
        end(transaction);
        if (!transaction.isClosed()) {
          emit("GoesOn");
          RELEASE.countDown();
          while (!transaction.isClosed()) {
            TimeUnit.MILLISECONDS.sleep(20);
            quietly(transaction::rollback);
            quietly(transaction::close);
          }
          emit("Ended");
        }
        ModelTrace.write("flush", name, EVENTS);
        Runtime.getRuntime().halt(0);
      }
    }

    private static void end(final JsonNodeTrx transaction) {
      quietly(transaction::rollback);
      quietly(transaction::close);
      emit(transaction.isClosed()
          ? "Ended"
          : "EndRefused");
    }

    private static void quietly(final Runnable call) {
      try {
        call.run();
      } catch (final RuntimeException | Error refused) {
        System.out.println("refused: " + refused);
      }
    }

    private static void firstSerializerStands() {
      if (Thread.currentThread() instanceof ForkJoinWorkerThread && STANDS.compareAndSet(false, true)) {
        emit("Stands");
        try {
          RELEASE.await();
        } catch (final InterruptedException interrupted) {
          throw new IllegalStateException(interrupted);
        }
      }
    }

    private static Object pool(final String field) throws ReflectiveOperationException {
      final Field pool = NodeStorageEngineWriter.class.getDeclaredField(field);
      pool.setAccessible(true);
      return pool.get(null);
    }

    private static void firstSerializerDies() throws ReflectiveOperationException {
      final ForkJoinPool pool = (ForkJoinPool) pool("SNAPSHOT_FLUSH_POOL");
      final Field field = ForkJoinPool.class.getDeclaredField("factory");
      field.setAccessible(true);
      final ForkJoinWorkerThreadFactory healthy = (ForkJoinWorkerThreadFactory) field.get(pool);
      final int[] requests = new int[1];
      field.set(pool, (ForkJoinWorkerThreadFactory) owner -> requests[0]++ > 0
          ? healthy.newThread(owner)
          : new ForkJoinWorkerThread(owner) {
            @Override
            public void run() {
              // As after an OutOfMemoryError in the first allocation of the thread.
              emit("SerializerDies");
              DEAD.countDown();
            }
          });
    }

    /** Another writer in the process uses the pool. */
    private static void useThePoolOnceTheThreadIsDead() {
      try {
        if (!DEAD.await(20, TimeUnit.SECONDS)) {
          return;
        }
        emit("OtherStarts");
        ((ForkJoinPool) pool("SNAPSHOT_FLUSH_POOL")).execute(() -> {
        });
      } catch (final InterruptedException | ReflectiveOperationException failed) {
        throw new IllegalStateException(failed);
      }
    }

    private static void firstCoordinatorDies() throws ReflectiveOperationException, InterruptedException {
      final ThreadPoolExecutor executor = poolWithoutThreads();
      final var healthy = executor.getThreadFactory();
      executor.setThreadFactory(_ -> {
        executor.setThreadFactory(healthy);
        // As after an OutOfMemoryError in the first allocation of the thread.
        return new Thread(() -> emit("CoordinatorDies"));
      });
    }

    /** As if other writers had lost their flushes and stood idle. */
    private static void takeEveryPlace() throws ReflectiveOperationException, InterruptedException {
      final var executor = (SnapshotAppendExecutor) pool("SNAPSHOT_APPEND_EXECUTOR");
      while (executor.availableAdmissions() > 0) {
        executor.acquireAdmissionUntilProgressStalls(TimeUnit.SECONDS.toNanos(5));
      }
    }

    /** The pool keeps its threads for ever; one has to be started when the first flush is submitted. */
    private static ThreadPoolExecutor poolWithoutThreads() throws ReflectiveOperationException, InterruptedException {
      final ThreadPoolExecutor executor = (ThreadPoolExecutor) pool("SNAPSHOT_APPEND_EXECUTOR");
      executor.setKeepAliveTime(1, TimeUnit.MILLISECONDS);
      executor.allowCoreThreadTimeOut(true);
      while (executor.getPoolSize() > 0) {
        TimeUnit.MILLISECONDS.sleep(1);
      }
      return executor;
    }

    private static void firstCoordinatorFails() throws ReflectiveOperationException, InterruptedException {
      final ThreadPoolExecutor executor = poolWithoutThreads();
      final var healthy = executor.getThreadFactory();
      executor.setThreadFactory(task -> {
        executor.setThreadFactory(healthy);
        emit("CoordinatorFails");
        throw new OutOfMemoryError("injected: unable to create native thread");
      });
    }
  }
}
