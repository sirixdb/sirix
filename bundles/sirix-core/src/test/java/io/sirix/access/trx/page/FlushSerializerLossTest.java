/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ObservedHandler;
import io.sirix.io.fault.OwnJvm;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinPool.ForkJoinWorkerThreadFactory;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A background flush does not depend on the threads that encode its pages in advance (TXN-708).
 * Each case runs in its own JVM, because it damages the pool that all writers share.
 */
@Verifies("TXN-708")
final class FlushSerializerLossTest {

  private static final String DONE = "case complete";

  private static final int VALUES = 12_000;

  /** Whatever becomes of the serializers, the flush writes every page and the commit is whole. */
  @ParameterizedTest
  @ValueSource(strings = {"none-starts", "start-fails", "every-one-dies", "the-first-dies"})
  void aFlushNeedsNoSerializer(final String fault, @TempDir final Path root) throws Exception {
    run(root, fault, VersioningType.SLIDING_SNAPSHOT);
  }

  /** The same for each way to store the revisions of a page. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aFlushWithoutSerializersStoresEveryPage(final VersioningType versioning, @TempDir final Path root)
      throws Exception {
    run(root, "every-one-dies", versioning);
  }

  /**
   * The thread that writes the flush encodes a page itself and fails. The writer learns the failure,
   * and the next writer is admitted.
   */
  @Test
  void aFailureOfTheWritingThreadEndsTheFlush(@TempDir final Path root) throws Exception {
    run(root, "writing-thread-fails", VersioningType.SLIDING_SNAPSHOT);
  }

  private static void run(final Path root, final String fault, final VersioningType versioning) throws Exception {
    // A flush that waits for a lost serializer gives up after the stall time and fails its case.
    final String output = OwnJvm.run(root, 90,
        OwnJvm.command(Child.class,
            List.of("-Dsirix.asyncFlush.stallTimeoutMillis=10000", "-Dsirix.asyncFlush.parallelism=2"), fault,
            root.toRealPath().resolve("db").toString(), versioning.name()));
    assertTrue(output.contains(DONE), output);
  }

  /** The program of the own JVM. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] arguments) throws Exception {
      final String fault = arguments[0];
      final Path store = Path.of(arguments[1]);
      FaultedStore.create(store, Flavor.JSON,
          ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                               .storageType(StorageType.FILE_CHANNEL)
                               .versioningApproach(VersioningType.valueOf(arguments[2]))
                               .byteHandlerPipeline(ObservedHandler.pipeline()));
      damage(serializers(), fault);
      try (final var database = FaultedStore.open(store, Flavor.JSON);
          final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
        if (fault.equals("writing-thread-fails")) {
          FlushSerializerFailureTest.assertFailureEndsTheFlush(session,
              () -> Thread.currentThread().getName().startsWith("sirix-snapshot-append"));
        } else {
          wholeFlush(session, fault);
        }
      }
      System.out.println(DONE);
      // A pool that lost its threads must not keep the process alive.
      Runtime.getRuntime().halt(0);
    }

    private static void wholeFlush(final JsonResourceSession session, final String fault) {
      final AtomicInteger encodedBySerializers = new AtomicInteger();
      final ForkJoinPool serializers = serializers();
      ObservedHandler.observe(session, () -> {
        // The final commit has helpers of another pool.
        if (Thread.currentThread() instanceof final ForkJoinWorkerThread worker && worker.getPool() == serializers) {
          encodedBySerializers.incrementAndGet();
        }
      });
      try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        FlushSerializerFailureTest.insert(writer, VALUES);
        writer.commit();
      }
      if (!fault.equals("the-first-dies")) {
        assertEquals(0, encodedBySerializers.get(), "there was a serializer");
      }
      FlushSerializerFailureTest.assertValues(session, VALUES);
    }

    private static ForkJoinPool serializers() {
      try {
        final Field pool = NodeStorageEngineWriter.class.getDeclaredField("SNAPSHOT_FLUSH_POOL");
        pool.setAccessible(true);
        return (ForkJoinPool) pool.get(null);
      } catch (final ReflectiveOperationException absent) {
        throw new IllegalStateException(absent);
      }
    }

    private static void damage(final ForkJoinPool pool, final String fault) throws ReflectiveOperationException {
      final Field factory = ForkJoinPool.class.getDeclaredField("factory");
      factory.setAccessible(true);
      final ForkJoinWorkerThreadFactory healthy = (ForkJoinWorkerThreadFactory) factory.get(pool);
      final AtomicInteger requests = new AtomicInteger();
      final ForkJoinWorkerThreadFactory damaged = switch (fault) {
        case "none-starts", "writing-thread-fails" -> _ -> null;
        case "start-fails" -> _ -> {
          throw new OutOfMemoryError("injected: unable to create native thread");
        };
        case "every-one-dies" -> DeadThread::new;
        case "the-first-dies" -> owner -> requests.getAndIncrement() == 0
            ? new DeadThread(owner)
            : healthy.newThread(owner);
        default -> healthy;
      };
      factory.set(pool, damaged);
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
}
