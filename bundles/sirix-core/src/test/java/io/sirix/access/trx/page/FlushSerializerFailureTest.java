/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ObservedHandler;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A serializer of a background flush that fails or stands still inside a page (TXN-708 clauses 2
 * and 3). The cases that lose a thread are in {@link FlushSerializerLossTest}.
 */
@Isolated
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-708")
@Verifies("TXN-504")
final class FlushSerializerFailureTest {

  private static final String STALL_PROPERTY = "sirix.asyncFlush.stallTimeoutMillis";

  private static final int VALUES = 12_000;

  @TempDir
  Path root;

  @AfterEach
  void restore() {
    System.clearProperty(STALL_PROPERTY);
  }

  @Test
  void aFailureOfASerializerEndsTheFlushWhenEverySerializerHasLeft() throws Exception {
    try (final var database = create(root.toRealPath().resolve("db"));
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertFailureEndsTheFlush(session, () -> Thread.currentThread() instanceof ForkJoinWorkerThread);
    }
  }

  /** The writer is told, nothing works on its pages any more, and the next writer is admitted. */
  static void assertFailureEndsTheFlush(final JsonResourceSession session, final Fails fails) {
    final AtomicInteger inside = new AtomicInteger();
    ObservedHandler.observe(session, () -> {
      inside.incrementAndGet();
      try {
        if (fails.here()) {
          throw new OutOfMemoryError("injected");
        }
      } finally {
        inside.decrementAndGet();
      }
    });
    final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    final Throwable reported = assertThrows(Throwable.class, () -> {
      insert(writer, VALUES);
      writer.commit();
    });
    assertNotNull(cause(reported, OutOfMemoryError.class), () -> "reported " + reported);
    assertEquals(0, inside.get());
    writer.rollback();
    writer.close();
    assertNextWriterCommits(session);
  }

  /**
   * TXN-504: a flush that takes long and goes on is waited for; only one without progress is given
   * up.
   */
  @Test
  void aSlowFlushIsWaitedFor() throws Exception {
    final AtomicInteger slow = new AtomicInteger();
    try (final var database = create(root.toRealPath().resolve("db"));
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      ObservedHandler.observe(session, () -> {
        // Longer than a waiting writer sleeps before it looks at the progress.
        if (slow.getAndIncrement() < 8) {
          LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(700L));
        }
      });
      try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        insert(writer, VALUES);
        writer.commit();
      }
      assertTrue(slow.get() >= 8);
      assertValues(session, VALUES);
    }
  }

  /** Every call returns, and the pages stay until the serializer has left them. */
  @Test
  void pagesOutliveASerializerThatStandsStill() throws Exception {
    System.setProperty(STALL_PROPERTY, "1000");
    final AtomicBoolean stands = new AtomicBoolean();
    final AtomicInteger inside = new AtomicInteger();
    final CountDownLatch release = new CountDownLatch(1);
    try (final var database = create(root.toRealPath().resolve("db"));
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      ObservedHandler.observe(session, () -> {
        if (Thread.currentThread() instanceof ForkJoinWorkerThread && stands.compareAndSet(false, true)) {
          inside.incrementAndGet();
          try {
            release.await();
          } catch (final InterruptedException interrupted) {
            throw new IllegalStateException(interrupted);
          } finally {
            inside.decrementAndGet();
          }
        }
      });
      Databases.clearGlobalCaches();
      final long frames = liveFrames();
      final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      try {
        assertThrows(RuntimeException.class, () -> {
          insert(writer, VALUES);
          writer.commit();
        });
        // The thread that writes the flush gives the serializer up as well and ends.
        while (!assertThrows(RuntimeException.class, writer::rollback).getMessage()
                                                                      .contains("abandoned page serialization")) {
          TimeUnit.MILLISECONDS.sleep(20L);
        }
        for (int attempt = 0; attempt < 3; attempt++) {
          final RuntimeException refused = assertThrows(RuntimeException.class, writer::rollback);
          assertNotNull(refused.getCause(), "the refusal has the failure of the flush as its cause");
          assertThrows(RuntimeException.class, writer::close);
          assertFalse(writer.isClosed());
        }
        assertEquals(1, inside.get());
      } finally {
        release.countDown();
      }
      while (!writer.isClosed()) {
        try {
          writer.rollback();
          writer.close();
        } catch (final RuntimeException refused) {
          assertTrue(refused.getMessage().contains("abandoned page serialization"), refused::getMessage);
          TimeUnit.MILLISECONDS.sleep(5L);
        }
      }
      assertEquals(0, inside.get());
      Databases.clearGlobalCaches();
      assertEquals(frames, liveFrames(), "every page of the flush has given its memory back");
      assertNextWriterCommits(session);
    }
  }

  /** The page frames in use outside the heap. */
  private static long liveFrames() {
    final FrameSlotAllocator allocator = (FrameSlotAllocator) Allocators.getInstance();
    long live = 0L;
    for (int sizeClass = 0; sizeClass < FrameSlotAllocator.SIZE_CLASSES.length; sizeClass++) {
      live += allocator.liveSlotCount(sizeClass);
    }
    return live;
  }

  /** Whether the thread that encodes a page now fails. */
  @FunctionalInterface
  interface Fails {
    boolean here();
  }

  static Database<? extends ResourceSession<?, ?>> create(final Path store) {
    FaultedStore.create(store, Flavor.JSON,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                             .storageType(StorageType.FILE_CHANNEL)
                             .byteHandlerPipeline(ObservedHandler.pipeline()));
    return FaultedStore.open(store, Flavor.JSON);
  }

  private static void assertNextWriterCommits(final JsonResourceSession session) {
    assertEquals(1, session.getMostRecentRevisionNumber());
    assertValues(session, 0);
    ObservedHandler.observe(session, () -> {
    });
    try (final JsonNodeTrx next = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      insert(next, VALUES);
      next.commit();
    }
    assertValues(session, VALUES);
  }

  private static @Nullable Throwable cause(final Throwable failure, final Class<? extends Throwable> type) {
    Throwable cause = failure;
    while (cause != null && !type.isInstance(cause)) {
      cause = cause.getCause();
    }
    return cause;
  }

  /** Inserts {@code count} numbers below the array, the last one first. */
  static void insert(final JsonNodeTrx writer, final int count) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    final long array = writer.getNodeKey();
    for (int value = 0; value < count; value++) {
      writer.moveTo(array);
      writer.insertNumberValueAsFirstChild(value);
    }
  }

  static void assertValues(final JsonResourceSession session, final int count) {
    try (final var reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      assertEquals(count, reader.getChildCount());
      boolean more = reader.moveToFirstChild();
      for (int value = count - 1; value >= 0; value--) {
        assertTrue(more);
        assertEquals(value, reader.getNumberValue().intValue());
        more = reader.moveToRightSibling();
      }
    }
  }
}
