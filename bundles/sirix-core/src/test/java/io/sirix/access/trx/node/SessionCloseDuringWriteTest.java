/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A session is closed while another thread still changes the document through its writer. The close
 * discards the uncommitted work (TXN-505). It must not free the memory the writer still writes to
 * (TXN-504): the next owner of a frame may be a transaction of another database (JAPI-104).
 *
 * <p>
 * The interleaving is a counterexample of the model {@code WriterClose}. No product hook stops the
 * threads at the right place, so the test repeats the close and stops at the first fault.
 * </p>
 */
@Verifies("TXN-504")
@Verifies("JAPI-104")
public final class SessionCloseDuringWriteTest {

  private static final int CLOSES = 2_000;
  private static final int INSERTS_BEFORE_CLOSE = 300;
  private static final int FRAMES_PER_SIZE = 12;
  private static final int SMALLEST_FRAME = 4 * 1024;
  private static final int LARGEST_FRAME = 256 * 1024;

  private Database<JsonResourceSession> database;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.clearGlobalCaches();
    database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3]"));
      wtx.commit();
    }
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.closeEverything();
    Databases.clearGlobalCaches();
    JsonTestHelper.deleteEverything();
  }

  /** Control: a writer that has stopped writes nowhere. */
  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aWriterThatStoppedBeforeTheCloseWritesNoForeignFrame() throws InterruptedException {
    for (int close = 0; close < 100; close++) {
      assertEquals(-1, firstForeignWrite(close, false), "close " + close);
    }
  }

  @Test
  @Timeout(value = 240, unit = TimeUnit.SECONDS)
  void aWriterWhoseSessionIsClosedWritesNoForeignFrame() throws InterruptedException {
    for (int close = 0; close < CLOSES; close++) {
      assertEquals(-1, firstForeignWrite(close, true),
          "close " + close + ": the closed writer wrote into a frame of another owner, at this offset");
    }
  }

  /** @return the offset at which a frame changed after its new owner had cleared it, or -1 */
  private long firstForeignWrite(final int close, final boolean duringWrite) throws InterruptedException {
    final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
    final JsonNodeTrx writer = session.beginNodeTrx();
    final CountDownLatch writing = new CountDownLatch(1);
    final Thread thread = new Thread(() -> insertUntilClosed(writer, writing, duringWrite));
    thread.start();
    writing.await();
    if (!duringWrite) {
      thread.join();
    }
    for (int spin = close % 97 * 20; spin > 0; spin--) {
      Thread.onSpinWait();
    }
    final List<MemorySegment> frames = new ArrayList<>();
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    try {
      session.close();
      // Any other transaction may get these frames now.
      for (int size = SMALLEST_FRAME; size <= LARGEST_FRAME; size *= 2) {
        for (int i = 0; i < FRAMES_PER_SIZE; i++) {
          final MemorySegment frame = allocator.allocate(size);
          frame.fill((byte) 0);
          frames.add(frame);
        }
      }
    } finally {
      thread.join();
    }
    long changedAt = -1;
    for (final MemorySegment frame : frames) {
      final long offset = frame.mismatch(MemorySegment.ofArray(new byte[(int) frame.byteSize()]));
      if (offset >= 0) {
        changedAt = offset;
      }
      allocator.release(frame);
    }
    return changedAt;
  }

  private static void insertUntilClosed(final JsonNodeTrx writer, final CountDownLatch writing,
      final boolean untilClosed) {
    try {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      for (int insert = 1; untilClosed || insert <= INSERTS_BEFORE_CLOSE; insert++) {
        writer.insertNumberValueAsFirstChild(insert);
        writer.moveToParent();
        if (insert == INSERTS_BEFORE_CLOSE) {
          writing.countDown();
        }
      }
    } catch (final RuntimeException | AssertionError closed) {
      // The end of a change through a closed session; which failure it reports is not under test.
      writing.countDown();
    }
  }
}
