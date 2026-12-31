package io.sirix.service.json.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309/310: the public work boundary observes real cursor operations without changing their
 * results, owns the tracked reader, and stops work after cancellation. The oracle is the cursor
 * contract on a committed fixture, including failed axes, rather than a substitute reader.
 */
@Isolated
final class DiffReadWorkContractTest extends CoreDiffReadFixture {
  @Test
  void trackedReadersPreserveEveryMovementAndReleaseTheirOwnershipOnce() {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (var database = Databases.openJsonDatabase(databasePath())) {
      database.createResource(ResourceConfiguration.newBuilder("moves")
                                                   .hashType(HashType.NONE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .useDeweyIDs(true)
                                                   .build());
      try (var session = database.beginResourceSession("moves")) {
        try (var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,[1]]"));
        }
        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final List<Long> reads = new ArrayList<>();
        final var work = new DiffReadWork(() -> false, new DiffReadWork.Observer() {
          @Override
          public void readerOpened() {
            opened.incrementAndGet();
          }

          @Override
          public void readerClosed() {
            closed.incrementAndGet();
          }

          @Override
          public void recordRead(final long key, final DiffReadWork.Purpose purpose, final int revision) {
            assertEquals(DiffReadWork.Purpose.SERIALIZATION, purpose);
            assertEquals(1, revision);
            reads.add(key);
          }
        });
        try (var reference = session.beginNodeReadOnlyTrx(1)) {
          final var underlying = session.beginNodeReadOnlyTrx(1);
          try (var tracked = work.track(underlying, DiffReadWork.Purpose.SERIALIZATION)) {
            assertEquals(1, opened.get());
            final List<Predicate<JsonNodeReadOnlyTrx>> movements = List.of(JsonNodeReadOnlyTrx::moveToDocumentRoot,
                JsonNodeReadOnlyTrx::moveToParent, JsonNodeReadOnlyTrx::moveToFirstChild,
                JsonNodeReadOnlyTrx::moveToFirstChild, JsonNodeReadOnlyTrx::moveToFirstChild,
                JsonNodeReadOnlyTrx::moveToLeftSibling, JsonNodeReadOnlyTrx::moveToRightSibling,
                JsonNodeReadOnlyTrx::moveToRightSibling, JsonNodeReadOnlyTrx::moveToFirstChild,
                JsonNodeReadOnlyTrx::moveToParent, JsonNodeReadOnlyTrx::moveToLeftSibling,
                reader -> reader.moveTo(Long.MAX_VALUE), reader -> reader.moveTo(0));
            int calls = 0;
            for (final Predicate<JsonNodeReadOnlyTrx> movement : movements) {
              assertEquals(movement.test(reference), movement.test(tracked));
              assertEquals(reference.getNodeKey(), tracked.getNodeKey());
              assertEquals(reference.getKind(), tracked.getKind());
              assertEquals(reference.getDeweyID(), tracked.getDeweyID());
              assertNotNull(tracked.getDeweyID(), "the fixture stores Dewey IDs");
              assertEquals(++calls, reads.size(), "failed movements are observed too");
            }
            tracked.close();
            assertTrue(underlying.isClosed());
            assertEquals(1, closed.get());
          }
          assertEquals(1, closed.get(), "closing a tracked reader twice releases ownership once");
        }
      }
    }
  }

  @Test
  void observersReceiveComparisonFileAndAbsentOperationEvents() {
    final List<String> events = new ArrayList<>();
    final var work = new DiffReadWork(() -> false, new DiffReadWork.Observer() {
      @Override
      public void comparisonStarted() {
        events.add("comparison");
      }

      @Override
      public void fileRead(final String name) {
        events.add(name);
      }

      @Override
      public void fileWritten() {
        events.add("written");
      }
    });
    work.comparison();
    work.fileRead("diffFromRev1toRev2.json");
    work.fileWritten();
    assertEquals(List.of("comparison", "diffFromRev1toRev2.json", "written"), events);

    final var unobserved = new DiffReadWork(() -> false, null);
    unobserved.comparison();
    unobserved.fileRead("diffFromRev1toRev2.json");
    unobserved.fileWritten();
    unobserved.readerOpened();
    unobserved.readerClosed();
  }

  /** REST-310: noticing a closed connection stays a small, fixed share of the record reads. */
  @Test
  void anOpenConnectionIsAskedForAtMostOncePerHundredAndTwentyEightRecordReads() {
    history("asked", HashType.NONE, false, "[0]", writer -> {
    });
    final AtomicInteger asked = new AtomicInteger();
    final var work = new DiffReadWork(() -> {
      asked.incrementAndGet();
      return false;
    }, null);
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("asked");
        var reader = session.beginNodeReadOnlyTrx(1)) {
      final int reads = 12_800;
      for (int i = 0; i < reads; i++) {
        work.position(1, reader);
      }
      assertTrue(asked.get() > 0, "control: the reads do ask");
      assertTrue(asked.get() <= reads / 128, "questions asked: " + asked.get());
    }
  }

  @Test
  void cancellationBeforeAndDuringAnExternalCallbackStopsTheCaller() {
    final AtomicBoolean cancelled = new AtomicBoolean(true);
    final AtomicInteger comparisons = new AtomicInteger();
    final var work = new DiffReadWork(cancelled::get, new DiffReadWork.Observer() {
      @Override
      public void comparisonStarted() {
        comparisons.incrementAndGet();
        cancelled.set(true);
      }

      @Override
      public void fileRead(final String name) {
        cancelled.set(true);
      }
    });
    assertTrue(work.isCancelled());
    assertThrows(DiffReadCancelledException.class, work::check);
    assertThrows(DiffReadCancelledException.class, work::comparison);
    assertEquals(0, comparisons.get(), "an already cancelled comparison never starts");
    cancelled.set(false);
    assertFalse(work.isCancelled());
    assertThrows(DiffReadCancelledException.class, work::comparison);
    assertEquals(1, comparisons.get());
    cancelled.set(false);
    assertThrows(DiffReadCancelledException.class, () -> work.fileRead("diffFromRev1toRev2.json"));
  }

  @Test
  void trackedMotionObservesTheDefaultPurposeAndStopsWithinTheReadInterval() {
    history("cancel", HashType.NONE, true, "[0]", writer -> writer.commit());
    final AtomicBoolean cancelled = new AtomicBoolean();
    final AtomicInteger reads = new AtomicInteger();
    final var work = new DiffReadWork(cancelled::get, new DiffReadWork.Observer() {
      @Override
      public void recordRead(final long key, final DiffReadWork.Purpose purpose) {
        assertEquals(DiffReadWork.Purpose.CLASSIFICATION, purpose);
        DiffReadWork.Observer.super.recordRead(key, purpose);
      }

      @Override
      public void recordRead(final long key) {
        assertEquals(0, key);
        reads.incrementAndGet();
        cancelled.set(true);
      }
    });
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("cancel");
        var tracked = work.track(session.beginNodeReadOnlyTrx(1))) {
      assertTrue(tracked.moveToDocumentRoot());
      assertThrows(DiffReadCancelledException.class, () -> {
        for (int index = 0; index < 4096; index++) {
          tracked.moveToDocumentRoot();
        }
      });
      assertTrue(reads.get() <= 4096, "REST-310 bounds reads after the connection closes");
      assertFalse(tracked.isClosed(), "cancellation leaves ownership with the caller");
    }
  }
}
