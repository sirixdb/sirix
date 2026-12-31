/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.api.NodeTrx;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Between a truncation and its rollback a transaction stands on a revision that is gone. Nothing may
 * commit it there: neither its owner nor its timer (TXN-404, the outcomes of a truncation).
 */
@Isolated
@Timeout(120)
@Verifies("TXN-404")
final class WriterAfterTruncationTest {

  private static final long TICK_MILLIS = 1L;

  static Stream<Arguments> stores() {
    return Stream.of(Flavor.values())
                 .flatMap(flavor -> Stream.of(VersioningType.values())
                                          .map(versioning -> Arguments.of(flavor, versioning)));
  }

  @ParameterizedTest
  @MethodSource("stores")
  void everyWriteIsRefusedUntilTheRollback(final Flavor flavor, final VersioningType versioning) throws Exception {
    try (var fixture = new BackgroundCommitFixture(flavor, versioning, BackgroundCommitFixture.NODE_LIMIT)) {
      fixture.insertUntilPipelined(3);
      final NodeTrx wtx = fixture.wtx;
      for (final boolean throughTheStorageWriter : new boolean[] {false, true}) {
        final int target = throughTheStorageWriter
            ? 1
            : 2;
        if (throughTheStorageWriter) {
          wtx.getStorageEngineWriter().truncateTo(target);
        } else {
          wtx.truncateTo(target);
        }
        for (final Executable write : List.<Executable>of(() -> FaultedStore.insert(wtx, 9),
            () -> FaultedStore.mutateInPlace(wtx), () -> FaultedStore.bulkInsert(wtx, 2), wtx::commit)) {
          assertThrows(SirixUsageException.class, write);
        }
        assertEquals(target, fixture.session.getMostRecentRevisionNumber());
        wtx.rollback();
      }
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      wtx.close();
      reopenAndCheck(fixture, 1);
    }
  }

  /** Whoever takes back several commits one by one, as a coordinator does, needs no rollback in between. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void anotherTruncationNeedsNoRollback(final Flavor flavor) throws Exception {
    try (var fixture =
        new BackgroundCommitFixture(flavor, VersioningType.SLIDING_SNAPSHOT, BackgroundCommitFixture.NODE_LIMIT)) {
      fixture.insertUntilPipelined(3);
      fixture.wtx.truncateTo(2);
      fixture.wtx.truncateTo(1);
      assertThrows(SirixUsageException.class, fixture.wtx::commit);
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      reopenAndCheck(fixture, 1);
    }
  }

  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aTimedCommitPassesUntilTheRollbackAndGoesOnAfterIt(final Flavor flavor) throws Exception {
    try (var fixture =
        new BackgroundCommitFixture(flavor, VersioningType.SLIDING_SNAPSHOT, BackgroundCommitFixture.NODE_LIMIT)) {
      fixture.insertUntilPipelined(3);
      fixture.wtx.rollback();
      fixture.wtx.close();
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      final int target = 2;
      final NodeTrx timed =
          fixture.session.beginNodeTrx((int) TICK_MILLIS, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN);
      timed.truncateTo(target);
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(30L * TICK_MILLIS));
      assertEquals(target, fixture.session.getMostRecentRevisionNumber());

      timed.rollback();
      FaultedStore.insert(timed, 7);
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
      while (fixture.session.getMostRecentRevisionNumber() == target && System.nanoTime() < deadline) {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(TICK_MILLIS));
      }
      assertTrue(fixture.session.getMostRecentRevisionNumber() > target, "the timer goes on");
      timed.truncateTo(target);
      // The close of the session ends the transaction, with or without a rollback.
      reopenAndCheck(fixture, target);
    }
  }

  private static void reopenAndCheck(final BackgroundCommitFixture fixture, final int newest) {
    fixture.session.close();
    fixture.db.close();
    fixture.open();
    fixture.assertPublished(newest);
    fixture.assertNextWriterCommits(newest);
  }
}
