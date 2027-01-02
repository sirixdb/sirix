/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Recovery is a sequence of writes that can fail like those of a commit ({@code spec: TXN-705}
 * clause 5): the first beacon copy and its force, the second one and its force, the truncation of
 * the data file and that of the revisions file.
 *
 * <p>
 * The frontier that recovery accepts was left by an earlier failure, so it may be readable from the
 * page cache only. Each case fails one step of the recovery after each such failure, loses the
 * power and lets the device hold, for each beacon copy, what it held before, the new bytes or a
 * damaged page. The files must then open at one of the histories whose outcome was uncertain, with
 * every revision of it, and at the accepted one if both forces had succeeded. One failed force
 * damages at most one copy (FMT-103), so the cases in which both are damaged are left out.
 */
@Isolated
@Timeout(600)
@Verifies("TXN-705")
final class FailedRecoveryConformanceTest {

  /** The revisions the store holds before the first failure; revision {@code r} has r - 1 numbers. */
  private static final int COMMITTED = 4;

  private static final int TRUNCATED = 2;

  /** The failure that recovery has to clean up after. */
  private enum Origin {
    COMMIT, TRUNCATION
  }

  /** The step of the recovery that fails. */
  private enum Step {
    FIRST_FORCE_KEPT, FIRST_FORCE_LOST, SECOND_FORCE_KEPT, SECOND_FORCE_LOST, THIRD_FORCE_KEPT, THIRD_FORCE_LOST, DATA_TRUNCATION, REVISIONS_TRUNCATION, NONE;

    void arm(final ForceFaults faults) {
      switch (this) {
        case FIRST_FORCE_KEPT -> faults.arm(1, Loss.KEPT);
        case FIRST_FORCE_LOST -> faults.arm(1, Loss.LOST);
        case SECOND_FORCE_KEPT -> faults.arm(2, Loss.KEPT);
        case SECOND_FORCE_LOST -> faults.arm(2, Loss.LOST);
        case THIRD_FORCE_KEPT -> faults.arm(3, Loss.KEPT);
        case THIRD_FORCE_LOST -> faults.arm(3, Loss.LOST);
        case DATA_TRUNCATION -> faults.armTruncation(1);
        case REVISIONS_TRUNCATION -> faults.armTruncation(2);
        case NONE -> faults.arm(0, Loss.KEPT);
      }
    }

    boolean isThirdForce() {
      return this == THIRD_FORCE_KEPT || this == THIRD_FORCE_LOST;
    }

    boolean isForce() {
      return switch (this) {
        case FIRST_FORCE_KEPT, FIRST_FORCE_LOST, SECOND_FORCE_KEPT, SECOND_FORCE_LOST, THIRD_FORCE_KEPT,
            THIRD_FORCE_LOST ->
          true;
        case DATA_TRUNCATION, REVISIONS_TRUNCATION, NONE -> false;
      };
    }
  }

  /** What the device holds of a beacon copy after the power loss. */
  private enum Copy {
    OLD, NEW, DAMAGED;

    byte[] of(final byte[] device, final byte[] cached) {
      return switch (this) {
        case OLD -> device;
        case NEW -> cached;
        case DAMAGED -> {
          final byte[] garbage = new byte[device.length];
          Arrays.fill(garbage, (byte) 0xA5);
          yield garbage;
        }
      };
    }
  }

  private Path workRoot;

  private ForceFaults faults;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-failed-recovery-").toRealPath();
    faults = ForceFaults.install(workRoot);
  }

  @AfterEach
  void tearDown() throws IOException {
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  @TestFactory
  List<DynamicTest> aFailedStepOfTheRecoveryCostsNoRevision() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        // Recovery cannot truncate a mapped file on Windows -- see docs/KNOWN_LIMITATIONS.md.
        continue;
      }
      for (final Origin origin : Origin.values()) {
        final int barriers = barriers(storage, origin);
        for (int barrier = 1; barrier <= barriers; barrier++) {
          // Recovery writes the revision records again, under a force that comes first, unless it finds
          // none in the tail log: MEMORY_MAPPED has no tail log, and the beacons of a truncation, forced by
          // its last
          // barrier, follow a force of the records and carry none.
          final boolean rewritesRecords =
              storage == StorageType.FILE_CHANNEL && (origin == Origin.COMMIT || barrier < barriers);
          for (final Step step : Step.values()) {
            if (step.isThirdForce() && !rewritesRecords) {
              continue;
            }
            final int failed = barrier;
            cases.add(DynamicTest.dynamicTest(storage + " " + origin + " barrier " + barrier + " then " + step,
                () -> everyPowerLoss(storage, origin, failed, step)));
          }
        }
      }
    }
    return cases;
  }

  private int barriers(final StorageType storage, final Origin origin) {
    final Path store = workRoot.resolve("reference-" + storage + origin);
    failFirst(store, storage, origin, 0);
    final int barriers = faults.barriers() - faults.closeBarriers().size();
    assertTrue(barriers > 0, () -> origin + " issues a durability barrier on " + storage);
    Databases.removeDatabase(store);
    return barriers;
  }

  private void everyPowerLoss(final StorageType storage, final Origin origin, final int barrier, final Step step)
      throws IOException {
    for (final Copy primary : Copy.values()) {
      for (final Copy secondary : Copy.values()) {
        if (primary != Copy.DAMAGED || secondary != Copy.DAMAGED) {
          powerLoss(storage, origin, barrier, step, primary, secondary);
        }
      }
    }
  }

  private void powerLoss(final StorageType storage, final Origin origin, final int barrier, final Step step,
      final Copy primary, final Copy secondary) throws IOException {
    final String name = "primary " + primary + ", secondary " + secondary;
    final Path store = Files.createTempDirectory(workRoot, "db-").resolve("db");
    failFirst(store, storage, origin, barrier);
    final int records = COMMITTED + (origin == Origin.COMMIT
        ? 1
        : 0);
    assertEquals(0, faults.barriersAfterFailure(), name);

    step.arm(faults);
    final int accepted;
    final Path data;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      accepted = session.getMostRecentRevisionNumber();
      data = session.getResourceConfig().resourcePath.resolve("data").resolve("sirix.data");
      SirixIOException refused = null;
      try {
        session.beginNodeTrx().close();
      } catch (final SirixIOException failure) {
        refused = failure;
      }
      assertEquals(faults.fired(), refused != null, name);
      // MEMORY_MAPPED does not preallocate: a revisions file without a tail is not truncated.
      final boolean reached = step != Step.NONE
          && (step != Step.REVISIONS_TRUNCATION || storage == StorageType.FILE_CHANNEL || accepted < records);
      assertEquals(reached, faults.fired(), () -> name + ": " + faults.trace());
      assertHistory(session, accepted, name + ", with the fault");
    }
    assertEquals(0, faults.barriersAfterFailure(), name);

    final long primaryPage = IOStorage.PRIMARY_BEACON_OFFSET / ForceFaults.PAGE_BYTES;
    final long secondaryPage = IOStorage.SECONDARY_BEACON_OFFSET / ForceFaults.PAGE_BYTES;
    if (!step.isForce()) {
      assertTrue(!faults.isInDoubt(data, primaryPage) && !faults.isInDoubt(data, secondaryPage),
          () -> name + ": both copies are on the device before a file is shortened, " + faults.trace());
    }
    faults.powerLoss((file, page, device, cached) -> {
      if (file.equals(data) && page == primaryPage) {
        return primary.of(device, cached);
      }
      return file.equals(data) && page == secondaryPage
          ? secondary.of(device, cached)
          : device;
    });

    faults.arm(0, Loss.KEPT);
    final int newest;
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      newest = session.getMostRecentRevisionNumber();
      if (step.isForce()) {
        assertTrue(newest == COMMITTED || newest == (origin == Origin.COMMIT
            ? COMMITTED + 1
            : TRUNCATED), name + ": opened at " + newest);
      } else {
        assertEquals(accepted, newest, name + ": the accepted frontier was settled");
      }
      assertHistory(session, newest, name + ", after the power loss");
      session.beginNodeTrx().close();
      assertHistory(session, newest, name + ", after the recovery");
    }

    faults.powerLoss();
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertHistory(session, newest, name + ", after the second power loss");
      try (final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, newest - 1);
        wtx.commit();
      }
      assertHistory(session, newest + 1, name + ", after the next commit");
    }
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertHistory(session, newest + 1, name + ", reopened after the next commit");
    }
    Databases.removeDatabase(store);
  }

  /** Fills a store and fails one barrier of a commit or of a truncation; {@code 0} fails none. */
  private void failFirst(final Path store, final StorageType storage, final Origin origin, final int barrier) {
    faults.arm(0, Loss.KEPT);
    FaultedStore.create(store, Flavor.JSON, storage);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      for (int value = 0; value < COMMITTED - 1; value++) {
        FaultedStore.insert(wtx, value);
        wtx.commit();
      }
      assertHistory(session, COMMITTED, "before the failure");
      if (origin == Origin.COMMIT) {
        FaultedStore.insert(wtx, COMMITTED - 1);
      }
      faults.arm(barrier, Loss.KEPT);
      final Runnable operation = origin == Origin.COMMIT
          ? wtx::commit
          : () -> wtx.truncateTo(TRUNCATED);
      if (barrier == 0) {
        operation.run();
      } else {
        assertThrows(RuntimeException.class, operation::run);
        assertTrue(faults.fired());
      }
      try {
        wtx.close();
      } catch (final RuntimeException reported) {
        assertTrue(wtx.isClosed(), () -> "the close did not complete: " + reported);
      }
    }
    Databases.clearGlobalCaches();
  }

  private static void assertHistory(final ResourceSession<?, ?> session, final int newest, final String when) {
    assertEquals(newest, session.getMostRecentRevisionNumber(), when);
    final StringBuilder numbers = new StringBuilder();
    for (int revision = 1; revision <= newest; revision++) {
      if (revision > 1) {
        numbers.insert(0, revision - 2 + (revision > 2
            ? ","
            : ""));
      }
      assertEquals("[" + numbers + "]", FaultedStore.content(session, revision), when + ", revision " + revision);
    }
  }
}
