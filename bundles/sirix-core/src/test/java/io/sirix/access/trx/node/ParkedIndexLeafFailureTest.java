/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.RemovalStore.Change;
import io.sirix.access.trx.node.RemovalStore.Content;
import io.sirix.access.trx.node.RemovalStore.Kind;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.NodeTrx;
import io.sirix.exception.SirixIOException;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-710: the spill file fails or gives other bytes than it took while a subtree is removed. The
 * removal ends with that failure, nothing of it can be committed, and after a rollback it works.
 */
final class ParkedIndexLeafFailureTest {

  private static final int RECORDS = 4_000;

  @TempDir
  Path directory;

  @BeforeEach
  void install() {
    FaultInjectingStorage.install(directory);
    StorageEpochTestSupport.setPlainTransactionBound(16);
  }

  @AfterEach
  void uninstall() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    FaultInjectingStorage.uninstall();
  }

  @ParameterizedTest(name = "xml={0} {1} call {2}")
  @CsvSource({"false, BEFORE_WRITE_SPILLED_BYTES, 1", "false, BEFORE_WRITE_SPILLED_BYTES, 40",
      "false, BEFORE_READ_SPILLED_BYTES, 1", "false, BEFORE_READ_SPILLED_BYTES, 40",
      "true, BEFORE_WRITE_SPILLED_BYTES, 20", "true, BEFORE_READ_SPILLED_BYTES, 20"})
  @Verifies("TXN-710")
  @DisplayName("a failure of the spill file ends the removal, and a rollback undoes it")
  void aFailureOfTheSpillFileEndsTheRemoval(final boolean xml, final Point point, final int call) {
    failedRemoval(xml, writer -> writer.injectAt(point, call), writer -> assertFalse(writer.isArmedFor(point)),
        SimulatedCrashException.class);
  }

  @ParameterizedTest(name = "xml={0}")
  @CsvSource({"false", "true"})
  @Verifies("TXN-710")
  @DisplayName("a damaged byte of a leaf that comes back is an error, not an answer")
  void aDamagedLeafIsRefused(final boolean xml) {
    failedRemoval(xml, FaultInjectingWriter::damageNextSpilledBytes, writer -> assertFalse(writer.isDamagePending()),
        SirixIOException.class);
  }

  private interface Fault {
    void on(FaultInjectingWriter writer);
  }

  private void failedRemoval(final boolean xml, final Fault arm, final Fault check,
      final Class<? extends RuntimeException> failure) {
    final Kind kind = new Kind(xml, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, true, false);
    final Path path = directory.resolve("store");
    RemovalStore.create(path, kind, RECORDS);
    final Content before;
    final Content after;
    try (final RemovalStore store = RemovalStore.open(path, kind);
        final NodeTrx wtx = store.begin(AfterCommitState.KEEP_OPEN)) {
      before = store.content(1);
      final FaultInjectingWriter writer = FaultInjectingStorage.lastWriter();
      arm.on(writer);
      final RuntimeException thrown = assertThrows(RuntimeException.class, () -> store.change(wtx, Change.REMOVE));
      check.on(writer);
      assertTrue(causes(thrown, failure), () -> "not the failure of the spill file: " + thrown);
      assertThrows(RuntimeException.class, wtx::commit, "half a removal cannot be committed");
      assertEquals(1, store.newestRevision());
      assertEquals(before, store.content(1), "the revision before");

      wtx.rollback();
      assertEquals(before, store.content(wtx), "after the rollback");
      store.change(wtx, Change.REMOVE);
      after = store.content(wtx);
      wtx.commit();
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      assertEquals(before, store.content(1));
      assertEquals(after, store.content(2));
      assertTrue(after.nodes().size() < 10, () -> "what the removal leaves: " + after.nodes());
    }
  }

  private static boolean causes(final Throwable thrown, final Class<? extends RuntimeException> failure) {
    for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
      if (failure.isInstance(cause)) {
        return true;
      }
    }
    return false;
  }
}
