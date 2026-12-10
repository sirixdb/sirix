/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.counts.CountSeam;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-907's work counters themselves: every modification is counted, the keys are listed in the
 * order they were modified, and the lists stop at 4096 keys while the counters go on.
 *
 * <p>
 * The bound matters because the allocation budget of TXN-907 runs with the counters switched on: a
 * list that grew with the workload would be allocation the budget then charges to count
 * maintenance. The work-budget tests read these counters as their oracle, so what the counters say
 * is checked here against calls whose number and keys the test chooses.
 */
@Isolated
final class DescendantCountDiagnosticsTest {

  private static final int LISTED = 4096;

  @BeforeEach
  void switchedOn() {
    CountSeam.requireDiagnostics("TXN-907");
    DescendantCountDiagnostics.reset();
  }

  @AfterEach
  void leaveNothingBehind() {
    DescendantCountDiagnostics.reset();
  }

  @Test
  @DisplayName("TXN-907: container and path-node modifications are counted and listed separately, in order")
  void modificationsAreCountedAndListedInOrder() {
    DescendantCountDiagnostics.containerCountModified(7);
    DescendantCountDiagnostics.containerCountModified(3);
    DescendantCountDiagnostics.containerCountModified(7);
    DescendantCountDiagnostics.pathCountModified(11);

    assertEquals(3, DescendantCountDiagnostics.containerCountModifications());
    assertArrayEquals(new long[] {7, 3, 7}, DescendantCountDiagnostics.containerCountModifiedKeys());
    assertEquals(1, DescendantCountDiagnostics.pathCountModifications());
    assertArrayEquals(new long[] {11}, DescendantCountDiagnostics.pathCountModifiedKeys());

    DescendantCountDiagnostics.reset();

    assertEquals(0, DescendantCountDiagnostics.containerCountModifications());
    assertEquals(0, DescendantCountDiagnostics.containerCountModifiedKeys().length);
    assertEquals(0, DescendantCountDiagnostics.pathCountModifications());
    assertEquals(0, DescendantCountDiagnostics.pathCountModifiedKeys().length);
  }

  @Test
  @DisplayName("TXN-907: the key lists stop at 4096 keys, the counters do not")
  void theKeyListsAreBounded() {
    final int modifications = LISTED + 904;
    for (int key = 0; key < modifications; key++) {
      DescendantCountDiagnostics.containerCountModified(key);
      DescendantCountDiagnostics.pathCountModified(key + 1_000_000L);
    }

    assertEquals(modifications, DescendantCountDiagnostics.containerCountModifications());
    assertEquals(modifications, DescendantCountDiagnostics.pathCountModifications());
    final long[] containers = DescendantCountDiagnostics.containerCountModifiedKeys();
    final long[] paths = DescendantCountDiagnostics.pathCountModifiedKeys();
    assertEquals(LISTED, containers.length, "listed container keys");
    assertEquals(LISTED, paths.length, "listed path-node keys");
    // The first 4096, not the last.
    assertEquals(0, containers[0]);
    assertEquals(LISTED - 1, containers[LISTED - 1]);
    assertEquals(1_000_000L, paths[0]);
    assertEquals(1_000_000L + LISTED - 1, paths[LISTED - 1]);
  }
}
