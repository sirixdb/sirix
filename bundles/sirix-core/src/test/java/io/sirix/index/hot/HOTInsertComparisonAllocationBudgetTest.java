/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * FMT-311 clause 6: the comparison of what an insert made with the part it replaces works in
 * scratch space of the writer and allocates nothing (CONV-306).
 *
 * <p>
 * The insert of {@link HOTInsertConservationTest} splits a leaf below a node of stored leaves. At
 * the seam where the handler has published its node and nothing is in the log yet, the comparison
 * which the writer is about to run is run here, again and again, on the same pages. Runs without a
 * top compilation tier ({@code :sirix-core:zeroAllocationBudgetTest}), in a JVM of its own: the
 * counter then reads allocation as the code writes it, and no other test class has changed the
 * classes of the storage engine, as the inline mocks of the other suites do.
 * </p>
 */
@Verifies("FMT-311")
@ResourceLock("HOT_STRUCTURAL_PUBLICATION_TEST_HOOK")
final class HOTInsertComparisonAllocationBudgetTest {
  /** N of CONV-306 clause 4: comparisons in the smaller window. */
  private static final int COMPARISONS = 500;

  /** Pairs of an N and a 2N window. */
  private static final int PAIRS = 2;

  @TempDir
  private Path directory;

  @BeforeAll
  static void lane() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void theComparisonAllocatesNothing() {
    try (HOTRawTrie trie = HOTInsertConservationTest.stored(directory)) {
      final PageReference root = trie.rootReference();
      final Windows[] measured = new Windows[1];
      final int[] publications = new int[1];
      try {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
          if (publications[0]++ == 0) {
            measured[0] = windowsOf(trie.comparison(root));
          }
        });
        trie.put(HOTRawTrie.key(HOTInsertConservationTest.INSERTED),
            HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      } finally {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      }
      assertNotNull(measured[0], "the insert has to make a node, or there is no comparison to measure");
      for (final long defects : measured[0].results()) {
        assertEquals(0, defects, "comparisons of a window which found a defect");
      }
      trie.check();
      trie.commit();
    }
  }

  private static Windows windowsOf(final ZeroAllocationBudget.Workload comparison) {
    try {
      return ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "the comparison of an insert with the part it replaces", COMPARISONS, PAIRS, comparison);
    } catch (final RuntimeException failure) {
      throw failure;
    } catch (final Exception failure) {
      throw new IllegalStateException("the comparison could not be measured", failure);
    }
  }
}
