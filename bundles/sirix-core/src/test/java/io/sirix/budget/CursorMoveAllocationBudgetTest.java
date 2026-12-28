package io.sirix.budget;

import io.sirix.access.trx.node.CursorStore;
import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114: a move of a read-only cursor to a record in memory allocates nothing, measured as an
 * exact-zero budget on {@link ZeroAllocationBudget} (CONV-306) in a JVM without a top tier, so the
 * counter reads allocation as the code writes it. One unit is one move and a read of the structural
 * keys and the kind of the record. The targets are a random record of the store, which is on
 * another page almost every time, a record of the page the cursor is on, and the neighbours of a
 * random record.
 */
@Isolated
final class CursorMoveAllocationBudgetTest {

  private static final int CHILDREN = 6_000;

  private static final int MOVES = 4_096;

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    return Stream.of(Format.values())
                 .flatMap(
                     format -> Stream.of(VersioningType.values()).map(versioning -> Arguments.of(format, versioning)));
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToARecordInMemoryAllocatesNothing(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = CursorStore.create(directory, format, versioning, CHILDREN)) {
      final long[] keys = store.keys();
      final SplittableRandom random = new SplittableRandom(42);
      final long[] anywhere = new long[MOVES];
      final long[] onOnePage = new long[MOVES];
      for (int i = 0; i < MOVES; i++) {
        anywhere[i] = keys[random.nextInt(keys.length)];
        onOnePage[i] = 2L * CursorStore.PAGE_SPAN + random.nextInt(CursorStore.PAGE_SPAN);
      }
      try (NodeCursor cursor = store.reader()) {
        assertAllMovesFree(cursor, format + " " + versioning + ", a random record", anywhere);
        assertAllMovesFree(cursor, format + " " + versioning + ", a record of one page", onOnePage);

        final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
            format + " " + versioning + ", the neighbours of a random record", MOVES, 2,
            (operations, plantedObjects) -> {
              long back = 0;
              for (int i = 0; i < operations; i++) {
                final long key = anywhere[i % MOVES];
                cursor.moveTo(key);
                if (cursor.moveToRightSibling()) {
                  cursor.moveToLeftSibling();
                }
                if (cursor.moveToFirstChild()) {
                  cursor.moveToParent();
                }
                back += cursor.getNodeKey() == key
                    ? 1
                    : 0;
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return back;
            });
        assertEveryUnitCounted(windows);
      }
    }
  }

  private static void assertAllMovesFree(final NodeCursor cursor, final String what, final long[] targets)
      throws Exception {
    assertEveryUnitCounted(
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, what, MOVES, 2, (operations, plantedObjects) -> {
          long found = 0;
          for (int i = 0; i < operations; i++) {
            final long key = targets[i % MOVES];
            if (cursor.moveTo(key) && cursor.getNodeKey() == key && cursor.getKind() != null
                && cursor.getParentKey() != key && cursor.getFirstChildKey() != key
                && cursor.getRightSiblingKey() != key && cursor.getLeftSiblingKey() != key) {
              found++;
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return found;
        }));
  }

  private static void assertEveryUnitCounted(final Windows windows) {
    assertTrue(windows.results().length > 0);
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(MOVES * (1L + (window & 1)), windows.results()[window], "every move must reach its record");
    }
  }
}
