package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-912: a move takes effect also when an automatic commit or an automatic flush falls into it.
 */
@Verifies("TXN-912")
final class JsonAutoCommitMoveTest {

  private static final int ELEMENTS = 5_000;

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"KEEP_OPEN, 1", "KEEP_OPEN, 3", "KEEP_OPEN_ASYNC_COMMIT, 1", "KEEP_OPEN_ASYNC_COMMIT, 3",
      "KEEP_OPEN_ASYNC_FLUSH, 1", "KEEP_OPEN_ASYNC_FLUSH, 2", "KEEP_OPEN_ASYNC_FLUSH, 3", "KEEP_OPEN_ASYNC_FLUSH, 5"})
  void movedElementsKeepTheOrderOfTheMoves(final AfterCommitState afterCommit, final int maxNodeCount) {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final JsonResourceSession session = db.beginResourceSession("resource")) {
        final List<Long> order = new ArrayList<>(ELEMENTS);
        final long array;
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          array = wtx.insertArrayAsFirstChild().getNodeKey();
          for (int i = 0; i < ELEMENTS; i++) {
            wtx.moveTo(array);
            order.add(wtx.insertStringValueAsLastChild("element" + i).getNodeKey());
          }
          wtx.commit();
        }
        try (final JsonNodeTrx wtx = session.beginNodeTrx(maxNodeCount, afterCommit)) {
          final Random random = new Random(maxNodeCount);
          for (int i = 0; i < 60; i++) {
            // Records of different pages, so that each boundary releases the pages of the one before.
            final Long moved = order.remove(random.nextInt(order.size()));
            if (i % 2 == 0) {
              final int anchor = random.nextInt(order.size());
              assertTrue(wtx.moveTo(order.get(anchor)));
              wtx.moveSubtreeToRightSibling(moved);
              order.add(anchor + 1, moved);
            } else {
              assertTrue(wtx.moveTo(array));
              wtx.moveSubtreeToFirstChild(moved);
              order.add(0, moved);
            }
          }
          assertOrder(order, array, wtx);
          wtx.commit();
        }
        try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          assertOrder(order, array, rtx);
        }
      }
    }
  }

  private static void assertOrder(final List<Long> order, final long array, final JsonNodeReadOnlyTrx trx) {
    assertTrue(trx.moveTo(array));
    assertEquals(order.size(), trx.getChildCount());
    assertTrue(trx.moveToFirstChild());
    for (int i = 0; i < order.size(); i++) {
      assertEquals(order.get(i), trx.getNodeKey(), "element " + i);
      assertEquals(i == 0
          ? -1L
          : order.get(i - 1), trx.getLeftSiblingKey(), "left of element " + i);
      assertEquals(i + 1 < order.size(), trx.moveToRightSibling(), "right of element " + i);
    }
    assertFalse(trx.hasRightSibling());
  }
}
