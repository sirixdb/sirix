/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.StructNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-902 and TXN-906 together: after an operation was refused because it would make a count
 * negative and the transaction was rolled back, the same writer goes on with exact counts. Nothing
 * the refused operation collected survives the rollback.
 *
 * <p>
 * The count state lives in the records alone (TXN-906), so a rollback has to leave no trace of the
 * failed operation in the writer either. The fault that makes an operation ask for a negative count
 * is injected in the same transaction and never committed: a write through the storage writer sets
 * the count of {@code p} to 1, which no public operation does. The refused operation takes the
 * subtree of {@code q}, three counted records, out of {@code p}: by a removal, which changes one
 * ancestor chain, or by a move below {@code t}, which changes two. The refusal names the container,
 * the count it stores and the change that was asked for, which is what a damaged store is diagnosed
 * from. The rollback discards the fault with everything else.
 *
 * <p>
 * The fixture and its numbers are those of {@link MoveAndCopyPositionCountTest}: nine counted
 * records, the top-level record holds 8, {@code p} 4, {@code q} 2, {@code t} 2. After the rollback
 * the writer moves {@code q} below {@code t} (3 records leave {@code p} and arrive in {@code t})
 * and removes {@code k} (1 record leaves {@code p}), which leaves {@code p} with 0, {@code t} with
 * 5, the top-level record with 7 and the document root with 8. The whole document is also checked
 * against {@link io.sirix.counts.CountOracle}.
 *
 * <p>
 * An operation can also be refused for where it was asked to work: the document root cannot be
 * removed and cannot get a sibling, and a record cannot be moved below one of its own descendants.
 * Such a refusal changes nothing and does not make the transaction rollback-only, so the writer
 * commits and goes on at once, with the same moves and the same numbers.
 */
final class CountsAfterRefusedOperationTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} {1} refused={2}")
  @CsvSource({"JSON,COUNTS_NONE,REMOVE", "JSON,COUNTS_NONE,MOVE", "JSON,COUNTS_ROLLING,REMOVE",
      "JSON,COUNTS_ROLLING,MOVE", "XML,COUNTS_NONE,REMOVE", "XML,COUNTS_NONE,MOVE", "XML,COUNTS_ROLLING,REMOVE",
      "XML,COUNTS_ROLLING,MOVE"})
  @DisplayName("TXN-906: after a refused operation and a rollback the same writer keeps exact counts")
  void theWriterGoesOnExactlyAfterARefusal(final CountModel model, final CountModel.Settings settings,
      final String refused) throws Exception {
    final String context = model + " " + settings + " refused=" + refused;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
          : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>");
      writer.commit();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();
      assertEquals(4, count(writer, p), context + ": p before the fault");

      // The fault, uncommitted: p's stored count no longer matches the tree.
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      final StructNode container = storage.prepareRecordForModification(p, IndexType.DOCUMENT, -1);
      container.setDescendantCount(1);
      storage.persistRecord(container, IndexType.DOCUMENT, -1);

      final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> {
        if (refused.equals("REMOVE")) {
          assertTrue(cursor.moveTo(q));
          remove(model, writer);
        } else {
          assertTrue(cursor.moveTo(t));
          moveToFirstChild(model, writer, q);
        }
      }, context + ": the operation would make p's count negative");
      assertTrue(refusal.getMessage().contains("negative"), refusal.getMessage());
      // The diagnosis names the container, the count it stores and the change that was asked for.
      assertTrue(refusal.getMessage().contains("node " + p + " "), refusal.getMessage());
      assertTrue(refusal.getMessage().contains(": 1 changed by -3"), refusal.getMessage());
      assertThrows(SirixUsageException.class, writer::commit, context + ": the transaction is rollback-only");
      writer.rollback();

      // The rollback discarded the fault and the refused operation.
      assertEquals(4, count(writer, p), context + ": p after the rollback");
      assertEquals(2, count(writer, t), context + ": t after the rollback");
      assertEquals(8, count(writer, top), context + ": top-level record after the rollback");
      model.assertExact(writer, context + ": writer after the rollback");

      moveAndRemove(model, writer, top, p, q, k, t, context);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  @ParameterizedTest(name = "{0} {1} refused={2}")
  @CsvSource({"JSON,COUNTS_NONE,REMOVE_ROOT", "JSON,COUNTS_NONE,COPY", "JSON,COUNTS_NONE,MOVE_INTO_ITSELF",
      "JSON,COUNTS_ROLLING,REMOVE_ROOT", "JSON,COUNTS_ROLLING,COPY", "JSON,COUNTS_ROLLING,MOVE_INTO_ITSELF",
      "XML,COUNTS_NONE,REMOVE_ROOT", "XML,COUNTS_NONE,COPY", "XML,COUNTS_NONE,MOVE_INTO_ITSELF",
      "XML,COUNTS_ROLLING,REMOVE_ROOT", "XML,COUNTS_ROLLING,COPY", "XML,COUNTS_ROLLING,MOVE_INTO_ITSELF",
      "JSON,COUNTS_NONE,MOVE_BESIDE_ITS_DESCENDANT", "JSON,COUNTS_ROLLING,MOVE_BESIDE_ITS_DESCENDANT",
      "XML,COUNTS_NONE,MOVE_BESIDE_ITS_DESCENDANT", "XML,COUNTS_ROLLING,MOVE_BESIDE_ITS_DESCENDANT"})
  @DisplayName("TXN-902: an operation refused for its position changes nothing, and the writer goes on without a rollback")
  void aRefusedPositionLeavesTheWriterWorking(final CountModel model, final CountModel.Settings settings,
      final String refused) throws Exception {
    final String context = model + " " + settings + " refused=" + refused;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
          : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>");
      writer.commit();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // The document root can neither be removed nor get a sibling, and no record moves below itself,
      // as a child or as a sibling of one of its descendants.
      cursor.moveToDocumentRoot();
      if (refused.equals("REMOVE_ROOT")) {
        assertThrows(SirixUsageException.class, () -> remove(model, writer), context);
      } else if (refused.startsWith("MOVE_")) {
        assertTrue(cursor.moveTo(q));
        final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> {
          if (refused.equals("MOVE_INTO_ITSELF")) {
            moveToFirstChild(model, writer, p);
          } else {
            moveToRightSibling(model, writer, p);
          }
        }, context);
        assertTrue(refusal.getMessage().contains("ancestor"), refusal.getMessage());
      } else {
        try (final NodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
          assertTrue(source.moveTo(q));
          final int open = ((AbstractResourceSession<?, ?>) session).activeTrxCount();
          assertThrows(RuntimeException.class, () -> copyAsRightSibling(model, writer, source), context);
          // The copy reads its source through a transaction of its own and closes it when it fails.
          assertEquals(open, ((AbstractResourceSession<?, ?>) session).activeTrxCount(),
              context + ": transactions open after the refused copy");
        }
      }

      // Nothing changed, and the transaction is neither rollback-only nor inside the refused operation.
      assertEquals(4, count(writer, p), context + ": p after the refusal");
      assertEquals(2, count(writer, t), context + ": t after the refusal");
      assertEquals(8, count(writer, top), context + ": top-level record after the refusal");
      model.assertExact(writer, context + ": writer after the refusal");
      writer.commit();

      moveAndRemove(model, writer, top, p, q, k, t, context);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  @ParameterizedTest(name = "{0} {1} discarded by {2}")
  @CsvSource({"JSON,COUNTS_NONE,ROLLBACK", "JSON,COUNTS_NONE,REVERT", "JSON,COUNTS_ROLLING,ROLLBACK",
      "JSON,COUNTS_ROLLING,REVERT", "XML,COUNTS_NONE,ROLLBACK", "XML,COUNTS_NONE,REVERT", "XML,COUNTS_ROLLING,ROLLBACK",
      "XML,COUNTS_ROLLING,REVERT"})
  @DisplayName("TXN-906: a removal that fails half-way is discarded with its transaction, and the same writer keeps exact counts")
  void aHalfDoneRemovalIsDiscarded(final CountModel model, final CountModel.Settings settings, final String discard)
      throws Exception {
    final String context = model + " " + settings + " discarded by " + discard;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
          : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>");
      writer.commit();
      final int committed = session.getMostRecentRevisionNumber();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // The fault, uncommitted: q's right sibling is a record that does not exist. The removal of q
      // starts, drops q's subtree and fails when it turns to that sibling.
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      final StructNode damaged = storage.prepareRecordForModification(q, IndexType.DOCUMENT, -1);
      damaged.setRightSiblingKey(k + 1_000);
      storage.persistRecord(damaged, IndexType.DOCUMENT, -1);
      assertTrue(cursor.moveTo(q));
      assertThrows(RuntimeException.class, () -> remove(model, writer), context + ": the removal fails half-way");

      if (discard.equals("ROLLBACK")) {
        writer.rollback();
      } else {
        writer.revertTo(committed);
      }

      // The fault and the half-done removal are gone, and nothing of them reaches the next operations:
      // each stores its counts when it returns.
      assertEquals(4, count(writer, p), context + ": p after the failed removal was discarded");
      assertEquals(2, count(writer, t), context + ": t after the failed removal was discarded");
      assertEquals(8, count(writer, top), context + ": top-level record after the failed removal was discarded");
      model.assertExact(writer, context + ": writer after the failed removal was discarded");

      moveAndRemove(model, writer, top, p, q, k, t, context);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /**
   * Moves {@code q} below {@code t} and removes {@code k}, checking the counts the writer shows when
   * each operation returns.
   */
  private static void moveAndRemove(final CountModel model, final NodeTrx writer, final long top, final long p,
      final long q, final long k, final long t, final String context) {
    final NodeCursor cursor = (NodeCursor) writer;
    assertTrue(cursor.moveTo(t));
    moveToFirstChild(model, writer, q);
    assertEquals(1, count(writer, p), context + ": p after the move");
    assertEquals(5, count(writer, t), context + ": t after the move");
    assertEquals(8, count(writer, top), context + ": top-level record after the move");
    model.assertExact(writer, context + ": writer after the move");

    assertTrue(cursor.moveTo(k));
    remove(model, writer);
    assertEquals(0, count(writer, p), context + ": p after the removal");
    assertEquals(5, count(writer, t), context + ": t after the removal");
    assertEquals(7, count(writer, top), context + ": top-level record after the removal");
    cursor.moveToDocumentRoot();
    assertEquals(8, writer.getDescendantCount(), context + ": document root after the removal");
    model.assertExact(writer, context + ": writer after the removal");
  }

  private static long count(final NodeTrx writer, final long key) {
    assertTrue(((NodeCursor) writer).moveTo(key));
    return writer.getDescendantCount();
  }

  private static void remove(final CountModel model, final NodeTrx writer) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).remove();
    } else {
      ((XmlNodeTrx) writer).remove();
    }
  }

  private static void copyAsRightSibling(final CountModel model, final NodeTrx writer, final NodeReadOnlyTrx source) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).copySubtreeAsRightSibling((JsonNodeReadOnlyTrx) source);
    } else {
      ((XmlNodeTrx) writer).copySubtreeAsRightSibling((XmlNodeReadOnlyTrx) source);
    }
  }

  private static void moveToRightSibling(final CountModel model, final NodeTrx writer, final long from) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).moveSubtreeToRightSibling(from);
    } else {
      ((XmlNodeTrx) writer).moveSubtreeToRightSibling(from);
    }
  }

  private static void moveToFirstChild(final CountModel model, final NodeTrx writer, final long from) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).moveSubtreeToFirstChild(from);
    } else {
      ((XmlNodeTrx) writer).moveSubtreeToFirstChild(from);
    }
  }
}
