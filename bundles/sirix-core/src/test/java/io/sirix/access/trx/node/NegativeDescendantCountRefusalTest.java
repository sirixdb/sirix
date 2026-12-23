/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountReference;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.StructNode;
import it.unimi.dsi.fastutil.longs.LongArrayList;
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
 * TXN-902: an operation whose delta would drive a container's count below zero fails without
 * storing the negative value and marks the transaction rollback-only, so nothing the transaction
 * changed is committed.
 *
 * <p>
 * With exact counts no operation can ask for a negative count, so the test first makes a stored
 * count inconsistent: a write through the transaction's storage writer, which no public operation
 * performs, sets one container's count to 0 and commits. The next transaction removes a leaf below
 * that container. The inconsistent container is the leaf's parent in one case and its grandparent
 * in the other; in the second case the parent's count has already been lowered when the failure is
 * raised.
 *
 * <p>
 * The expectations come from the requirement: the removal throws, a commit is refused, and after
 * rollback and a cold reopen the resource has the same revisions and, record by record, the same
 * kinds, counts and hashes as before the failed transaction.
 */
final class NegativeDescendantCountRefusalTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} {1} inconsistent={2}")
  @CsvSource({"JSON,COUNTS_NONE,PARENT", "JSON,COUNTS_NONE,GRANDPARENT", "JSON,COUNTS_ROLLING,PARENT",
      "JSON,COUNTS_ROLLING,GRANDPARENT", "XML,COUNTS_NONE,PARENT", "XML,COUNTS_NONE,GRANDPARENT",
      "XML,COUNTS_ROLLING,PARENT", "XML,COUNTS_ROLLING,GRANDPARENT"})
  @DisplayName("TXN-902: a removal that would make a count negative fails, and nothing of its transaction commits")
  void removalBelowAnInconsistentCountCommitsNothing(final CountModel model, final CountModel.Settings settings,
      final String inconsistent) throws Exception {
    final Path database =
        model.create(Files.createDirectories(temporary.resolve(model + "-" + settings + "-" + inconsistent)), settings);
    final long leaf;
    final int revisionBefore;
    final String before;
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "{\"p\":{\"q\":[1,2]}}"
            : "<r><p><q><a/><b/></q></p></r>");
        writer.commit();
        // Document root, top-level record, p, q, first leaf below q.
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        assertTrue(cursor.moveToFirstChild());
        assertTrue(cursor.moveToFirstChild());
        final long grandparent = cursor.getNodeKey();
        assertTrue(cursor.moveToFirstChild());
        final long parent = cursor.getNodeKey();
        assertTrue(cursor.moveToFirstChild());
        leaf = cursor.getNodeKey();
        assertEquals(2, storedCount(writer, parent), "q holds its two leaves before the fault");
        assertEquals(3, storedCount(writer, grandparent), "p holds q and its two leaves before the fault");

        // The fault: one stored count no longer matches the tree.
        final long target = inconsistent.equals("PARENT")
            ? parent
            : grandparent;
        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final StructNode container = storage.prepareRecordForModification(target, IndexType.DOCUMENT, -1);
        container.setDescendantCount(0);
        storage.persistRecord(container, IndexType.DOCUMENT, -1);
        writer.commit();
      }
      revisionBefore = session.getMostRecentRevisionNumber();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        before = image(model, settings, reader);
      }

      try (final NodeTrx writer = session.beginNodeTrx()) {
        assertTrue(writer.moveTo(leaf));
        final RuntimeException failure = assertThrows(RuntimeException.class, () -> remove(model, writer),
            "the removal would make a count negative");
        assertTrue(failure instanceof IllegalStateException, "the refusal is an IllegalStateException: " + failure);
        assertTrue(failure.getMessage().contains("negative"), "the refusal names the cause: " + failure.getMessage());
        assertThrows(SirixUsageException.class, writer::commit, "the transaction is rollback-only");
        writer.rollback();
      }
      assertEquals(revisionBefore, session.getMostRecentRevisionNumber(), "the failed transaction published nothing");
    }

    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(revisionBefore, session.getMostRecentRevisionNumber(), "no revision was added");
      assertEquals(before, image(model, settings, reader),
          "the reopened resource shows the state before the transaction");
    }
  }

  private static void remove(final CountModel model, final NodeTrx writer) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).remove();
    } else {
      ((XmlNodeTrx) writer).remove();
    }
  }

  private static long storedCount(final NodeReadOnlyTrx trx, final long key) {
    assertTrue(trx.moveTo(key));
    return trx.getDescendantCount();
  }

  /** Every record in document order with its kind, stored count and, with hashes, stored hash. */
  private static String image(final CountModel model, final CountModel.Settings settings, final NodeReadOnlyTrx trx) {
    final LongArrayList keys = CountReference.preorder(model, trx);
    final StringBuilder image = new StringBuilder(keys.size() * 32);
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      assertTrue(trx.moveTo(key));
      image.append(key)
           .append(' ')
           .append(((NodeCursor) trx).getKind())
           .append(" count=")
           .append(trx.getDescendantCount());
      if (settings == CountModel.Settings.COUNTS_ROLLING) {
        image.append(" hash=").append(trx.getHash());
      }
      image.append('\n');
    }
    return image.toString();
  }
}
