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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-902: a removal that fails after its count bracket opened marks the transaction rollback-only,
 * so nothing the transaction changed is committed. The requirement's guarantee is that the counts a
 * half-finished operation collected can never reach a revision.
 *
 * <p>
 * The bracket spans the whole removal, so a failure inside it leaves the subtree's records gone
 * while the ancestors still count them. No public operation fails there, so the test injects the
 * fault: a write through the transaction's storage writer gives the subtree root a right-sibling
 * key that names no record, and the removal then fails adapting that sibling — after the bracket
 * opened and after the descendants went, and for a reason that is not the negative-count refusal.
 *
 * <p>
 * The expectations come from the requirement: the removal throws, the commit and any further
 * mutation are refused, and after the rollback the transaction shows the committed state again,
 * record by record. The transaction stays usable: removing the same subtree root for real then
 * yields exact counts immediately, before any commit, against the oracle of
 * {@link io.sirix.counts.CountOracle}, which walks child and sibling links and reads no stored
 * count. A cold reopen shows exactly one added revision and the untouched first one.
 *
 * <p>
 * The counts-off case carries the same guarantee: the bracket opens whatever the setting, so the
 * failed removal must be as unpublishable there as it is with counts.
 */
final class RemovalFailureRollbackTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"JSON,NO_COUNTS", "JSON,COUNTS_NONE", "JSON,COUNTS_ROLLING", "XML,NO_COUNTS", "XML,COUNTS_NONE",
      "XML,COUNTS_ROLLING"})
  @DisplayName("TXN-902: a removal that fails inside its count bracket commits nothing and leaves the transaction recoverable")
  void aRemovalFailingInsideItsBracketCommitsNothing(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    final Path database = model.create(Files.createDirectories(temporary.resolve(model + "-" + settings)), settings);
    final int revisionBefore;
    final long subtreeRoot;
    final long rightSibling;
    final String before;
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "{\"p\":{\"q\":[1,2]},\"r\":3}"
            : "<r><p><q><a/><b/></q></p><s/></r>");
        writer.commit();
      }
      revisionBefore = session.getMostRecentRevisionNumber();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final NodeCursor cursor = (NodeCursor) reader;
        assertTrue(cursor.moveToDocumentRoot());
        assertTrue(cursor.moveToFirstChild(), "the fixture has a top-level record");
        assertTrue(cursor.moveToFirstChild(), "the top-level record has a first child");
        subtreeRoot = cursor.getNodeKey();
        assertTrue(cursor.hasFirstChild(), "the removed node is a subtree root");
        assertTrue(cursor.moveToRightSibling(), "the removed node has a right sibling to adapt");
        rightSibling = cursor.getNodeKey();
        before = image(model, settings, reader);
      }

      try (final NodeTrx writer = session.beginNodeTrx()) {
        // The fault: the subtree root names a right sibling no record backs.
        final long missing = writer.getMaxNodeKey() + 1;
        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final StructNode broken = storage.prepareRecordForModification(subtreeRoot, IndexType.DOCUMENT, -1);
        broken.setRightSiblingKey(missing);
        storage.persistRecord(broken, IndexType.DOCUMENT, -1);

        assertTrue(writer.moveTo(subtreeRoot));
        final RuntimeException failure = assertThrows(RuntimeException.class, () -> remove(model, writer),
            "the removal cannot adapt a sibling that names no record");
        assertFalse(isNegativeCountRefusal(failure),
            "the failure must not be the negative-count refusal, which is covered elsewhere: " + failure);

        assertThrows(SirixUsageException.class, writer::commit, "the transaction is rollback-only");
        assertThrows(SirixUsageException.class, () -> remove(model, writer),
            "a further mutation is refused while the transaction is rollback-only");

        writer.rollback();
        assertEquals(revisionBefore, session.getMostRecentRevisionNumber(), "the failed removal published nothing");
        assertEquals(before, image(model, settings, writer), "the rollback restored the committed state");

        // The transaction is usable again: the same removal, without the fault.
        assertTrue(writer.moveTo(subtreeRoot));
        remove(model, writer);
        assertEquals(rightSibling, ((NodeCursor) writer).getNodeKey(),
            "the removal leaves the cursor on the removed node's right sibling");
        if (settings.counts) {
          model.assertExact(writer, model + " " + settings + ": after the removal, before its commit");
        }
        writer.commit();
        if (settings.counts) {
          model.assertExact(writer, model + " " + settings + ": after the commit");
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertEquals(revisionBefore + 1, session.getMostRecentRevisionNumber(), "only the real removal added a revision");
      try (final NodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(revisionBefore)) {
        assertEquals(before, image(model, settings, first), "the revision before the failure is untouched");
      }
      try (final NodeReadOnlyTrx head = session.beginNodeReadOnlyTrx()) {
        assertFalse(head.moveTo(subtreeRoot), "the removed subtree root is gone from the new revision");
        if (settings.counts) {
          model.assertExact(head, model + " " + settings + ": after a cold reopen");
        }
      }
    }
  }

  private static boolean isNegativeCountRefusal(final RuntimeException failure) {
    final String message = failure.getMessage();
    return failure instanceof IllegalStateException && message != null && message.contains("negative");
  }

  private static void remove(final CountModel model, final NodeTrx writer) {
    if (model == CountModel.JSON) {
      ((JsonNodeTrx) writer).remove();
    } else {
      ((XmlNodeTrx) writer).remove();
    }
  }

  /** Every record in document order with its kind, stored count and, with hashes, stored hash. */
  private static String image(final CountModel model, final CountModel.Settings settings, final NodeReadOnlyTrx trx) {
    final LongArrayList keys = CountReference.preorder(model, trx);
    final StringBuilder image = new StringBuilder(keys.size() * 32);
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      assertTrue(trx.moveTo(key));
      image.append(key).append(' ').append(((NodeCursor) trx).getKind());
      if (settings.counts) {
        image.append(" count=").append(trx.getDescendantCount());
      }
      if (settings == CountModel.Settings.COUNTS_ROLLING) {
        image.append(" hash=").append(trx.getHash());
      }
      image.append('\n');
    }
    ((NodeCursor) trx).moveToDocumentRoot();
    return image.toString();
  }
}
