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
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.exception.SirixUsageException;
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
 * TXN-308 and TXN-901 for an XML subtree import that fails part-way: nothing it wrote may be
 * committed, and only a rollback lets the writer work again.
 *
 * <p>
 * The import switches bulk-insertion mode on, which turns per-insert hash and count maintenance
 * off, and makes up for it in one pass once the shredder has finished. A failure between those two
 * points therefore leaves records that no ancestor counts. The guarantee is that such a state can
 * never reach a revision: the failure reaches the caller, the commit and any further mutation are
 * refused, and the rollback restores the committed tree.
 *
 * <p>
 * The fault needs no injection seam. An XML text that stops being well-formed after its first
 * records ({@code <i><j>z</j>}, whose {@code i} is never closed) is accepted by the reader until
 * the records are in and then fails in the shredder, which is exactly the window.
 *
 * <p>
 * The expectations come from the requirement and from the fixture, counted by hand: the base
 * document holds five records, the ordinary insert after the rollback adds one and the import adds
 * three. That single insert is what shows the rollback left no bulk mode behind: a second import
 * switches the mode on itself, so it would pass either way. Every container is additionally checked
 * against {@link io.sirix.counts.CountOracle}, which walks child and sibling links and reads no
 * stored count. The counts-off case carries the same durability guarantee, so it runs too and is
 * checked through the oracle's record count alone.
 */
final class XmlImportFailureRollbackTest {

  private enum Position {
    FIRST_CHILD, RIGHT_SIBLING
  }

  /** Five counted records: r, a, t, b and c. */
  private static final String BASE = "<r><a>t</a><b><c/></b></r>";
  private static final long BASE_RECORDS = 5;

  /** Well-formed until the end: i is never closed, so the reader fails after i, j and z went in. */
  private static final String FAILING = "<i><j>z</j>";

  /** The same shape, well-formed: three more records. */
  private static final String COMPLETE = "<i><j>z</j></i>";
  private static final long IMPORTED_RECORDS = 3;

  /** The single comment inserted between the rollback and the second import. */
  private static final long INSERTED_RECORDS = 1;

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"NO_COUNTS,FIRST_CHILD", "COUNTS_NONE,FIRST_CHILD", "COUNTS_ROLLING,FIRST_CHILD",
      "NO_COUNTS,RIGHT_SIBLING", "COUNTS_NONE,RIGHT_SIBLING", "COUNTS_ROLLING,RIGHT_SIBLING"})
  @DisplayName("TXN-308: an XML import that fails part-way commits nothing and leaves the writer recoverable")
  void anImportThatFailsPartWayCommitsNothing(final CountModel.Settings settings, final Position position)
      throws Exception {
    final CountModel model = CountModel.XML;
    final String context = settings + " " + position;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);

    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final int committed;
      final long anchor;
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, BASE);
        writer.commit();
        committed = session.getMostRecentRevisionNumber();
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        assertEquals(BASE_RECORDS, model.recordsInRevision(writer), context + ": records before the import");
        assertTrue(cursor.moveToFirstChild(), "the fixture has a root element");
        assertTrue(cursor.moveToFirstChild(), "the root element has a first child");
        assertTrue(cursor.moveToRightSibling(), "the anchor is a child of the root element, not the root element");
        anchor = cursor.getNodeKey();
      }

      try (final NodeTrx writer = session.beginNodeTrx()) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(cursor.moveTo(anchor));
        assertThrows(RuntimeException.class, () -> importAt(model, writer, position, FAILING),
            context + ": the import fails after the shredder inserted records");

        assertTrue(cursor.moveTo(anchor));
        assertRefusedAsRollbackOnly(assertThrows(SirixUsageException.class, writer::commit, context + ": the commit"),
            context + ": the commit");
        assertRefusedAsRollbackOnly(assertThrows(SirixUsageException.class,
            () -> ((XmlNodeTrx) writer).insertCommentAsFirstChild("x"), context + ": a further mutation"),
            context + ": a further mutation");

        writer.rollback();
        assertEquals(committed, session.getMostRecentRevisionNumber(),
            context + ": the failed import published nothing");
        cursor.moveToDocumentRoot();
        assertEquals(BASE_RECORDS, model.recordsInRevision(writer), context + ": records after the rollback");
        assertCounts(model, settings, writer, BASE_RECORDS, context + ": after the rollback");

        // The writer works again, and not only for another import: the import's bulk mode, which
        // turns per-insert hash and count maintenance off, is gone, so an ordinary insert maintains
        // both per operation again (TXN-902). Only a single-record operation shows this, because an
        // import switches that mode on and off itself.
        assertTrue(cursor.moveTo(anchor));
        ((XmlNodeTrx) writer).insertCommentAsFirstChild("n");
        cursor.moveToDocumentRoot();
        assertEquals(BASE_RECORDS + INSERTED_RECORDS, model.recordsInRevision(writer),
            context + ": records after an ordinary insert");
        assertCounts(model, settings, writer, BASE_RECORDS + INSERTED_RECORDS, context + ": after an ordinary insert");

        // And for the same import, well-formed this time.
        final long records = BASE_RECORDS + INSERTED_RECORDS + IMPORTED_RECORDS;
        assertTrue(cursor.moveTo(anchor));
        importAt(model, writer, position, COMPLETE);
        cursor.moveToDocumentRoot();
        assertEquals(records, model.recordsInRevision(writer), context + ": records before the commit");
        assertCounts(model, settings, writer, records, context + ": before the commit");
        writer.commit();
        cursor.moveToDocumentRoot();
        assertCounts(model, settings, writer, records, context + ": after the commit");
      }

      assertEquals(committed + 1, session.getMostRecentRevisionNumber(),
          context + ": only the well-formed import added a revision");
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        ((NodeCursor) reader).moveToDocumentRoot();
        assertEquals(BASE_RECORDS + INSERTED_RECORDS + IMPORTED_RECORDS, model.recordsInRevision(reader),
            context + ": records in the committed revision");
        assertCounts(model, settings, reader, BASE_RECORDS + INSERTED_RECORDS + IMPORTED_RECORDS,
            context + ": committed revision");
      }
    }

    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(1)) {
        ((NodeCursor) first).moveToDocumentRoot();
        assertEquals(BASE_RECORDS, model.recordsInRevision(first), context + ": revision 1 after a cold reopen");
      }
    }
    if (settings.counts) {
      model.assertEveryRevisionExactAfterColdReopen(database, context);
    }
  }

  private static void importAt(final CountModel model, final NodeTrx writer, final Position position,
      final String document) {
    if (position == Position.FIRST_CHILD) {
      model.importAsFirstChild(writer, document);
    } else {
      model.importAsRightSibling(writer, document);
    }
  }

  /**
   * With counts on, the document root holds {@code records} and every container matches the oracle.
   */
  private static void assertCounts(final CountModel model, final CountModel.Settings settings,
      final NodeReadOnlyTrx trx, final long records, final String context) {
    if (!settings.counts) {
      return;
    }
    assertEquals(records, trx.getDescendantCount(), context + ": document root");
    model.assertExact(trx, context);
  }

  /**
   * The refusal must be the rollback-only one, not a refusal the operation raises for another reason.
   */
  private static void assertRefusedAsRollbackOnly(final SirixUsageException refusal, final String context) {
    final String message = refusal.getMessage();
    assertTrue(message != null && message.contains("rollback-only"),
        context + " must be refused because the transaction is rollback-only, but was: " + message);
  }
}
