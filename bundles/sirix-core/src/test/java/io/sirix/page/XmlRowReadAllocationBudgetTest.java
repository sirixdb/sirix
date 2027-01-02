/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>, for a document of XML: a cursor that stays on a page of rows allocates nothing for a move, a link, a count, a
 * part of a name, a revision or a stored hash, for the nodes of a tree and for attributes and namespaces. Nothing makes the slotted form.
 */
@Isolated
@Verifies("FMT-272")
final class XmlRowReadAllocationBudgetTest {

  private static final int OPERATIONS = 200;
  private static final int NODES = 800;

  @TempDir
  private Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  private Path storeOfRows(final boolean labels, final HashType hashes) {
    final Path file = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final StringBuilder document = new StringBuilder("<all xmlns:q='urn:q'>");
    for (int i = 0; i < 300; i++) {
      document.append("<record xmlns:n='urn:n' key='k").append(i).append("' q:kind='a'><title>Text ").append(i)
              .append("</title><q:empty/><!--note ").append(i).append("--><year>").append(1990 + i % 30).append("</year></record>");
    }
    try (ForcedForms _ = ForcedForms.rows(); Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").useDeweyIDs(labels).hashType(hashes).build());
      try (XmlResourceSession session = database.beginResourceSession("r"); XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.append("</all>").toString()));
      }
    }
    Databases.clearGlobalCaches();
    return file;
  }

  private static long fields(final XmlNodeReadOnlyTrx cursor) {
    return cursor.getNodeKey() + cursor.getParentKey() + cursor.getKind().getId() + cursor.getPathNodeKey() + cursor.getLocalNameKey()
        + 3L * cursor.getPrefixKey() + 5L * cursor.getURIKey();
  }

  /** From one record of the document to the next as long as all is on the second page. */
  private static long walk(final XmlNodeReadOnlyTrx cursor, final long from) {
    long sum = 0;
    cursor.moveTo(from);
    do {
      final long record = cursor.getNodeKey();
      sum += fields(cursor) + cursor.getChildCount() + cursor.getDescendantCount() + cursor.getHash() + cursor.getFirstChildKey()
          + cursor.getLastChildKey();
      for (int i = cursor.getAttributeCount() - 1; i >= 0; i--) {
        cursor.moveToAttribute(i);
        sum += fields(cursor);
        cursor.moveToParent();
      }
      for (int i = cursor.getNamespaceCount() - 1; i >= 0; i--) {
        cursor.moveToNamespace(i);
        sum += fields(cursor);
        cursor.moveTo(record);
      }
      cursor.moveToFirstChild();
      do {
        sum += cursor.getNodeKey() + cursor.getLeftSiblingKey() + cursor.getRightSiblingKey() + cursor.getKind().getId();
        if (cursor.getKind() == NodeKind.ELEMENT) {
          sum += fields(cursor);
          if (cursor.moveToFirstChild()) {
            sum += cursor.getNodeKey() + cursor.getParentKey();
            cursor.moveToParent();
          }
        }
      } while (cursor.moveToRightSibling());
      cursor.moveToParent();
    } while (cursor.moveToRightSibling() && cursor.getNodeKey() < from + NODES);
    return sum;
  }

  @ParameterizedTest
  @CsvSource({"false, NONE", "true, ROLLING"})
  void aCursorThatStaysOnAPageOfRowsAllocatesNothing(final boolean labels, final HashType hashes) throws Exception {
    final Path file = storeOfRows(labels, hashes);
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(file);
        XmlResourceSession session = database.beginResourceSession("r");
        XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild() && cursor.moveToFirstChild());
      // Not the first page of the store: its key is 0, and much that is wrong is right for 0.
      while (cursor.getNodeKey() < PageLayout.SLOT_COUNT) {
        assertTrue(cursor.moveToRightSibling());
      }
      final long first = cursor.getNodeKey();
      assertTrue(first + NODES + 20 < 2 * PageLayout.SLOT_COUNT, "the walk leaves the page");
      final long expanded = RowLeaf.expandedPages();
      final long once = walk(cursor, first);
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a cursor on a row page of XML",
          OPERATIONS, 3, (operations, plantedObjects) -> {
            long sum = 0;
            for (int i = 0; i < operations; i++) {
              sum += walk(cursor, first);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return sum;
          });
      assertEquals(once * OPERATIONS, windows.results()[0]);
      assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slotted form");
    }
  }
}
