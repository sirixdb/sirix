/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.XmlStoredDeweyIds;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-306: every pair of a node to move and a place, for each of the three moves. A plain rule
 * says which are refused; a refused one leaves the document, the path summary, the cursor and the
 * transaction as they were.
 */
@Verifies("JAPI-306")
final class RefusedMoveTest {

  private static final String RESOURCE = "resource";
  private static final long MISSING = 1_000L;

  private enum Move {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  @TempDir
  Path temporary;

  @Test
  @DisplayName("XML: below the moved node, beside the document root, onto itself, of a missing node")
  void refusedXmlMovesChangeNothing() {
    final Path directory = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<r><m x=\"1\"><c><d/></c><e/></m><n/><o>t</o></r>"));
        final long last = wtx.getMaxNodeKey();
        final String document = PathSummaryOracle.xmlText(wtx);
        for (long moved = 0; moved <= last + 1; moved++) {
          final long node = moved > last
              ? MISSING
              : moved;
          for (long anchor = 0; anchor <= last; anchor++) {
            for (final Move move : Move.values()) {
              final boolean besideTheRoot = anchor == 0 && move != Move.FIRST_CHILD;
              if (!besideTheRoot && !isRefused(wtx, node, anchor)) {
                continue;
              }
              final String when = move + " of " + node + " at " + anchor;
              wtx.moveTo(anchor);
              assertThrows(RuntimeException.class, () -> move(wtx, move, node), when);
              assertEquals(anchor, wtx.getNodeKey(), when);
              assertEquals(document, PathSummaryOracle.xmlText(wtx), when);
            }
          }
        }
        XmlStoredDeweyIds.assertFollowDocument(wtx, "after the refused moves");
        PathSummaryOracle.assertConsistent(wtx, wtx.getPathSummary(), true, "after the refused moves");
        wtx.commit();
        assertEquals(document, PathSummaryOracle.xmlText(wtx));
      }
    }
  }

  @Test
  @DisplayName("JSON: below the moved node, beside the document root, onto itself, of a missing node")
  void refusedJsonMovesChangeNothing() {
    final Path directory = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[[1,[2],{\"a\":[3]}],4,[5],{\"b\":1,\"c\":{\"d\":2}}]"));
        final long last = wtx.getMaxNodeKey();
        final String document = text(wtx);
        for (long moved = 0; moved <= last + 1; moved++) {
          final long node = moved > last
              ? MISSING
              : moved;
          for (long anchor = 0; anchor <= last; anchor++) {
            for (final Move move : Move.values()) {
              final boolean besideTheRoot = anchor == 0 && move != Move.FIRST_CHILD;
              if (!besideTheRoot && !isRefused(wtx, node, anchor)) {
                continue;
              }
              final String when = move + " of " + node + " at " + anchor;
              wtx.moveTo(anchor);
              assertThrows(RuntimeException.class, () -> move(wtx, move, node), when);
              assertEquals(anchor, wtx.getNodeKey(), when);
              assertEquals(document, text(wtx), when);
            }
          }
        }
        wtx.commit();
        assertEquals(document, text(wtx));
      }
    }
  }

  /** The node to move is missing, is the anchor or has the anchor below it. */
  private static boolean isRefused(final XmlNodeTrx wtx, final long node, final long anchor) {
    if (node == MISSING) {
      return true;
    }
    wtx.moveTo(anchor);
    while (wtx.getNodeKey() != node) {
      if (!wtx.hasParent()) {
        return false;
      }
      wtx.moveToParent();
    }
    return true;
  }

  private static boolean isRefused(final JsonNodeTrx wtx, final long node, final long anchor) {
    if (node == MISSING) {
      return true;
    }
    wtx.moveTo(anchor);
    while (wtx.getNodeKey() != node) {
      if (!wtx.hasParent()) {
        return false;
      }
      wtx.moveToParent();
    }
    return true;
  }

  private static void move(final XmlNodeTrx wtx, final Move move, final long node) {
    switch (move) {
      case FIRST_CHILD -> wtx.moveSubtreeToFirstChild(node);
      case LEFT_SIBLING -> wtx.moveSubtreeToLeftSibling(node);
      case RIGHT_SIBLING -> wtx.moveSubtreeToRightSibling(node);
    }
  }

  private static void move(final JsonNodeTrx wtx, final Move move, final long node) {
    switch (move) {
      case FIRST_CHILD -> wtx.moveSubtreeToFirstChild(node);
      case LEFT_SIBLING -> wtx.moveSubtreeToLeftSibling(node);
      case RIGHT_SIBLING -> wtx.moveSubtreeToRightSibling(node);
    }
  }

  /** Keys, kinds and DeweyIDs along the child and sibling links. */
  private static String text(final JsonNodeReadOnlyTrx rtx) {
    final long cursor = rtx.getNodeKey();
    final StringBuilder text = new StringBuilder();
    rtx.moveToDocumentRoot();
    append(rtx, text);
    rtx.moveTo(cursor);
    return text.toString();
  }

  private static void append(final JsonNodeReadOnlyTrx rtx, final StringBuilder text) {
    final long key = rtx.getNodeKey();
    text.append(key).append(rtx.getKind()).append(rtx.getDeweyID()).append('(');
    for (boolean found = rtx.moveToFirstChild(); found; found = rtx.moveToRightSibling()) {
      append(rtx, text);
    }
    text.append(')');
    rtx.moveTo(key);
  }
}
