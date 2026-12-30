/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;

import static io.sirix.access.trx.node.xml.XmlStoredDeweyIds.assertFollowDocument;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-305 for the moves of an XML subtree, one case per situation. Each case compares the document
 * with the text the move gives by definition, and the DeweyIDs with the document, in the writer and
 * in the committed revision.
 */
@Verifies("JAPI-305")
final class XmlMoveDeweyIdTest {

  private static final String RESOURCE = "resource";

  /** The subtree {@code m} has three levels, with namespaces and attributes on each. */
  private static final String SUBTREE = "<m xmlns:p=\"urn:p\" xmlns:q=\"urn:q\" a=\"1\" b=\"2\" c=\"3\">"
      + "<x xmlns:r=\"urn:r\" a=\"1\" b=\"2\"/><y xmlns:r=\"urn:r\" xmlns:s=\"urn:s\" a=\"1\"><u a=\"1\">t</u><v b=\"2\"/>"
      + "</y><!--c--><z a=\"1\" b=\"2\"><w/></z></m>";

  private static final String DOCUMENT = "<r><f><g/><h/></f>" + SUBTREE + "<n/><o/></r>";

  /** What can replace the writer's page transaction before a move. */
  private enum Boundary {
    NONE, COMMIT, TWO_COMMITS, ROLLBACK, REVERT, COMMIT_AFTER_REVERT;

    void cross(final XmlNodeTrx wtx) {
      switch (this) {
        case NONE -> {
        }
        case COMMIT -> wtx.commit();
        case TWO_COMMITS -> {
          wtx.commit();
          insertAndCommit(wtx);
        }
        case ROLLBACK -> {
          wtx.commit();
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          wtx.remove();
          wtx.rollback();
        }
        case REVERT -> {
          wtx.commit();
          final int revision = wtx.getRevisionNumber() - 1;
          insertAndCommit(wtx);
          wtx.revertTo(revision);
        }
        case COMMIT_AFTER_REVERT -> {
          REVERT.cross(wtx);
          wtx.commit();
        }
      }
    }

    private static void insertAndCommit(final XmlNodeTrx wtx) {
      final long key = element(wtx, "o");
      wtx.moveTo(key);
      wtx.insertElementAsFirstChild(new QNm("late"));
      wtx.commit();
      wtx.moveTo(element(wtx, "late"));
      wtx.remove();
      wtx.commit();
    }
  }

  @TempDir
  Path temporary;

  private Database<XmlResourceSession> database;
  private XmlResourceSession session;

  @BeforeEach
  void createResource() {
    final Path directory = temporary.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    database = Databases.openXmlDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
    session = database.beginResourceSession(RESOURCE);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a move to the first place of its own parent")
  void toTheFirstPlace(final Boundary boundary) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      boundary.cross(wtx);
      wtx.moveTo(element(wtx, "r"));
      wtx.moveSubtreeToFirstChild(element(wtx, "m"));
      assertDocument(wtx, "<r>" + SUBTREE + "<f><g/><h/></f><n/><o/></r>");
    }
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a move between two siblings, given by the right one")
  void betweenTwoSiblings(final Boundary boundary) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      boundary.cross(wtx);
      wtx.moveTo(element(wtx, "o"));
      wtx.moveSubtreeToLeftSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><f><g/><h/></f><n/>" + SUBTREE + "<o/></r>");
    }
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a move to the last place of its own parent")
  void toTheLastPlace(final Boundary boundary) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      boundary.cross(wtx);
      wtx.moveTo(element(wtx, "o"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><f><g/><h/></f><n/><o/>" + SUBTREE + "</r>");
    }
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a move below another parent, between its children")
  void underAnotherParent(final Boundary boundary) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      boundary.cross(wtx);
      wtx.moveTo(element(wtx, "g"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><f><g/>" + SUBTREE + "<h/></f><n/><o/></r>");
    }
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a move below another parent, as its only child")
  void asTheOnlyChildOfAnotherParent(final Boundary boundary) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      boundary.cross(wtx);
      wtx.moveTo(element(wtx, "h"));
      wtx.moveSubtreeToFirstChild(element(wtx, "m"));
      assertDocument(wtx, "<r><f><g/><h>" + SUBTREE + "</h></f><n/><o/></r>");
    }
  }

  @ParameterizedTest(name = "a commit after each move: {0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("one subtree moved again and again")
  void theSameSubtreeAgainAndAgain(final boolean commits) {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      final long moved = element(wtx, "m");
      for (int round = 0; round < 12; round++) {
        wtx.moveTo(element(wtx, "r"));
        wtx.moveSubtreeToFirstChild(moved);
        assertFollowDocument(wtx, "first place, round " + round);
        commitIf(commits, wtx);
        wtx.moveTo(element(wtx, "n"));
        wtx.moveSubtreeToRightSibling(moved);
        assertFollowDocument(wtx, "between n and o, round " + round);
        commitIf(commits, wtx);
        wtx.moveTo(element(wtx, "h"));
        wtx.moveSubtreeToFirstChild(moved);
        assertFollowDocument(wtx, "below h, round " + round);
        commitIf(commits, wtx);
      }
      assertDocument(wtx, "<r><f><g/><h>" + SUBTREE + "</h></f><n/><o/></r>");
    }
  }

  @ParameterizedTest(name = "maxNodes={0}")
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7})
  @DisplayName("moves in a transaction that commits by itself")
  void movesWithAutomaticCommits(final int maxNodes) {
    try (final XmlNodeTrx wtx = session.beginNodeTrx(maxNodes)) {
      wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
      final long moved = element(wtx, "m");
      wtx.moveTo(element(wtx, "g"));
      wtx.moveSubtreeToRightSibling(moved);
      wtx.moveTo(element(wtx, "r"));
      wtx.moveSubtreeToFirstChild(moved);
      wtx.moveTo(element(wtx, "h"));
      wtx.moveSubtreeToFirstChild(moved);
      assertDocument(wtx, "<r><f><g/><h>" + SUBTREE + "</h></f><n/><o/></r>");
    }
  }

  @Test
  @DisplayName("every move returns the transaction, also a move to the place the subtree has")
  void aMoveReturnsTheTransaction() {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      final long moved = element(wtx, "m");
      wtx.moveTo(element(wtx, "o"));
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "left of a node with a left neighbour");
      wtx.moveTo(element(wtx, "o"));
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "already the left neighbour");
      wtx.moveTo(element(wtx, "g"));
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "left of a first child");
      wtx.moveTo(element(wtx, "h"));
      assertSame(wtx, wtx.moveSubtreeToRightSibling(moved), "to the right");
      wtx.moveTo(element(wtx, "h"));
      assertSame(wtx, wtx.moveSubtreeToRightSibling(moved), "already the right neighbour");
      wtx.moveTo(element(wtx, "r"));
      assertSame(wtx, wtx.moveSubtreeToFirstChild(moved), "to the first place");
      wtx.moveTo(element(wtx, "r"));
      assertSame(wtx, wtx.moveSubtreeToFirstChild(moved), "already the first child");
      assertDocument(wtx, "<r>" + SUBTREE + "<f><g/><h/></f><n/><o/></r>");
    }
  }

  @Test
  @DisplayName("the attributes of a childless element and of the element after it")
  void attributesOfNeighboursWithoutChildren() {
    try (final XmlNodeTrx wtx = write("<r><m><x a=\"1\" b=\"2\"/><y a=\"1\" b=\"2\"/><z c=\"3\"/></m><n/></r>")) {
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><n/><m><x a=\"1\" b=\"2\"/><y a=\"1\" b=\"2\"/><z c=\"3\"/></m></r>");
    }
  }

  @Test
  @DisplayName("the namespaces of a childless element and of the element after it")
  void namespacesOfNeighboursWithoutChildren() {
    final String moved = "<m><x xmlns:p=\"urn:p\" xmlns:q=\"urn:q\"/><y xmlns:p=\"urn:p\" xmlns:q=\"urn:q\"/></m>";
    try (final XmlNodeTrx wtx = write("<r>" + moved + "<n/></r>")) {
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><n/>" + moved + "</r>");
    }
  }

  @Test
  @DisplayName("several namespaces on the moved element itself")
  void namespacesOfTheMovedElement() {
    final String moved = "<m xmlns:p=\"urn:p\" xmlns:q=\"urn:q\" xmlns:s=\"urn:s\"/>";
    try (final XmlNodeTrx wtx = write("<r>" + moved + "<n/></r>")) {
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      assertDocument(wtx, "<r><n/>" + moved + "</r>");
    }
  }

  @Test
  @DisplayName("a move whose longer DeweyIDs outgrow the page of the moved nodes")
  void longerDeweyIdsThanThePageHasRoomFor() {
    final StringBuilder attributes = new StringBuilder();
    final StringBuilder children = new StringBuilder();
    for (int i = 0; i < 300; i++) {
      attributes.append(" a").append(i).append("=\"").append(i).append('"');
      children.append("<x a=\"").append(i).append("\"/>");
    }
    final int depth = 40;
    final String open = "<d>".repeat(depth) + "<e>";
    final String close = "</e>" + "</d>".repeat(depth);
    try (final XmlNodeTrx wtx = write("<r><m>" + children + "</m>" + open + close + "</r>")) {
      final long moved = element(wtx, "m");
      wtx.moveTo(moved);
      for (int i = 0; i < 300; i++) {
        wtx.insertAttribute(new QNm("a" + i), Integer.toString(i), Movement.TOPARENT);
      }
      wtx.commit();
      wtx.moveTo(element(wtx, "e"));
      wtx.moveSubtreeToFirstChild(moved);
      assertDocument(wtx, "<r>" + open + "<m" + attributes + ">" + children + "</m>" + close + "</r>");
    }
  }

  @ParameterizedTest(name = "commit before the move: {0}")
  @ValueSource(booleans = {true, false})
  @DisplayName("a move of nodes whose values do not fit into a page")
  void valuesLargerThanAPage(final boolean commits) {
    final String large = "v".repeat(200_000);
    final String moved = "<m a=\"" + large + "\" b=\"2\"><x c=\"" + large + "\">" + large + "</x>" + large + "</m>";
    try (final XmlNodeTrx wtx = write("<r>" + moved + "<n/></r>")) {
      commitIf(commits, wtx);
      final long subtree = element(wtx, "m");
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToFirstChild(subtree);
      assertDocument(wtx, "<r><n>" + moved + "</n></r>");
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToRightSibling(subtree);
      assertDocument(wtx, "<r><n/>" + moved + "</r>");
    }
  }

  @Test
  @DisplayName("a move renumbers the moved subtree and nothing else")
  void aMoveRenumbersOnlyTheMovedSubtree() {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      wtx.commit();
      final long moved = element(wtx, "m");
      final Map<Long, SirixDeweyID> before = assertFollowDocument(wtx, "before the move");
      wtx.moveTo(element(wtx, "h"));
      wtx.moveSubtreeToFirstChild(moved);
      final Map<Long, SirixDeweyID> after = assertFollowDocument(wtx, "after the move");
      assertEquals(before.keySet(), after.keySet());
      final SirixDeweyID root = after.get(moved);
      after.forEach((key, id) -> {
        if (root.isAncestorOrSelfOf(id)) {
          assertNotEquals(before.get(key), id, () -> "node " + key + " moved");
        } else {
          assertEquals(before.get(key), id, () -> "node " + key + " did not move");
        }
      });
      wtx.rollback();
    }
  }

  @Test
  @DisplayName("a move to the place the subtree has keeps every DeweyID")
  void aMoveToTheSamePlaceKeepsEveryDeweyId() {
    try (final XmlNodeTrx wtx = write(DOCUMENT)) {
      final Map<Long, SirixDeweyID> before = assertFollowDocument(wtx, "before the moves");
      wtx.moveTo(element(wtx, "f"));
      wtx.moveSubtreeToRightSibling(element(wtx, "m"));
      wtx.moveTo(element(wtx, "n"));
      wtx.moveSubtreeToLeftSibling(element(wtx, "m"));
      wtx.moveTo(element(wtx, "r"));
      wtx.moveSubtreeToFirstChild(element(wtx, "f"));
      assertEquals(before, assertFollowDocument(wtx, "after the moves"));
      assertDocument(wtx, DOCUMENT);
    }
  }

  @Test
  @DisplayName("a moved text that merges with its new neighbour")
  void aMovedTextThatMerges() {
    try (final XmlNodeTrx wtx = write("<r><a>one</a><b>two<c/></b><d/></r>")) {
      wtx.moveTo(element(wtx, "a"));
      wtx.moveToFirstChild();
      final long text = wtx.getNodeKey();
      wtx.moveTo(element(wtx, "b"));
      wtx.moveSubtreeToFirstChild(text);
      assertDocument(wtx, "<r><a/><b>onetwo<c/></b><d/></r>");
    }
  }

  @Test
  @DisplayName("an element inserted where a removal left room for one DeweyID")
  void insertIntoTheGapARemovalLeft() {
    try (final XmlNodeTrx wtx = write("<r><a/><b/></r>")) {
      // Halve the gap behind a until only a division below the next one fits, then free its left bound.
      insertBehind(wtx, "a", "c");
      insertBehind(wtx, "a", "d");
      insertBehind(wtx, "a", "e");
      insertBehind(wtx, "e", "f");
      wtx.moveTo(element(wtx, "e"));
      wtx.remove();
      insertBehind(wtx, "a", "g");
      assertDocument(wtx, "<r><a/><g/><f/><d/><c/><b/></r>");
    }
  }

  private static void insertBehind(final XmlNodeTrx wtx, final String anchor, final String name) {
    wtx.moveTo(element(wtx, anchor));
    wtx.insertElementAsRightSibling(new QNm(name));
  }

  private static void commitIf(final boolean commits, final XmlNodeTrx wtx) {
    if (commits) {
      wtx.commit();
    }
  }

  private XmlNodeTrx write(final String document) {
    final XmlNodeTrx wtx = session.beginNodeTrx();
    wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
    return wtx;
  }

  /** The key of the only element with a name. */
  private static long element(final XmlNodeTrx wtx, final String name) {
    final long cursor = wtx.getNodeKey();
    long found = -1;
    wtx.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(wtx);
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      if (wtx.getKind() == NodeKind.ELEMENT && wtx.getName().getLocalName().equals(name)) {
        assertEquals(-1, found, "more than one " + name);
        found = key;
      }
    }
    assertTrue(found >= 0, "no " + name);
    assertTrue(wtx.moveTo(cursor));
    return found;
  }

  private void assertDocument(final XmlNodeTrx wtx, final String expected) {
    final Map<Long, SirixDeweyID> written = assertFollowDocument(wtx, "in the writer");
    wtx.commit();
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, output).build().call();
    assertEquals(expected, output.toString(StandardCharsets.UTF_8));
    Databases.clearGlobalCaches();
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertEquals(written, assertFollowDocument(rtx, "in the committed revision"));
    }
  }
}
