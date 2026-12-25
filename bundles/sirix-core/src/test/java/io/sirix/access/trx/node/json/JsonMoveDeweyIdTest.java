/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-305 for JSON: the DeweyIDs rise in document order below their parents after every edit,
 * wherever a commit, a rollback or a revert falls between the edits.
 */
@Verifies("JAPI-305")
final class JsonMoveDeweyIdTest {

  private static final String RESOURCE = "resource";
  private static final String DOCUMENT =
      "[[\"a\",[1,2,[3]],{\"k\":[true,null],\"l\":{\"m\":\"x\"}}],{\"p\":1,\"q\":[]},\"s\",[],[4,5]]";

  /** What can replace the writer's page transaction before a move. */
  private enum Boundary {
    COMMIT, ROLLBACK, REVERT
  }

  @TempDir
  Path temporary;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void createResource() {
    final Path directory = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    database = Databases.openJsonDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
    session = database.beginResourceSession(RESOURCE);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  @Test
  @DisplayName("every move returns the transaction, also a move to the place the subtree has")
  void aMoveReturnsTheTransaction() {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT));
      final long array = child(wtx, 0, 0);
      final long moved = child(wtx, array, 0);
      final long object = child(wtx, array, 1);
      final long string = child(wtx, array, 2);
      wtx.moveTo(string);
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "left of a node with a left neighbour");
      wtx.moveTo(string);
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "already the left neighbour");
      wtx.moveTo(object);
      assertSame(wtx, wtx.moveSubtreeToLeftSibling(moved), "left of a first child");
      wtx.moveTo(string);
      assertSame(wtx, wtx.moveSubtreeToRightSibling(moved), "to the right");
      wtx.moveTo(string);
      assertSame(wtx, wtx.moveSubtreeToRightSibling(moved), "already the right neighbour");
      wtx.moveTo(array);
      assertSame(wtx, wtx.moveSubtreeToFirstChild(moved), "to the first place");
      wtx.moveTo(array);
      assertSame(wtx, wtx.moveSubtreeToFirstChild(moved), "already the first child");
      assertEquals(moved, child(wtx, array, 0));
      assertFollowDocument(wtx, "after the moves");
      wtx.commit();
    }
  }

  @ParameterizedTest(name = "after {0}")
  @EnumSource(Boundary.class)
  @DisplayName("a subtree of several levels moves to every place after a commit, a rollback and a revert")
  void aSubtreeMovesToEveryPlaceAfterABoundary(final Boundary boundary) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT));
      final long array = child(wtx, 0, 0);
      final long moved = child(wtx, array, 0);
      final long string = child(wtx, array, 2);
      final long empty = child(wtx, array, 3);
      final long last = child(wtx, array, 4);

      cross(boundary, wtx);
      wtx.moveTo(string);
      wtx.moveSubtreeToRightSibling(moved);
      assertFollowDocument(wtx, "between two siblings");
      cross(boundary, wtx);
      wtx.moveTo(array);
      wtx.moveSubtreeToFirstChild(moved);
      assertFollowDocument(wtx, "to the first place");
      cross(boundary, wtx);
      wtx.moveTo(last);
      wtx.moveSubtreeToRightSibling(moved);
      assertFollowDocument(wtx, "to the last place");
      cross(boundary, wtx);
      wtx.moveTo(empty);
      wtx.moveSubtreeToFirstChild(moved);
      assertEquals(moved, child(wtx, empty, 0));
      final Map<Long, SirixDeweyID> written = assertFollowDocument(wtx, "as an only child");
      wtx.commit();
      try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        assertEquals(written, assertFollowDocument(rtx, "in the committed revision"));
      }
    }
  }

  @ParameterizedTest(name = "maxNodes={0}")
  @ValueSource(ints = {0, 1, 3})
  @DisplayName("seeded histories of inserts, removals, moves and transaction boundaries")
  void everyStepOfAHistoryKeepsDeweyIdsInDocumentOrder(final int maxNodes) {
    for (int seed = 0; seed < 20; seed++) {
      final String resource = "history" + seed;
      database.createResource(ResourceConfiguration.newBuilder(resource).useDeweyIDs(true).build());
      try (final JsonResourceSession histories = database.beginResourceSession(resource);
          final JsonNodeTrx wtx = maxNodes == 0
              ? histories.beginNodeTrx()
              : histories.beginNodeTrx(maxNodes)) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT));
        final Random random = new Random(seed);
        for (int step = 0; step < 100; step++) {
          final String when = "seed " + seed + ", step " + step + ": " + edit(wtx, random);
          assertFollowDocument(wtx, when);
        }
        wtx.commit();
        try (final JsonNodeReadOnlyTrx rtx = histories.beginNodeReadOnlyTrx()) {
          assertFollowDocument(rtx, "seed " + seed + ", committed");
        }
      }
    }
  }

  /** One random edit between the items of arrays, which take any value beside any other. */
  private static String edit(final JsonNodeTrx wtx, final Random random) {
    final List<Long> arrays = new ArrayList<>();
    final List<Long> items = new ArrayList<>();
    wtx.moveToDocumentRoot();
    collect(wtx, arrays, items);
    final int kind = random.nextInt(10);
    if (kind == 0) {
      wtx.commit();
      return "commit";
    }
    if (kind == 1) {
      wtx.rollback();
      return "rollback";
    }
    if (kind == 2 && wtx.getRevisionNumber() > 1) {
      final int revision = 1 + random.nextInt(wtx.getRevisionNumber() - 1);
      wtx.revertTo(revision);
      return "revert to " + revision;
    }
    if (arrays.isEmpty()) {
      // A rollback or a revert went back to a revision without the outer array.
      wtx.moveToDocumentRoot();
      wtx.insertArrayAsFirstChild();
      return "insert the outer array";
    }
    final long array = arrays.get(random.nextInt(arrays.size()));
    if (items.isEmpty() || kind < 5) {
      wtx.moveTo(array);
      if (random.nextBoolean()) {
        wtx.insertArrayAsFirstChild();
      } else {
        wtx.insertStringValueAsLastChild("v");
      }
      return "insert into " + array;
    }
    final long item = items.get(random.nextInt(items.size()));
    if (kind == 5) {
      wtx.moveTo(item);
      wtx.remove();
      return "remove " + item;
    }
    final long anchor = random.nextBoolean()
        ? array
        : items.get(random.nextInt(items.size()));
    if (isSelfOrBelow(wtx, anchor, item)) {
      return "nothing";
    }
    wtx.moveTo(anchor);
    if (anchor == array) {
      wtx.moveSubtreeToFirstChild(item);
      return "move " + item + " to the first place in " + anchor;
    }
    if (random.nextBoolean()) {
      wtx.moveSubtreeToRightSibling(item);
      return "move " + item + " behind " + anchor;
    }
    wtx.moveSubtreeToLeftSibling(item);
    return "move " + item + " before " + anchor;
  }

  private static void collect(final JsonNodeTrx wtx, final List<Long> arrays, final List<Long> items) {
    final long key = wtx.getNodeKey();
    final boolean array = wtx.getKind() == NodeKind.ARRAY || wtx.getKind() == NodeKind.OBJECT_NAMED_ARRAY;
    if (array) {
      arrays.add(key);
    }
    for (boolean found = wtx.moveToFirstChild(); found; found = wtx.moveToRightSibling()) {
      if (array) {
        items.add(wtx.getNodeKey());
      }
      collect(wtx, arrays, items);
    }
    wtx.moveTo(key);
  }

  private static boolean isSelfOrBelow(final JsonNodeTrx wtx, final long node, final long ancestor) {
    wtx.moveTo(node);
    do {
      if (wtx.getNodeKey() == ancestor) {
        return true;
      }
    } while (wtx.hasParent() && wtx.moveToParent());
    return false;
  }

  private static void cross(final Boundary boundary, final JsonNodeTrx wtx) {
    wtx.commit();
    if (boundary == Boundary.COMMIT) {
      return;
    }
    final int revision = wtx.getRevisionNumber() - 1;
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.insertArrayAsFirstChild();
    if (boundary == Boundary.ROLLBACK) {
      wtx.rollback();
    } else {
      wtx.commit();
      wtx.revertTo(revision);
    }
  }

  private static long child(final JsonNodeTrx wtx, final long parent, final int index) {
    assertTrue(wtx.moveTo(parent));
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
    return wtx.getNodeKey();
  }

  /** Strictly rising along the child and sibling links, each DeweyID below that of the parent. */
  private static Map<Long, SirixDeweyID> assertFollowDocument(final JsonNodeReadOnlyTrx rtx, final String when) {
    final Map<Long, SirixDeweyID> ids = new LinkedHashMap<>();
    assertTrue(rtx.moveToDocumentRoot());
    final SirixDeweyID root = rtx.getDeweyID();
    assertEquals(SirixDeweyID.newRootID(), root, when);
    ids.put(rtx.getNodeKey(), root);
    children(rtx, root, root, ids, when);
    return ids;
  }

  /** Returns the last DeweyID in document order. */
  private static SirixDeweyID children(final JsonNodeReadOnlyTrx rtx, final SirixDeweyID parent,
      final SirixDeweyID before, final Map<Long, SirixDeweyID> ids, final String when) {
    final long key = rtx.getNodeKey();
    SirixDeweyID previous = before;
    for (boolean found = rtx.moveToFirstChild(); found; found = rtx.moveToRightSibling()) {
      final SirixDeweyID id = rtx.getDeweyID();
      final String node = when + ": node " + rtx.getNodeKey() + " has " + id;
      assertNotNull(id, node);
      assertEquals(parent, id.getParent(), node);
      assertTrue(previous.compareTo(id) < 0, node + " but follows " + previous);
      assertTrue(SirixDeweyID.compare(previous.toBytes(), id.toBytes()) < 0, node + ", bytes against " + previous);
      ids.put(rtx.getNodeKey(), id);
      previous = children(rtx, id, id, ids, when);
    }
    assertTrue(rtx.moveTo(key));
    return previous;
  }
}
