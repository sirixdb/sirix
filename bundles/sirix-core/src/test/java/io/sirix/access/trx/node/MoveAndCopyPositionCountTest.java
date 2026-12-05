/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-902's move and copy rows at every target position: a subtree moved or copied to become the
 * first child, the right sibling or the left sibling of the cursor changes the counts along the
 * affected ancestor chains by its counted size and leaves every other count alone.
 *
 * <p>
 * Both documents have the same shape, a top-level record with the containers {@code p} and
 * {@code t}:
 *
 * <pre>
 * JSON  {"p":{"q":[1,2],"k":true},"t":{"u":[],"v":"w"}}
 * XML   &lt;r&gt;&lt;p&gt;&lt;q&gt;&lt;a/&gt;&lt;b/&gt;&lt;/q&gt;&lt;k/&gt;&lt;/p&gt;&lt;t&gt;&lt;u/&gt;&lt;v/&gt;&lt;/t&gt;&lt;/r&gt;
 * </pre>
 *
 * Nine counted records each (an object member is one record with its value): the top-level record
 * holds 8, {@code p} holds 4, {@code q} holds 2, {@code t} holds 2. The subtree rooted at {@code q}
 * has a counted size of 3. Moving it below {@code t} gives {@code p} 1 and {@code t} 5 and changes
 * neither the top-level record nor the document root, their common ancestors. Copying it below
 * {@code t} gives {@code t} 5, the top-level record 11 and the document root 12 and leaves
 * {@code p} at 4. A move that keeps the parent changes no count. These numbers are written out by
 * hand from TXN-901's definition; the whole document is also checked against
 * {@link io.sirix.counts.CountOracle}, which reads no stored count.
 *
 * <p>
 * Each case runs without node hashes and with them, and without and with an auto-commit threshold;
 * the writer's view is checked when the operation returns, and every revision after a cold reopen.
 */
final class MoveAndCopyPositionCountTest {

  private enum Position {
    FIRST_CHILD, RIGHT_SIBLING, LEFT_SIBLING
  }

  /** The keys of the fixture's records, found by walking it. */
  private record Keys(long top, long p, long q, long k, long t, long u, long v) {
  }

  @TempDir
  Path temporary;

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : new CountModel.Settings[] {CountModel.Settings.COUNTS_NONE,
          CountModel.Settings.COUNTS_ROLLING}) {
        for (final Position position : Position.values()) {
          for (final int maxNodes : new int[] {0, 2}) {
            cases.add(Arguments.of(model, settings, position, maxNodes));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} maxNodes={3}")
  @MethodSource("cases")
  @DisplayName("TXN-902: a move to another parent subtracts the subtree on the old chain and adds it on the new one")
  void moveToAnotherParent(final CountModel model, final CountModel.Settings settings, final Position position,
      final int maxNodes) throws Exception {
    final String context = "move " + model + " " + settings + " " + position + " maxNodes=" + maxNodes;
    final Path database = model.create(Files.createDirectories(temporary.resolve("move")), settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final Keys keys = build(model, session);
      try (final NodeTrx writer = writer(session, maxNodes)) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(cursor.moveTo(target(keys, position)));
        move(model, writer, position, keys.q);

        assertCounts(writer, keys, 9, 8, 1, 2, 5, context + ", writer");
        assertParent(writer, keys.q, keys.t, context);
        model.assertExact(writer, context + ": writer view");
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertCounts(reader, keys, 9, 8, 1, 2, 5, context + ", reader");
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  @ParameterizedTest(name = "{0} {1} {2} maxNodes={3}")
  @MethodSource("cases")
  @DisplayName("TXN-902: a move that keeps the parent changes no count")
  void moveBelowTheSameParent(final CountModel model, final CountModel.Settings settings, final Position position,
      final int maxNodes) throws Exception {
    final String context = "same parent " + model + " " + settings + " " + position + " maxNodes=" + maxNodes;
    final Path database = model.create(Files.createDirectories(temporary.resolve("same")), settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final Keys keys = build(model, session);
      try (final NodeTrx writer = writer(session, maxNodes)) {
        final NodeCursor cursor = (NodeCursor) writer;
        // Below t: u and v change places, or v becomes the first child.
        switch (position) {
          case FIRST_CHILD -> {
            assertTrue(cursor.moveTo(keys.t));
            move(model, writer, position, keys.v);
          }
          case RIGHT_SIBLING -> {
            assertTrue(cursor.moveTo(keys.v));
            move(model, writer, position, keys.u);
          }
          case LEFT_SIBLING -> {
            assertTrue(cursor.moveTo(keys.u));
            move(model, writer, position, keys.v);
          }
        }
        assertCounts(writer, keys, 9, 8, 4, 2, 2, context + ", writer");
        assertParent(writer, keys.u, keys.t, context);
        assertParent(writer, keys.v, keys.t, context);
        model.assertExact(writer, context + ": writer view");
        writer.commit();
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  @ParameterizedTest(name = "{0} {1} {2} maxNodes={3}")
  @MethodSource("cases")
  @DisplayName("TXN-902: a copy adds the subtree's counted size to every ancestor of its new position")
  void copyBelowAnotherParent(final CountModel model, final CountModel.Settings settings, final Position position,
      final int maxNodes) throws Exception {
    final String context = "copy " + model + " " + settings + " " + position + " maxNodes=" + maxNodes;
    final Path database = model.create(Files.createDirectories(temporary.resolve("copy")), settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final Keys keys = build(model, session);
      try (final NodeTrx writer = writer(session, maxNodes);
          final NodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(1)) {
        final NodeCursor cursor = (NodeCursor) writer;
        assertTrue(source.moveTo(keys.q));
        assertTrue(cursor.moveTo(target(keys, position)));
        final int open = ((AbstractResourceSession<?, ?>) session).activeTrxCount();
        copy(model, writer, position, source);
        // The copy reads its source through a transaction of its own and closes it.
        assertEquals(open, ((AbstractResourceSession<?, ?>) session).activeTrxCount(),
            context + ": transactions open after the copy");

        // The cursor is on the copy, a new record below t that holds what q holds.
        final long copy = cursor.getNodeKey();
        assertTrue(copy != keys.q, context + ": the copy is a new record");
        assertEquals(2, writer.getDescendantCount(), context + ": the copy holds two records");
        assertParent(writer, copy, keys.t, context);
        assertCounts(writer, keys, 12, 11, 4, 2, 5, context + ", writer");
        model.assertExact(writer, context + ": writer view");
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertCounts(reader, keys, 12, 11, 4, 2, 5, context + ", reader");
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /** Imports the fixture, commits it as revision 1 and returns the keys of its records. */
  private static Keys build(final CountModel model, final ResourceSession<?, ?> session) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
          : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>");
      writer.commit();
      final NodeCursor cursor = (NodeCursor) writer;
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
      assertTrue(cursor.moveToFirstChild());
      final long u = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long v = cursor.getNodeKey();
      final Keys keys = new Keys(top, p, q, k, t, u, v);
      assertCounts(writer, keys, 9, 8, 4, 2, 2, "fixture");
      return keys;
    }
  }

  private static NodeTrx writer(final ResourceSession<?, ?> session, final int maxNodes) {
    return maxNodes == 0
        ? session.beginNodeTrx()
        : session.beginNodeTrx(maxNodes);
  }

  /** Where the cursor stands so that the subtree lands below t at the given position. */
  private static long target(final Keys keys, final Position position) {
    return switch (position) {
      case FIRST_CHILD -> keys.t;
      case RIGHT_SIBLING -> keys.u;
      case LEFT_SIBLING -> keys.v;
    };
  }

  private static void move(final CountModel model, final NodeTrx writer, final Position position, final long from) {
    if (model == CountModel.JSON) {
      final JsonNodeTrx trx = (JsonNodeTrx) writer;
      switch (position) {
        case FIRST_CHILD -> trx.moveSubtreeToFirstChild(from);
        case RIGHT_SIBLING -> trx.moveSubtreeToRightSibling(from);
        case LEFT_SIBLING -> trx.moveSubtreeToLeftSibling(from);
      }
    } else {
      final XmlNodeTrx trx = (XmlNodeTrx) writer;
      switch (position) {
        case FIRST_CHILD -> trx.moveSubtreeToFirstChild(from);
        case RIGHT_SIBLING -> trx.moveSubtreeToRightSibling(from);
        case LEFT_SIBLING -> trx.moveSubtreeToLeftSibling(from);
      }
    }
  }

  private static void copy(final CountModel model, final NodeTrx writer, final Position position,
      final NodeReadOnlyTrx source) {
    if (model == CountModel.JSON) {
      final JsonNodeTrx trx = (JsonNodeTrx) writer;
      final JsonNodeReadOnlyTrx from = (JsonNodeReadOnlyTrx) source;
      switch (position) {
        case FIRST_CHILD -> trx.copySubtreeAsFirstChild(from);
        case RIGHT_SIBLING -> trx.copySubtreeAsRightSibling(from);
        case LEFT_SIBLING -> trx.copySubtreeAsLeftSibling(from);
      }
    } else {
      final XmlNodeTrx trx = (XmlNodeTrx) writer;
      final XmlNodeReadOnlyTrx from = (XmlNodeReadOnlyTrx) source;
      switch (position) {
        case FIRST_CHILD -> trx.copySubtreeAsFirstChild(from);
        case RIGHT_SIBLING -> trx.copySubtreeAsRightSibling(from);
        case LEFT_SIBLING -> trx.copySubtreeAsLeftSibling(from);
      }
    }
  }

  private static void assertParent(final NodeReadOnlyTrx trx, final long key, final long parent,
      final String context) {
    final NodeCursor cursor = (NodeCursor) trx;
    assertTrue(cursor.moveTo(key));
    assertEquals(parent, cursor.getParentKey(), context + ": parent of record " + key);
  }

  private static void assertCounts(final NodeReadOnlyTrx trx, final Keys keys, final long root, final long top,
      final long p, final long q, final long t, final String context) {
    final NodeCursor cursor = (NodeCursor) trx;
    cursor.moveToDocumentRoot();
    assertEquals(root, trx.getDescendantCount(), context + ": document root");
    assertTrue(cursor.moveTo(keys.top));
    assertEquals(top, trx.getDescendantCount(), context + ": top-level record");
    assertTrue(cursor.moveTo(keys.p));
    assertEquals(p, trx.getDescendantCount(), context + ": p");
    assertTrue(cursor.moveTo(keys.q));
    assertEquals(q, trx.getDescendantCount(), context + ": q");
    assertTrue(cursor.moveTo(keys.t));
    assertEquals(t, trx.getDescendantCount(), context + ": t");
  }
}
