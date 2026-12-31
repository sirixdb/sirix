/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.sirix.JsonTestHelper;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Positions are counted from the neighbour asked last, and never from a stale one (QRY-931). */
@Verifies("QRY-931")
final class JsonItemPathsTest {

  /** Cursor moves one path of the depth used here may take beside a neighbour that was just asked. */
  private static final int MOVES_PER_PATH = 16;

  @BeforeEach
  void before() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  void after() {
    JsonTestHelper.closeEverything();
    JsonTestHelper.deleteEverything();
  }

  private static JsonResourceSession store(final String json) {
    final JsonResourceSession session =
        JsonTestHelper.getDatabase(JsonTestHelper.PATHS.PATH1.getFile()).beginResourceSession(JsonTestHelper.RESOURCE);
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
    }
    return session;
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  @DisplayName("the paths of all elements, in either direction, take work linear in their number")
  void neighboursAreCountedInOneStep(final int direction) {
    final int elements = 1_500;
    final StringBuilder json = new StringBuilder("[{\"a\":[");
    for (int i = 0; i < elements; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"b\":").append(i).append('}');
    }
    try (JsonResourceSession session = store(json.append("]}]").toString());
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final LongArrayList members = new LongArrayList(elements);
      rtx.moveTo(4);
      do {
        members.add(rtx.getFirstChildKey());
      } while (rtx.moveToRightSibling());
      assertEquals(elements, members.size());

      final AtomicLong moves = new AtomicLong();
      final JsonNodeReadOnlyTrx counted = countingMoves(rtx, moves);
      final JsonItemPaths paths = new JsonItemPaths();
      final int first = direction > 0
          ? 0
          : elements - 1;
      counted.moveTo(members.getLong(first));
      paths.pathOf(counted);
      moves.set(0);
      for (int i = first; i >= 0 && i < elements; i += direction) {
        counted.moveTo(members.getLong(i));
        assertEquals("/[0]/a/[" + i + "]/b", paths.pathOf(counted));
        assertEquals(members.getLong(i), counted.getNodeKey(), "the cursor stays on the item");
      }
      assertTrue(moves.get() <= (long) MOVES_PER_PATH * elements, moves + " moves for " + elements + " paths");
    }
  }

  @Test
  @DisplayName("an element of a write transaction is counted anew after an insertion in front of it")
  void aWriterMovesItsElements() {
    try (JsonResourceSession session = store("[1,2,3]"); JsonNodeTrx wtx = session.beginNodeTrx()) {
      final JsonItemPaths paths = new JsonItemPaths();
      wtx.moveTo(4);
      assertEquals("/[2]", paths.pathOf(wtx));
      wtx.moveTo(1);
      wtx.insertNumberValueAsFirstChild(0);
      wtx.moveTo(4);
      assertEquals("/[3]", paths.pathOf(wtx));
      wtx.moveTo(2);
      wtx.remove();
      wtx.moveTo(4);
      assertEquals("/[2]", paths.pathOf(wtx));
      wtx.rollback();
    }
  }

  @Test
  @DisplayName("a position of one revision is not taken for another")
  void eachRevisionHasItsPositions() {
    try (JsonResourceSession session = store("[1,2,3]")) {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.moveTo(1);
        wtx.insertNumberValueAsFirstChild(0);
        wtx.commit();
      }
      final JsonItemPaths paths = new JsonItemPaths();
      try (JsonNodeReadOnlyTrx older = session.beginNodeReadOnlyTrx(1);
          JsonNodeReadOnlyTrx newer = session.beginNodeReadOnlyTrx(2)) {
        for (int round = 0; round < 2; round++) {
          for (final long key : new long[] {3, 4, 2}) {
            older.moveTo(key);
            newer.moveTo(key);
            assertEquals("/[" + (key - 2) + "]", paths.pathOf(older));
            assertEquals("/[" + (key - 1) + "]", paths.pathOf(newer));
          }
        }
      }
    }
  }

  @Test
  @DisplayName("arrays nested deeper than positions are remembered are counted right")
  void deepArraysShareAPlace() {
    final int depth = 20;
    try (JsonResourceSession session = store("[0,".repeat(depth) + "1,2" + "]".repeat(depth));
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final JsonItemPaths paths = new JsonItemPaths();
      final String above = "/[1]".repeat(depth - 1);
      final long last = 2L * depth + 2;
      for (int round = 0; round < 2; round++) {
        rtx.moveTo(last);
        assertEquals(above + "/[2]", paths.pathOf(rtx));
        rtx.moveTo(last - 1);
        assertEquals(above + "/[1]", paths.pathOf(rtx));
        rtx.moveTo(1);
        assertEquals("/[]", paths.pathOf(rtx));
      }
    }
  }

  @Test
  @DisplayName("a document node has no path")
  void aDocumentHasNoPath() {
    try (JsonResourceSession session = store("[1]"); JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      assertNull(new JsonItemPaths().pathOf(rtx));
    }
  }

  private static JsonNodeReadOnlyTrx countingMoves(final JsonNodeReadOnlyTrx rtx, final AtomicLong moves) {
    return (JsonNodeReadOnlyTrx) Proxy.newProxyInstance(JsonItemPathsTest.class.getClassLoader(),
        new Class<?>[] {JsonNodeReadOnlyTrx.class}, (proxy, method, arguments) -> {
          if (method.getName().startsWith("moveTo")) {
            moves.incrementAndGet();
          }
          try {
            return method.invoke(rtx, arguments);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }
}
