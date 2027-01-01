/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.axis;

import io.sirix.Holder;
import io.sirix.XmlTestHelper;
import io.sirix.api.NodeCursor;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the walk of {@link PrecedingInDocumentOrderAxis} reads; its nodes are in
 * XmlDocumentOrderAxesPropertyTest.
 */
@Verifies("QRY-954")
final class PrecedingInDocumentOrderAxisTest {

  private static final int BRANCHES = 200;

  private Holder holder;
  private int moves;

  @BeforeEach
  void setUp() {
    XmlTestHelper.deleteEverything();
    holder = Holder.openResourceSession();
  }

  @AfterEach
  void tearDown() {
    holder.close();
    XmlTestHelper.closeEverything();
  }

  @Test
  @DisplayName("each node before the context node is read once, and the first one without the others")
  void oneWalk() {
    try (final XmlNodeTrx writer = holder.getResourceSession().beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          XmlShredder.createStringReader("<r>" + "<b><c><d/></c></b>".repeat(BRANCHES) + "<e/></r>"));
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild() && writer.moveToLastChild());
      final long context = writer.getNodeKey();

      final var axis = new PrecedingInDocumentOrderAxis(counting(writer));
      assertTrue(axis.hasNext());
      axis.nextLong();
      assertTrue(moves <= 12, "moves to the first node: " + moves);

      axis.reset(context);
      moves = 0;
      int nodes = 0;
      while (axis.hasNext()) {
        axis.nextLong();
        nodes++;
      }
      assertEquals(3 * BRANCHES, nodes);
      // One for each node; the way to the root, the way down and the return to the context node.
      assertTrue(moves <= 3 * BRANCHES + 12, "moves: " + moves);
    }
  }

  /** A cursor that counts the moves that lead to another node. */
  private NodeCursor counting(final XmlNodeTrx writer) {
    return (NodeCursor) Proxy.newProxyInstance(NodeCursor.class.getClassLoader(), new Class<?>[] {NodeCursor.class},
        (proxy, method, arguments) -> {
          final long before = writer.getNodeKey();
          try {
            return method.invoke(writer, arguments);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          } finally {
            if (writer.getNodeKey() != before) {
              moves++;
            }
          }
        });
  }
}
