package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Describes an XML subtree node by node, so that two subtrees can be compared without their node
 * keys: one line per node in document order with its depth, kind, full name (prefix, local name and
 * namespace URI), raw value and stored child and descendant counts. The namespace and attribute
 * nodes of an element follow it in stored order.
 */
public final class XmlSubtreeDescription {

  private XmlSubtreeDescription() {
    throw new AssertionError("no instances");
  }

  /**
   * Describes the subtree rooted at a node.
   *
   * @param rtx the transaction to read with; its cursor is left on {@code rootKey}
   * @param rootKey the root of the subtree
   * @return one line per node
   */
  public static List<String> describe(final XmlNodeReadOnlyTrx rtx, final long rootKey) {
    final List<String> lines = new ArrayList<>();
    describe(rtx, rootKey, 0, lines);
    return lines;
  }

  private static void describe(final XmlNodeReadOnlyTrx rtx, final long nodeKey, final int depth,
      final List<String> lines) {
    assertTrue(rtx.moveTo(nodeKey));
    final NodeKind kind = rtx.getKind();
    lines.add(depth + " " + kind + name(rtx) + value(rtx, kind) + " children=" + rtx.getChildCount() + " descendants="
        + rtx.getDescendantCount());
    if (kind == NodeKind.ELEMENT) {
      for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
        assertTrue(rtx.moveToNamespace(i));
        lines.add(depth + "  NAMESPACE" + name(rtx));
        assertTrue(rtx.moveTo(nodeKey));
      }
      for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
        assertTrue(rtx.moveToAttribute(i));
        lines.add(depth + "  ATTRIBUTE" + name(rtx) + value(rtx, NodeKind.ATTRIBUTE));
        assertTrue(rtx.moveTo(nodeKey));
      }
    }
    boolean child = rtx.moveToFirstChild();
    while (child) {
      final long childKey = rtx.getNodeKey();
      describe(rtx, childKey, depth + 1, lines);
      child = rtx.moveToRightSibling();
    }
    assertTrue(rtx.moveTo(nodeKey));
  }

  private static String name(final XmlNodeReadOnlyTrx rtx) {
    final QNm name = rtx.getName();
    return name == null
        ? ""
        : " " + name.getPrefix() + ":" + name.getLocalName() + "{" + name.getNamespaceURI() + "}";
  }

  private static String value(final XmlNodeReadOnlyTrx rtx, final NodeKind kind) {
    return kind == NodeKind.ELEMENT
        ? ""
        : " [" + rtx.getValue() + "]";
  }
}
