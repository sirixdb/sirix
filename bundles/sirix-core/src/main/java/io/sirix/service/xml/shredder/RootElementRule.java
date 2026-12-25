package io.sirix.service.xml.shredder;

import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.settings.Fixed;

/**
 * The rule that an XML document has at most one root element (JAPI-304), asked before an element is
 * inserted with its subtree.
 * <p>
 * The answer depends on the children the document node has at that moment, never on the position
 * the caller names: beside a comment or a processing instruction an element is welcome as long as
 * the document has no root element.
 */
public final class RootElementRule {

  /** States that the insertion replaces no node. */
  public static final long NO_REPLACED_NODE = Fixed.NULL_NODE_KEY.getStandardProperty();

  private static final long DOCUMENT_NODE_KEY = Fixed.DOCUMENT_NODE_KEY.getStandardProperty();

  private RootElementRule() {
    throw new AssertionError("no instances");
  }

  /**
   * Checks that a node may be inserted at a position relative to the cursor: nothing stands beside
   * the document node.
   *
   * @param trx the transaction that inserts the node, on the node the position is relative to
   * @param insert where the node is inserted
   * @throws IllegalStateException if the node would stand beside the document node
   */
  static void checkPlace(final XmlNodeReadOnlyTrx trx, final InsertPosition insert) {
    if (insert != InsertPosition.AS_FIRST_CHILD && trx.getKind() == NodeKind.XML_DOCUMENT) {
      throw new IllegalStateException("A node cannot be inserted beside the document node.");
    }
  }

  /**
   * Checks that an element may be inserted at a position relative to the cursor. Only an element
   * whose parent would be the document node costs a read: the document node and its children up to
   * the root element. The cursor is left where it was.
   *
   * @param trx the transaction that inserts the element, on the node the position is relative to
   * @param insert where the element is inserted
   * @param replacedNodeKey the key of the node the caller removes once the element is inserted, which
   *        therefore does not count as a root element, or {@link #NO_REPLACED_NODE}
   * @throws IllegalStateException if the element would stand beside the document node, or if the
   *         document would have two root elements
   */
  public static void checkInsert(final XmlNodeReadOnlyTrx trx, final InsertPosition insert,
      final long replacedNodeKey) {
    checkPlace(trx, insert);
    if ((insert == InsertPosition.AS_FIRST_CHILD
        ? trx.getNodeKey()
        : trx.getParentKey()) != DOCUMENT_NODE_KEY) {
      return;
    }

    final long cursor = trx.getNodeKey();
    trx.moveToDocumentRoot();
    boolean hasNode = trx.moveToFirstChild();
    while (hasNode && !(trx.getKind() == NodeKind.ELEMENT && trx.getNodeKey() != replacedNodeKey)) {
      hasNode = trx.moveToRightSibling();
    }
    trx.moveTo(cursor);
    if (hasNode) {
      throw new IllegalStateException("The document already has a root element: a second one cannot be inserted.");
    }
  }
}
