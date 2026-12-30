package io.sirix.access.trx.node.xml;

import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.service.InsertPosition;

import java.util.function.Consumer;

public interface InternalXmlNodeTrx extends InternalNodeTrx<XmlNodeTrx>, XmlNodeTrx {

  /**
   * Replaces the structural node under the cursor by the nodes that {@code content} inserts, as one
   * change: the node is removed first, so the document never holds two root elements, and no commit
   * publishes the state in between. The cursor ends on the first node of the content.
   *
   * <p>
   * A failure of the content leaves the transaction rollback-only, since the replaced node is gone
   * (JAPI-304).
   * </p>
   *
   * @param content inserts the replacement; called once, with the cursor on the left sibling of the
   *        replaced node or on its parent, and with the position to insert at relative to that node
   * @return the transaction instance
   * @throws io.sirix.exception.SirixUsageException if the cursor is on the document node, an
   *         attribute or a namespace; nothing is changed then
   */
  XmlNodeTrx replaceStructuralNode(Consumer<InsertPosition> content);
}
