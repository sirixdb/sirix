package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import org.jspecify.annotations.Nullable;

import java.util.function.Consumer;

public interface InternalXmlNodeTrx extends InternalNodeTrx<XmlNodeTrx>, XmlNodeTrx {

  /**
   * Protects a following text at the requested insertion position until the complete content is
   * placed. Only a text boundary opens an atomic publication scope; other destinations keep normal
   * automatic commits and failure semantics. The cursor is preserved.
   *
   * @param position the position of the first item of the content
   * @return an opaque token to pass unchanged to {@link #endContentInsertion(long, long, boolean)};
   *         {@link Long#MIN_VALUE} denotes an insertion without a protected text boundary
   */
  long beginContentInsertion(InsertPosition position);

  /**
   * Completes the scope opened for a content insertion. On success adjacent boundary texts join
   * unless query normalization is deferred. On failure after a mutation a protected insertion becomes
   * rollback-only. The previous boundary and publication scope are restored even if completion fails.
   * A token for an unprotected insertion is a no-op, including on failure.
   *
   * @param previousBoundary the token returned by {@link #beginContentInsertion(InsertPosition)}
   * @param mutationSequence the transaction mutation sequence before inserting the content
   * @param success whether all content was placed successfully
   */
  void endContentInsertion(long previousBoundary, long mutationSequence, boolean success);

  /**
   * Replaces the node under the cursor by the nodes that {@code content} inserts, as one change
   * (JAPI-314): the node is removed first, so nothing is ever inserted beside it, and no commit
   * publishes the state in between. The cursor ends on the first node of the content, which is the
   * left neighbour if the content starts with a text and that neighbour is one. If the content brings
   * no node, the cursor ends where a removal leaves it.
   *
   * <p>
   * A failure of the content leaves the transaction rollback-only, since the replaced node is gone.
   * </p>
   *
   * @param kind the kind of the first replacing node, or {@code null} if it is not known yet; with it
   *        a replacement that cannot be stored is refused before anything changes
   * @param content inserts the replacement; called once, with the cursor on the left sibling of the
   *        replaced node or on its parent, and with the position to insert at relative to that node
   * @return the transaction instance
   * @throws io.sirix.exception.SirixUsageException if the cursor is on the document node
   * @throws IllegalStateException if a node of that kind cannot stand in the place of this one: a
   *         structural node and an attribute or a namespace, a second root element, or a text at the
   *         start of the document
   */
  XmlNodeTrx replaceCurrentNode(@Nullable NodeKind kind, Consumer<InsertPosition> content);

  /**
   * Runs the edit script of an import as one change (JAPI-304, JAPI-310): no commit publishes a state
   * in between, and the document may hold the old and the new root element beside each other until
   * the script ends, so that a part of the stored document can become the new one and keep its node
   * keys. For the same time the names on one element may bind a prefix to two namespaces; they are
   * checked when the script has ended. A failure leaves the transaction rollback-only. The position
   * of the cursor afterwards is not defined.
   *
   * @param script changes the document through this transaction; called once
   * @return the transaction instance
   * @throws io.sirix.exception.SecondRootElementException if the script leaves two root elements
   * @throws io.sirix.exception.XmlNameConflictException if the script leaves an element whose names
   *         bind a prefix to two namespaces, or that has an attribute twice
   */
  XmlNodeTrx applyEditScript(Runnable script);

  /** Replace the current attribute using a name and value captured by an XDM caller. */
  XmlNodeTrx replaceAttribute(QNm name, String value);
}
