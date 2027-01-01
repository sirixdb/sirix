package io.sirix.query.node;

import io.sirix.utils.ToStringHelper;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.AttributeAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.NonStructuralWrapperAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.query.DocumentFailures;
import io.sirix.query.stream.node.SirixNodeStream;
import io.sirix.query.stream.node.TemporalSirixNodeStream;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.update.op.UpdateOp;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Una;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.Scope;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.AbstractTemporalNode;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jdm.node.TemporalNode;
import io.brackit.query.jdm.type.NodeType;
import io.brackit.query.node.parser.NavigationalSubtreeParser;
import io.brackit.query.node.parser.NavigationalSubtreeProcessor;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeListener2HandlerAdapter;
import io.brackit.query.node.parser.NodeSubtreeParser;
import it.unimi.dsi.fastutil.objects.Object2ObjectLinkedOpenHashMap;
import org.jspecify.annotations.Nullable;
import io.brackit.query.jdm.Axis;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.exception.SirixException;
import io.sirix.exception.XmlNameConflictException;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.InsertPosition;
import io.sirix.settings.Fixed;
import io.sirix.query.StructuredDBItem;

import java.util.Collections;
import java.util.Objects;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * A node which is used to provide all XDM functionality as well as temporal functions.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class XmlDBNode extends AbstractTemporalNode<XmlDBNode> implements StructuredDBItem<XmlNodeReadOnlyTrx> {

  /** Sirix {@link XmlNodeReadOnlyTrx}. */
  private final XmlNodeReadOnlyTrx rtx;

  /** Sirix node key. */
  private final long nodeKey;

  /** Kind of node. */
  private final NodeKind kind;

  /** Collection this node is part of. */
  private final XmlDBCollection collection;

  /** Determines if write-transaction is present. */
  private final boolean isWtx;

  /** {@link Scope} of node. */
  private @Nullable SirixScope scope;

  /**
   * Constructor.
   *
   * @param rtx {@link XmlNodeReadOnlyTrx} for providing reading access to the underlying node
   * @param collection {@link XmlDBCollection} reference
   */
  public XmlDBNode(final XmlNodeReadOnlyTrx rtx, final XmlDBCollection collection) {
    this.collection = requireNonNull(collection);
    this.rtx = requireNonNull(rtx);
    isWtx = this.rtx instanceof XmlNodeTrx;
    nodeKey = this.rtx.getNodeKey();
    kind = this.rtx.getKind();
    deweyID = this.rtx.getResourceSession().getResourceConfig().areDeweyIDsStored
        ? this.rtx.getDeweyID()
        : null;
  }

  private XmlDBNode(final XmlNodeTrx reader, final XmlDBNode source) {
    collection = source.collection;
    rtx = reader;
    isWtx = true;
    nodeKey = source.nodeKey;
    kind = source.kind;
    deweyID = source.deweyID;
  }

  /** Whether the transaction of this node still has it. */
  public boolean isStored() {
    return rtx.hasNode(nodeKey);
  }

  /** Apply to this private writer target, skipping nodes removed by earlier pending operations. */
  public void applyUpdate(final UpdateOp operation) {
    requireNonNull(operation);
    if (!isWtx) {
      throw new IllegalStateException("Update execution requires a writer target");
    }
    if (rtx.moveTo(nodeKey)) {
      operation.apply(this);
    }
  }

  /**
   * Create an execution-owned target for the same stored resource without rebinding this node's
   * reader. A removed target retains its metadata for pending-update conflict checks.
   *
   * @param writer execution writer for this node's database and resource
   * @return a new private writer node, including for a target that no longer exists
   * @throws IllegalArgumentException if the writer belongs to a different database or resource
   */
  public XmlDBNode writerView(final XmlNodeTrx writer) {
    requireNonNull(writer);
    final ResourceConfiguration resource = rtx.getResourceSession().getResourceConfig();
    final ResourceConfiguration writerResource = writer.getResourceSession().getResourceConfig();
    if (resource.getDatabaseId() != writerResource.getDatabaseId() || resource.getID() != writerResource.getID()) {
      throw new IllegalArgumentException("Writer belongs to a different resource");
    }
    return writer.moveTo(nodeKey)
        ? new XmlDBNode(writer, collection)
        : new XmlDBNode(writer, this);
  }

  /** Optional dewey ID. */
  private final SirixDeweyID deweyID;

  /**
   * Reject detached targets before a getter or mutation can use an unrelated cursor position.
   */
  private void moveRtx() {
    if (!rtx.moveTo(nodeKey)) {
      throw new DocumentException("Node no longer exists: %s", nodeKey);
    }
  }

  /**
   * Get underlying node.
   *
   * @return underlying node
   */
  private ImmutableNode getImmutableNode() {
    moveRtx();
    return rtx.getNode();
  }

  public XmlNodeReadOnlyTrx getRtx() {
    moveRtx();
    return rtx;
  }

  @Override
  public boolean isSelfOf(final Node<?> other) {
    if (other instanceof XmlDBNode node) {
      assert node.getNodeClassID() == this.getNodeClassID();
      return node.nodeKey == nodeKey && isSameDocument(node);
    }
    return false;
  }

  /** Query identity and structural relationships require the same database/resource revision. */
  private boolean isSameDocument(final XmlDBNode node) {
    final ResourceConfiguration configuration = rtx.getResourceSession().getResourceConfig();
    final ResourceConfiguration otherConfiguration = node.rtx.getResourceSession().getResourceConfig();
    return configuration.getDatabaseId() == otherConfiguration.getDatabaseId()
        && configuration.getID() == otherConfiguration.getID()
        && rtx.getRevisionNumber() == node.rtx.getRevisionNumber();
  }

  @Override
  public boolean isParentOf(final Node<?> other) {
    moveRtx();
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      return node.getImmutableNode().getParentKey() == nodeKey;
    }
    return false;
  }

  @Override
  public boolean isChildOf(final Node<?> other) {
    moveRtx();
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
        return node.nodeKey == rtx.getParentKey();
      }
    }
    return false;
  }

  @Override
  public boolean isDescendantOf(final Node<?> other) {
    moveRtx();
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
        if (deweyID != null) {
          return deweyID.isDescendantOf(node.deweyID);
        } else {
          final long otherKey = node.nodeKey;
          for (final var axis = new AncestorAxis(rtx); axis.hasNext();) {
            if (axis.nextLong() == otherKey) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  /**
   * Get the backing transaction, including for a detached node or a closed transaction. An open
   * cursor is positioned on this node if it still exists.
   *
   * @return transaction handle
   */
  @Override
  public XmlNodeReadOnlyTrx getTrx() {
    if (!rtx.isClosed()) {
      rtx.moveTo(nodeKey);
    }
    return rtx;
  }

  @Override
  public boolean isDescendantOrSelfOf(final Node<?> other) {
    moveRtx();
    boolean retVal = false;
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (isSelfOf(other)) {
        retVal = true;
      } else {
        retVal = isDescendantOf(other);
      }
    }
    return retVal;
  }

  @Override
  public boolean isAncestorOf(final Node<?> other) {
    moveRtx();
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (deweyID != null) {
        return deweyID.isAncestorOf(node.deweyID);
      } else {
        return isAncestorOfNode(node);
      }
    }
    return false;
  }

  @Override
  public boolean isAncestorOrSelfOf(final Node<?> other) {
    moveRtx();
    boolean retVal = false;
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (deweyID != null) {
        retVal = deweyID.isAncestorOrSelfOf(node.deweyID);
      } else {
        if (isSelfOf(other)) {
          retVal = true;
        } else {
          retVal = isAncestorOfNode(node);
        }
      }
    }
    return retVal;
  }

  private boolean isAncestorOfNode(final XmlDBNode node) {
    node.moveRtx();
    while (node.rtx.moveToParent()) {
      if (node.rtx.getNodeKey() == nodeKey) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean isSiblingOf(final Node<?> other) {
    moveRtx();
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      assert node.getNodeClassID() == this.getNodeClassID();
      if (kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE || node.kind == NodeKind.ATTRIBUTE
          || node.kind == NodeKind.NAMESPACE || nodeKey == node.nodeKey) {
        return false;
      }
      if (deweyID != null) {
        return deweyID.isSiblingOf(node.deweyID);
      }
      final long parentKey = rtx.getParentKey();
      node.moveRtx();
      return parentKey != Fixed.NULL_NODE_KEY.getStandardProperty() && parentKey == node.rtx.getParentKey();
    }
    return false;
  }

  @Override
  public boolean isPrecedingSiblingOf(final Node<?> other) {
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      moveRtx();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE && node.kind != NodeKind.ATTRIBUTE
          && node.kind != NodeKind.NAMESPACE) {
        if (deweyID != null) {
          return deweyID.isPrecedingSiblingOf(node.deweyID);
        } else {
          final long otherKey = node.nodeKey;
          while (rtx.hasRightSibling()) {
            rtx.moveToRightSibling();
            if (rtx.getNodeKey() == otherKey) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  @Override
  public boolean isFollowingSiblingOf(final Node<?> other) {
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      moveRtx();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE && node.kind != NodeKind.ATTRIBUTE
          && node.kind != NodeKind.NAMESPACE) {
        if (deweyID != null) {
          return deweyID.isFollowingSiblingOf(node.deweyID);
        } else {
          final long otherKey = node.nodeKey;
          while (rtx.hasLeftSibling()) {
            rtx.moveToLeftSibling();
            if (rtx.getNodeKey() == otherKey) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  @Override
  public boolean isPrecedingOf(final Node<?> other) {
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      moveRtx();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
        if (deweyID != null) {
          return deweyID.isPrecedingOf(node.deweyID);
        } else {
          final long otherNodeKey;
          if (node.kind == NodeKind.ATTRIBUTE || node.kind == NodeKind.NAMESPACE) {
            node.moveRtx();
            otherNodeKey = node.rtx.getParentKey();
            moveRtx();
          } else {
            otherNodeKey = node.nodeKey;
          }
          for (final var axis = new FollowingAxis(rtx); axis.hasNext();) {
            if (axis.nextLong() == otherNodeKey) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  @Override
  public boolean isFollowingOf(final Node<?> other) {
    if (other instanceof XmlDBNode node && isSameDocument(node)) {
      moveRtx();
      if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
        if (deweyID != null) {
          return deweyID.isFollowingOf(node.deweyID);
        } else {
          final long otherNodeKey;
          if (node.kind == NodeKind.ATTRIBUTE || node.kind == NodeKind.NAMESPACE) {
            node.moveRtx();
            otherNodeKey = node.rtx.getParentKey();
            moveRtx();
            while (rtx.moveToParent()) {
              if (rtx.getNodeKey() == otherNodeKey) {
                return true;
              }
            }
            moveRtx();
          } else {
            otherNodeKey = node.nodeKey;
          }
          for (final var axis = new PrecedingAxis(rtx); axis.hasNext();) {
            if (axis.nextLong() == otherNodeKey) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  @Override
  public boolean isAttributeOf(final Node<?> other) {
    moveRtx();
    return kind == NodeKind.ATTRIBUTE && other instanceof XmlDBNode node && isSameDocument(node)
        && rtx.getParentKey() == node.nodeKey;
  }

  @Override
  public boolean isDocumentOf(final Node<?> other) {
    moveRtx();
    return getKind() == Kind.DOCUMENT && other instanceof XmlDBNode node && isSameDocument(node);
  }

  @Override
  public boolean isDocumentRoot() {
    moveRtx();
    return rtx.getParentKey() == Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public boolean isRoot() {
    moveRtx();
    return rtx.getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty();
  }

  @Override
  public int getNodeClassID() {
    return 1732483;
  }

  @Override
  public XmlDBCollection getCollection() {
    return collection;
  }

  @Override
  public @Nullable Scope getScope() {
    if (scope == null && kind == NodeKind.ELEMENT) {
      scope = new SirixScope(this);
    }
    return scope;
  }

  @Override
  public Kind getKind() {
    if (!rtx.isClosed()) {
      rtx.moveTo(nodeKey);
    }
    // $CASES-OMITTED$
    return switch (kind) {
      case XML_DOCUMENT -> Kind.DOCUMENT;
      case ELEMENT -> Kind.ELEMENT;
      case TEXT -> Kind.TEXT;
      case COMMENT -> Kind.COMMENT;
      case PROCESSING_INSTRUCTION -> Kind.PROCESSING_INSTRUCTION;
      case NAMESPACE -> Kind.NAMESPACE;
      case ATTRIBUTE -> Kind.ATTRIBUTE;
      default -> throw new IllegalStateException("Kind not known!");
    };
  }

  @Override
  public QNm getName() {
    moveRtx();
    return rtx.getName();
  }

  @Override
  public void setName(final QNm name) throws DocumentException {
    if (isWtx) {
      final XmlNodeTrx wtx = (XmlNodeTrx) rtx;
      final long originalKey = wtx.getNodeKey();
      moveRtx();
      if (wtx.isNameNode()) {
        try {
          wtx.setName(name);
          declarePrefix(wtx, name);
        } catch (final XmlNameConflictException e) {
          throw nameConflict(wtx, originalKey, e);
        } catch (final SirixException e) {
          throw new DocumentException(e);
        }
      } else {
        throw new DocumentException("Node has no name!");
      }
    } else {
      final long originalKey = existingWriterKey();
      final XmlNodeTrx wtx = getWtx();
      try {
        wtx.setName(name);
        declarePrefix(wtx, name);
      } catch (final XmlNameConflictException e) {
        throw nameConflict(wtx, originalKey, e);
      } catch (final SirixException e) {
        wtx.rollback();
        wtx.close();
        throw new DocumentException(e);
      }
    }
  }

  @Override
  public Atomic getValue() {
    moveRtx();

    // $CASES-OMITTED$
    final String value = switch (kind) {
      case XML_DOCUMENT, ELEMENT -> expandString();
      case ATTRIBUTE, COMMENT, PROCESSING_INSTRUCTION -> emptyIfNull(rtx.getValue());
      case TEXT -> rtx.getValue();
      default -> "";
    };
    return new Una(value);
  }

  /**
   * Treat a node value of null as an empty string.
   *
   * @param s the node value
   * @return a zero-length string if s is null, otherwise s
   */
  private static String emptyIfNull(final String s) {
    return (s == null
        ? ""
        : s);
  }

  /**
   * Filter text nodes.
   *
   * @return concatenated String of text node values
   */
  private String expandString() {
    final StringBuilder buffer = new StringBuilder();
    final var axis = new DescendantAxis(rtx);
    while (axis.hasNext()) {
      axis.nextLong();
      if (rtx.isText()) {
        buffer.append(rtx.getValue());
      }
    }
    return buffer.toString();
  }

  @Override
  public void setValue(final Atomic value) throws DocumentException {
    moveRtx();
    if (!rtx.isValueNode()) {
      throw new DocumentException("Node has no value!");
    }
    if (isWtx) {
      final XmlNodeTrx wtx = (XmlNodeTrx) rtx;
      try {
        wtx.setValue(value.stringValue());
      } catch (final SirixException e) {
        throw new DocumentException(e);
      }
    } else {
      final XmlNodeTrx wtx = getWtx();
      try {
        wtx.setValue(value.stringValue());
      } catch (final SirixException e) {
        wtx.rollback();
        wtx.close();
        throw new DocumentException(e);
      }
    }
  }

  @Override
  public XmlDBNode getParent() {
    if (rtx.moveTo(nodeKey) && rtx.hasParent()) {
      rtx.moveToParent();
      return new XmlDBNode(rtx, collection);
    }
    return null;
  }

  @Override
  public XmlDBNode getFirstChild() {
    if (rtx.moveTo(nodeKey) && rtx.hasFirstChild()) {
      rtx.moveToFirstChild();
      return new XmlDBNode(rtx, collection);
    }
    return null;
  }

  @Override
  public XmlDBNode getLastChild() {
    if (rtx.moveTo(nodeKey) && rtx.hasLastChild()) {
      rtx.moveToLastChild();
      return new XmlDBNode(rtx, collection);
    }
    return null;
  }

  @Override
  public Stream<XmlDBNode> getChildren() {
    moveRtx();
    return new SirixNodeStream(new ChildAxis(rtx), collection);
  }

  // Returns all nodes in the subtree _including_ the subtree root.
  @Override
  public Stream<XmlDBNode> getSubtree() {
    moveRtx();
    return new SirixNodeStream(new NonStructuralWrapperAxis(new DescendantAxis(rtx, IncludeSelf.YES)), collection);
  }

  @Override
  public boolean hasChildren() {
    moveRtx();
    return rtx.hasFirstChild();
  }

  @Override
  public XmlDBNode getNextSibling() {
    if (rtx.moveTo(nodeKey) && rtx.hasRightSibling()) {
      rtx.moveToRightSibling();
      return new XmlDBNode(rtx, collection);
    }
    return null;
  }

  @Override
  public XmlDBNode getPreviousSibling() {
    if (rtx.moveTo(nodeKey) && rtx.hasLeftSibling()) {
      rtx.moveToLeftSibling();
      return new XmlDBNode(rtx, collection);
    }
    return null;
  }

  @Override
  public XmlDBNode append(final Kind kind, final QNm name, final Atomic value) {
    if (isWtx) {
      moveRtx();
      final XmlNodeTrx wtx = (XmlNodeTrx) rtx;
      try {
        return append(wtx, kind, name, value);
      } catch (final DocumentException e) {
        wtx.rollback();
        wtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return append(wtx, kind, name, value);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode append(final XmlNodeTrx wtx, final Kind kind, final QNm name, final Atomic value) {
    try {
      if (wtx.hasFirstChild()) {
        wtx.moveToLastChild();
        insertNodeAsRightSibling(wtx, kind, name, value);
      } else {
        insertNodeAsFirstChild(wtx, kind, name, value);
      }
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }

    return new XmlDBNode(wtx, collection);
  }

  private void insertNodeAsRightSibling(XmlNodeTrx wtx, Kind kind, QNm name, Atomic value) {
    switch (kind) {
      case DOCUMENT:
        break;
      case ELEMENT:
        wtx.insertElementAsRightSibling(name);
        break;
      case ATTRIBUTE:
        wtx.insertAttribute(name, value.asStr().stringValue());
        break;
      case NAMESPACE:
        wtx.insertNamespace(name);
        break;
      case TEXT:
        wtx.insertTextAsRightSibling(value.asStr().stringValue());
        break;
      case COMMENT:
        wtx.insertCommentAsRightSibling(value.asStr().stringValue());
        break;
      case PROCESSING_INSTRUCTION:
        wtx.insertPIAsRightSibling(name.getLocalName(), value.asStr().stringValue());
        break;
      default:
        throw new AssertionError(); // May not happen.
    }
  }

  private void insertNodeAsFirstChild(XmlNodeTrx wtx, Kind kind, QNm name, Atomic value) {
    switch (kind) {
      case DOCUMENT:
        break;
      case ELEMENT:
        wtx.insertElementAsFirstChild(name);
        break;
      case ATTRIBUTE:
        wtx.insertAttribute(name, value.asStr().stringValue());
        break;
      case NAMESPACE:
        wtx.insertNamespace(name);
        break;
      case TEXT:
        wtx.insertTextAsFirstChild(value.asStr().stringValue());
        break;
      case COMMENT:
        wtx.insertCommentAsFirstChild(value.asStr().stringValue());
        break;
      case PROCESSING_INSTRUCTION:
        wtx.insertPIAsFirstChild(name.getLocalName(), value.asStr().stringValue());
        break;
      default:
        throw new AssertionError(); // May not happen.
    }
  }

  @Override
  public XmlDBNode append(final Node<?> child) {
    if (isWtx) {
      moveRtx();
      try {
        return append((XmlNodeTrx) rtx, child);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return append(wtx, child);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode append(final XmlNodeTrx wtx, final Node<?> child) {
    try {
      if (!(child.getKind() == Kind.ELEMENT))
        return append(wtx, child.getKind(), child.getName(), child.getValue());

      final SubtreeBuilder builder;

      if (wtx.hasFirstChild()) {
        wtx.moveToLastChild();

        builder = new SubtreeBuilder(collection, wtx, InsertPosition.AS_RIGHT_SIBLING, Collections.emptyList());
      } else {
        builder = new SubtreeBuilder(collection, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList());
      }
      builder.build(child::parse);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode append(final NodeSubtreeParser parser) {
    if (isWtx) {
      moveRtx();
      try {
        return append((XmlNodeTrx) rtx, parser);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return append(wtx, parser);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode append(final XmlNodeTrx wtx, final NodeSubtreeParser parser) {
    try {
      final SubtreeBuilder builder = new SubtreeBuilder(collection, wtx, wtx.moveToLastChild()
          ? InsertPosition.AS_RIGHT_SIBLING
          : InsertPosition.AS_FIRST_CHILD, Collections.emptyList());
      builder.build(parser);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode prepend(final Kind kind, final QNm name, final Atomic value) {
    if (isWtx) {
      moveRtx();
      try {
        return prepend((XmlNodeTrx) rtx, kind, name, value);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return prepend(wtx, kind, name, value);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode prepend(final XmlNodeTrx wtx, final Kind kind, final QNm name, final Atomic value) {
    try {
      insertNodeAsFirstChild(wtx, kind, name, value);
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }

    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode prepend(final Node<?> child) {
    if (isWtx) {
      moveRtx();
      try {
        return prepend((XmlNodeTrx) rtx, child);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return prepend(wtx, child);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode prepend(final XmlNodeTrx wtx, final Node<?> child) {
    try {
      if (!(child.getKind() == Kind.ELEMENT))
        return prepend(wtx, child.getKind(), child.getName(), child.getValue());

      SubtreeBuilder builder;
      if (wtx.hasFirstChild()) {
        wtx.moveToFirstChild();

        builder = new SubtreeBuilder(collection, wtx, InsertPosition.AS_LEFT_SIBLING, Collections.emptyList());
      } else {
        builder = new SubtreeBuilder(collection, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList());
      }
      builder.build(child::parse);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode prepend(final NodeSubtreeParser parser) {
    if (isWtx) {
      moveRtx();
      try {
        return prepend((XmlNodeTrx) rtx, parser);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return prepend(wtx, parser);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode prepend(final XmlNodeTrx wtx, final NodeSubtreeParser parser) {
    try {
      final SubtreeBuilder builder =
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList());
      builder.build(parser);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode insertBefore(final Kind kind, final QNm name, final Atomic value) {
    if (isWtx) {
      moveRtx();
      try {
        return insertBefore((XmlNodeTrx) rtx, kind, name, value);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertBefore(wtx, kind, name, value);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertBefore(final XmlNodeTrx wtx, final Kind kind, final QNm name, final Atomic value) {
    try {
      switch (kind) {
        case DOCUMENT:
          break;
        case ELEMENT:
          wtx.insertElementAsLeftSibling(name);
          break;
        case ATTRIBUTE:
          wtx.insertAttribute(name, value.asStr().stringValue());
          break;
        case NAMESPACE:
          wtx.insertNamespace(name);
          break;
        case TEXT:
          wtx.insertTextAsLeftSibling(value.asStr().stringValue());
          break;
        case COMMENT:
          wtx.insertCommentAsLeftSibling(value.asStr().stringValue());
          break;
        case PROCESSING_INSTRUCTION:
          wtx.insertPIAsLeftSibling(name.getLocalName(), value.asStr().stringValue());
          break;
        default:
          throw new AssertionError(); // Must not happen.
      }
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }

    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode insertBefore(final Node<?> node) {
    if (isWtx) {
      moveRtx();
      try {
        return insertBefore((XmlNodeTrx) rtx, node);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertBefore(wtx, node);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertBefore(final XmlNodeTrx wtx, final Node<?> node) {
    try {
      if (!(node.getKind() == Kind.ELEMENT))
        return insertBefore(wtx, node.getKind(), node.getName(), node.getValue());
      final SubtreeBuilder builder =
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_LEFT_SIBLING, Collections.emptyList());
      builder.build(node::parse);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }

    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode insertBefore(final NodeSubtreeParser parser) {
    if (isWtx) {
      moveRtx();
      try {
        return insertBefore((XmlNodeTrx) rtx, parser);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertBefore(wtx, parser);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertBefore(final XmlNodeTrx wtx, final NodeSubtreeParser parser) {
    try {
      final SubtreeBuilder builder =
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_LEFT_SIBLING, Collections.emptyList());
      builder.build(parser);
      wtx.moveTo(builder.getStartNodeKey());
      return new XmlDBNode(wtx, collection);
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
  }

  @Override
  public XmlDBNode insertAfter(final Kind kind, final QNm name, final Atomic value) {
    if (isWtx) {
      moveRtx();
      try {
        return insertAfter((XmlNodeTrx) rtx, kind, name, value);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertAfter(wtx, kind, name, value);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertAfter(final XmlNodeTrx wtx, final Kind kind, final QNm name, final Atomic value) {
    try {
      insertNodeAsRightSibling(wtx, kind, name, value);
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }

    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode insertAfter(final Node<?> node) {
    if (isWtx) {
      moveRtx();
      try {
        return insertAfter((XmlNodeTrx) rtx, node);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertAfter(wtx, node);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertAfter(final XmlNodeTrx wtx, final Node<?> node) {
    try {
      if (!(node.getKind() == Kind.ELEMENT))
        return insertAfter(wtx, node.getKind(), node.getName(), node.getValue());

      final SubtreeBuilder builder =
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_RIGHT_SIBLING, Collections.emptyList());
      builder.build(node::parse);
      wtx.moveTo(builder.getStartNodeKey());
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  @Override
  public XmlDBNode insertAfter(final NodeSubtreeParser parser) {
    if (isWtx) {
      moveRtx();
      try {
        return insertAfter((XmlNodeTrx) rtx, parser);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return insertAfter(wtx, parser);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode insertAfter(final XmlNodeTrx wtx, final NodeSubtreeParser parser) {
    try {
      final SubtreeBuilder builder =
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_RIGHT_SIBLING, Collections.emptyList());
      builder.build(parser);
      wtx.moveTo(builder.getStartNodeKey());
      return new XmlDBNode(wtx, collection);
    } catch (final SirixException e) {
      throw new DocumentException(e);
    }
  }

  @Override
  public XmlDBNode setAttribute(final Node<?> attribute) {
    if (isWtx) {
      moveRtx();
      try {
        return setAttribute((XmlNodeTrx) rtx, attribute);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return setAttribute(wtx, attribute);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode setAttribute(final XmlNodeTrx wtx, final Node<?> attribute) {
    if (wtx.isElement()) {
      final String value = attribute.getValue().asStr().stringValue();
      final QNm name = attribute.getName();
      try {
        wtx.insertAttribute(name, value);
        declarePrefix(wtx, name);
      } catch (final SirixException e) {
        throw new DocumentException(e);
      }
      return new XmlDBNode(rtx, collection);
    }
    throw new DocumentException("No element node selected!");
  }

  @Override
  public XmlDBNode setAttribute(final QNm name, final Atomic value) {
    if (isWtx) {
      moveRtx();
      try {
        return setAttribute((XmlNodeTrx) rtx, name, value);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return setAttribute(wtx, name, value);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode setAttribute(final XmlNodeTrx wtx, final QNm name, final Atomic value) {
    if (wtx.isElement()) {
      try {
        wtx.insertAttribute(name, value.asStr().stringValue());
        declarePrefix(wtx, name);
      } catch (final SirixException e) {
        throw new DocumentException(e);
      }
      return new XmlDBNode(rtx, collection);
    }
    throw new DocumentException("No element node selected!");
  }

  @Override
  public boolean deleteAttribute(final QNm name) {
    if (isWtx) {
      moveRtx();
      try {
        return deleteAttribute((XmlNodeTrx) rtx, name);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return deleteAttribute(wtx, name);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private static boolean deleteAttribute(final XmlNodeTrx wtx, final QNm name) {
    if (wtx.isElement()) {
      if (wtx.moveToAttributeByName(name)) {
        try {
          wtx.remove();
          return true;
        } catch (final SirixException e) {
          throw DocumentFailures.of(e);
        }
      }
      throw new DocumentException("No attribute with name " + name + " exists!");
    }
    throw new DocumentException("No element node selected!");
  }

  @Override
  public Stream<XmlDBNode> getAttributes() throws DocumentException {
    moveRtx();
    return new SirixNodeStream(new AttributeAxis(rtx), collection);
  }

  /**
   * The attribute with the given name.
   *
   * @param name expanded name of the attribute
   * @return the attribute, or {@code null} if this node has none with that name, which holds for
   *         every node that is no element
   */
  @Override
  public @Nullable XmlDBNode getAttribute(final QNm name) {
    moveRtx();
    return rtx.isElement() && rtx.moveToAttributeByName(name)
        ? new XmlDBNode(rtx, collection)
        : null;
  }

  @Override
  public XmlDBNode replaceWith(final Node<?> node) {
    if (isWtx) {
      final XmlNodeTrx wtx = (XmlNodeTrx) rtx;
      final long originalKey = wtx.getNodeKey();
      moveRtx();
      try {
        return replaceWith(wtx, node);
      } catch (final XmlNameConflictException e) {
        throw nameConflict(wtx, originalKey, e);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final long originalKey = existingWriterKey();
      final XmlNodeTrx wtx = getWtx();
      try {
        return replaceWith(wtx, node);
      } catch (final XmlNameConflictException e) {
        throw nameConflict(wtx, originalKey, e);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode replaceWith(final XmlNodeTrx wtx, final Node<?> node) {
    if (wtx.isAttribute()) {
      final long targetKey = wtx.getNodeKey();
      final boolean sourceIsAttribute;
      final QNm name;
      final String value;
      try {
        sourceIsAttribute = node.getKind() == Kind.ATTRIBUTE;
        name = sourceIsAttribute
            ? node.getName()
            : null;
        value = sourceIsAttribute
            ? node.getValue().stringValue()
            : null;
      } finally {
        // Even inspecting the source kind may move the shared write cursor.
        wtx.moveTo(targetKey);
      }
      if (sourceIsAttribute) {
        ((InternalXmlNodeTrx) wtx).replaceAttribute(name, value);
        return new XmlDBNode(wtx, collection);
      }
    }
    if (node instanceof XmlDBNode other) {
      try {
        final XmlNodeReadOnlyTrx rtx = other.getTrx();
        rtx.moveTo(other.getNodeKey());
        wtx.replaceNode(rtx);
      } catch (final XmlNameConflictException e) {
        throw e;
      } catch (final SirixException e) {
        throw DocumentFailures.of(e);
      }
      return new XmlDBNode(wtx, collection);
    }
    return switch (node.getKind()) {
      case ATTRIBUTE, NAMESPACE -> replaceWith(wtx, node.getKind(), node.getName(), node.getValue());
      // The first node of a document can be of any kind.
      case DOCUMENT -> replace(wtx, null, position -> newBuilder(wtx, position).build(node::parse));
      default -> replace(wtx, nodeKind(node.getKind()), position -> newBuilder(wtx, position).build(node::parse));
    };
  }

  @Override
  public XmlDBNode replaceWith(final NodeSubtreeParser parser) {
    if (isWtx) {
      moveRtx();
      try {
        return replaceWith((XmlNodeTrx) rtx, parser);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final XmlNodeTrx wtx = getWtx();
      try {
        return replaceWith(wtx, parser);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode replaceWith(final XmlNodeTrx wtx, final NodeSubtreeParser parser) {
    return replace(wtx, null, position -> newBuilder(wtx, position).build(parser));
  }

  @Override
  public XmlDBNode replaceWith(final Kind kind, final @Nullable QNm name, final @Nullable Atomic value) {
    if (isWtx) {
      final XmlNodeTrx wtx = (XmlNodeTrx) rtx;
      final long originalKey = wtx.getNodeKey();
      moveRtx();
      try {
        return replaceWith(wtx, kind, name, value);
      } catch (final XmlNameConflictException e) {
        throw nameConflict(wtx, originalKey, e);
      } catch (final DocumentException e) {
        ((XmlNodeTrx) rtx).rollback();
        rtx.close();
        throw e;
      }
    } else {
      final boolean opened = opensWriter();
      final long originalKey = existingWriterKey();
      final XmlNodeTrx wtx = getWtx();
      try {
        return replaceWith(wtx, kind, name, value);
      } catch (final XmlNameConflictException e) {
        throw nameConflict(wtx, originalKey, e);
      } catch (final RuntimeException | Error e) {
        release(wtx, opened, e);
        throw e;
      }
    }
  }

  private XmlDBNode replaceWith(final XmlNodeTrx wtx, final Kind kind, final QNm name, final Atomic value) {
    if (wtx.isAttribute() && kind == Kind.ATTRIBUTE) {
      ((InternalXmlNodeTrx) wtx).replaceAttribute(requireNonNull(name), requireNonNull(value).stringValue());
      return new XmlDBNode(wtx, collection);
    }
    return replace(wtx, nodeKind(kind), position -> {
      if (position == InsertPosition.AS_FIRST_CHILD) {
        insertNodeAsFirstChild(wtx, kind, name, value);
      } else {
        insertNodeAsRightSibling(wtx, kind, name, value);
      }
    });
  }

  /** Replaces the node under the cursor in one change, without a node beside it (JAPI-314). */
  private XmlDBNode replace(final XmlNodeTrx wtx, final @Nullable NodeKind kind,
      final Consumer<InsertPosition> content) {
    try {
      ((InternalXmlNodeTrx) wtx).replaceCurrentNode(kind, content);
    } catch (final SirixException e) {
      throw DocumentFailures.of(e);
    }
    return new XmlDBNode(wtx, collection);
  }

  private static NodeKind nodeKind(final Kind kind) {
    return switch (kind) {
      case DOCUMENT -> NodeKind.XML_DOCUMENT;
      case ELEMENT -> NodeKind.ELEMENT;
      case ATTRIBUTE -> NodeKind.ATTRIBUTE;
      case NAMESPACE -> NodeKind.NAMESPACE;
      case TEXT -> NodeKind.TEXT;
      case COMMENT -> NodeKind.COMMENT;
      case PROCESSING_INSTRUCTION -> NodeKind.PROCESSING_INSTRUCTION;
    };
  }

  private SubtreeBuilder newBuilder(final XmlNodeTrx wtx, final InsertPosition position) {
    return new SubtreeBuilder(collection, wtx, position, Collections.emptyList());
  }

  /**
   * Get the node key.
   *
   * @return node key
   */
  public long getNodeKey() {
    moveRtx();
    return nodeKey;
  }

  @Override
  public boolean hasAttributes() {
    moveRtx();
    return rtx.getAttributeCount() > 0;
  }

  /**
   * Get the sibling position.
   *
   * @return sibling position
   */
  public int getSiblingPosition() {
    moveRtx();
    int index = 0;
    while (rtx.hasLeftSibling()) {
      rtx.moveToLeftSibling();
      index++;
    }
    return index;
  }

  @Override
  public void delete() {
    final XmlNodeTrx wtx = isWtx
        ? (XmlNodeTrx) rtx
        : getOrCreateWtx();
    if (!wtx.moveTo(nodeKey)) {
      return;
    }
    try {
      wtx.remove();
    } catch (final SirixException e) {
      wtx.rollback();
      wtx.close();
      throw new DocumentException(e);
    }
  }

  private long existingWriterKey() {
    final XmlNodeTrx writer = rtx.getResourceSession().getNodeTrx().orElse(null);
    return writer == null
        ? -1L
        : writer.getNodeKey();
  }

  /**
   * Binds the prefix of a name that an element or an attribute has got at its element, unless it is
   * in scope there with this namespace (XQuery Update 1.0 §3.2.1). The cursor stays where it is.
   */
  private static void declarePrefix(final XmlNodeTrx wtx, final QNm name) {
    if (!name.getPrefix().isEmpty()) {
      final long key = wtx.getNodeKey();
      if (!wtx.isElement()) {
        wtx.moveToParent();
      }
      final long elementKey = wtx.getNodeKey();
      if (wtx.isElement() && !name.getNamespaceURI().equals(SirixScope.resolve(wtx, name.getPrefix()))) {
        wtx.moveTo(elementKey);
        wtx.insertNamespace(new QNm(name.getNamespaceURI(), name.getPrefix(), ""));
      }
      wtx.moveTo(key);
    }
  }

  private static DocumentException nameConflict(final XmlNodeTrx writer, final long originalKey,
      final XmlNameConflictException conflict) {
    // A name conflict is refused before mutation. Preserve a caller's transaction and cursor.
    if (originalKey >= 0) {
      writer.moveTo(originalKey);
    } else {
      writer.rollback();
      writer.close();
    }
    return new DocumentException(conflict);
  }

  private XmlNodeTrx getWtx() {
    final XmlNodeTrx wtx = getOrCreateWtx();
    if (!wtx.moveTo(nodeKey)) {
      throw new DocumentException("Node no longer exists: %s", nodeKey);
    }
    return wtx;
  }

  /** Whether {@link #getOrCreateWtx()} opens a writer, instead of taking the one that is open. */
  private boolean opensWriter() {
    final XmlResourceSession resource = rtx.getResourceSession();
    return !resource.hasRunningNodeWriteTrx() || resource.getNodeTrx().isEmpty();
  }

  /**
   * Ends the writer of a call that failed (JAPI-304). A writer the call opened itself is known to
   * nobody else, so it must not stay behind. One that was open before stays with its owner after a
   * refusal, unless the content could not be read or stored.
   */
  private static void release(final XmlNodeTrx wtx, final boolean opened, final Throwable failure) {
    if (opened || failure instanceof DocumentException) {
      try {
        wtx.rollback();
      } catch (final RuntimeException e) {
        failure.addSuppressed(e);
      }
      wtx.close();
    }
  }

  private XmlNodeTrx getOrCreateWtx() {
    final XmlResourceSession resource = rtx.getResourceSession();
    if (!opensWriter()) {
      return resource.getNodeTrx().get();
    }
    final XmlNodeTrx wtx = resource.beginNodeTrx();
    try {
      if (rtx.getRevisionNumber() < resource.getMostRecentRevisionNumber()) {
        wtx.revertTo(rtx.getRevisionNumber());
      }
    } catch (final RuntimeException | Error e) {
      release(wtx, true, e);
      throw e;
    }
    return wtx;
  }

  @Override
  public void parse(final NodeSubtreeHandler handler) {
    requireNonNull(handler);
    moveRtx();
    if (kind != NodeKind.ELEMENT) {
      final NodeSubtreeParser parser = new NavigationalSubtreeParser(this);
      parser.parse(handler);
      return;
    }

    // Only the standalone root needs inherited bindings. Nearest declarations win,
    // including default-namespace undeclarations, without changing stored scopes.
    final Object2ObjectLinkedOpenHashMap<String, String> namespaces =
        new Object2ObjectLinkedOpenHashMap<>(rtx.getNamespaceCount());
    try {
      do {
        final long ownerKey = rtx.getNodeKey();
        for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
          rtx.moveToNamespace(i);
          final int prefixKey = rtx.getPrefixKey();
          // Name dictionaries depend on node kind, so decode on the namespace node.
          final String prefix = prefixKey == -1
              ? ""
              : rtx.nameForKey(prefixKey);
          if (!namespaces.containsKey(prefix)) {
            namespaces.put(prefix, rtx.getValue());
          }
          rtx.moveTo(ownerKey);
        }
      } while (rtx.moveToParent() && rtx.isElement());
    } finally {
      moveRtx();
    }

    // Mapping events belong to this exact root node instance, so both hooks compare object identity.
    new NavigationalSubtreeProcessor<AbstractTemporalNode<XmlDBNode>>(this,
        Collections.singletonList(new NodeSubtreeListener2HandlerAdapter(handler))) {
      @Override
      @SuppressWarnings("ReferenceEquality")
      protected void notifyStartElement(final AbstractTemporalNode<XmlDBNode> node) {
        if (node == XmlDBNode.this) {
          final var iterator = namespaces.object2ObjectEntrySet().fastIterator();
          while (iterator.hasNext()) {
            final var namespace = iterator.next();
            handler.startMapping(namespace.getKey(), namespace.getValue());
          }
          handler.startElement(node.getName());
        } else {
          super.notifyStartElement(node);
        }
      }

      @Override
      @SuppressWarnings("ReferenceEquality")
      protected void notifyEndElement(final AbstractTemporalNode<XmlDBNode> node) {
        if (node == XmlDBNode.this) {
          handler.endElement(node.getName());
          final var iterator = namespaces.keySet().iterator();
          while (iterator.hasNext()) {
            handler.endMapping(iterator.next());
          }
        } else {
          super.notifyEndElement(node);
        }
      }
    }.process();
  }

  @Override
  protected int cmpInternal(final AbstractTemporalNode<XmlDBNode> otherNode) {
    moveRtx();

    // Are they the same node?
    if (this == otherNode) {
      return 0;
    }

    // Collection handles may be aliases. Identity and order use the stored database identity.
    final long firstDatabaseID = rtx.getResourceSession().getResourceConfig().getDatabaseId();
    final long secondDatabaseID = ((XmlDBNode) otherNode).rtx.getResourceSession().getResourceConfig().getDatabaseId();
    if (firstDatabaseID != secondDatabaseID) {
      return Long.compare(firstDatabaseID, secondDatabaseID);
    }

    // Compare document IDs.
    final long firstDocumentID = getTrx().getResourceSession().getResourceConfig().getID();
    final long secondDocumentID = ((XmlDBNode) otherNode).getTrx().getResourceSession().getResourceConfig().getID();
    if (firstDocumentID != secondDocumentID) {
      return firstDocumentID < secondDocumentID
          ? -1
          : 1;
    }

    // Temporal extension.
    final int revision = rtx.getRevisionNumber();
    final int otherRevision = ((XmlDBNode) otherNode).rtx.getRevisionNumber();
    if (revision != otherRevision) {
      return Integer.compare(revision, otherRevision);
    }

    // Then compare node keys.
    if (nodeKey == ((XmlDBNode) otherNode).nodeKey) {
      return 0;
    }

    // If dewey-IDs are present it's simply the comparison of dewey-IDs.
    if (deweyID != null && ((XmlDBNode) otherNode).deweyID != null) {
      return deweyID.compareTo(((XmlDBNode) otherNode).deweyID);
    }

    // Failed traversal must propagate: it cannot establish equality of distinct identities.
    final XmlDBNode firstParent = this.getParent();
    if (firstParent == null) {
      // First node is the root.
      return -1;
    }

    final XmlDBNode secondParent = (XmlDBNode) otherNode.getParent();
    if (secondParent == null) {
      // Second node is the root.
      return +1;
    }

    // Do they have the same parent (common case)?
    if (firstParent.getNodeKey() == secondParent.getNodeKey()) {
      return compareSiblings((XmlDBNode) otherNode);
    }

    // Find the depths of both nodes in the tree.
    int depth1 = 0;
    int depth2 = 0;
    XmlDBNode p1 = this;
    XmlDBNode p2 = (XmlDBNode) otherNode;
    while (p1 != null) {
      depth1++;
      p1 = p1.getParent();
    }
    while (p2 != null) {
      depth2++;
      p2 = p2.getParent();
    }

    // Move up one branch of the tree so we have two nodes on the same level.
    p1 = this;
    while (depth1 > depth2) {
      p1 = p1.getParent();
      assert p1 != null;
      if (p1.getNodeKey() == ((XmlDBNode) otherNode).getNodeKey()) {
        return +1;
      }
      depth1--;
    }

    p2 = ((XmlDBNode) otherNode);
    while (depth2 > depth1) {
      p2 = p2.getParent();
      assert p2 != null;
      if (p2.getNodeKey() == this.getNodeKey()) {
        return -1;
      }
      depth2--;
    }

    // Now move up both branches in sync until we find a common parent.
    while (true) {
      final XmlDBNode par1 = p1.getParent();
      final XmlDBNode par2 = p2.getParent();
      if (par1 == null || par2 == null) {
        throw new NullPointerException("Node order comparison - internal error");
      }
      if (par1.getNodeKey() == par2.getNodeKey()) {
        return p1.compareSiblings(p2);
      }
      p1 = par1;
      p2 = par2;
    }

  }

  /** Order nonstructural siblings before children, always from an explicit cursor position. */
  private int compareSiblings(final XmlDBNode other) {
    final int category = nodeCategories(getKind());
    final int categoryOrder = category - nodeCategories(other.getKind());
    if (categoryOrder != 0) {
      return categoryOrder;
    }
    if (category == 1 || category == 2) {
      moveRtx();
      rtx.moveToParent();
      final long parentKey = rtx.getNodeKey();
      final int count = category == 1
          ? rtx.getNamespaceCount()
          : rtx.getAttributeCount();
      for (int i = 0; i < count; i++) {
        rtx.moveTo(parentKey);
        if (category == 1) {
          rtx.moveToNamespace(i);
        } else {
          rtx.moveToAttribute(i);
        }
        if (rtx.getNodeKey() == nodeKey) {
          return -1;
        }
        if (rtx.getNodeKey() == other.nodeKey) {
          return 1;
        }
      }
      throw new DocumentException("Nodes no longer share a parent");
    }
    return Integer.compare(getSiblingPosition(), other.getSiblingPosition());
  }

  /**
   * Determine node category.
   *
   * @param kind node kind
   * @return category number
   */
  private static int nodeCategories(final Kind kind) {
    return switch (kind) {
      case DOCUMENT -> 0;
      case COMMENT, PROCESSING_INSTRUCTION, TEXT, ELEMENT -> 3;
      case ATTRIBUTE -> 2;
      case NAMESPACE -> 1;
    };
  }

  @Override
  public int hashCode() {
    // Omitting database identity only increases collisions; isSameDocument still guards equality.
    return Objects.hash(nodeKey, rtx.getRevisionNumber(), rtx.getResourceSession().getResourceConfig().getID());
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this).add("nodeKey", nodeKey).add("kind", kind).toString();
  }

  @Override
  public @Nullable Stream<? extends Node<?>> performStep(final Axis axis, final NodeType test) {
    requireNonNull(axis);
    requireNonNull(test);
    final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> temporalAxis = switch (axis) {
      case FIRST -> new FirstAxis<>(rtx.getResourceSession(), getRtx());
      case LAST -> new LastAxis<>(rtx.getResourceSession(), getRtx());
      case NEXT -> new NextAxis<>(rtx.getResourceSession(), getRtx());
      case PREVIOUS -> new PreviousAxis<>(rtx.getResourceSession(), getRtx());
      case PAST -> new PrefetchedPastAxis<>(rtx.getResourceSession(), getRtx(), IncludeSelf.NO);
      case PAST_OR_SELF -> new PrefetchedPastAxis<>(rtx.getResourceSession(), getRtx(), IncludeSelf.YES);
      case FUTURE -> new PrefetchedFutureAxis<>(rtx.getResourceSession(), getRtx(), IncludeSelf.NO);
      case FUTURE_OR_SELF -> new PrefetchedFutureAxis<>(rtx.getResourceSession(), getRtx(), IncludeSelf.YES);
      case ALL_TIME -> new PrefetchedAllTimeAxis<>(rtx.getResourceSession(), getRtx());
      default -> null;
    };
    return temporalAxis == null
        ? null
        : TemporalSirixNodeStream.create(temporalAxis, rtx, collection, test);
  }

  @Override
  public XmlDBNode getNext() {
    moveRtx();

    final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis = new NextAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  private XmlDBNode moveTemporalAxis(final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis) {
    if (axis.hasNext()) {
      final var rtx = axis.next();
      return new XmlDBNode(rtx, collection);
    }

    return null;
  }

  @Override
  public XmlDBNode getPrevious() {
    moveRtx();
    final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis = new PreviousAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public XmlDBNode getFirst() {
    moveRtx();
    final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis = new FirstAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public XmlDBNode getLast() {
    moveRtx();
    final AbstractTemporalAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis = new LastAxis<>(rtx.getResourceSession(), rtx);
    return moveTemporalAxis(axis);
  }

  @Override
  public Stream<AbstractTemporalNode<XmlDBNode>> getEarlier(final boolean includeSelf) {
    moveRtx();
    final IncludeSelf include = includeSelf
        ? IncludeSelf.YES
        : IncludeSelf.NO;
    return new TemporalSirixNodeStream(new PrefetchedPastAxis<>(rtx.getResourceSession(), rtx, include), collection);
  }

  @Override
  public Stream<AbstractTemporalNode<XmlDBNode>> getFuture(final boolean includeSelf) {
    moveRtx();
    final IncludeSelf include = includeSelf
        ? IncludeSelf.YES
        : IncludeSelf.NO;
    return new TemporalSirixNodeStream(new PrefetchedFutureAxis<>(rtx.getResourceSession(), rtx, include), collection);
  }

  @Override
  public Stream<AbstractTemporalNode<XmlDBNode>> getAllTime() {
    moveRtx();
    return new TemporalSirixNodeStream(new PrefetchedAllTimeAxis<>(rtx.getResourceSession(), rtx), collection);
  }

  @Override
  public boolean isNextOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return false;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() == otherNode.getTrx().getRevisionNumber() + 1;
  }

  @Override
  public boolean isPreviousOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return false;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() + 1 == otherNode.getTrx().getRevisionNumber();
  }

  @Override
  public boolean isFutureOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return false;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() > otherNode.getTrx().getRevisionNumber();
  }

  @Override
  public boolean isFutureOrSelfOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return true;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() >= otherNode.getTrx().getRevisionNumber();
  }

  @Override
  public boolean isEarlierOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return false;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() < otherNode.getTrx().getRevisionNumber();
  }

  @Override
  public boolean isEarlierOrSelfOf(final TemporalNode<?> other) {
    moveRtx();

    if (this == other)
      return true;

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    return this.getTrx().getRevisionNumber() <= otherNode.getTrx().getRevisionNumber();
  }

  @Override
  public boolean isLastOf(final TemporalNode<?> other) {
    moveRtx();

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    final NodeReadOnlyTrx otherTrx = otherNode.getTrx();

    return otherTrx.getResourceSession().getMostRecentRevisionNumber() == otherTrx.getRevisionNumber();
  }

  @Override
  public boolean isFirstOf(final TemporalNode<?> other) {
    moveRtx();

    if (!(other instanceof XmlDBNode otherNode))
      return false;

    final NodeReadOnlyTrx otherTrx = otherNode.getTrx();

    // Revision 0 is just the bootstrap revision and not accessed over here.
    return otherTrx.getRevisionNumber() == 1;
  }

  /**
   * Get the path class record (PCR).
   *
   * @return the path class record
   * @throws SirixException if Sirix fails to get the path class record
   */
  public long getPCR() {
    return rtx.getPathNodeKey();
  }

  /**
   * Get the DeweyID associated with this node (if any).
   *
   * @return an optional DeweyID (might be absent, depending on the {@link BasicXmlDBStore}
   *         configuration)
   */
  public SirixDeweyID getDeweyID() {
    return rtx.getDeweyID();
  }
}
