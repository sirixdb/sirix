package io.sirix.service.xml.serialize;

import io.sirix.api.visitor.VisitResult;
import io.sirix.api.visitor.VisitResultType;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.immutable.xml.ImmutableAttributeNode;
import io.sirix.node.immutable.xml.ImmutableComment;
import io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.node.immutable.xml.ImmutableNamespace;
import io.sirix.node.immutable.xml.ImmutablePI;
import io.sirix.node.immutable.xml.ImmutableText;

public final class XmlMaxLevelVisitor implements XmlNodeVisitor {

  private final long maxLevel;

  private XmlNodeReadOnlyTrx rtx;

  /**
   * Level of the node the cursor is on; the serialized root (or a child of the document) has level 0.
   */
  private long currentLevel;

  /** The axis visits its start node once before it returns it and again when it leaves it. */
  private boolean startReturned;

  public XmlMaxLevelVisitor(final long maxLevel) {
    this.maxLevel = maxLevel;
  }

  public XmlMaxLevelVisitor setTrx(final XmlNodeReadOnlyTrx rtx) {
    this.rtx = rtx;
    // A serializer visits each revision with the same visitor.
    currentLevel = 0;
    startReturned = false;
    return this;
  }

  public long getCurrentLevel() {
    return currentLevel;
  }

  public long getMaxLevel() {
    return maxLevel;
  }

  /**
   * Move {@link #currentLevel} from the visited node to the node the axis returns next: its first
   * child if the limit admits it, otherwise the right sibling of the node or of its nearest ancestor
   * that has one.
   */
  private VisitResult getVisitResultType() {
    final boolean descend = !startReturned || (rtx.hasFirstChild() && currentLevel + 1 < maxLevel);
    if (!startReturned) {
      startReturned = true;
    } else if (descend) {
      currentLevel++;
    } else {
      while (!rtx.hasRightSibling() && rtx.moveToParent()) {
        currentLevel--;
      }
    }
    return descend
        ? VisitResultType.CONTINUE
        : VisitResultType.SKIPSUBTREE;
  }

  @Override
  public VisitResult visit(ImmutablePI node) {
    return getVisitResultType();
  }

  @Override
  public VisitResult visit(ImmutableComment node) {
    return getVisitResultType();
  }

  @Override
  public VisitResult visit(ImmutableElement node) {
    final var visitResult = getVisitResultType();
    return visitResult;
  }

  @Override
  public VisitResult visit(ImmutableAttributeNode node) {
    return VisitResultType.CONTINUE;
  }

  @Override
  public VisitResult visit(ImmutableNamespace node) {
    return VisitResultType.CONTINUE;
  }

  @Override
  public VisitResult visit(ImmutableText node) {
    return getVisitResultType();
  }

  @Override
  public VisitResult visit(ImmutableXmlDocumentRootNode node) {
    startReturned = true;
    return VisitResultType.CONTINUE;
  }

}
