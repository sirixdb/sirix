/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access.trx.node.xml;

import io.sirix.utils.ToStringHelper;
import io.sirix.access.trx.node.AbstractNodeReadOnlyTrx;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.ItemList;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.ResourceSession;
import io.sirix.api.visitor.VisitResult;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.xml.ImmutableAttributeNode;
import io.sirix.node.immutable.xml.ImmutableComment;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.node.immutable.xml.ImmutableNamespace;
import io.sirix.node.immutable.xml.ImmutablePI;
import io.sirix.node.immutable.xml.ImmutableText;
import io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.NamespaceNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.page.row.RowRecord;
import io.sirix.service.xml.xpath.AtomicValue;
import io.sirix.settings.Constants;
import io.brackit.query.atomic.QNm;

import java.util.Collections;
import java.util.List;

/**
 * Node reading transaction with single-threaded cursor semantics. Each reader is bound to a given
 * revision.
 */
public final class XmlNodeReadOnlyTrxImpl extends
    AbstractNodeReadOnlyTrx<XmlNodeReadOnlyTrx, XmlNodeTrx, ImmutableXmlNode> implements InternalXmlNodeReadOnlyTrx {

  /**
   * Constructor.
   *
   * @param resourceSession the current {@link ResourceSession} the reader is bound to
   * @param trxId ID of the reader
   * @param pageReadTransaction {@link StorageEngineReader} to interact with the page layer
   * @param documentNode the document node
   */
  XmlNodeReadOnlyTrxImpl(final InternalResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> resourceSession, final int trxId,
      final StorageEngineReader pageReadTransaction, final ImmutableXmlNode documentNode) {
    super(trxId, pageReadTransaction, documentNode, resourceSession);
  }

  @Override
  public ImmutableXmlNode getNode() {
    assertNotClosed();

    final NodeKind kind = getKind();
    // $CASES-OMITTED$
    return switch (kind) {
      case ELEMENT -> ImmutableElement.of((ElementNode) getCurrentNode());
      case TEXT -> ImmutableText.of((TextNode) getCurrentNode());
      case COMMENT -> ImmutableComment.of((CommentNode) getCurrentNode());
      case PROCESSING_INSTRUCTION -> ImmutablePI.of((PINode) getCurrentNode());
      case ATTRIBUTE -> ImmutableAttributeNode.of((AttributeNode) getCurrentNode());
      case NAMESPACE -> ImmutableNamespace.of((NamespaceNode) getCurrentNode());
      case XML_DOCUMENT -> ImmutableXmlDocumentRootNode.of((XmlDocumentRootNode) getCurrentNode());
      default -> throw new IllegalStateException("Node kind not known!");
    };
  }

  @Override
  public ImmutableNameNode getNameNode() {
    assertNotClosed();
    final NameNode nameNode = currentNameNodeOrNull();
    if (nameNode == null) {
      throw new IllegalStateException("Current node is no name node.");
    }
    return (ImmutableNameNode) nameNode;
  }

  @Override
  public ImmutableValueNode getValueNode() {
    assertNotClosed();
    if (getNode() instanceof final ImmutableValueNode valueNode) {
      return valueNode;
    }
    throw new IllegalStateException("Current node is no value node.");
  }

  @Override
  public boolean moveToAttribute(final int index) {
    assertNotClosed();
    return getAttributeCount() > index && moveTo(getAttributeKey(index));
  }

  @Override
  public boolean moveToNamespace(final int index) {
    assertNotClosed();
    if (getNamespaceCount() <= index) {
      return false;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return moveTo(view == null
        ? currentRow().namespaceKey(index)
        : ((ElementNode) view).getNamespaceKey(index));
  }

  @Override
  public QNm getName() {
    assertNotClosed();
    if (hasName()) {
      final NodeKind kind = getKind();
      final String uri = storageEngineReader.getName(getURIKey(), NodeKind.NAMESPACE);
      final int prefixKey = getPrefixKey();
      final String prefix = prefixKey == -1
          ? ""
          : storageEngineReader.getName(prefixKey, kind);
      final int localNameKey = getLocalNameKey();
      final String localName = localNameKey == -1
          ? ""
          : storageEngineReader.getName(localNameKey, kind);
      return new QNm(uri, prefix, localName);
    }

    return null;
  }

  @Override
  public String getType() {
    assertNotClosed();
    return storageEngineReader.getName(getTypeKey(), getKind());
  }

  @Override
  public byte[] rawNameForKey(final int key) {
    assertNotClosed();
    return storageEngineReader.getRawName(key, getKind());
  }

  @Override
  public ItemList<AtomicValue> getItemList() {
    assertNotClosed();
    return itemList();
  }

  @Override
  public String toString() {
    final ToStringHelper helper = ToStringHelper.of(this);
    helper.add("Revision number", getRevisionNumber());

    final var currentNode = getCurrentNode();
    final var name = getName();
    if (name != null && (currentNode.getKind() == NodeKind.ATTRIBUTE || currentNode.getKind() == NodeKind.ELEMENT)) {
      helper.add("Name of Node", name.toString());
    }

    if (currentNode.getKind() == NodeKind.ATTRIBUTE || currentNode.getKind() == NodeKind.TEXT) {
      helper.add("Value of Node", getValue());
    }

    if (currentNode.getKind() == NodeKind.XML_DOCUMENT) {
      helper.addValue("Node is DocumentRoot");
    }
    helper.add("node", currentNode.toString());

    return helper.toString();
  }

  @Override
  public boolean moveToLastChild() {
    assertNotClosed();
    if (getStructuralNodeView().hasFirstChild()) {
      moveToFirstChild();

      while (getStructuralNodeView().hasRightSibling()) {
        moveToRightSibling();
      }

      return true;
    }
    return false;
  }

  @Override
  public boolean moveToAttributeByName(final QNm name) {
    assertNotClosed();
    if (getKind() == NodeKind.ELEMENT) {
      final long nodeKey = getNodeKey();
      final ElementNode element = (ElementNode) getStructuralNode();

      long attKey = -1;
      for (int i = 0; i < element.getAttributeCount(); i++) {
        long attributeKey = element.getAttributeKey(i);
        if (moveTo(attributeKey)) {
          QNm attName = getName();
          if (attName != null && attName.equals(name)) {
            attKey = attributeKey;
            break;
          }
        }
      }
      moveTo(nodeKey);

      if (attKey != -1) {
        return moveTo(attKey);
      }
    }
    return false;
  }

  @Override
  public int getAttributeCount() {
    assertNotClosed();
    if (getKind() != NodeKind.ELEMENT) {
      return 0;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().attributeCount()
        : ((ElementNode) view).getAttributeCount();
  }

  @Override
  public int getNamespaceCount() {
    assertNotClosed();
    if (getKind() != NodeKind.ELEMENT) {
      return 0;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().namespaceCount()
        : ((ElementNode) view).getNamespaceCount();
  }

  @Override
  public boolean isNameNode() {
    assertNotClosed();
    return hasName();
  }

  @Override
  public int getPrefixKey() {
    assertNotClosed();
    if (!hasName()) {
      return -1;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().prefixKey()
        : ((NameNode) view).getPrefixKey();
  }

  @Override
  public int getLocalNameKey() {
    assertNotClosed();
    if (!hasName()) {
      return -1;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().nameKey()
        : ((NameNode) view).getLocalNameKey();
  }

  @Override
  public int getTypeKey() {
    assertNotClosed();
    return getCurrentNode().getTypeKey();
  }

  @Override
  public VisitResult acceptVisitor(final XmlNodeVisitor visitor) {
    assertNotClosed();
    return getCurrentNode().acceptVisitor(visitor);
  }

  @Override
  public long getAttributeKey(final int index) {
    assertNotClosed();
    if (getKind() != NodeKind.ELEMENT) {
      return -1;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().attributeKey(index)
        : ((ElementNode) view).getAttributeKey(index);
  }

  @Override
  public boolean isStructuralNode() {
    assertNotClosed();
    final NodeKind kind = getKind();
    return kind == NodeKind.ELEMENT || kind == NodeKind.TEXT || kind == NodeKind.COMMENT
        || kind == NodeKind.PROCESSING_INSTRUCTION || kind == NodeKind.XML_DOCUMENT;
  }

  @Override
  public int getURIKey() {
    assertNotClosed();
    if (!hasName()) {
      return -1;
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().uriKey()
        : ((NameNode) view).getURIKey();
  }

  @Override
  public List<Long> getAttributeKeys() {
    assertNotClosed();
    if (getKind() == NodeKind.ELEMENT) {
      return ((ElementNode) getStructuralNode()).getAttributeKeys();
    }
    return Collections.emptyList();
  }

  @Override
  public List<Long> getNamespaceKeys() {
    assertNotClosed();
    if (getKind() == NodeKind.ELEMENT) {
      return ((ElementNode) getStructuralNode()).getNamespaceKeys();
    }
    return Collections.emptyList();
  }

  @Override
  public String getNamespaceURI() {
    assertNotClosed();
    return hasName()
        ? storageEngineReader.getName(getURIKey(), NodeKind.NAMESPACE)
        : null;
  }

  @Override
  public boolean isElement() {
    assertNotClosed();
    return getKind() == NodeKind.ELEMENT;
  }

  @Override
  public boolean isText() {
    assertNotClosed();
    return getKind() == NodeKind.TEXT;
  }

  @Override
  public boolean isDocumentRoot() {
    assertNotClosed();
    return getKind() == NodeKind.XML_DOCUMENT;
  }

  @Override
  public boolean isComment() {
    assertNotClosed();
    return getKind() == NodeKind.COMMENT;
  }

  @Override
  public boolean isAttribute() {
    assertNotClosed();
    return getKind() == NodeKind.ATTRIBUTE;
  }

  @Override
  public boolean isNamespace() {
    assertNotClosed();
    return getKind() == NodeKind.NAMESPACE;
  }

  @Override
  public boolean isPI() {
    assertNotClosed();
    return getKind() == NodeKind.PROCESSING_INSTRUCTION;
  }

  @Override
  public boolean hasAttributes() {
    assertNotClosed();
    return getAttributeCount() > 0;
  }

  @Override
  public boolean hasNamespaces() {
    assertNotClosed();
    return getNamespaceCount() > 0;
  }

  @Override
  public SirixDeweyID getLeftSiblingDeweyID() {
    assertNotClosed();
    if (resourceSession.getResourceConfig().areDeweyIDsStored) {
      final StructNode node = getStructuralNodeView();
      final long nodeKey = node.getNodeKey();
      SirixDeweyID deweyID = null;
      if (node.hasLeftSibling()) {
        // Left sibling node.
        moveTo(node.getLeftSiblingKey());
        deweyID = getDeweyID();
      }
      moveTo(nodeKey);
      return deweyID;
    }
    return null;
  }

  @Override
  public SirixDeweyID getRightSiblingDeweyID() {
    if (resourceSession.getResourceConfig().areDeweyIDsStored) {
      final StructNode node = getStructuralNodeView();
      final long nodeKey = node.getNodeKey();
      SirixDeweyID deweyID = null;
      if (node.hasRightSibling()) {
        // Right sibling node.
        moveTo(node.getRightSiblingKey());
        deweyID = getDeweyID();
      }
      moveTo(nodeKey);
      return deweyID;
    }
    return null;
  }

  @Override
  public SirixDeweyID getParentDeweyID() {
    if (resourceSession.getResourceConfig().areDeweyIDsStored) {
      final long nodeKey = getNodeKey();
      SirixDeweyID deweyID = null;
      if (hasParent()) {
        // Parent node.
        moveToParent();
        deweyID = getDeweyID();
      }
      moveTo(nodeKey);
      return deweyID;
    }
    return null;
  }

  @Override
  public SirixDeweyID getFirstChildDeweyID() {
    if (resourceSession.getResourceConfig().areDeweyIDsStored) {
      final StructNode node = getStructuralNodeView();
      final long nodeKey = node.getNodeKey();
      SirixDeweyID deweyID = null;
      if (node.hasFirstChild()) {
        // Right sibling node.
        moveTo(node.getFirstChildKey());
        deweyID = getDeweyID();
      }
      moveTo(nodeKey);
      return deweyID;
    }
    return null;
  }

  /**
   * Snapshot-based variant for callers whose result escapes the current cursor position
   * ({@link #getNameNode()}); every name-bearing kind implements {@link NameNode}, so a single
   * instanceof covers all cases.
   */
  private NameNode currentNameNodeOrNull() {
    return getCurrentNode() instanceof NameNode nameNode
        ? nameNode
        : null;
  }

  /** Whether the current node has a name. A record of a row needs no node to tell that. */
  private boolean hasName() {
    final ImmutableNode view = viewUnlessOnRow();
    if (view != null) {
      return view instanceof NameNode;
    }
    final NodeKind kind = getKind();
    return kind == NodeKind.ELEMENT || kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE
        || kind == NodeKind.PROCESSING_INSTRUCTION;
  }

  /** Whether the current node has a value of its own, which an item of a sequence can have too. */
  private boolean hasValue() {
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? currentRow().hasText()
        : view instanceof ValueNode;
  }

  @Override
  public String getValue() {
    assertNotClosed();

    if (!hasValue()) {
      return getKind() == NodeKind.NAMESPACE
          ? storageEngineReader.getName(getURIKey(), NodeKind.NAMESPACE)
          : "";
    }
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowForValue();
      if (row != null) {
        return row.textAsString();
      }
      view = getCurrentNodeView();
    }
    return new String(((ValueNode) view).getRawValue(), Constants.DEFAULT_ENCODING);
  }

  @Override
  public long getNameCount(String name, NodeKind kind) {
    assertNotClosed();
    if (hasName()) {
      return storageEngineReader.getNameCount(storageEngineReader.keyForName(name, kind), kind);
    }
    return 0;
  }

  @Override
  public boolean isValueNode() {
    assertNotClosed();
    return hasValue();
  }

  @Override
  public byte[] getRawValue() {
    assertNotClosed();
    if (!hasValue()) {
      return null;
    }
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowForValue();
      if (row != null) {
        return row.text();
      }
      view = getCurrentNodeView();
    }
    return ((ValueNode) view).getRawValue();
  }

  @Override
  public XmlResourceSession getResourceSession() {
    assertNotClosed();
    return (XmlResourceSession) resourceSession;
  }

}
