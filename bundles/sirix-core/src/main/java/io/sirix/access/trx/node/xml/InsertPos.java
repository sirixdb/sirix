/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 * <p>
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

import io.sirix.access.trx.node.NodeRevisions;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.SirixException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.settings.Fixed;
import io.brackit.query.atomic.QNm;
import io.sirix.node.xml.TextNode;

/**
 * Determines the position of the insertion of nodes and appropriate methods for movement and the
 * copy of whole subtrees.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
public enum InsertPos {
  /**
   * Insert as first child.
   */
  ASFIRSTCHILD {
    @Override
    void processMove(final StructNode fromNode, final long formerParentKey, final StructNode toNode,
        final XmlNodeTrxImpl wtx) {
      assert fromNode != null;
      assert toNode != null;
      assert wtx != null;

      // Adapt childCount of parent where the subtree has to be inserted.
      StructNode newParent =
          wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
      if (formerParentKey != toNode.getNodeKey()) {
        countMovedChild(wtx, newParent);
        persistUpdatedRecord(wtx, newParent);
      }

      if (toNode.hasFirstChild()) {
        wtx.moveTo(toNode.getFirstChildKey());

        if (wtx.getKind() == NodeKind.TEXT && fromNode.getKind() == NodeKind.TEXT) {
          final StringBuilder builder = new StringBuilder(wtx.getValue());

          // Capture the old first child's right sibling BEFORE any surgery — it may be
          // NULL_NODE_KEY when the first child is the ONLY child. The old code did
          // moveTo(rightSiblingKey) unconditionally: with no sibling the move was a no-op (the
          // cursor stayed on the first child), the moved node's right-sibling pointer was set to
          // the first child that gets REMOVED below (dangling pointer), and the final fix-up
          // then mutated whatever node the failed moveTo left the cursor on — corrupting the
          // PARENT's left-sibling chain (preceding-sibling axes derailed).
          final long oldFirstChildKey = toNode.getFirstChildKey();
          final long rightOfOldFirstChild = wtx.getRightSiblingKey();

          // Adapt right sibling key of moved node (NULL-safe: only child → moved becomes the
          // only child).
          final TextNode moved =
              wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
          moved.setRightSiblingKey(rightOfOldFirstChild);
          persistUpdatedRecord(wtx, moved);

          // Merge text nodes.
          wtx.moveTo(moved.getNodeKey());
          builder.insert(0, wtx.getValue());
          wtx.joinMovedText(builder.toString());

          // Remove first child.
          wtx.moveTo(oldFirstChildKey);
          wtx.remove();

          // Adapt left sibling key of the former right sibling of the first child — if any.
          if (rightOfOldFirstChild != Fixed.NULL_NODE_KEY.getStandardProperty()) {
            wtx.moveTo(rightOfOldFirstChild);
            final StructNode rightSibling =
                wtx.getStorageEngineWriter().prepareRecordForModification(wtx.getNodeKey(), IndexType.DOCUMENT, -1);
            rightSibling.setLeftSiblingKey(fromNode.getNodeKey());
            persistUpdatedRecord(wtx, rightSibling);
          }
        } else {
          // Adapt left sibling key of former first child.
          final StructNode oldFirstChild =
              wtx.getStorageEngineWriter()
                 .prepareRecordForModification(toNode.getFirstChildKey(), IndexType.DOCUMENT, -1);
          oldFirstChild.setLeftSiblingKey(fromNode.getNodeKey());
          // Capture node key before the next prepareRecordForModification may alias the same singleton.
          final long oldFirstChildNodeKey = oldFirstChild.getNodeKey();
          persistUpdatedRecord(wtx, oldFirstChild);

          // Adapt right sibling key of moved node.
          final StructNode moved =
              wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
          moved.setRightSiblingKey(oldFirstChildNodeKey);
          persistUpdatedRecord(wtx, moved);
        }
      } else {
        // Adapt right sibling key of moved node.
        final StructNode moved =
            wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
        moved.setRightSiblingKey(Fixed.NULL_NODE_KEY.getStandardProperty());
        persistUpdatedRecord(wtx, moved);
      }

      // Adapt first child key of parent where the subtree has to be inserted.
      newParent =
          wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
      newParent.setFirstChildKey(fromNode.getNodeKey());
      persistUpdatedRecord(wtx, newParent);

      // Adapt left sibling key and parent key of moved node.
      final StructNode moved =
          wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
      moved.setLeftSiblingKey(Fixed.NULL_NODE_KEY.getStandardProperty());
      moved.setParentKey(toNode.getNodeKey());
      persistUpdatedRecord(wtx, moved);
    }

    @Override
    void insertNode(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
      assert wtx != null;
      assert rtx != null;
      assert wtx.getKind() == NodeKind.ELEMENT || wtx.getKind() == NodeKind.XML_DOCUMENT;
      switch (rtx.getKind()) {
        case ELEMENT:
          wtx.insertElementAsFirstChild(rtx.getName());
          break;
        case TEXT:
          assert wtx.getKind() == NodeKind.ELEMENT;
          wtx.insertTextAsFirstChild(rtx.getValue());
          break;
        // $CASES-OMITTED$
        default:
          throw new IllegalStateException("Node type not known!");
      }

    }
  },
  /**
   * Insert as right sibling.
   */
  ASRIGHTSIBLING {
    @Override
    void processMove(final StructNode fromNode, final long formerParentKey, final StructNode toNode,
        final XmlNodeTrxImpl wtx) {
      assert fromNode != null;
      assert toNode != null;
      assert wtx != null;

      // Increment child count of parent node if moved node was not a child
      // before.
      if (formerParentKey != toNode.getParentKey()) {
        final StructNode parentNode =
            wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getParentKey(), IndexType.DOCUMENT, -1);
        countMovedChild(wtx, parentNode);
        persistUpdatedRecord(wtx, parentNode);
      }

      final boolean hasMoved = wtx.moveTo(toNode.getRightSiblingKey());

      if (fromNode.getKind() == NodeKind.TEXT && toNode.getKind() == NodeKind.TEXT) {
        // Merge text: FROM and TO are of TEXT_KIND.
        wtx.moveTo(toNode.getNodeKey());
        final StringBuilder builder = new StringBuilder(wtx.getValue());

        // Adapt left sibling key of former right sibling of first child.
        if (toNode.hasRightSibling()) {
          final StructNode rightSibling =
              wtx.getStorageEngineWriter()
                 .prepareRecordForModification(wtx.getRightSiblingKey(), IndexType.DOCUMENT, -1);
          rightSibling.setLeftSiblingKey(fromNode.getNodeKey());
          persistUpdatedRecord(wtx, rightSibling);
        }

        // Adapt sibling keys of moved node.
        final TextNode movedNode =
            wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
        movedNode.setRightSiblingKey(toNode.getRightSiblingKey());
        // Adapt left sibling key of moved node.
        movedNode.setLeftSiblingKey(wtx.getLeftSiblingKey());
        persistUpdatedRecord(wtx, movedNode);

        // Merge text nodes.
        wtx.moveTo(movedNode.getNodeKey());
        builder.append(wtx.getValue());
        wtx.joinMovedText(builder.toString());

        final StructNode insertAnchor =
            wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
        // Adapt right sibling key of node where the subtree has to be inserted.
        insertAnchor.setRightSiblingKey(fromNode.getNodeKey());
        persistUpdatedRecord(wtx, insertAnchor);

        // Remove first child.
        wtx.moveTo(toNode.getNodeKey());
        wtx.remove();
      } else if (hasMoved && fromNode.getKind() == NodeKind.TEXT && wtx.getKind() == NodeKind.TEXT) {
        // Merge text: RIGHT and FROM are of TEXT_KIND.
        final StringBuilder builder = new StringBuilder(wtx.getValue());

        // Adapt left sibling key of former right sibling of first child.
        final StructNode rightSibling =
            wtx.getStorageEngineWriter().prepareRecordForModification(wtx.getNodeKey(), IndexType.DOCUMENT, -1);
        rightSibling.setLeftSiblingKey(fromNode.getNodeKey());
        persistUpdatedRecord(wtx, rightSibling);

        // Capture node key before the next prepareRecordForModification may alias the same singleton.
        final long rightSiblingNodeKey = rightSibling.getNodeKey();

        // Adapt sibling keys of moved node.
        final TextNode movedNode =
            wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
        movedNode.setRightSiblingKey(rightSiblingNodeKey);
        movedNode.setLeftSiblingKey(toNode.getNodeKey());
        persistUpdatedRecord(wtx, movedNode);

        // Merge text nodes.
        wtx.moveTo(movedNode.getNodeKey());
        builder.insert(0, wtx.getValue());
        wtx.joinMovedText(builder.toString());

        // Remove right sibling.
        wtx.moveTo(toNode.getRightSiblingKey());
        wtx.remove();

        final StructNode insertAnchor =
            wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
        // Adapt right sibling key of node where the subtree has to be inserted.
        insertAnchor.setRightSiblingKey(fromNode.getNodeKey());
        persistUpdatedRecord(wtx, insertAnchor);
      } else {
        // No text merging involved.
        final StructNode insertAnchor =
            wtx.getStorageEngineWriter().prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
        final long rightSiblKey = insertAnchor.getRightSiblingKey();
        // Adapt right sibling key of node where the subtree has to be inserted.
        insertAnchor.setRightSiblingKey(fromNode.getNodeKey());
        persistUpdatedRecord(wtx, insertAnchor);

        // Capture node key before subsequent prepareRecordForModification may alias the same singleton.
        final long insertAnchorNodeKey = insertAnchor.getNodeKey();

        if (rightSiblKey > -1) {
          // Adapt left sibling key of former right sibling.
          final StructNode oldRightSibling =
              wtx.getStorageEngineWriter().prepareRecordForModification(rightSiblKey, IndexType.DOCUMENT, -1);
          oldRightSibling.setLeftSiblingKey(fromNode.getNodeKey());
          persistUpdatedRecord(wtx, oldRightSibling);
        }
        // Adapt right- and left-sibling key of moved node.
        final StructNode movedNode =
            wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
        movedNode.setRightSiblingKey(rightSiblKey);
        movedNode.setLeftSiblingKey(insertAnchorNodeKey);
        persistUpdatedRecord(wtx, movedNode);
      }

      // Adapt parent key of moved node.
      final StructNode movedNode =
          wtx.getStorageEngineWriter().prepareRecordForModification(fromNode.getNodeKey(), IndexType.DOCUMENT, -1);
      movedNode.setParentKey(toNode.getParentKey());
      persistUpdatedRecord(wtx, movedNode);
    }

    @Override
    void insertNode(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
      assert wtx != null;
      assert rtx != null;
      assert wtx.getKind() == NodeKind.ELEMENT || wtx.getKind() == NodeKind.TEXT;
      switch (rtx.getKind()) {
        case ELEMENT:
          wtx.insertElementAsRightSibling(rtx.getName());
          break;
        case TEXT:
          wtx.insertTextAsRightSibling(rtx.getValue());
          break;
        // $CASES-OMITTED$
        default:
          throw new IllegalStateException("Node type not known!");
      }
    }
  },
  /**
   * Insert as a non structural node.
   */
  ASNONSTRUCTURAL {
    @Override
    void processMove(final StructNode fromNode, final long formerParentKey, final StructNode toNode,
        final XmlNodeTrxImpl wtx) {
      // Not allowed.
      throw new AssertionError("May never be invoked!");
    }

    @Override
    void insertNode(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
      assert wtx != null;
      assert rtx != null;
      assert wtx.getKind() == NodeKind.ELEMENT;
      switch (rtx.getKind()) {
        case NAMESPACE:
          final QNm name = rtx.getName();
          wtx.insertNamespace(new QNm(name.getNamespaceURI(), name.getLocalName(), ""));
          wtx.moveToParent();
          break;
        case ATTRIBUTE:
          wtx.insertAttribute(rtx.getName(), rtx.getValue());
          wtx.moveToParent();
          break;
        // $CASES-OMITTED$
        default:
          throw new IllegalStateException("Only namespace- and attribute-nodes are permitted!");
      }
    }
  },

  ASLEFTSIBLING {
    @Override
    void processMove(final StructNode fromNode, final long formerParentKey, final StructNode toNode,
        final XmlNodeTrxImpl wtx) {
      throw new UnsupportedOperationException();
    }

    @Override
    void insertNode(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
      assert wtx != null;
      assert rtx != null;
      assert wtx.getKind() == NodeKind.ELEMENT || wtx.getKind() == NodeKind.TEXT;
      switch (rtx.getKind()) {
        case ELEMENT:
          wtx.insertElementAsLeftSibling(rtx.getName());
          break;
        case TEXT:
          wtx.insertTextAsLeftSibling(rtx.getValue());
          break;
        // $CASES-OMITTED$
        default:
          throw new IllegalStateException("Node type not known!");
      }
    }
  };

  /**
   * Process movement of a subtree.
   *
   * @param fromNode root of subtree to move; read for its node key and its kind only, since the page
   *        of the record may already have grown (TXN-912)
   * @param formerParentKey its parent before the move
   * @param toNode determines where the subtree has to be inserted
   * @param wtx the writer that moves the subtree
   * @throws SirixException if an I/O error occurs
   */
  abstract void processMove(final StructNode fromNode, final long formerParentKey, final StructNode toNode,
      final XmlNodeTrxImpl wtx) throws SirixException;

  /**
   * Insert a node (copy operation).
   *
   * @param rtx read-transaction which implements the {@link XmlNodeReadOnlyTrx} interface
   * @param wtx write-transaction which implements the {@link XmlNodeTrx} interface
   * @throws SirixException if insertion of node fails
   */
  abstract void insertNode(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) throws SirixException;

  /** Count the moved child where the resource stores child counts; elsewhere the count stays zero. */
  private static void countMovedChild(final XmlNodeTrx wtx, final StructNode newParent) {
    if (wtx.getResourceSession().getResourceConfig().storeChildCount()) {
      newParent.incrementChildCount();
    }
  }

  private static void persistUpdatedRecord(final XmlNodeTrx wtx, final Node record) {
    NodeRevisions.stamp(record, wtx.getStorageEngineWriter().getRevisionNumber());
    if (record instanceof FlyweightNode fn && fn.isWriteSingleton() && fn.getOwnerPage() != null) {
      return; // Bound write singleton — mutations already on heap via inlined setters
    }
    // Ensure the mutated record is stored in the TIL's modified page.
    wtx.getStorageEngineWriter().persistRecord(record, IndexType.DOCUMENT, -1);
  }
}
