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

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.update.UpdateList;
import io.sirix.access.trx.node.AbstractNodeHashing;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.IndexController;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.RecordToRevisionsIndex;
import io.sirix.api.Axis;
import io.sirix.api.Movement;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.WritePrecondition;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.PostOrderAxis;
import io.sirix.exception.SecondRootElementException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.XmlNameConflictException;
import io.sirix.index.ChangeListener;
import io.sirix.index.IndexType;
import io.sirix.index.name.NameHash;
import io.sirix.index.path.summary.PathSummaryWriter;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.NamespaceNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.service.FailedLoad;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.utils.XMLToken;
import io.sirix.utils.XmlNameResolver;
import io.sirix.node.BytesOut;
import io.sirix.node.Bytes;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;

import javax.xml.stream.XMLEventReader;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import io.sirix.access.trx.node.TransactionExecutionLock;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * <p>
 * Single-threaded instance of only write-transaction per resource, thus it is not thread-safe.
 * </p>
 *
 * <p>
 * If auto-commit is enabled, that is a scheduled commit(), all access to public methods is
 * synchronized, such that a commit() and another method doesn't interfere, which could produce
 * severe inconsistencies.
 * </p>
 *
 * <p>
 * All methods throw {@link NullPointerException}s in case of null values for reference parameters.
 * </p>
 *
 * @author Sebastian Graf, University of Konstanz
 * @author Johannes Lichtenberger, University of Konstanz
 */
@SuppressWarnings({"StatementWithEmptyBody", "resource"})
final class XmlNodeTrxImpl extends
    AbstractNodeTrxImpl<XmlNodeReadOnlyTrx, XmlNodeTrx, XmlNodeFactory, ImmutableXmlNode, InternalXmlNodeReadOnlyTrx>
    implements InternalXmlNodeTrx, ForwardingXmlNodeReadOnlyTrx {

  /** A move without an own-hash refresh: the subtree is detached from its ancestors and attached. */
  private static final int MOVE_HASHES_BY_DETACH_AND_ATTACH = 0;

  /** A move that merges texts: detached and attached inside an own-hash refresh up to the root. */
  private static final int MOVE_HASHES_WITH_OWN_HASH_REFRESH = 1;

  /** A move that removes no record: one walk per path below the common ancestor of the parents. */
  private static final int MOVE_HASHES_BELOW_COMMON_ANCESTOR = 2;

  private final BytesOut<?> bytes = Bytes.elasticOffHeapByteBuffer();

  /**
   * The deweyID manager.
   */
  private final XmlDeweyIDManager deweyIDManager;

  /**
   * Determines if text values should be compressed or not.
   */
  private final boolean useTextCompression;

  /**
   * While a node is replaced, the key of the node behind it, whose text stays apart until the content
   * is in place. Otherwise the key of no node.
   */
  private long separateTextKey = Fixed.NULL_NODE_KEY.getStandardProperty();

  /**
   * Not {@code null} while an edit script runs, which may hold the old and the new root element, and
   * names with prefixes of both documents on one element, until it ends. Holds the keys of the
   * elements whose names have to be checked then.
   */
  private @Nullable LongOpenHashSet namedByEditScript;

  /**
   * Flag to decide whether to store child count.
   */
  private final boolean storeChildCount;

  /**
   * Constructor.
   *
   * @param resourceSession the resource session this transaction is bound to
   * @param nodeReadOnlyTrx {@link StorageEngineWriter} to interact with the page layer
   * @param pathSummaryWriter the path summary writer
   * @param maxNodeCount maximum number of node modifications before auto commit
   * @param nodeHashing hashes node contents
   * @param nodeFactory the node factory used to create nodes
   * @throws SirixIOException if the reading of the props is failing
   * @throws SirixUsageException if {@code pMaxNodeCount < 0} or {@code pMaxTime < 0}
   */
  XmlNodeTrxImpl(final InternalResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> resourceSession,
      final InternalXmlNodeReadOnlyTrx nodeReadOnlyTrx, final PathSummaryWriter<XmlNodeReadOnlyTrx> pathSummaryWriter,
      final int maxNodeCount, final TransactionExecutionLock transactionLock, final Duration afterCommitDelay,
      final XmlNodeHashing nodeHashing, final XmlNodeFactory nodeFactory, final AfterCommitState afterCommitState,
      final RecordToRevisionsIndex nodeToRevisionsIndex) {
    super(Executors.defaultThreadFactory(), resourceSession.getResourceConfig().hashType, nodeReadOnlyTrx,
        nodeReadOnlyTrx, resourceSession, afterCommitState, nodeHashing, pathSummaryWriter, nodeFactory,
        nodeToRevisionsIndex, transactionLock, afterCommitDelay, maxNodeCount);
    indexController =
        resourceSession.getWtxIndexController(nodeReadOnlyTrx.getStorageEngineReader().getRevisionNumber());
    storeChildCount = this.resourceSession.getResourceConfig().storeChildCount();

    useTextCompression = resourceSession.getResourceConfig().useTextCompression;
    deweyIDManager = new XmlDeweyIDManager(this);

    // Wire write singleton binder for zero-allocation write path.
    if (nodeFactory instanceof XmlNodeFactoryImpl factoryImpl) {
      wireWriteSingletonBinder(factoryImpl, storageEngineWriter);
    }

    // Register index listeners for any existing indexes.
    // This is critical for subsequent write transactions to update indexes on node modifications.
    // The write-side index controller is cached and reused across transactions, so first drop any
    // listeners bound to a previous (now-closed) transaction before rebinding this one's — else a
    // stale listener fires against a closed storage engine ("Transaction is already closed!").
    indexController.clearChangeListeners();
    final var existingIndexDefs = indexController.getIndexes().getIndexDefs();
    if (!existingIndexDefs.isEmpty()) {
      indexController.createIndexListeners(existingIndexDefs, this);
    }
  }

  @Override
  public XmlNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
    return nodeReadOnlyTrx;
  }

  @Override
  public XmlNodeTrx moveSubtreeToFirstChild(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean structuralSurgeryStarted = false;
    try {
      checkMutationAccess();
      checkArgument(fromKey >= 0 && fromKey <= getMaxNodeKey(), "Argument must be a valid node key!");

      checkArgument(fromKey != getNodeKey(), "Can't move itself to first child of itself!");

      final DataRecord node = storageEngineWriter.getRecord(fromKey, IndexType.DOCUMENT, -1);
      if (node == null) {
        throw new IllegalStateException("Node to move must exist!");
      }

      if (node instanceof StructNode toMove && getKind() == NodeKind.ELEMENT) {
        checkAncestors(toMove);
        // Read the links now: the check may commit or flush, which releases the page the record was
        // read from, and the first link the move changes may make that page grow and give its frame
        // back (TXN-912). Later only the node key and the kind are read, which are no part of it.
        final long originalParentKey = toMove.getParentKey();
        final long formerLeftSiblingKey = toMove.getLeftSiblingKey();
        final long formerRightSiblingKey = toMove.getRightSiblingKey();
        if (getFirstChildKey() != fromKey) {
          indexController.validateStructuralChange();
        }
        accountMutation();

        final ElementNode nodeAnchor = (ElementNode) nodeReadOnlyTrx.getStructuralNode();

        // Check that it's not already the first child.
        if (nodeAnchor.getFirstChildKey() != toMove.getNodeKey()) {
          final long movedNodeKey = toMove.getNodeKey();
          pendingStructuralChange = movedNodeKey;
          indexController.notifyBeforeStructuralChange(movedNodeKey);
          structuralSurgeryStarted = true;

          // Compound operation: adaptForMove internally calls remove()/setValue(), whose
          // checkAccessAndCommit() must not fire an auto-commit while the moved subtree is
          // detached from its old position but not yet re-attached (#1062).
          beginCompoundOperation();
          try {
            // Adapt index-structures (before move).
            transferValueStatistics(movedNodeKey, false);
            adaptSubtreeForMove(toMove, IndexController.ChangeType.DELETE);

            // Adapt hashes.
            final int hashMaintenance = beginMoveHashes(toMove, originalParentKey, formerLeftSiblingKey,
                formerRightSiblingKey, nodeAnchor, InsertPos.ASFIRSTCHILD);

            // Adapt pointers and merge sibling text nodes.
            adaptForMove(toMove, originalParentKey, formerLeftSiblingKey, formerRightSiblingKey, nodeAnchor,
                InsertPos.ASFIRSTCHILD);
            finishMoveHashes(movedNodeKey, hashMaintenance);

            // Adapt path summary.
            if (buildPathSummary && originalParentKey != nodeAnchor.getNodeKey() && toMove instanceof NameNode) {
              pathSummaryWriter.adaptPathForMovedSubtree(movedNodeKey);
              notifyPathClassesChanged();
            }

            // Adapt index-structures (after move).
            adaptSubtreeForMove(toMove, IndexController.ChangeType.INSERT);
            transferValueStatistics(movedNodeKey, true);

            // Compute and assign new DeweyIDs.
            if (storeDeweyIDs()) {
              nodeReadOnlyTrx.moveTo(movedNodeKey);
              deweyIDManager.computeNewDeweyIDs();
            }
          } finally {
            endCompoundOperation();
          }
          indexController.notifyAfterStructuralChange(movedNodeKey);
          pendingStructuralChange = -1L;
        }
        return this;
      } else {
        throw new SirixUsageException(
            "Move is not allowed if moved node is not an ElementNode and the node isn't inserted at an element node!");
      }
    } catch (final RuntimeException | Error failure) {
      if (structuralSurgeryStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Adapt subtree regarding the index-structures.
   *
   * @param node node which is moved (either before the move, or after the move)
   * @param type the type of change (either deleted from the old position or inserted into the new
   *        position)
   * @throws SirixIOException if an I/O exception occurs
   */
  private void adaptSubtreeForMove(final Node node, final IndexController.ChangeType type) throws SirixIOException {
    assert type != null;
    final long beforeNodeKey = getNodeKey();
    moveTo(node.getNodeKey());
    final Axis axis = new DescendantAxis(this, IncludeSelf.YES);
    while (axis.hasNext()) {
      axis.nextLong();
      for (int i = 0, attCount = getAttributeCount(); i < attCount; i++) {
        moveToAttribute(i);
        final AttributeNode att =
            storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
        notifyPrimitiveIndexChange(type, att, att.getPathNodeKey());
        moveToParent();
      }
      for (int i = 0, nspCount = getNamespaceCount(); i < nspCount; i++) {
        moveToNamespace(i);
        final NamespaceNode nsp =
            storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
        notifyPrimitiveIndexChange(type, nsp, nsp.getPathNodeKey());
        moveToParent();
      }
      final ImmutableNode currentNode = nodeReadOnlyTrx.getStructuralNode();
      final long pathNodeKey = currentNode instanceof NameNode nameNode
          ? nameNode.getPathNodeKey()
          : currentNode instanceof ValueNode
              ? parentPathNodeKey(currentNode.getParentKey())
              : -1;
      notifyPrimitiveIndexChange(type, currentNode, pathNodeKey);
    }
    moveTo(beforeNodeKey);
  }

  /** A path class can keep its key and get another name or place, so listeners look at them again. */
  private void notifyPathClassesChanged() {
    for (final ChangeListener listener : indexController.getChangeListenerSnapshot()) {
      listener.pathSummaryImported(true);
    }
  }

  private long valuePathNodeKey() {
    return isNameNode()
        ? getPathNodeKey()
        : parentPathNodeKey(getParentKey());
  }

  private long parentPathNodeKey(final long parentKey) {
    if (!buildPathSummary || parentKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      return 0;
    }
    if (isElement()) {
      // Do not fetch another element through the writer's reusable element singleton while the
      // document cursor still addresses this one. Both insertion positions have a known PCR.
      return getNodeKey() == parentKey
          ? getPathNodeKey()
          : pathSummaryWriter.getParentPathNodeKey(getPathNodeKey());
    }
    final ImmutableNameNode parent = storageEngineWriter.getRecord(parentKey, IndexType.DOCUMENT, -1);
    return parent.getPathNodeKey();
  }

  private void notifyPrimitiveIndexChange(final IndexController.ChangeType type, final ImmutableNode node,
      final long pathNodeKey) {
    // Same composite gate as the JSON side — an inlined enumeration here
    // silently drops notifications for any index type added to
    // hasAnyPrimitiveIndex() later (exactly what happened to PROJECTION on
    // the JSON side).
    if (!indexController.hasAnyPrimitiveIndex()) {
      return;
    }

    final NodeKind kind = node.getKind();
    final long nodeKey = node.getNodeKey();

    final QNm name;
    if (indexController.hasNameIndex() && node instanceof NameNode nameNode) {
      name = switch (kind) {
        case ELEMENT, ATTRIBUTE, PROCESSING_INSTRUCTION ->
          XmlNameResolver.resolveExpandedName(nameNode, storageEngineWriter);
        default -> null;
      };
    } else {
      name = null;
    }

    final Str value;
    if (indexController.hasCASIndex() && node instanceof ValueNode valueNode) {
      value = switch (kind) {
        case ATTRIBUTE, COMMENT, PROCESSING_INSTRUCTION, TEXT -> new Str(valueNode.getValue());
        default -> null;
      };
    } else {
      value = null;
    }

    indexController.notifyChange(type, nodeKey, kind, pathNodeKey, name, value);
  }

  @Override
  public XmlNodeTrx moveSubtreeToLeftSibling(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      if (fromKey < 0 || fromKey > getMaxNodeKey() || fromKey == getNodeKey()) {
        throw new IllegalArgumentException("Argument must identify a different existing node!");
      }
      // Already immediately to the left: delegating through the left sibling would address the
      // source itself and make the right-sibling move reject this valid no-op.
      if (hasLeftSibling() && getLeftSiblingKey() == fromKey) {
        return this;
      }
      final long anchorKey = getNodeKey();
      if (anchorKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        throw new SirixUsageException("Move is not allowed: the document root has no siblings!");
      }
      try {
        if (nodeReadOnlyTrx.getStructuralNode().hasLeftSibling()) {
          moveToLeftSibling();
          return moveSubtreeToRightSibling(fromKey);
        }
        moveToParent();
        return moveSubtreeToFirstChild(fromKey);
      } catch (final IllegalArgumentException | IllegalStateException | SirixUsageException refusal) {
        moveTo(anchorKey);
        throw refusal;
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx moveSubtreeToRightSibling(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean structuralSurgeryStarted = false;
    try {
      checkMutationAccess();
      if (fromKey < 0 || fromKey > getMaxNodeKey()) {
        throw new IllegalArgumentException("Argument must be a valid node key!");
      }
      if (fromKey == getNodeKey()) {
        throw new IllegalArgumentException("Can't move itself to first child of itself!");
      }
      if (getNodeKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        throw new SirixUsageException("Move is not allowed: the document root has no siblings!");
      }

      // Save: Every node in the "usual" node page is of type Node.
      final DataRecord node = storageEngineWriter.getRecord(fromKey, IndexType.DOCUMENT, -1);
      if (node == null) {
        throw new IllegalStateException("Node to move must exist: " + fromKey);
      }

      final NodeKind anchorKind = getKind();
      if (node instanceof StructNode toMove && anchorKind != NodeKind.ATTRIBUTE && anchorKind != NodeKind.NAMESPACE) {
        checkAncestors(toMove);
        // Read the links now: the check may commit or flush, which releases the page the record was
        // read from, and the first link the move changes may make that page grow and give its frame
        // back (TXN-912). Later only the node key and the kind are read, which are no part of it.
        final long originalParentKey = toMove.getParentKey();
        final long formerLeftSiblingKey = toMove.getLeftSiblingKey();
        final long formerRightSiblingKey = toMove.getRightSiblingKey();
        // JAPI-304: an element that comes from below another one comes from below the root element.
        if (namedByEditScript == null && node.getKind() == NodeKind.ELEMENT
            && getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()
            && originalParentKey != Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
          throw new SecondRootElementException(
              "The document already has a root element, a second one cannot be moved there!");
        }
        if (getRightSiblingKey() != fromKey) {
          indexController.validateStructuralChange();
        }
        accountMutation();

        final StructNode nodeAnchor = nodeReadOnlyTrx.getStructuralNode();

        if (nodeAnchor.getRightSiblingKey() != toMove.getNodeKey()) {
          final long movedNodeKey = toMove.getNodeKey();
          pendingStructuralChange = movedNodeKey;
          indexController.notifyBeforeStructuralChange(movedNodeKey);
          structuralSurgeryStarted = true;
          final long parentKey = nodeAnchor.getParentKey();

          // Compound operation: adaptForMove internally calls remove()/setValue(), whose
          // checkAccessAndCommit() must not fire an auto-commit while the moved subtree is
          // detached from its old position but not yet re-attached (#1062).
          beginCompoundOperation();
          try {
            // Notify every index under the subtree's OLD ancestry before pointer surgery. Primitive
            // notifications alone are not enough for projection membership: a moved record still
            // exists after the move and must be explicitly attributed to its old record set.
            transferValueStatistics(movedNodeKey, false);
            adaptSubtreeForMove(toMove, IndexController.ChangeType.DELETE);

            // Adapt hashes.
            final int hashMaintenance = beginMoveHashes(toMove, originalParentKey, formerLeftSiblingKey,
                formerRightSiblingKey, nodeAnchor, InsertPos.ASRIGHTSIBLING);

            // Adapt pointers and merge sibling text nodes.
            adaptForMove(toMove, originalParentKey, formerLeftSiblingKey, formerRightSiblingKey, nodeAnchor,
                InsertPos.ASRIGHTSIBLING);
            finishMoveHashes(movedNodeKey, hashMaintenance);

            // Adapt path summary.
            if (buildPathSummary && originalParentKey != parentKey && toMove instanceof NameNode) {
              pathSummaryWriter.adaptPathForMovedSubtree(movedNodeKey);
              notifyPathClassesChanged();
            }

            // Re-attribute the complete subtree under its NEW ancestry after path-summary
            // adaptation, mirroring the first-child and JSON move contracts.
            adaptSubtreeForMove(toMove, IndexController.ChangeType.INSERT);
            transferValueStatistics(movedNodeKey, true);

            // Recompute DeweyIDs if they are used.
            if (storeDeweyIDs()) {
              nodeReadOnlyTrx.moveTo(movedNodeKey);
              deweyIDManager.computeNewDeweyIDs();
            }
          } finally {
            endCompoundOperation();
          }
          indexController.notifyAfterStructuralChange(movedNodeKey);
          pendingStructuralChange = -1L;
        }
        return this;
      } else {
        throw new SirixUsageException(
            "Move is not allowed if moved node is not an ElementNode or TextNode and the node isn't inserted at an ElementNode or TextNode!");
      }
    } catch (final RuntimeException | Error failure) {
      if (structuralSurgeryStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Adapt hashes for move operation ("remove" phase).
   *
   * @param nodeToMove node which implements {@link StructNode} and is moved
   * @throws SirixIOException if any I/O operation fails
   */
  private void adaptHashesForMove(final StructNode nodeToMove) throws SirixIOException {
    assert nodeToMove != null;
    nodeReadOnlyTrx.setCurrentNode((ImmutableXmlNode) nodeToMove);
    nodeHashing.adaptHashesWithMoveFrom();
  }

  /**
   * Opens the hash maintenance of a move, before any link changes. Called after the move armed the
   * rollback-only latch: a failed move is rolled back, which discards what was captured here.
   *
   * <p>
   * A move that removes no record alters the moved node (parent key, left sibling key), the two
   * records that get a new left sibling, and the former and the new parent with their ancestors below
   * their lowest common ancestor (first and last child key, child and descendant count). Above that
   * common ancestor every count and link is the same after the move as before it. The hashing
   * captures exactly those records and nothing is detached here: the finish walks each path once
   * (TXN-910 clause 6).
   *
   * <p>
   * A move that merges two adjacent texts removes one of them: the descendant count then changes up
   * to the document root, so the moved subtree is detached from its ancestors here and attached again
   * by the finish, inside an own-hash refresh that captured the moved node and the anchor with all
   * their ancestors, and the record to the right of each new neighbour as well, since the merge
   * removes the right one of the two texts.
   *
   * @param toMove the root of the subtree to move; read for its node key and its kind only
   * @param formerParentKey its parent before the move
   * @param formerLeftKey its left sibling before the move
   * @param formerRightKey its right sibling before the move
   * @param anchor the node the subtree is moved to
   * @param insertPos first child or right sibling of the anchor
   * @return how {@link #finishMoveHashes} has to close the maintenance
   */
  private int beginMoveHashes(final StructNode toMove, final long formerParentKey, final long formerLeftKey,
      final long formerRightKey, final StructNode anchor, final InsertPos insertPos) {
    if (!nodeHashing.beginOwnHashRefresh()) {
      adaptHashesForMove(toMove);
      return MOVE_HASHES_BY_DETACH_AND_ATTACH;
    }
    // Read every field first: capturing reads other records.
    final long movedKey = toMove.getNodeKey();
    final boolean movesText = toMove.getKind() == NodeKind.TEXT;
    final long anchorKey = anchor.getNodeKey();
    final boolean asFirstChild = insertPos == InsertPos.ASFIRSTCHILD;
    final long newParentKey = asFirstChild
        ? anchorKey
        : anchor.getParentKey();
    final long newRightKey = asFirstChild
        ? anchor.getFirstChildKey()
        : anchor.getRightSiblingKey();
    final boolean anchorIsTextNeighbour = !asFirstChild && anchor.getKind() == NodeKind.TEXT;
    if (movesText && (anchorIsTextNeighbour || isRelinkedText(newRightKey))
        || isRelinkedText(formerRightKey) && isRelinkedText(formerLeftKey)) {
      captureOwnHashWithRightSibling(formerRightKey);
      captureOwnHashWithRightSibling(newRightKey);
      nodeHashing.captureOwnHashPath(movedKey);
      nodeHashing.captureOwnHashPath(anchorKey);
      adaptHashesForMove(toMove);
      return MOVE_HASHES_WITH_OWN_HASH_REFRESH;
    }
    nodeHashing.beginMoveBelowCommonAncestor(movedKey, formerParentKey, newParentKey, formerRightKey, newRightKey);
    return MOVE_HASHES_BELOW_COMMON_ANCESTOR;
  }

  /**
   * Whether a neighbour of the moved record's old or new position is a text, which a move merges with
   * an adjacent text. The move relinks every such neighbour, so it is read through the write path:
   * that binds the engine's reusable record instead of creating a view per read and prepares no page
   * the move would leave clean.
   *
   * @param nodeKey the neighbour, or the null node key for none
   * @return {@code true} if the record exists and is a text
   */
  private boolean isRelinkedText(final long nodeKey) {
    return nodeKey != Fixed.NULL_NODE_KEY.getStandardProperty()
        && storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1).getKind() == NodeKind.TEXT;
  }

  private void captureOwnHashWithRightSibling(final long nodeKey) {
    if (nodeKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return;
    }
    final StructNode node = storageEngineWriter.getRecord(nodeKey, IndexType.DOCUMENT, -1);
    final long rightKey = node.getRightSiblingKey();
    nodeHashing.captureOwnHash(nodeKey);
    nodeHashing.captureOwnHash(rightKey);
  }

  /**
   * Closes the hash maintenance of a move after its links changed and leaves the cursor on the moved
   * record.
   *
   * @param movedNodeKey the root of the moved subtree
   * @param hashMaintenance what {@link #beginMoveHashes} returned
   */
  private void finishMoveHashes(final long movedNodeKey, final int hashMaintenance) {
    if (hashMaintenance == MOVE_HASHES_BELOW_COMMON_ANCESTOR) {
      nodeHashing.finishMoveBelowCommonAncestor(movedNodeKey);
      // Bind the cursor to the moved record, whose links and stored hash changed.
      nodeReadOnlyTrx.moveTo(movedNodeKey);
      return;
    }
    // The moved subtree joins its new ancestors with the hash it left with.
    nodeReadOnlyTrx.moveTo(movedNodeKey);
    nodeHashing.adaptHashesWithMoveTo(movedNodeKey);
    if (hashMaintenance == MOVE_HASHES_WITH_OWN_HASH_REFRESH) {
      // The own-hash refresh then replaces the own part of every relinked record.
      nodeHashing.finishOwnHashRefresh();
      // Rebind the cursor: the refresh changed the stored hash of the record it stands on.
      nodeReadOnlyTrx.moveTo(movedNodeKey);
    }
  }

  /**
   * Adapting everything for move operations.
   *
   * @param fromNode root {@link StructNode} of the subtree to be moved; read for its node key and its
   *        kind only
   * @param formerParentKey its parent before the move
   * @param formerLeftKey its left sibling before the move
   * @param formerRightKey its right sibling before the move
   * @param toNode the {@link StructNode} which is the anchor of the new subtree
   * @param insertPos determines if it has to be inserted as a first child or a right sibling
   * @throws SirixException if removing a node fails after merging text nodes
   */
  private void adaptForMove(final StructNode fromNode, final long formerParentKey, final long formerLeftKey,
      final long formerRightKey, final StructNode toNode, final InsertPos insertPos) {
    assert fromNode != null;
    assert toNode != null;
    assert insertPos != null;
    markStructuralMutation();

    // Modify nodes where the subtree has been moved from.
    // ==============================================================================
    final StructNode parent = storageEngineWriter.prepareRecordForModification(formerParentKey, IndexType.DOCUMENT, -1);
    switch (insertPos) {
      case ASRIGHTSIBLING:
        if (formerParentKey != toNode.getParentKey() && storeChildCount) {
          parent.decrementChildCount();
        }
        break;
      case ASFIRSTCHILD:
        if (formerParentKey != toNode.getNodeKey() && storeChildCount) {
          parent.decrementChildCount();
        }
        break;
      case ASNONSTRUCTURAL:
        // Do not decrement child count.
        break;
      case ASLEFTSIBLING:
      default:
    }
    // Adapt first child key of former parent.
    if (parent.getFirstChildKey() == fromNode.getNodeKey()) {
      parent.setFirstChildKey(formerRightKey);
    }
    persistUpdatedRecord(parent);

    // Adapt left sibling key of former right sibling.
    if (formerRightKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode rightSibling =
          storageEngineWriter.prepareRecordForModification(formerRightKey, IndexType.DOCUMENT, -1);
      rightSibling.setLeftSiblingKey(formerLeftKey);
      persistUpdatedRecord(rightSibling);
    }

    // Adapt right sibling key of former left sibling.
    if (formerLeftKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode leftSibling =
          storageEngineWriter.prepareRecordForModification(formerLeftKey, IndexType.DOCUMENT, -1);
      leftSibling.setRightSiblingKey(formerRightKey);
      persistUpdatedRecord(leftSibling);
    }

    // Merge text nodes.
    if (formerLeftKey != Fixed.NULL_NODE_KEY.getStandardProperty()
        && formerRightKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final long leftSiblingNodeKey = formerLeftKey;
      final long rightSiblingNodeKey = formerRightKey;
      moveTo(leftSiblingNodeKey);
      if (getKind() == NodeKind.TEXT) {
        final StringBuilder builder = new StringBuilder(getValue());
        moveTo(rightSiblingNodeKey);
        if (getKind() == NodeKind.TEXT) {
          builder.append(getValue());
          if (rightSiblingNodeKey == toNode.getNodeKey()) {
            moveTo(leftSiblingNodeKey);
            final StructNode currentLeftNode = nodeReadOnlyTrx.getStructuralNode();
            final boolean hasLeftSibling = currentLeftNode.hasLeftSibling();
            if (hasLeftSibling) {
              final StructNode leftSibling = storageEngineWriter.prepareRecordForModification(
                  currentLeftNode.getLeftSiblingKey(), IndexType.DOCUMENT, -1);
              leftSibling.setRightSiblingKey(rightSiblingNodeKey);
              persistUpdatedRecord(leftSibling);
            }
            final long newLeftSiblingKey = hasLeftSibling
                ? currentLeftNode.getLeftSiblingKey()
                : currentLeftNode.getNodeKey();
            moveTo(rightSiblingNodeKey);
            final StructNode rightSibling =
                storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
            rightSibling.setLeftSiblingKey(newLeftSiblingKey);
            persistUpdatedRecord(rightSibling);
            moveTo(leftSiblingNodeKey);
            remove();
            moveTo(rightSiblingNodeKey);
          } else {
            moveTo(rightSiblingNodeKey);
            final StructNode currentRightNode = nodeReadOnlyTrx.getStructuralNode();
            final boolean hasRightSibling = currentRightNode.hasRightSibling();
            if (hasRightSibling) {
              final StructNode rightSibling = storageEngineWriter.prepareRecordForModification(
                  currentRightNode.getRightSiblingKey(), IndexType.DOCUMENT, -1);
              rightSibling.setLeftSiblingKey(leftSiblingNodeKey);
              persistUpdatedRecord(rightSibling);
            }
            final long newRightSiblingKey = hasRightSibling
                ? currentRightNode.getRightSiblingKey()
                : currentRightNode.getNodeKey();
            moveTo(leftSiblingNodeKey);
            final StructNode leftSibling =
                storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
            leftSibling.setRightSiblingKey(newRightSiblingKey);
            persistUpdatedRecord(leftSibling);
            moveTo(rightSiblingNodeKey);
            remove();
            moveTo(leftSiblingNodeKey);
          }
          setValue(builder.toString());
        }
      }
    }

    // Modify nodes where the subtree has been moved to.
    // ==============================================================================
    insertPos.processMove(fromNode, formerParentKey, toNode, this);
  }

  /**
   * Resolve an element sibling's path class from the current element PCR without repositioning the
   * document cursor. Only an {@link NodeKind#ELEMENT} PCR is a valid structural-parent anchor;
   * text/comment/PI and legacy records retain the established parent-move fallback.
   */
  private long getPathNodeKeyForElementSibling(final long restoreNodeKey, final NodeKind siblingKind,
      final long siblingPathNodeKey, final QNm name) {
    if (!buildPathSummary) {
      return 0;
    }

    if (siblingKind == NodeKind.ELEMENT) {
      final long parentPathNodeKey = pathSummaryWriter.getParentPathNodeKey(siblingPathNodeKey);
      if (parentPathNodeKey >= Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        return pathSummaryWriter.getPathNodeKey(parentPathNodeKey, name, NodeKind.ELEMENT);
      }
    }

    final boolean moveResult = moveToParent();
    if (!moveResult) {
      throw new IllegalStateException("moveToParent() failed from nodeKey=" + restoreNodeKey + " kind=" + siblingKind);
    }
    if (getKind() != NodeKind.ELEMENT && getKind() != NodeKind.XML_DOCUMENT) {
      throw new IllegalStateException("After moveToParent(), expected ELEMENT or XML_DOCUMENT but got kind=" + getKind()
          + " nodeKey=" + getNodeKey() + " from child nodeKey=" + restoreNodeKey + " kind=" + siblingKind);
    }
    final long pathNodeKey = pathSummaryWriter.getPathNodeKey(name, NodeKind.ELEMENT);
    moveTo(restoreNodeKey);
    return pathNodeKey;
  }

  /**
   * JAPI-304: refuses an element below the document node when the document has a root element. Asked
   * before the change is accounted for, and only for a place below the document node: an element
   * below another node costs one comparison. The cursor stays where it is.
   */
  private void refuseSecondRootElement() {
    if (namedByEditScript != null) {
      return;
    }
    final long nodeKey = getNodeKey();
    moveToDocumentRoot();
    final boolean rootElement = moveToElement(moveToFirstChild());
    moveTo(nodeKey);
    if (rootElement) {
      throw new SecondRootElementException("The document already has a root element, a second one cannot be inserted!");
    }
  }

  /**
   * Moves to the first element among the current node and the siblings behind it.
   *
   * @param node whether there is a current node to start with
   */
  private boolean moveToElement(final boolean node) {
    boolean found = node;
    while (found && getKind() != NodeKind.ELEMENT) {
      found = moveToRightSibling();
    }
    return found;
  }

  @Override
  public XmlNodeTrx applyEditScript(final Runnable script) {
    requireNonNull(script);
    if (lock != null) {
      lock.lock();
    }
    try {
      beginAtomicOperation();
      final LongOpenHashSet named = new LongOpenHashSet();
      namedByEditScript = named;
      try {
        script.run();
        for (final LongIterator keys = named.iterator(); keys.hasNext();) {
          validateNamesOfElement(keys.nextLong());
        }
        moveToDocumentRoot();
        if (moveToElement(moveToFirstChild()) && moveToElement(moveToRightSibling())) {
          throw new SecondRootElementException("The edit script left a second root element!");
        }
      } catch (final RuntimeException | Error failure) {
        markRollbackOnly(failure);
        throw failure;
      } finally {
        namedByEditScript = null;
        endAtomicOperation();
      }
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertElementAsFirstChild(final QNm name) {
    checkNodeName(name);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (kind != NodeKind.ELEMENT && kind != NodeKind.XML_DOCUMENT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an ElementNode!");
      }
      if (kind == NodeKind.XML_DOCUMENT) {
        refuseSecondRootElement();
      }

      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();
      final long parentKey = currentNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = currentNode.getFirstChildKey();

      final long pathNodeKey = buildPathSummary
          ? pathSummaryWriter.getPathNodeKey(name, NodeKind.ELEMENT)
          : 0;
      final SirixDeweyID id = deweyIDManager.newFirstChildID();
      final ElementNode node = nodeFactory.createElementNode(parentKey, leftSibKey, rightSibKey, name, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertElementAsLeftSibling(final QNm name) {
    checkNodeName(name);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.XML_DOCUMENT || currentKind == NodeKind.ATTRIBUTE
          || currentKind == NodeKind.NAMESPACE) {
        throw new SirixUsageException(
            "Insert is not allowed if current node is not an StructuralNode (either Text or Element)!");
      }
      final long parentKey = getParentKey();
      if (parentKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        refuseSecondRootElement();
      }
      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();

      final long key = currentNode.getNodeKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long rightSibKey = currentNode.getNodeKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();
      final long pathNodeKey = getPathNodeKeyForElementSibling(key, currentKind, siblingPathNodeKey, name);

      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();
      final ElementNode node = nodeFactory.createElementNode(parentKey, leftSibKey, rightSibKey, name, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertElementAsRightSibling(final QNm name) {
    checkNodeName(name);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.XML_DOCUMENT || currentKind == NodeKind.ATTRIBUTE
          || currentKind == NodeKind.NAMESPACE) {
        throw new SirixUsageException(
            "Insert is not allowed if current node is not an StructuralNode (either Text or Element)!");
      }
      final long parentKey = getParentKey();
      if (parentKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        refuseSecondRootElement();
      }
      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();

      final long key = currentNode.getNodeKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();
      final long pathNodeKey = getPathNodeKeyForElementSibling(key, currentKind, siblingPathNodeKey, name);

      final SirixDeweyID id = deweyIDManager.newRightSiblingID();
      final ElementNode node = nodeFactory.createElementNode(parentKey, leftSibKey, rightSibKey, name, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertSubtreeAsFirstChild(final XMLEventReader reader) {
    return insertSubtree(reader, InsertPosition.AS_FIRST_CHILD, Commit.Implicit);
  }

  @Override
  public XmlNodeTrx insertSubtreeAsRightSibling(final XMLEventReader reader) {
    return insertSubtree(reader, InsertPosition.AS_RIGHT_SIBLING, Commit.Implicit);
  }

  @Override
  public XmlNodeTrx insertSubtreeAsLeftSibling(final XMLEventReader reader) {
    return insertSubtree(reader, InsertPosition.AS_LEFT_SIBLING, Commit.Implicit);
  }

  @Override
  public XmlNodeTrx insertSubtreeAsFirstChild(final XMLEventReader reader, final Commit commit) {
    return insertSubtree(reader, InsertPosition.AS_FIRST_CHILD, commit);
  }

  @Override
  public XmlNodeTrx insertSubtreeAsRightSibling(final XMLEventReader reader, final Commit commit) {
    return insertSubtree(reader, InsertPosition.AS_RIGHT_SIBLING, commit);
  }

  @Override
  public XmlNodeTrx insertSubtreeAsLeftSibling(final XMLEventReader reader, final Commit commit) {
    return insertSubtree(reader, InsertPosition.AS_LEFT_SIBLING, commit);
  }

  @Override
  public long beginContentInsertion(final InsertPosition position) {
    requireNonNull(position);
    if (lock != null) {
      lock.lock();
    }
    try {
      final long boundary = switch (position) {
        case AS_FIRST_CHILD -> getFirstChildKey();
        case AS_LEFT_SIBLING -> getNodeKey();
        case AS_RIGHT_SIBLING -> getRightSiblingKey();
        default -> throw new IllegalArgumentException("Unsupported XML insertion position");
      };
      final long cursor = getNodeKey();
      final boolean text = moveTo(boundary) && getKind() == NodeKind.TEXT;
      moveTo(cursor);
      if (!text) {
        return Long.MIN_VALUE;
      }
      beginAtomicOperation();
      final long previous = separateTextKey;
      separateTextKey = boundary;
      return previous;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public void endContentInsertion(final long previousBoundary, final long mutationSequence, final boolean success) {
    if (previousBoundary == Long.MIN_VALUE) {
      if (!success) {
        forbidCommitOfContent(mutationSequence);
      }
      return;
    }
    try {
      if (success) {
        final long cursor = getNodeKey();
        if (separateTextKey != previousBoundary) {
          joinWithLeftText(separateTextKey);
        }
        moveTo(cursor);
      } else {
        forbidCommitOfContent(mutationSequence);
      }
    } catch (final RuntimeException | Error failure) {
      markRollbackOnly(failure);
      throw failure;
    } finally {
      separateTextKey = previousBoundary;
      endAtomicOperation();
    }
  }

  private void forbidCommitOfContent(final long mutationSequence) {
    FailedLoad.forbidCommit(this, mutationSequence, new IllegalStateException("XML content insertion failed"));
  }

  private XmlNodeTrx insertSubtree(final XMLEventReader reader, final InsertPosition insertionPosition,
      final Commit commit) {
    requireNonNull(reader);
    assert insertionPosition != null;

    if (lock != null) {
      lock.lock();
    }

    boolean mutationStarted = false;
    try {
      checkMutationAccess();
      requireNodeAtCursor();
      // What the content holds is not known yet: JAPI-304 is checked where its element is inserted.
      validateStructuralInsertPosition(getKind(), insertionPosition);
      accountMutation();
      // Maintained per insert where a revision can be published before the pass below would run,
      // as the JSON import does and for the same reason (see maintainsPerInsert()).
      final boolean perInsert = maintainsPerInsert();
      // With no intermediate commits ROLLING folds hashes and counts as the shredder runs.
      // Counts alone use the postorder pass below.
      final boolean countImported = countMaintenance.isEnabled() && !perInsert;
      final long frontier = getMaxNodeKey();
      mutationStarted = true;
      nodeHashing.setBulkInsert(true);
      if (perInsert) {
        nodeHashing.setAutoCommit(true);
      }
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();
      final boolean countFromLeft = insertionPosition == InsertPosition.AS_LEFT_SIBLING;
      final long leftKey = currentNode.getLeftSiblingKey();
      final boolean hasLeft = leftKey != Fixed.NULL_NODE_KEY.getStandardProperty();
      final long nodeKey = countFromLeft
          ? (hasLeft
              ? leftKey
              : currentNode.getParentKey())
          : currentNode.getNodeKey();
      final InsertPosition countPosition = countFromLeft
          ? (hasLeft
              ? InsertPosition.AS_RIGHT_SIBLING
              : InsertPosition.AS_FIRST_CHILD)
          : insertionPosition;
      final XmlShredder shredder = new XmlShredder.Builder(this, reader, insertionPosition).build();
      final long importedRoot;
      // The path nodes the import creates report their count deltas together (TXN-901).
      beginCountedOperation();
      try {
        shredder.call();
        // The shredder ends on the first node of the content.
        importedRoot = getNodeKey();
        xmlHashing().finishImport();
        if (countImported) {
          moveTo(nodeKey);
          storeImportedCounts(countPosition, frontier);
        }
      } finally {
        endCountedOperation();
      }
      moveTo(importedRoot);

      nodeHashing.setBulkInsert(false);

      if (commit == XmlNodeTrx.Commit.Implicit) {
        commit();
      }
      return this;
    } catch (final RuntimeException | Error failure) {
      if (mutationStarted) {
        markRollbackOnly(failure);
      }
      throw failure;
    } finally {
      if (mutationStarted) {
        nodeHashing.setBulkInsert(false);
      }
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Counts without hashes: counts every top-level record the import added next to the cursor's anchor
   * (keys above {@code frontier}) and reports the sum to their parent's chain once.
   */
  private void storeImportedCounts(final InsertPosition insertionPosition, final long frontier) {
    boolean found = switch (insertionPosition) {
      case AS_FIRST_CHILD -> moveToFirstChild();
      case AS_RIGHT_SIBLING -> moveToRightSibling();
      default -> false;
    };
    long parentKey = Fixed.NULL_NODE_KEY.getStandardProperty();
    long counted = 0;
    while (found && getNodeKey() > frontier) {
      parentKey = getParentKey();
      counted += storeImportedSubtreeCounts();
      found = moveToRightSibling();
    }
    countMaintenance.add(storageEngineWriter, parentKey, counted);
  }

  @Override
  public XmlNodeTrx insertPIAsLeftSibling(final String target, final String content) {
    return pi(target, content, InsertPosition.AS_LEFT_SIBLING);
  }

  @Override
  public XmlNodeTrx insertPIAsRightSibling(final String target, final String content) {
    return pi(target, content, InsertPosition.AS_RIGHT_SIBLING);
  }

  @Override
  public XmlNodeTrx insertPIAsFirstChild(final String target, final String content) {
    return pi(target, content, InsertPosition.AS_FIRST_CHILD);
  }

  private record PositionKeys(long parentKey, long leftSibKey, long rightSibKey, SirixDeweyID id) {
  }

  private static void validateStructuralInsertPosition(final NodeKind anchorKind, final InsertPosition insert) {
    if (insert == InsertPosition.AS_FIRST_CHILD) {
      if (anchorKind != NodeKind.ELEMENT && anchorKind != NodeKind.XML_DOCUMENT) {
        throw new SirixUsageException("Inserting a child requires an element or document node!");
      }
    } else if (anchorKind == NodeKind.XML_DOCUMENT || anchorKind == NodeKind.ATTRIBUTE
        || anchorKind == NodeKind.NAMESPACE) {
      throw new SirixUsageException("Inserting a sibling requires a structural node with a parent!");
    }
  }

  private PositionKeys calculatePositionKeys(final StructNode currentNode, final InsertPosition insert) {
    return switch (insert) {
      case AS_FIRST_CHILD -> new PositionKeys(currentNode.getNodeKey(), Fixed.NULL_NODE_KEY.getStandardProperty(),
          currentNode.getFirstChildKey(), deweyIDManager.newFirstChildID());
      case AS_RIGHT_SIBLING -> new PositionKeys(currentNode.getParentKey(), currentNode.getNodeKey(),
          currentNode.getRightSiblingKey(), deweyIDManager.newRightSiblingID());
      case AS_LEFT_SIBLING -> new PositionKeys(currentNode.getParentKey(), currentNode.getLeftSiblingKey(),
          currentNode.getNodeKey(), deweyIDManager.newLeftSiblingID());
      default -> throw new IllegalStateException("Insert location not known!");
    };
  }

  /**
   * Processing instruction.
   *
   * @param target target PI
   * @param content content of PI
   * @param insert insertion location
   * @throws SirixException if any unexpected error occurs
   */
  private XmlNodeTrx pi(final String target, final String content, final InsertPosition insert) {
    final byte[] targetBytes = getBytes(target);
    if (!XMLToken.isNCName(requireNonNull(targetBytes))) {
      throw new IllegalArgumentException("The target is not valid!");
    }
    checkInstruction(content);
    checkXmlCharacters(content);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      validateStructuralInsertPosition(currentKind, insert);

      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();
      final PositionKeys pk = calculatePositionKeys(currentNode, insert);

      final byte[] processingContent = getBytes(content);
      final QNm targetName = new QNm(target);
      final long pathNodeKey = buildPathSummary
          ? pathSummaryWriter.getPathNodeKey(parentPathNodeKey(pk.parentKey()), targetName,
              NodeKind.PROCESSING_INSTRUCTION)
          : 0;
      final PINode node = nodeFactory.createPINode(pk.parentKey(), pk.leftSibKey(), pk.rightSibKey(), targetName,
          processingContent, useTextCompression, pathNodeKey, pk.id());
      final long nodeKey = node.getNodeKey();

      // Adapt local nodes and hashes.
      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertCommentAsLeftSibling(final String value) {
    return comment(value, InsertPosition.AS_LEFT_SIBLING);
  }

  @Override
  public XmlNodeTrx insertCommentAsRightSibling(final String value) {
    return comment(value, InsertPosition.AS_RIGHT_SIBLING);
  }

  @Override
  public XmlNodeTrx insertCommentAsFirstChild(final String value) {
    return comment(value, InsertPosition.AS_FIRST_CHILD);
  }

  /**
   * Comment node.
   *
   * @param value value of comment
   * @param insert insertion location
   * @throws SirixException if any unexpected error occurs
   */
  private XmlNodeTrx comment(final String value, final InsertPosition insert) {
    // Produces a NPE if value is null (what we want).
    if (value.contains("--")) {
      throw new SirixUsageException("Character sequence \"--\" is not allowed in comment content!");
    }
    if (value.endsWith("-")) {
      throw new SirixUsageException("Comment content must not end with \"-\"!");
    }
    checkXmlCharacters(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      validateStructuralInsertPosition(currentKind, insert);

      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();
      final PositionKeys pk = calculatePositionKeys(currentNode, insert);

      final byte[] commentValue = getBytes(value);
      final long pathNodeKey = indexController.hasCASIndex()
          ? parentPathNodeKey(pk.parentKey())
          : 0;
      final CommentNode node = nodeFactory.createCommentNode(pk.parentKey(), pk.leftSibKey(), pk.rightSibKey(),
          commentValue, useTextCompression, pk.id());
      final long nodeKey = node.getNodeKey();

      // Adapt local nodes and hashes.
      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertTextAsFirstChild(final String value) {
    requireNonNull(value);
    checkXmlCharacters(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      if (value.isEmpty() || currentKind != NodeKind.ELEMENT) {
        throw new SirixUsageException("Inserting text as first child requires an element and nonempty text!");
      }

      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();

      final long pathNodeKey = ((NameNode) currentNode).getPathNodeKey();
      final long parentKey = currentNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = currentNode.getFirstChildKey();

      // Update value in case of adjacent text nodes.
      if (!UpdateList.isTextNormalizationDeferred() && rightSibKey != separateTextKey && hasNode(rightSibKey)) {
        moveTo(rightSibKey);
        if (getKind() == NodeKind.TEXT) {
          final String mergedText = value + getValue();
          setValue(mergedText);
          return this;
        }
        moveTo(parentKey);
      }

      final byte[] textValue = getBytes(value);
      final SirixDeweyID id = deweyIDManager.newFirstChildID();
      final TextNode node =
          nodeFactory.createTextNode(parentKey, leftSibKey, rightSibKey, textValue, useTextCompression, id);
      final long nodeKey = node.getNodeKey();

      // Adapt local nodes and hashes.
      adaptForInsert(node);
      moveToJustInsertedNode(nodeKey);

      // Index text value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      recordXmlValueStat(pathNodeKey, textValue, nodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertTextAsLeftSibling(final String value) {
    requireNonNull(value);
    checkXmlCharacters(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.XML_DOCUMENT || currentKind == NodeKind.ATTRIBUTE || currentKind == NodeKind.NAMESPACE
          || value.isEmpty()) {
        throw new SirixUsageException("Insert is not allowed if current node is not an Element- or Text-node!");
      }

      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();

      final NodeKind currentNodeKind = currentNode.getKind();
      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long rightSibKey = currentNode.getNodeKey();

      // Preserve pending targets until Brackit's final normalization. Ordinary writes merge only
      // with TEXT anchors or neighbors; reading a non-TEXT anchor's value would corrupt the insert.
      if (!UpdateList.isTextNormalizationDeferred()) {
        final StringBuilder builder = new StringBuilder(value.length() + 16);
        builder.append(value);
        if (currentNodeKind == NodeKind.TEXT && rightSibKey != separateTextKey) {
          builder.append(getValue());
        }

        if (!value.contentEquals(builder)) {
          setValue(builder.toString());
          return this;
        }
        if (hasNode(leftSibKey)) {
          moveTo(leftSibKey);
          if (getKind() == NodeKind.TEXT) {
            final StringBuilder valueBuilder = new StringBuilder(builder.length() + 16);
            valueBuilder.append(getValue()).append(builder);
            if (!value.contentEquals(valueBuilder)) {
              setValue(valueBuilder.toString());
              return this;
            }
          }
        }
      }

      moveTo(rightSibKey);
      final byte[] textValue = getBytes(value);
      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();
      final TextNode node =
          nodeFactory.createTextNode(parentKey, leftSibKey, rightSibKey, textValue, useTextCompression, id);
      final long nodeKey = node.getNodeKey();

      // Adapt local nodes and hashes.
      adaptForInsert(node);

      // Get the path node key.
      moveToJustInsertedNode(nodeKey);
      moveToParent();
      final long pathNodeKey = isElement()
          ? getNameNode().getPathNodeKey()
          : -1;
      moveTo(nodeKey);

      // Index text value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      recordXmlValueStat(pathNodeKey, textValue, nodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertTextAsRightSibling(final String value) {
    requireNonNull(value);
    checkXmlCharacters(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.XML_DOCUMENT || currentKind == NodeKind.ATTRIBUTE || currentKind == NodeKind.NAMESPACE
          || value.isEmpty()) {
        throw new SirixUsageException(
            "Insert is not allowed if current node is not an Element- or Text-node or value is empty!");
      }

      accountMutation();
      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNode();

      final NodeKind currentNodeKind = currentNode.getKind();
      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();

      // Update value in case of adjacent text nodes.
      if (!UpdateList.isTextNormalizationDeferred()) {
        final StringBuilder currentValueBuilder = new StringBuilder(value.length() + 16);
        if (currentNodeKind == NodeKind.TEXT) {
          currentValueBuilder.append(getValue());
        }
        currentValueBuilder.append(value);
        String currentValue = currentValueBuilder.toString();
        if (!value.equals(currentValue)) {
          setValue(currentValue);
          return this;
        }
        if (rightSibKey != separateTextKey && hasNode(rightSibKey)) {
          moveTo(rightSibKey);
          if (getKind() == NodeKind.TEXT) {
            final StringBuilder valueBuilder = new StringBuilder(currentValue.length() + 16);
            valueBuilder.append(currentValue).append(getValue());
            currentValue = valueBuilder.toString();
            if (!value.equals(currentValue)) {
              setValue(currentValue);
              return this;
            }
          }
        }
      }

      moveTo(leftSibKey);
      final byte[] textValue = getBytes(value);
      final SirixDeweyID id = deweyIDManager.newRightSiblingID();
      final TextNode node =
          nodeFactory.createTextNode(parentKey, leftSibKey, rightSibKey, textValue, useTextCompression, id);
      final long nodeKey = node.getNodeKey();

      // Adapt local nodes and hashes.
      adaptForInsert(node);

      // Get the path node key.
      moveToJustInsertedNode(nodeKey);
      moveToParent();
      final long pathNodeKey = isElement()
          ? getNameNode().getPathNodeKey()
          : -1;
      moveTo(nodeKey);

      // Index text value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      recordXmlValueStat(pathNodeKey, textValue, nodeKey);

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Get a byte-array from a value.
   *
   * @param value the value
   * @return byte-array representation of {@code pValue}
   */
  private static byte[] getBytes(final String value) {
    return value.getBytes(Constants.DEFAULT_ENCODING);
  }

  /**
   * Checks that the given value consists only of characters allowed by the XML 1.0 {@code Char}
   * production. Such characters are unrepresentable in XML 1.0 — even as character references — so
   * accepting them would produce not-well-formed serialized output.
   *
   * @param value the value to check
   * @throws SirixUsageException if the value contains an XML-illegal character
   */
  private static void checkXmlCharacters(final String value) {
    final int offendingCodePoint = XMLToken.firstInvalidXmlChar(value);
    if (offendingCodePoint != -1) {
      throw new SirixUsageException("Value contains a character which is not allowed in XML 1.0: #x"
          + Integer.toHexString(offendingCodePoint).toUpperCase() + "!");
    }
  }

  /** XML has no escape for the end of a processing instruction inside its content. */
  private static void checkInstruction(final String content) {
    if (content.contains("?>")) {
      throw new SirixUsageException("The content of a processing instruction must not contain \"?>\"!");
    }
  }

  /**
   * As {@link #checkName(QNm)}, for a node that is named by its local name; only a namespace has
   * none.
   */
  private static void checkNodeName(final QNm name) {
    checkName(name);
    if (name.getLocalName().isEmpty()) {
      throw new IllegalArgumentException("The local name must not be empty!");
    }
  }

  /**
   * A namespace URI is stored and printed like a value, so the rule for the characters of a value
   * holds for it.
   */
  private static void checkName(final QNm name) {
    if (!XMLToken.isValidQName(requireNonNull(name))) {
      throw new IllegalArgumentException("The QName is not valid!");
    }
    if (!name.getNamespaceURI().isEmpty()) {
      checkXmlCharacters(name.getNamespaceURI());
    }
  }

  @Override
  public XmlNodeTrx insertAttribute(final QNm name, final String value) {
    return insertAttribute(name, value, Movement.NONE);
  }

  @Override
  public XmlNodeTrx insertAttribute(final QNm name, final String value, final Movement move) {
    requireNonNull(value);
    checkXmlCharacters(value);
    checkNodeName(name);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      if (getKind() != NodeKind.ELEMENT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an ElementNode!");
      }

      accountMutation();
      if (namedByEditScript != null && !prefixOf(name).isEmpty()) {
        namedByEditScript.add(getNodeKey());
      }

      /*
       * Update value in case of the same attribute name is found but the attribute to insert has a
       * different value (otherwise an exception is thrown because of a duplicate attribute which would
       * otherwise be inserted!).
       */
      final ElementNode element = (ElementNode) nodeReadOnlyTrx.getStructuralNode();
      final long elementKey = element.getNodeKey();
      long attKey = -1;
      for (int i = 0; i < element.getAttributeCount(); i++) {
        final long attributeKey = element.getAttributeKey(i);
        if (moveTo(attributeKey) && getName().equals(name)) {
          attKey = attributeKey;
          break;
        }
      }
      moveTo(elementKey);
      if (attKey != -1) {
        moveTo(attKey);
        final QNm qName = getName();
        if (name.equals(qName)) {
          if (getValue().equals(value)) {
            return this;
            // throw new SirixUsageException("Duplicate attribute!");
          } else {
            // Updating the existing same-named attribute IS the insert here — without this
            // return, control fell through to createAttributeNode + insertAttribute below,
            // leaving the element with TWO attributes of the same QName (invalid XML on
            // serialization, double index entries).
            setValue(value);
            return this;
          }
        }
        moveToParent();
      }

      // Get the path node key.
      final long pathNodeKey = resourceSession.getResourceConfig().withPathSummary
          ? pathSummaryWriter.getPathNodeKey(name, NodeKind.ATTRIBUTE)
          : 0;
      final byte[] attValue = getBytes(value);

      final SirixDeweyID id = deweyIDManager.newAttributeID();
      final AttributeNode node = nodeFactory.createAttributeNode(elementKey, name, attValue, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      final Node parentNode = storageEngineWriter.prepareRecordForModification(elementKey, IndexType.DOCUMENT, -1);
      ((ElementNode) parentNode).insertAttribute(nodeKey);
      persistUpdatedRecord(parentNode);

      moveToJustInsertedNode(nodeKey);
      xmlHashing().insertedNonStructural(nodeKey);

      // Index text value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      recordXmlValueStat(pathNodeKey, attValue, nodeKey);

      if (move == Movement.TOPARENT) {
        moveToParent();
      }
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx insertNamespace(final QNm name) {
    return insertNamespace(name, Movement.NONE);
  }

  @Override
  public XmlNodeTrx insertNamespace(final QNm name, final Movement move) {
    checkName(name);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      if (getKind() != NodeKind.ELEMENT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an ElementNode!");
      }

      final ElementNode element = (ElementNode) nodeReadOnlyTrx.getStructuralNode();
      final long elementKey = element.getNodeKey();
      for (int i = 0, namespCount = element.getNamespaceCount(); i < namespCount; i++) {
        moveTo(element.getNamespaceKey(i));
        final QNm qName = getName();
        if (name.getPrefix().equals(qName.getPrefix())) {
          moveTo(elementKey);
          throw new SirixUsageException("Duplicate namespace!");
        }
      }
      moveTo(elementKey);
      accountMutation();
      if (namedByEditScript != null) {
        namedByEditScript.add(elementKey);
      }

      final long pathNodeKey = buildPathSummary
          ? pathSummaryWriter.getPathNodeKey(name, NodeKind.NAMESPACE)
          : 0;

      final SirixDeweyID id = deweyIDManager.newNamespaceID();
      final NamespaceNode node = nodeFactory.createNamespaceNode(elementKey, name, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      final Node parentNode = storageEngineWriter.prepareRecordForModification(elementKey, IndexType.DOCUMENT, -1);
      ((ElementNode) parentNode).insertNamespace(nodeKey);
      persistUpdatedRecord(parentNode);

      moveToJustInsertedNode(nodeKey);
      xmlHashing().insertedNonStructural(nodeKey);
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(), pathNodeKey);
      if (move == Movement.TOPARENT) {
        moveToParent();
      }
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Check ancestors of current node.
   *
   * @throws IllegalStateException if one of the ancestors is the node/subtree rooted at the node to
   *         move
   */
  private void checkAncestors(final Node node) {
    assert node != null;
    final long startNodeKey = getNodeKey();
    final long movedNodeKey = node.getNodeKey();
    try {
      while (hasParent()) {
        moveToParent();
        if (getNodeKey() == movedNodeKey) {
          throw new IllegalStateException("Moving one of the ancestor nodes is not permitted!");
        }
      }
    } finally {
      moveTo(startNodeKey);
    }
  }

  @Override
  public XmlNodeTrx remove() {
    if (lock != null) {
      lock.lock();
    }

    boolean countedOperationStarted = false;
    try {
      checkMutationAccess();
      // Inside the lock, like every other mutator: running the count/auto-commit check unlocked
      // raced against the delay-scheduled commit thread (#1062).
      final NodeKind kind = getKind();
      if (kind == NodeKind.XML_DOCUMENT) {
        throw new SirixUsageException("Document root can not be removed.");
      }
      accountMutation();
      // One count bracket for the whole removal: the removed subtree, a text record merged away and
      // every path node the removal drops are applied once per ancestor (TXN-901, TXN-902). It opens
      // after the last refusal; a failure from here on leaves the removal half done and marks the
      // transaction rollback-only, so the rollback it then requires discards the bracket and
      // everything the half-removal collected.
      beginCountedOperation();
      countedOperationStarted = true;
      if (kind == NodeKind.ATTRIBUTE) {
        final AttributeNode node =
            storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);

        final long namePart = xmlHashing().namePartOfRemoved(node);
        removeName();
        final ElementNode parent =
            storageEngineWriter.prepareRecordForModification(node.getParentKey(), IndexType.DOCUMENT, -1);
        parent.removeAttribute(node.getNodeKey());
        persistUpdatedRecord(parent);
        nodeHashing.adaptHashesWithRemove(namePart);
        storageEngineWriter.removeRecord(node.getNodeKey(), IndexType.DOCUMENT, -1);
        endCountedOperation();
        moveToParent();
      } else if (kind == NodeKind.NAMESPACE) {
        final NamespaceNode node =
            storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);

        final long namePart = xmlHashing().namePartOfRemoved(node);
        removeName();
        final ElementNode parent =
            storageEngineWriter.prepareRecordForModification(node.getParentKey(), IndexType.DOCUMENT, -1);
        parent.removeNamespace(node.getNodeKey());
        persistUpdatedRecord(parent);
        nodeHashing.adaptHashesWithRemove(namePart);
        storageEngineWriter.removeRecord(node.getNodeKey(), IndexType.DOCUMENT, -1);
        endCountedOperation();
        moveToParent();
      } else {
        StructNode node = nodeReadOnlyTrx.getStructuralNode();
        // JAPI-317: read before the removal. A change of this node leaves the cursor on the record the
        // writer reuses, and the removal binds that object to other nodes.
        final long rightSiblingKey = node.getRightSiblingKey();
        final long leftSiblingKey = node.getLeftSiblingKey();
        final long parentKey = node.getParentKey();
        final long namePart = xmlHashing().namePartOfRemoved(node);

        // for (final var descendantAxis = new DescendantAxis(getPathSummary()); descendantAxis.hasNext(); )
        // {
        // descendantAxis.nextLong();
        // System.out.println("path: " + getPathSummary().getPath());
        // System.out.println("nodeKey: " + getPathSummary().getNodeKey());
        // System.out.println("references: " + getPathSummary().getReferences());
        // }

        // Remove subtree.
        for (final Axis axis = new PostOrderAxis(this); axis.hasNext();) {
          final long currentNodeKey = axis.nextLong();
          flushChangedPagesInOperationIfDue();

          // De-index attributes before removing their owner's path-summary subtree, so filtered
          // PATH/CAS listeners can still resolve the attribute paths.
          removeNonStructural();

          // Remove name.
          removeName();

          // Remove text value.
          removeValue();

          // Then remove node.
          storageEngineWriter.removeRecord(currentNodeKey, IndexType.DOCUMENT, -1);
        }
        // The page of the root may have been written out in between; the cursor is on the root again.
        node = nodeReadOnlyTrx.getStructuralNode();

        // getPathSummary().moveToDocumentRoot();
        //
        // System.out.println("=====================");
        //
        // for (final var descendantAxis = new DescendantAxis(getPathSummary()); descendantAxis.hasNext(); )
        // {
        // descendantAxis.nextLong();
        // System.out.println("path: " + getPathSummary().getPath());
        // System.out.println("nodeKey: " + getPathSummary().getNodeKey());
        // System.out.println("references: " + getPathSummary().getReferences());
        // }

        // The starting element needs the same cleanup order as its descendants.
        removeNonStructural();
        removeName();
        removeValue();

        // getPathSummary().moveToDocumentRoot();
        //
        // System.out.println("=====================");
        //
        // for (final var descendantAxis = new DescendantAxis(getPathSummary()); descendantAxis.hasNext(); )
        // {
        // descendantAxis.nextLong();
        // System.out.println("path: " + getPathSummary().getPath());
        // System.out.println("nodeKey: " + getPathSummary().getNodeKey());
        // System.out.println("references: " + getPathSummary().getReferences());
        // }

        // Adapt hashes and neighbour nodes as well as the name from the
        // NamePage mapping if it's not a text node.
        final ImmutableXmlNode xmlNode = (ImmutableXmlNode) node;
        nodeReadOnlyTrx.setCurrentNode(xmlNode);
        adaptForRemove(node, namePart);
        // When this removal is the outermost counted operation the counts are stored here, before
        // the cursor is placed: a count that changes its width moves its record, and the removal
        // can leave the cursor on the parent, so the cursor must bind to the record where it is
        // after the store. Inside a compound operation (replaceNode, or any
        // beginCompoundOperation/endCompoundOperation bracket) the counts are stored when the outer
        // bracket closes, after this cursor placement; there the cursor ends on a sibling of the
        // removed node or on the new node, never on a record the outer close stores.
        endCountedOperation();

        // A right sibling can be gone: a text that was merged into the left one.
        if (rightSiblingKey == Fixed.NULL_NODE_KEY.getStandardProperty() || !moveTo(rightSiblingKey)) {
          moveTo(leftSiblingKey == Fixed.NULL_NODE_KEY.getStandardProperty()
              ? parentKey
              : leftSiblingKey);
        }
      }

      return this;
    } catch (final RuntimeException | Error failure) {
      if (countedOperationStarted) {
        markRollbackOnly(failure);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Record a value observation in PathSummary statistics for the path identified by
   * {@code pathNodeKey}. No-op when stats are disabled or {@code pathNodeKey <= 0}.
   */
  private void recordXmlValueStat(final long pathNodeKey, final byte[] bytesValue) {
    recordXmlValueStat(pathNodeKey, bytesValue, -1L);
  }

  /** Variant threading the value node's key so the PathNode's presence bitmap can be updated. */
  private void recordXmlValueStat(final long pathNodeKey, final byte[] bytesValue, final long valueNodeKey) {
    if (pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled() && pathNodeKey > 0
        && bytesValue != null) {
      pathSummaryWriter.recordValue(pathNodeKey, bytesValue, valueNodeKey);
    }
  }

  /**
   * Decrement a value observation in PathSummary statistics. No-op when stats are disabled or the key
   * is not positive. The bound itself rebounds lazily — see {@code PathNode#isStatsMinDirty()}.
   */
  private void removeXmlValueStat(final long pathNodeKey, final byte[] bytesValue) {
    if (pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled() && pathNodeKey > 0
        && bytesValue != null) {
      pathSummaryWriter.removeValue(pathNodeKey, bytesValue);
    }
  }

  /**
   * Remove value postings without resolving names: named-node deletion has already been delivered by
   * {@link #removeName()} before dictionary release.
   */
  private void removeValue() throws SirixIOException {
    final NodeKind kind = getKind();
    final boolean statistics = hasPathStatistics() && isInPathStatistics(kind);
    if (!statistics && !indexController.hasAnyPrimitiveIndex()) {
      return;
    }
    final ValueNode valueNode;
    if (kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION) {
      valueNode = (ValueNode) nodeReadOnlyTrx.getStructuralNode();
    } else if (kind == NodeKind.ATTRIBUTE) {
      valueNode = storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
    } else {
      return;
    }

    final long nodeKey = getNodeKey();
    final long pathNodeKey = valuePathNodeKey();
    if (indexController.hasAnyPrimitiveIndex()) {
      final Str value = indexController.hasCASIndex()
          ? new Str(valueNode.getValue())
          : null;
      indexController.notifyChange(IndexController.ChangeType.DELETE, nodeKey, kind, pathNodeKey, null, value);
    }
    if (statistics) {
      removeXmlValueStat(pathNodeKey, valueNode.getRawValue());
    }
  }

  private boolean hasPathStatistics() {
    return pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
  }

  /**
   * The statistics of a path are about its texts and attributes, and only these are counted
   * (JAPI-321).
   */
  private static boolean isInPathStatistics(final NodeKind kind) {
    return kind == NodeKind.TEXT || kind == NodeKind.ATTRIBUTE;
  }

  /**
   * Takes the values of a node and of everything below it out of the statistics of the path classes
   * they are in now, or adds them there. A move and a rename do the first before and the second after
   * the nodes change their path class. The cursor stays where it is.
   */
  private void transferValueStatistics(final long rootKey, final boolean add) {
    if (!hasPathStatistics()) {
      return;
    }
    final long cursorKey = getNodeKey();
    moveTo(rootKey);
    if (getKind() == NodeKind.ATTRIBUTE) {
      transferValueStatistic(add);
    } else {
      final Axis nodes = new DescendantAxis(this, IncludeSelf.YES);
      while (nodes.hasNext()) {
        final long nodeKey = nodes.nextLong();
        transferValueStatistic(add);
        for (int i = 0, attributes = getAttributeCount(); i < attributes; i++) {
          moveToAttribute(i);
          transferValueStatistic(add);
          moveTo(nodeKey);
        }
      }
    }
    moveTo(cursorKey);
  }

  private void transferValueStatistic(final boolean add) {
    if (!isInPathStatistics(getKind())) {
      return;
    }
    final byte[] value = getRawValue();
    if (add) {
      recordXmlValueStat(valuePathNodeKey(), value, getNodeKey());
    } else {
      removeXmlValueStat(valuePathNodeKey(), value);
    }
  }

  /**
   * Remove non-structural nodes of an {@link ElementNode}, that is namespaces and attributes.
   *
   * @throws SirixException if anything goes wrong
   */
  private void removeNonStructural() {
    if (nodeReadOnlyTrx.getKind() == NodeKind.ELEMENT) {
      for (int i = 0, attCount = nodeReadOnlyTrx.getAttributeCount(); i < attCount; i++) {
        moveToAttribute(i);
        final long attributeNodeKey = getNodeKey();
        removeName();
        removeValue();
        storageEngineWriter.removeRecord(attributeNodeKey, IndexType.DOCUMENT, -1);
        moveToParent();
      }
      final int nspCount = nodeReadOnlyTrx.getNamespaceCount();
      for (int i = 0; i < nspCount; i++) {
        moveToNamespace(i);
        final long namespaceNodeKey = getNodeKey();
        removeName();
        storageEngineWriter.removeRecord(namespaceNodeKey, IndexType.DOCUMENT, -1);
        moveToParent();
      }
    }
  }

  /**
   * Remove a name from the {@link NamePage} reference and the path summary if needed.
   *
   * @throws SirixException if Sirix fails
   */
  private void removeName() {
    final NodeKind kind = getKind();
    final ImmutableNameNode node;
    if (kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION) {
      node = (NameNode) nodeReadOnlyTrx.getStructuralNode();
    } else if (kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE) {
      node = (ImmutableNameNode) nodeReadOnlyTrx.getCurrentNode();
    } else {
      return;
    }

    notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, node, node.getPathNodeKey());
    final NodeKind nodeKind = node.getKind();
    final int prefixKey = node.getPrefixKey();
    final int localNameKey = node.getLocalNameKey();
    final int uriKey = node.getURIKey();

    assert nodeKind != NodeKind.XML_DOCUMENT;
    if (buildPathSummary) {
      pathSummaryWriter.remove(node);
    }
    releaseNames(prefixKey, localNameKey, uriKey, nodeKind);
  }

  /**
   * Give up one record's occurrences of its names. The path summary resolves names through the
   * dictionary, and a name that is gone leaves its key to the next colliding name, so the summary has
   * to be adapted before this is called (TXN-911 clause 6).
   *
   * @param prefixKey the key of the prefix the record held
   * @param localNameKey the key of the local name the record held
   * @param uriKey the key of the namespace URI the record held
   * @param nodeKind the kind of the record, which selects the dictionary of prefix and local name
   */
  private void releaseNames(final int prefixKey, final int localNameKey, final int uriKey, final NodeKind nodeKind) {
    final NamePage page = storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage());
    page.removeName(prefixKey, nodeKind, storageEngineWriter);
    page.removeName(localNameKey, nodeKind, storageEngineWriter);
    page.removeName(uriKey, NodeKind.NAMESPACE, storageEngineWriter);
  }

  /**
   * The namespace key a renamed record stores: the one a record of its kind created with that name
   * stores. Only an element without a namespace stores none; the other kinds store the key of the
   * empty URI. A record renamed to a name therefore holds the fields, and the own hash, of a record
   * created with it (TXN-909 clause 1).
   *
   * @param name the new name
   * @param kind the kind of the renamed record
   * @return the key of the name's namespace URI, or -1 for an element without one
   */
  private int namespaceKeyOf(final QNm name, final NodeKind kind) {
    return kind == NodeKind.ELEMENT && name.getNamespaceURI().isEmpty()
        ? -1
        : storageEngineWriter.createNameKey(name.getNamespaceURI(), NodeKind.NAMESPACE);
  }

  /**
   * Opens the hash maintenance of a rename. The rename replaces the record's own hash and keeps the
   * rest of its stored hash, which for an element is its children's part (TXN-910).
   *
   * @param nodeKey the renamed record
   * @param oldHash its own hash before the rename
   * @return whether hashes are maintained, so that {@link #finishRenameHashes} has work
   */
  private boolean beginRenameHashes(final long nodeKey, final long oldHash) {
    final boolean refreshOwnHash = nodeHashing.beginOwnHashRefresh();
    if (refreshOwnHash) {
      nodeHashing.captureOwnHash(nodeKey, oldHash);
    }
    return refreshOwnHash;
  }

  /**
   * Replaces the renamed record's own hash in its stored hash and in its ancestors'.
   *
   * @param refreshOwnHash the answer of {@link #beginRenameHashes}
   * @param nodeKey the renamed record
   */
  private void finishRenameHashes(final boolean refreshOwnHash, final long nodeKey) {
    if (refreshOwnHash) {
      nodeHashing.finishOwnHashRefresh();
      // Rebind the cursor: the refresh changed the stored hash of the record it stands on.
      nodeReadOnlyTrx.moveTo(nodeKey);
    }
  }

  /** {@link QNm#equals} leaves the prefix out, but the prefix is stored and serialized. */
  private static boolean isSameName(final QNm first, final QNm second) {
    return first.equals(second) && prefixOf(first).equals(prefixOf(second));
  }

  private static String prefixOf(final QNm name) {
    final String prefix = name.getPrefix();
    return prefix == null
        ? ""
        : prefix;
  }

  // Sonar S3776: runs for every node that is renamed and is kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  @Override
  public XmlNodeTrx setName(final QNm name) {
    requireNonNull(name);
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean renameStarted = false;
    try {
      checkMutationAccess();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.ELEMENT || currentKind == NodeKind.ATTRIBUTE || currentKind == NodeKind.NAMESPACE
          || currentKind == NodeKind.PROCESSING_INSTRUCTION) {
        if (currentKind == NodeKind.NAMESPACE) {
          checkName(name);
        } else {
          checkNodeName(name);
        }
        final QNm oldName = getName();
        if (!isSameName(oldName, name)) {
          final boolean bindingChanged =
              !prefixOf(oldName).equals(prefixOf(name)) || !oldName.getNamespaceURI().equals(name.getNamespaceURI());
          if (currentKind == NodeKind.ATTRIBUTE || currentKind == NodeKind.NAMESPACE
              || (currentKind == NodeKind.ELEMENT && bindingChanged)) {
            if (namedByEditScript == null) {
              validateOwnedName(name, currentKind);
            } else {
              // JAPI-310: until an edit script ends, an element may have names of both documents.
              namedByEditScript.add(currentKind == NodeKind.ELEMENT
                  ? getNodeKey()
                  : getParentKey());
            }
          }
          if (currentKind == NodeKind.ELEMENT) {
            indexController.validateStructuralChange();
          }
          accountMutation();

          if (currentKind == NodeKind.ELEMENT) {
            pendingStructuralChange = getNodeKey();
            indexController.notifyBeforeStructuralChange(pendingStructuralChange);
          }

          // The values leave the old path class before the record is bound: this walk moves the cursor.
          final long renamedKey = getNodeKey();
          if (hasPathStatistics()) {
            renameStarted = true;
            transferValueStatistics(renamedKey, false);
          }

          // Get a TIL-owned copy via prepareRecordForModification (proper COW).
          final NameNode node =
              (NameNode) storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1);
          // A leaf without attributes or namespaces has only the root posting, already maintained
          // by the notifications bracketing the rename. Read these fields before mutating the record.
          final boolean maintainDescendantIndexes = buildPathSummary && node instanceof ElementNode element
              && (indexController.hasPathIndex() || indexController.hasCASIndex())
              && (element.hasFirstChild() || element.getAttributeCount() != 0 || element.getNamespaceCount() != 0);
          // Disabled hashing has no own-hash state to preserve before the rename.
          final long oldHash = resourceSession.getResourceConfig().hashType == HashType.NONE
              ? 0
              : node.computeHash(bytes);

          // The rollback-only latch arms at the first statement a failed rename would need to
          // unwind — the DELETE de-index below. The CoW registration and hash read above leave
          // no half-applied state, and poisoning the transaction for an I/O failure there would
          // make every unrelated uncommitted change uncommittable over a no-op.
          renameStarted = true;

          final boolean refreshOwnHash = beginRenameHashes(node.getNodeKey(), oldHash);
          final long formerNamePart = refreshOwnHash
              ? NameHash.partOf(storageEngineWriter, node)
              : 0L;

          // De-index under the OLD name/path before the rename — without this the NAME index
          // still lists the element/attribute under its old QNm and the CAS index keeps the old
          // PCR. Re-indexed under the new name/path after the adaptation below (see the INSERT).
          notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, node.getPathNodeKey());

          // The old names stay in the dictionary until the path summary has let go of them: see
          // releaseNames below.
          final NodeKind nodeKind = node.getKind();
          final int oldPrefixKey = node.getPrefixKey();
          final int oldLocalNameKey = node.getLocalNameKey();
          final int oldUriKey = node.getURIKey();

          // Create new keys for mapping.
          final int prefixKey = name.getPrefix() != null && !name.getPrefix().isEmpty()
              ? storageEngineWriter.createNameKey(name.getPrefix(), node.getKind())
              : -1;
          final int localNameKey = name.getLocalName() != null && !name.getLocalName().isEmpty()
              ? storageEngineWriter.createNameKey(name.getLocalName(), node.getKind())
              : -1;
          final int uriKey = namespaceKeyOf(name, node.getKind());

          // Set new keys for current node.
          final long savedNodeKey = node.getNodeKey();
          final KeyValueLeafPage ownerPage = ((FlyweightNode) node).getOwnerPage();
          final long frame = ownerPage == null
              ? 0
              : ownerPage.getSlottedPage().address();
          node.setLocalNameKey(localNameKey);
          node.setURIKey(uriKey);
          node.setPrefixKey(prefixKey);
          if (refreshOwnHash) {
            // Both names have their entries here: the former one is released after the path summary.
            nodeHashing.replaceNamePart(savedNodeKey, formerNamePart, NameHash.partOf(storageEngineWriter, node));
          }
          if (ownerPage != null) {
            // A key that took the record out of its page left the ones set after it on a detached
            // object. A record that was outside its page before is the stored one itself.
            installRecord(node);
            if (buildPathSummary && ownerPage.getSlottedPage().address() != frame) {
              // The path summary reads the record at the cursor, which still points into the former
              // frame when the longer name keys made the page grow.
              nodeReadOnlyTrx.moveTo(savedNodeKey);
            }
          }

          // Adapt path summary.
          if (buildPathSummary) {
            pathSummaryWriter.adaptPathForChangedNode(node, name, uriKey, prefixKey, localNameKey,
                PathSummaryWriter.OPType.SETNAME, maintainDescendantIndexes
                    ? indexController
                    : null);
            notifyPathClassesChanged();
          }
          releaseNames(oldPrefixKey, oldLocalNameKey, oldUriKey, nodeKind);
          if (buildPathSummary) {
            // A path class that keeps its number has another path now, and so has every class below it.
            for (final ChangeListener listener : indexController.getChangeListenerSnapshot()) {
              listener.pathSummaryImported(true);
            }
          }

          // Re-acquire the record: adaptPathForChangedNode may have rebound the write
          // singleton to a different node, because the remap it delegates to prepares every
          // re-attributed document record for modification.
          final NameNode node2 =
              (NameNode) storageEngineWriter.prepareRecordForModification(savedNodeKey, IndexType.DOCUMENT, -1);

          // Set path node key.
          node2.setPathNodeKey(buildPathSummary
              ? pathSummaryWriter.getNodeKey()
              : 0);

          final long newPathNodeKey = node2.getPathNodeKey();
          nodeReadOnlyTrx.setCurrentNode((ImmutableXmlNode) node2);
          persistUpdatedRecord((Node) node2);
          finishRenameHashes(refreshOwnHash, savedNodeKey);

          // Hash propagation rebinds the write singleton to ancestors. The restored read cursor
          // still addresses the renamed node; node2 may now address its parent.
          notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, nodeReadOnlyTrx.getCurrentNode(),
              newPathNodeKey);
          transferValueStatistics(renamedKey, true);
          if (pendingStructuralChange >= 0) {
            indexController.notifyAfterStructuralChange(pendingStructuralChange);
            pendingStructuralChange = -1L;
          }
        }

        return this;
      } else {
        throw new SirixUsageException("setName is not allowed if current node is not an INameNode implementation!");
      }
    } catch (final RuntimeException | Error failure) {
      if (renameStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  // Sonar S3776: runs for every value that is set and is kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  @Override
  public XmlNodeTrx setValue(final String value) {
    requireNonNull(value);
    checkXmlCharacters(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final NodeKind currentKind = getKind();
      if (currentKind == NodeKind.TEXT || currentKind == NodeKind.ATTRIBUTE || currentKind == NodeKind.COMMENT
          || currentKind == NodeKind.PROCESSING_INSTRUCTION) {
        // Same well-formedness rules the insert paths enforce — without these a comment could be
        // MUTATED into content that cannot be serialized as well-formed XML.
        if (currentKind == NodeKind.COMMENT) {
          if (value.contains("--")) {
            throw new SirixUsageException("Character sequence \"--\" is not allowed in comment content!");
          }
          if (value.endsWith("-")) {
            throw new SirixUsageException("Comment content must not end with \"-\"!");
          }
        }
        if (currentKind == NodeKind.PROCESSING_INSTRUCTION) {
          checkInstruction(value);
        }
        accountMutation();

        if (currentKind == NodeKind.TEXT && value.isEmpty() && !UpdateList.isTextNormalizationDeferred()) {
          remove();
          return this;
        }

        final long nodeKey = getNodeKey();
        final long pathNodeKey = valuePathNodeKey();

        // Get a TIL-owned copy via prepareRecordForModification (proper COW).
        // This ensures mutations don't leak to read-only transactions that share
        // the same cached page reference.
        final ValueNode node =
            (ValueNode) storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
        final boolean statsOn = hasPathStatistics() && isInPathStatistics(currentKind);
        final byte[] oldBytes = statsOn
            ? node.getRawValue().clone()
            : null;
        // Remove old value from indexes before mutating the node.
        notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);
        final byte[] byteVal = getBytes(value);
        storeValue(node, byteVal);

        // Index new value.
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, (ImmutableNode) node, pathNodeKey);
        if (statsOn) {
          removeXmlValueStat(pathNodeKey, oldBytes);
          recordXmlValueStat(pathNodeKey, byteVal, node.getNodeKey());
        }

        return this;
      } else {
        throw new SirixUsageException(
            "setValue(String) is not allowed if current node is not an IValNode implementation!");
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Gives the moved text at the cursor the value it has together with the text it joins at its new
   * place. A move takes the values of the subtree out of every index before it changes the links and
   * enters them again when the subtree has its new parent and its new path class. Here the text still
   * has the former ones, so only the record and its hash change (JAPI-316).
   */
  void joinMovedText(final String value) {
    storeValue((ValueNode) storageEngineWriter.prepareRecordForModification(getNodeKey(), IndexType.DOCUMENT, -1),
        getBytes(value));
  }

  /** Changes the value of the record at the cursor and the hashes, and no index. */
  private void storeValue(final ValueNode node, final byte[] value) {
    final long oldHash = node.computeHash(bytes);
    node.setRawValue(value);
    nodeReadOnlyTrx.setCurrentNode((ImmutableXmlNode) node);
    persistUpdatedRecord(node);
    nodeHashing.adaptHashedWithUpdate(oldHash);
  }

  @Override
  protected void serializeUpdateDiffs(int revisionNumber) {

  }

  // ////////////////////////////////////////////////////////////
  // insert operation
  // ////////////////////////////////////////////////////////////

  private XmlNodeHashing xmlHashing() {
    return (XmlNodeHashing) nodeHashing;
  }

  private void adaptForInsert(final StructNode node) {
    markStructuralMutation();
    // A prepare of the same kind rebinds the reusable record. Capture its fields first.
    final long key = node.getNodeKey();
    final long parentKey = node.getParentKey();
    final long leftKey = node.getLeftSiblingKey();
    final long rightKey = node.getRightSiblingKey();
    final NodeKind kind = node.getKind();
    final XmlNodeHashing hashing = xmlHashing();
    final boolean rolling = hashing.maintainsLinks();
    final long before = relinkParent(parentKey, leftKey, key, 1, rolling);
    final long neighbourDelta = relinkRightSibling(rightKey, key, rolling);
    relinkLeftSibling(leftKey, key);
    if (rolling) {
      hashing.inserted(key, kind, parentKey, before, neighbourDelta);
    } else {
      nodeHashing.adaptHashesWithAdd(key);
    }
  }

  private long relinkRightSibling(final long rightKey, final long leftKey, final boolean rolling) {
    if (rightKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return 0;
    }
    final StructNode right = storageEngineWriter.prepareRecordForModificationDocument(rightKey);
    final long delta;
    if (rolling) {
      delta = xmlHashing().relinkLeft(right, leftKey);
    } else {
      right.setLeftSiblingKey(leftKey);
      delta = 0;
    }
    persistUpdatedRecord(right);
    return delta;
  }

  private void relinkLeftSibling(final long leftKey, final long rightKey) {
    if (leftKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode left = storageEngineWriter.prepareRecordForModificationDocument(leftKey);
      left.setRightSiblingKey(rightKey);
      persistUpdatedRecord(left);
    }
  }

  private void adaptForRemove(final StructNode oldNode, final long namePart) {
    markStructuralMutation();
    final long leftKey = oldNode.getLeftSiblingKey();
    final long rightKey = oldNode.getRightSiblingKey();
    final long parentKey = oldNode.getParentKey();
    final long key = oldNode.getNodeKey();
    final NodeKind kind = oldNode.getKind();
    final XmlNodeHashing hashing = xmlHashing();
    final boolean rolling = hashing.maintainsLinks();
    final long descendants = rolling
        ? oldNode.getDescendantCount()
        : 0;
    long removedHash = rolling
        ? hashing.removedHash(key, namePart)
        : 0;
    if (!rolling) {
      nodeHashing.adaptHashesWithRemove(namePart);
    }

    final boolean merged = mergeAdjacentTexts(kind, leftKey, rightKey);
    long survivingRight = rightKey;
    if (merged) {
      moveTo(rightKey);
      survivingRight = getRightSiblingKey();
      if (rolling) {
        removedHash += hashing.removedHash(rightKey, 0L);
      } else {
        // A move's nested removal always removes a text, so only counts-only edits reach this branch.
        countMaintenance.add(storageEngineWriter, parentKey, -1);
      }
    }
    relinkLeftSibling(leftKey, survivingRight);
    final long neighbourDelta = relinkRightSibling(survivingRight, leftKey, rolling);
    final int removedChildren = merged
        ? 2
        : 1;
    final long before = relinkParent(parentKey, leftKey, survivingRight, -removedChildren, rolling);
    if (rolling) {
      hashing.applyChange(parentKey, before, -descendants - removedChildren, neighbourDelta - removedHash);
    }
    if (merged) {
      storageEngineWriter.removeRecord(rightKey, IndexType.DOCUMENT, -1);
    }
    moveTo(key);
    storageEngineWriter.removeRecord(key, IndexType.DOCUMENT, -1);
  }

  /** Update both parent fields while its writable record is bound, including a coalesced text. */
  private long relinkParent(final long parentKey, final long leftKey, final long firstKey, final int childDelta,
      final boolean rolling) {
    final StructNode parent = storageEngineWriter.prepareRecordForModificationDocument(parentKey);
    final long before = rolling
        ? xmlHashing().beforeRelink(parent)
        : 0;
    if (leftKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      parent.setFirstChildKey(firstKey);
    }
    if (storeChildCount) {
      parent.setChildCount(parent.getChildCount() + childDelta);
    }
    persistUpdatedRecord(parent);
    return before;
  }

  private boolean mergeAdjacentTexts(final NodeKind kind, final long leftKey, final long rightKey) {
    if (UpdateList.isTextNormalizationDeferred() || kind == NodeKind.TEXT
        || leftKey == Fixed.NULL_NODE_KEY.getStandardProperty() || rightKey == separateTextKey
        || rightKey == Fixed.NULL_NODE_KEY.getStandardProperty() || !moveTo(rightKey) || getKind() != NodeKind.TEXT
        || !moveTo(leftKey) || getKind() != NodeKind.TEXT) {
      return false;
    }
    final StringBuilder builder = new StringBuilder(getValue());
    moveTo(rightKey);
    builder.append(getValue());
    // The right text ends here: its value leaves the indexes and the path statistics with it.
    removeValue();
    moveTo(leftKey);
    // setValue() may commit on its own: here that would publish a removed subtree that is still
    // linked, and close the writer this removal goes on with.
    beginCompoundOperation();
    try {
      setValue(builder.toString());
    } finally {
      endCompoundOperation();
    }
    return true;
  }

  // ////////////////////////////////////////////////////////////
  // end of remove operation
  // ////////////////////////////////////////////////////////////

  @Override
  public XmlNodeTrx copySubtreeAsFirstChild(final XmlNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_FIRST_CHILD);
      moveTo(nodeKey);
      moveToFirstChild();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx copySubtreeAsLeftSibling(final XmlNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_LEFT_SIBLING);
      // The copied subtree root is the anchor's LEFT SIBLING, not its first child — the old
      // moveToFirstChild() landed on an unrelated node (or stayed on the anchor when it had no
      // children), so callers chaining getNodeKey() operated on the wrong node.
      moveTo(nodeKey);
      moveToLeftSibling();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx copySubtreeAsRightSibling(final XmlNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_RIGHT_SIBLING);
      moveTo(nodeKey);
      moveToRightSibling();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Helper method for copy-operations.
   *
   * @param trx the source {@link XmlNodeReadOnlyTrx}
   * @param insert the insertion strategy
   * @throws SirixException if anything fails in sirix
   */
  private void copy(final XmlNodeReadOnlyTrx trx, final InsertPosition insert) {
    assert trx != null;
    assert insert != null;
    final XmlNodeReadOnlyTrx rtx = trx.getResourceSession().beginNodeReadOnlyTrx(trx.getRevisionNumber());
    // JAPI-303: the reader is this copy's own, so every exit closes it, a refused source included.
    try {
      assert rtx.getRevisionNumber() == trx.getRevisionNumber();
      if (!rtx.moveTo(trx.getNodeKey())) {
        throw new IllegalStateException("Copy source node does not exist in the source revision");
      }
      if (!(rtx.isStructuralNode())) {
        throw new IllegalStateException(
            "Node to insert must be a structural node (Text, PI, Comment, Document root or Element)!");
      }
      // A document node stands for all of its children.
      final boolean wholeDocument = rtx.getKind() == NodeKind.XML_DOCUMENT;
      if (wholeDocument && !rtx.moveToFirstChild()) {
        return;
      }
      if (wholeDocument) {
        refuseSecondRootElementOf(rtx, insert);
      }

      validateCopyPosition(rtx.getKind(), insert);
      accountMutation();
      final long mutationSequence = getMutationSequence();

      // One publication scope and one count bracket: the copy inserts its records one at a time, and
      // a count-based auto-commit between two of them would publish half of the copied subtree and
      // split its count deltas, which are applied once per ancestor (TXN-902). Storage epochs publish
      // nothing and stay due, so a large copy keeps its memory bound.
      beginAtomicOperation();
      try {
        beginCountedOperation();
        try {
          copyNode(rtx, insert);
          while (wholeDocument && rtx.moveToRightSibling()) {
            copyNode(rtx, InsertPosition.AS_RIGHT_SIBLING);
          }
        } finally {
          endCountedOperation();
        }
      } catch (final RuntimeException | Error failure) {
        FailedLoad.forbidCommit(this, mutationSequence, failure);
        throw failure;
      } finally {
        endAtomicOperation();
      }
    } finally {
      rtx.close();
    }
  }

  private void validateCopyPosition(final NodeKind sourceKind, final InsertPosition insert) {
    if (sourceKind == NodeKind.XML_DOCUMENT) {
      // An empty document has no record to copy.
      return;
    }
    if (sourceKind == NodeKind.ELEMENT && insert != InsertPosition.AS_FIRST_CHILD
        && getKind() == NodeKind.XML_DOCUMENT) {
      throw new IllegalStateException("Subtree can not be inserted as sibling of document root!");
    }
    validateStructuralInsertPosition(getKind(), insert);
    if (sourceKind == NodeKind.ELEMENT && (insert == InsertPosition.AS_FIRST_CHILD
        ? getKind() == NodeKind.XML_DOCUMENT
        : getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty())) {
      refuseSecondRootElement();
    }
    if (sourceKind == NodeKind.TEXT && insert == InsertPosition.AS_FIRST_CHILD && getKind() != NodeKind.ELEMENT) {
      throw new SirixUsageException("Inserting text as first child requires an element!");
    }
  }

  /**
   * JAPI-304: refuses a whole document before its first node is copied, when it has a root element
   * and this one has it too. The source cursor stays where it is.
   *
   * @param rtx the source, on the first node below its document node
   * @param insert where to insert the nodes relative to this transaction's cursor
   */
  private void refuseSecondRootElementOf(final XmlNodeReadOnlyTrx rtx, final InsertPosition insert) {
    if (getKind() != NodeKind.XML_DOCUMENT && (insert == InsertPosition.AS_FIRST_CHILD
        || getParentKey() != Fixed.DOCUMENT_NODE_KEY.getStandardProperty())) {
      return;
    }
    final long firstKey = rtx.getNodeKey();
    boolean element = rtx.getKind() == NodeKind.ELEMENT;
    while (!element && rtx.moveToRightSibling()) {
      element = rtx.getKind() == NodeKind.ELEMENT;
    }
    rtx.moveTo(firstKey);
    if (element) {
      refuseSecondRootElement();
    }
  }

  /**
   * Copies the subtree the source cursor stands on, node by node (JAPI-303). The two cursors walk in
   * step, so the walk keeps no state per level and a deep subtree needs no deep stack.
   *
   * @param rtx the source, on the root of the subtree
   * @param insert where to insert the root relative to this transaction's cursor
   */
  private void copyNode(final XmlNodeReadOnlyTrx rtx, final InsertPosition insert) {
    final long rootKey = rtx.getNodeKey();
    copyRecord(rtx, insert);
    while (true) {
      final InsertPosition next;
      if (rtx.moveToFirstChild()) {
        next = InsertPosition.AS_FIRST_CHILD;
      } else {
        while (rtx.getNodeKey() != rootKey && !rtx.hasRightSibling()) {
          rtx.moveToParent();
          moveToParent();
        }
        if (rtx.getNodeKey() == rootKey) {
          return;
        }
        rtx.moveToRightSibling();
        next = InsertPosition.AS_RIGHT_SIBLING;
      }
      copyRecord(rtx, next);
    }
  }

  /**
   * Copies one structural node without its children, an element with its namespaces and attributes in
   * stored order. This transaction's cursor ends on the copy.
   */
  private void copyRecord(final XmlNodeReadOnlyTrx rtx, final InsertPosition insert) {
    switch (rtx.getKind()) {
      case ELEMENT -> copyElement(rtx, insert);
      case TEXT -> {
        final String textValue = rtx.getValue();
        switch (insert) {
          case AS_FIRST_CHILD -> insertTextAsFirstChild(textValue);
          case AS_LEFT_SIBLING -> insertTextAsLeftSibling(textValue);
          case AS_RIGHT_SIBLING -> insertTextAsRightSibling(textValue);
          default -> throw new IllegalStateException();
        }
      }
      case PROCESSING_INSTRUCTION -> pi(rtx.getName().getLocalName(), rtx.getValue(), insert);
      case COMMENT -> comment(rtx.getValue(), insert);
      // $CASES-OMITTED$
      default -> throw new IllegalStateException("No node below a document node: " + rtx.getKind());
    }
  }

  private void copyElement(final XmlNodeReadOnlyTrx rtx, final InsertPosition insert) {
    final QNm name = rtx.getName();
    switch (insert) {
      case AS_FIRST_CHILD -> insertElementAsFirstChild(name);
      case AS_LEFT_SIBLING -> insertElementAsLeftSibling(name);
      case AS_RIGHT_SIBLING -> insertElementAsRightSibling(name);
      default -> throw new IllegalStateException();
    }

    final long sourceKey = rtx.getNodeKey();
    for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
      rtx.moveToNamespace(i);
      insertNamespace(rtx.getName(), Movement.TOPARENT);
      rtx.moveTo(sourceKey);
    }
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      insertAttribute(rtx.getName(), rtx.getValue(), Movement.TOPARENT);
      rtx.moveTo(sourceKey);
    }
  }

  @Override
  public XmlNodeTrx replaceCurrentNode(final @Nullable NodeKind kind, final Consumer<InsertPosition> content) {
    requireNonNull(content);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      requireReplaceableBy(kind);
      accountMutation();

      final boolean attached = isAttributeOrNamespace(getKind());
      final long rightKey = attached
          ? Fixed.NULL_NODE_KEY.getStandardProperty()
          : getRightSiblingKey();
      final boolean behindSibling = !attached && hasLeftSibling();
      final long anchorKey = behindSibling
          ? getLeftSiblingKey()
          : getParentKey();
      final long firstKey;
      // JAPI-314: between the removal and the insertion the document lacks a node, at its top level
      // the root element. No commit may publish that, and after a failure nothing but a rollback may
      // follow.
      beginAtomicOperation();
      try {
        beginCompoundOperation();
        // Neither the removal nor the content may join the text behind the replaced node: the content
        // stands in front of it.
        separateTextKey = rightKey;
        try {
          remove();
          moveTo(anchorKey);
          final String leftText = behindSibling && getKind() == NodeKind.TEXT
              ? getValue()
              : null;
          content.accept(behindSibling
              ? InsertPosition.AS_RIGHT_SIBLING
              : InsertPosition.AS_FIRST_CHILD);
          firstKey = attached
              ? getNodeKey()
              : firstReplacingNode(anchorKey, behindSibling, leftText);
          joinWithLeftText(rightKey);
        } finally {
          separateTextKey = Fixed.NULL_NODE_KEY.getStandardProperty();
          endCompoundOperation();
        }
      } catch (final RuntimeException | Error failure) {
        markRollbackOnly(failure);
        throw failure;
      } finally {
        endAtomicOperation();
      }

      if (!moveTo(firstKey)) {
        // The text behind the replaced node, which has joined the one in front of it.
        moveTo(anchorKey);
      }
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public XmlNodeTrx replaceAttribute(final QNm name, final String value) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccess();
      requireReplaceableBy(NodeKind.ATTRIBUTE);
      checkNodeName(name);
      checkXmlCharacters(requireNonNull(value));
      validateOwnedName(name, NodeKind.ATTRIBUTE);
      return replaceCurrentNode(NodeKind.ATTRIBUTE, _ -> insertAttribute(name, value));
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private XmlNodeTrx replaceNamespace(final QNm name) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccess();
      requireReplaceableBy(NodeKind.NAMESPACE);
      checkName(name);
      validateOwnedName(name, NodeKind.NAMESPACE);
      return replaceCurrentNode(NodeKind.NAMESPACE, _ -> insertNamespace(name));
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /** Check expanded attribute names and prefix bindings of the same XML start tag. */
  private void validateOwnedName(final QNm name, final NodeKind kind) {
    final long targetKey = getNodeKey();
    if (kind != NodeKind.ELEMENT) {
      moveToParent();
    }
    final long ownerKey = getNodeKey();
    try {
      final boolean usesPrefix = kind != NodeKind.ATTRIBUTE || !name.getPrefix().isEmpty();
      if (kind != NodeKind.ELEMENT && usesPrefix && conflictsWithCurrentBinding(name)) {
        throw new XmlNameConflictException("Prefix conflicts with the owning element: " + name.getPrefix());
      }
      final int attributes = getAttributeCount();
      for (int i = 0; i < attributes; i++) {
        moveToAttribute(i);
        if (getNodeKey() != targetKey) {
          if (kind == NodeKind.ATTRIBUTE
              && name.getLocalName().equals(storageEngineWriter.getName(getLocalNameKey(), NodeKind.ATTRIBUTE))
              && name.getNamespaceURI().equals(getNamespaceURI())) {
            throw new XmlNameConflictException("Attribute already exists: " + name);
          }
          // Unprefixed attributes do not use the default namespace.
          if (usesPrefix && getPrefixKey() != -1 && conflictsWithCurrentBinding(name)) {
            throw new XmlNameConflictException("Prefix conflicts with an attribute: " + name.getPrefix());
          }
        }
        moveTo(ownerKey);
      }
      if (usesPrefix) {
        final int namespaces = getNamespaceCount();
        for (int i = 0; i < namespaces; i++) {
          moveToNamespace(i);
          if (getNodeKey() != targetKey) {
            if (samePrefix(name.getPrefix())
                && (kind == NodeKind.NAMESPACE || !name.getNamespaceURI().equals(getNamespaceURI()))) {
              throw new XmlNameConflictException("Prefix conflicts with an existing namespace: " + name.getPrefix());
            }
          }
          moveTo(ownerKey);
        }
      }
    } finally {
      moveTo(targetKey);
    }
  }

  /**
   * JAPI-310: checks all names of one element against each other when an edit script has ended. Each
   * attribute and each declaration is compared with every other name, the element's own included, so
   * the element needs no check of its own. An element that the script removed has no names.
   */
  private void validateNamesOfElement(final long elementKey) {
    if (!moveTo(elementKey)) {
      return;
    }
    for (int i = 0, count = getAttributeCount(); i < count; i++) {
      moveToAttribute(i);
      validateOwnedName(getName(), NodeKind.ATTRIBUTE);
      moveTo(elementKey);
    }
    for (int i = 0, count = getNamespaceCount(); i < count; i++) {
      moveToNamespace(i);
      validateOwnedName(getName(), NodeKind.NAMESPACE);
      moveTo(elementKey);
    }
  }

  private boolean samePrefix(final String prefix) {
    final int prefixKey = getPrefixKey();
    return prefixKey == -1
        ? prefix.isEmpty()
        : prefix.equals(storageEngineWriter.getName(prefixKey, getKind()));
  }

  private boolean conflictsWithCurrentBinding(final QNm name) {
    if (!samePrefix(name.getPrefix())) {
      return false;
    }
    // An element without a namespace has no URI, and the declaration xmlns="" on it an empty one.
    final String boundTo = getNamespaceURI();
    return boundTo == null
        ? !name.getNamespaceURI().isEmpty()
        : !name.getNamespaceURI().equals(boundTo);
  }

  /**
   * Refuses, before anything changes, a replacement that cannot be stored (JAPI-314).
   *
   * @param kind the kind of the replacing node, or {@code null} if it is not known yet
   */
  private void requireReplaceableBy(final @Nullable NodeKind kind) {
    final NodeKind current = getKind();
    if (current == NodeKind.XML_DOCUMENT) {
      throw new SirixUsageException("Document root can not be replaced.");
    }
    if (isAttributeOrNamespace(current)) {
      if (kind != current) {
        throw new IllegalStateException("Current node must be a structural node!");
      }
      return;
    }
    if (kind == null) {
      return;
    }
    if (isAttributeOrNamespace(kind) || kind == NodeKind.XML_DOCUMENT) {
      throw new IllegalStateException("Current node can not be replaced by a node of kind " + kind + "!");
    }
    if (getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      if (kind == NodeKind.ELEMENT && current != NodeKind.ELEMENT) {
        refuseSecondRootElement();
      }
      if (kind == NodeKind.TEXT && !hasLeftSibling()) {
        throw new IllegalStateException("A document can not start with a text!");
      }
    }
  }

  private static boolean isAttributeOrNamespace(final NodeKind kind) {
    return kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE;
  }

  /**
   * The first node of a content just inserted: the left neighbour if a text of the content joined it,
   * else the node behind it.
   */
  private long firstReplacingNode(final long anchorKey, final boolean behindSibling, final @Nullable String leftText) {
    moveTo(anchorKey);
    if (leftText != null && !leftText.equals(getValue())) {
      return anchorKey;
    }
    if (behindSibling) {
      moveToRightSibling();
    } else {
      moveToFirstChild();
    }
    return getNodeKey();
  }

  /** Makes one text of the text behind a replaced node and a text that stands before it now. */
  private void joinWithLeftText(final long textKey) {
    if (UpdateList.isTextNormalizationDeferred() || textKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return;
    }
    moveTo(textKey);
    if (getKind() != NodeKind.TEXT || !hasLeftSibling()) {
      return;
    }
    final String text = getValue();
    final long leftKey = getLeftSiblingKey();
    moveTo(leftKey);
    if (getKind() == NodeKind.TEXT) {
      final String joined = getValue() + text;
      moveTo(textKey);
      if (nodeHashing.isBulkInsert() && !nodeHashing.isAutoCommit()) {
        countMaintenance.add(storageEngineWriter, getParentKey(), -1);
      }
      remove();
      moveTo(leftKey);
      setValue(joined);
    }
  }

  @Override
  public XmlNodeTrx replaceNode(final XMLEventReader reader) {
    requireNonNull(reader);
    if (isAttributeOrNamespace(getKind())) {
      throw new IllegalArgumentException("Not supported for attributes / namespaces.");
    }
    return replaceCurrentNode(null, position -> new XmlShredder.Builder(this, reader, position).build().call());
  }

  @Override
  protected XmlNodeTrx self() {
    return this;
  }

  @Override
  public XmlNodeTrx replaceNode(final XmlNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    final NodeKind kind = rtx.getKind();
    return switch (kind) {
      case ELEMENT, TEXT, COMMENT, PROCESSING_INSTRUCTION -> replaceCurrentNode(kind, position -> {
        if (position == InsertPosition.AS_FIRST_CHILD) {
          copySubtreeAsFirstChild(rtx);
        } else {
          copySubtreeAsRightSibling(rtx);
        }
      });
      case ATTRIBUTE -> replaceAttribute(rtx.getName(), rtx.getValue());
      case NAMESPACE -> replaceNamespace(rtx.getName());
      // $CASES-OMITTED$
      default -> throw new UnsupportedOperationException("Node type not supported!");
    };
  }

  /**
   * XML has no last-child insert, and finding an element's last child walks its child list, which
   * would break the constant bound of an insertion point (TXN-311).
   */
  @Override
  protected void requireEvaluable(final WritePrecondition precondition) {
    if (precondition.side() == WritePrecondition.InsertionSide.LAST_CHILD) {
      throw new UnsupportedOperationException(
          "An XML resource has no last-child insert, so a last-child insertion point cannot be a precondition");
    }
  }

  /**
   * A subtree includes the attribute and namespace records of every element in it (TXN-311). A
   * removed one leaves no record; its owner's stamp reports that (VER-206).
   */
  @Override
  protected boolean ownedRecordsChangedSince(final int revision) {
    if (getKind() != NodeKind.ELEMENT) {
      return false;
    }
    final int attributeCount = getAttributeCount();
    for (int index = 0; index < attributeCount; index++) {
      moveToAttribute(index);
      final boolean changed = getLastModifiedRevisionNumber() > revision;
      moveToParent();
      if (changed) {
        return true;
      }
    }
    final int namespaceCount = getNamespaceCount();
    for (int index = 0; index < namespaceCount; index++) {
      moveToNamespace(index);
      final boolean changed = getLastModifiedRevisionNumber() > revision;
      moveToParent();
      if (changed) {
        return true;
      }
    }
    return false;
  }

  @Override
  protected AbstractNodeHashing<ImmutableXmlNode, XmlNodeReadOnlyTrx> reInstantiateNodeHashing(
      StorageEngineWriter storageEngineWriter) {
    return new XmlNodeHashing(resourceSession.getResourceConfig(), nodeReadOnlyTrx, storageEngineWriter);
  }

  @Override
  protected XmlNodeFactory reInstantiateNodeFactory(StorageEngineWriter storageEngineWriter) {
    final var factory =
        new XmlNodeFactoryImpl(resourceSession.getResourceConfig().nodeHashFunction, storageEngineWriter);
    wireWriteSingletonBinder(factory, storageEngineWriter);
    return factory;
  }

  private static void wireWriteSingletonBinder(final XmlNodeFactoryImpl factory,
      final StorageEngineWriter storageEngineWriter) {
    storageEngineWriter.setWriteSingletonBinder(factory::bindWriteSingleton);
  }
}
