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

package io.sirix.diff;

import io.sirix.access.trx.node.HashType;
import io.sirix.api.Axis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.node.NodeKind;
import io.sirix.exception.SirixException;
import io.sirix.diff.DiffFactory.Builder;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.index.name.NameHash;
import io.sirix.page.NamePage;
import io.sirix.service.json.serialize.DiffReadWork;

import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * Abstract diff class which implements common functionality.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
abstract class AbstractDiff<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AbstractDiffObservable {

  /** The key of a record without a name, or of a part that its name does not have. */
  private static final int NO_NAME_KEY = -1;

  /**
   * Pairs of name keys, the new revision's in the upper half, whose texts were found to be equal,
   * with {@link NameHash#PLACES} places for each dictionary. A document has few names and many nodes,
   * so most nodes take one read here and none of a dictionary.
   */
  private final long[] sameNames = new long[NamePage.DICTIONARIES * NameHash.PLACES];

  /**
   * The old maximum depth.
   */
  private final long oldMaxDepth;

  /**
   * How many levels below the start node the cursors begin: 1 when the comparison starts at the
   * document node, whose child, the root value, is where the cursors stand; 0 when it starts at a
   * node, which is level 0 of its own subtree. The depth cap counts levels below the start node.
   */
  private final int firstLevel;

  /**
   * Determines transaction movement.
   */
  private enum Move {
    /**
     * To the following node (next node in the following-axis).
     */
    FOLLOWING,

    /**
     * Next node in document order.
     */
    DOCUMENT_ORDER
  }

  /**
   * Determines the current revision.
   */
  private enum Revision {
    /**
     * Old revision.
     */
    OLD,

    /**
     * New revision.
     */
    NEW
  }

  /**
   * Kind of hash method.
   *
   * @see HashType
   */
  private final HashType hashKind;

  /**
   * Kind of difference.
   *
   * @see DiffType
   */
  private DiffType diff;

  /**
   * Diff kind.
   */
  private DiffOptimized diffKind;

  /**
   * {@link DepthCounter} instance.
   */
  private final DepthCounter depth;

  /**
   * Key of "root" node in new revision.
   */
  private long rootKey;

  /**
   * Root key of old revision.
   */
  private final long oldRootKey;

  /**
   * Determines if the read only transaction on the newer revision moved to the node denoted by
   * {@code mNewStartKey}.
   */
  private final boolean newRtxMoved;

  /**
   * Determines if the read only transaction on the older revision moved to the node denoted by
   * {@code mOldStartKey}.
   */
  private final boolean oldRtxMoved;


  /**
   * Determines if it's the first diff-comparison.
   */
  private boolean isFirst;

  /**
   * Read only transaction on new revision.
   */
  private final R newRtx;

  /**
   * Read only transaction on old revision.
   */
  private final R oldRtx;

  /**
   * Determines if subtrees should be skipped or not.
   */
  private final boolean skipSubtrees;

  private final DiffReadWork requestWork;

  /**
   * Constructor.
   *
   * @param builder {@link Builder} reference
   * @throws SirixException if setting up transactions failes
   */
  AbstractDiff(final Builder<R, W> builder) throws SirixException {
    // A pair of two "no name" keys is never looked up, so it marks a free place.
    Arrays.fill(sameNames, -1L);
    skipSubtrees = builder.skipSubtrees;
    diffKind = requireNonNull(builder).kind;
    oldMaxDepth = builder.oldMaxDepth;
    requestWork = builder.requestWork;
    newRtx = builder.session.beginNodeReadOnlyTrx(builder.newRev);
    readerOpened();
    try {
      oldRtx = builder.session.beginNodeReadOnlyTrx(builder.oldRev);
      readerOpened();
      try {
        // The resource decides: a resource created without hashes stores none, so the hash-based
        // shortcut below would compare zeros and report every subtree unchanged.
        hashKind = builder.session.getResourceConfig().hashType == HashType.NONE
            ? HashType.NONE
            : builder.hashKind;
        newRtxMoved = moveTo(newRtx, builder.newStartKey);
        oldRtxMoved = moveTo(oldRtx, builder.oldStartKey);
        firstLevel = oldRtx.getKind() == documentNode()
            ? 1
            : 0;
        if (newRtx.getKind() == documentNode()) {
          moveToFirstChild(newRtx);
        }
        if (oldRtx.getKind() == documentNode()) {
          moveToFirstChild(oldRtx);
        }
      } catch (final RuntimeException | Error failure) {
        closeReader(oldRtx);
        throw failure;
      }
    } catch (final RuntimeException | Error failure) {
      closeReader(newRtx);
      throw failure;
    }
    rootKey = builder.newStartKey;
    oldRootKey = builder.oldStartKey;

    synchronized (builder.observers) {
      for (final DiffObserver observer : builder.observers) {
        addObserver(observer);
      }
    }

    diff = DiffType.SAME;
    diffKind = builder.kind;
    depth = new DepthCounter(builder.newDepth, builder.oldDepth);
    isFirst = true;
  }

  /**
   * Do the diff.
   */
  void diffMovement() {
    try {
      if (requestWork != null) {
        requestWork.comparison();
      }
      compareMovement();
    } finally {
      try {
        closeReader(newRtx);
      } finally {
        closeReader(oldRtx);
      }
    }
    done();
  }

  private void compareMovement() {
    assert hashKind != null;
    assert newRtx != null;
    assert oldRtx != null;
    assert diff != null;
    assert diffKind != null;

    if (!newRtxMoved || !oldRtxMoved) {
      // The start node exists in one revision at most, so its subtree was inserted or deleted as a
      // whole. The other cursor stands where the failed move left it, outside that subtree.
      if (newRtxMoved) {
        fireInserts();
      } else if (oldRtxMoved) {
        fireDeletes();
      }
      return;
    }

    // Check first node.
    if (hashKind == HashType.NONE || diffKind == DiffOptimized.NO) {
      diff = diff(newRtx, oldRtx, depth);
    } else {
      diff = optimizedDiff(newRtx, oldRtx, depth);
    }

    isFirst = false;

    // Iterate over new revision (order of operators significant -- regarding
    // the OR).
    if (diff != DiffType.SAMEHASH || hasTopLevelSibling()) {
      while ((oldRtx.getKind() != documentNode() && diff == DiffType.DELETED)
          || moveCursor(newRtx, Revision.NEW, Move.FOLLOWING)) {
        if (diff != DiffType.INSERTED) {
          moveCursor(oldRtx, Revision.OLD, Move.FOLLOWING);
        }

        if (newRtx.getKind() != documentNode() || oldRtx.getKind() != documentNode()) {
          if (hashKind == HashType.NONE || diffKind == DiffOptimized.NO) {
            diff = diff(newRtx, oldRtx, depth);
          } else {
            diff = optimizedDiff(newRtx, oldRtx, depth);
          }
        }
      }

      // Nodes deleted in old rev at the end of the tree.
      if (oldRtx.getKind() != documentNode()) {
        rootKey = oldRootKey;
        if (moveCursor(oldRtx, Revision.OLD, Move.FOLLOWING)) {
          emitDeleteDiff();
          if (skipSubtrees) {
            while (moveToFollowingNode(oldRtx, Revision.OLD)) {
              emitDeleteDiff();
            }
          } else {
            while (moveCursor(oldRtx, Revision.OLD, Move.DOCUMENT_ORDER)) {
              emitDeleteDiff();
            }
          }
        }
      }
    }

  }

  /**
   * Whether the comparison of whole documents has a node beside the first one. Equal hashes there
   * cover that node's subtree only, so the comments and processing instructions beside a root element
   * still have to be compared.
   */
  private boolean hasTopLevelSibling() {
    return firstLevel == 1 && (newRtx.hasRightSibling() || oldRtx.hasRightSibling());
  }

  private void emitDeleteDiff() {
    diff = DiffType.DELETED;
    final DiffDepth diffDepth = new DiffDepth(this.depth.getNewDepth(), this.depth.getOldDepth());
    fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
    emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
  }

  private boolean moveTo(final R reader, final long key) {
    if (requestWork != null) {
      requestWork.position(key, reader);
    }
    return reader.moveTo(key);
  }

  private boolean moveToFirstChild(final R reader) {
    if (requestWork != null) {
      requestWork.position(reader.getFirstChildKey(), reader);
    }
    return reader.moveToFirstChild();
  }

  private boolean moveToRightSibling(final R reader) {
    if (requestWork != null) {
      requestWork.position(reader.getRightSiblingKey(), reader);
    }
    return reader.moveToRightSibling();
  }

  private boolean moveToParent(final R reader) {
    if (requestWork != null) {
      requestWork.position(reader.getParentKey(), reader);
    }
    return reader.moveToParent();
  }

  private void moveToDocumentRoot(final R reader) {
    if (requestWork != null) {
      requestWork.position(0, reader);
    }
    reader.moveToDocumentRoot();
  }

  private void readerOpened() {
    if (requestWork != null) {
      requestWork.readerOpened();
    }
  }

  private void closeReader(final R reader) {
    try {
      reader.close();
    } finally {
      if (requestWork != null) {
        requestWork.readerClosed();
      }
    }
  }

  /**
   * Fire {@code EDiff.DELETEs} for the whole subtree.
   */
  private void fireDeletes() {
    fireDiff(DiffType.DELETED, newRtx.getNodeKey(), oldRtx.getNodeKey(),
        new DiffDepth(depth.getNewDepth(), depth.getOldDepth()));

    isFirst = false;

    if (skipSubtrees) {
      moveToFollowingNode(oldRtx, Revision.OLD);
    } else {
      while (moveCursor(oldRtx, Revision.OLD, Move.DOCUMENT_ORDER)) {
        final DiffDepth depth = new DiffDepth(this.depth.getNewDepth(), this.depth.getOldDepth());
        fireDiff(DiffType.DELETED, newRtx.getNodeKey(), oldRtx.getNodeKey(), depth);
        emitNonStructuralDiff(newRtx, oldRtx, depth, DiffType.DELETED);
      }
    }
  }

  /**
   * Fire {@code Diff.INSERT}s for the whole subtree.
   */
  private void fireInserts() {
    fireDiff(DiffType.INSERTED, newRtx.getNodeKey(), oldRtx.getNodeKey(),
        new DiffDepth(depth.getNewDepth(), depth.getOldDepth()));

    isFirst = false;

    if (skipSubtrees) {
      moveToFollowingNode(newRtx, Revision.NEW);
    } else {
      while (moveCursor(newRtx, Revision.NEW, Move.DOCUMENT_ORDER)) {
        final DiffDepth depth = new DiffDepth(this.depth.getNewDepth(), this.depth.getOldDepth());
        fireDiff(DiffType.INSERTED, newRtx.getNodeKey(), oldRtx.getNodeKey(), depth);
        // INSERTED, not DELETED: this walks the NEW subtree, so its attribute/namespace diffs are
        // insertions. emitNonStructuralDiff's DELETED branch iterates the old cursor and would emit
        // spurious deletes while missing the real attribute inserts (mirror of fireDeletes).
        emitNonStructuralDiff(newRtx, oldRtx, depth, DiffType.INSERTED);
      }
    }
  }

  /**
   * Move cursor one node forward in pre order.
   *
   * @param rtx the transactional cursor to use
   * @param revision the {@link Revision} constant
   * @return {@code true}, if cursor moved, {@code false} otherwise, if no nodes follow in document
   *         order
   */
  private boolean moveCursor(final R rtx, final Revision revision, final Move move) {
    assert rtx != null;
    assert revision != null;

    boolean moved = false;

    if (rtx.getKind() != documentNode()) {
      switch (diff) {
        case SAME, SAMEHASH, UPDATED -> moved = moveToNext(rtx, revision);
        case REPLACED -> moved = moveToFollowingNode(rtx, revision);
        case INSERTED, DELETED -> {
          if (move == Move.FOLLOWING) {
            moved = rtx.getKind() != documentNode();
          } else {
            moved = moveToNext(rtx, revision);
          }
        }
        case MOVEDFROM, MOVEDTO, REPLACEDNEW, REPLACEDOLD -> {
        }
      }
    }
    return moved;
  }

  private boolean moveToNext(final R rtx, final Revision revision) {
    boolean moved = false;
    if (rtx.hasFirstChild()) {
      // iter#32: Under fusion the legacy OBJECT_KEY wrapper was fused into the
      // OBJECT_NAMED_* records. OBJECT_NAMED_OBJECT/ARRAY each replace the
      // {OBJECT_KEY -> {OBJECT,ARRAY}} pair from legacy, so their children sit at
      // the same depth-counter level as legacy ARRAY/OBJECT children — i.e. they
      // contribute one increment per descent (matching legacy ARRAY/OBJECT, not
      // legacy OBJECT_KEY). The pre-fusion exclusion of OBJECT_KEY from depth
      // tracking is therefore obsolete; no kind needs to be excluded here.
      if (rtx.getKind() != documentNode() && ((diffKind == DiffOptimized.HASHED && diff == DiffType.SAMEHASH)
          || (oldMaxDepth > 0 && depth.getOldDepth() + firstLevel >= oldMaxDepth))) {
        moved = moveToRightSibling(rtx);

        if (!moved) {
          moved = moveToFollowingNode(rtx, revision);
        }
      } else {
        moved = moveToFirstChild(rtx);

        if (moved) {
          switch (revision) {
            case NEW -> depth.incrementNewDepth();
            case OLD -> depth.incrementOldDepth();
            default -> {
              // Must not happen.
            }
          }
        }
      }
    } else if (rtx.hasRightSibling()) {
      if (rtx.getNodeKey() == rootKey) {
        moveToDocumentRoot(rtx);
      } else {
        moved = moveToRightSibling(rtx);
      }
    } else {
      moved = moveToFollowingNode(rtx, revision);
    }
    return moved;
  }

  /**
   * Move to next following node.
   *
   * @param rtx the transactional cursor to use
   * @param revision the {@link Revision} constant
   * @return true, if cursor moved, false otherwise
   */
  private boolean moveToFollowingNode(final R rtx, final Revision revision) {
    boolean moved;
    while (!rtx.hasRightSibling() && rtx.hasParent() && rtx.getNodeKey() != rootKey) {
      moved = moveToParent(rtx);
      // iter#32: see moveToNext — OBJECT_NAMED_* records do not warrant a
      // depth-tracking exclusion under fusion; every parent-walk decrements once.
      if (moved) {
        switch (revision) {
          case NEW -> depth.decrementNewDepth();
          case OLD -> depth.decrementOldDepth();
          default -> {
            // Must not happen.
          }
        }
      }
    }

    if (rtx.getNodeKey() == rootKey) {
      moveToDocumentRoot(rtx);
    }

    moved = moveToRightSibling(rtx);
    return moved;
  }

  /**
   * Diff of nodes.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @param depth {@link DepthCounter} container for current depths of both transaction cursors
   * @return kind of difference
   */
  DiffType diff(final R newRtx, final R oldRtx, final DepthCounter depth) {
    assert newRtx != null;
    assert oldRtx != null;
    assert depth != null;

    DiffType diff = DiffType.SAME;

    // Check for modifications.
    if (checkNodes(newRtx, oldRtx)) {
      final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());
      fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
      emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
    } else {
      diff = diffAlgorithm(newRtx, oldRtx, depth);
    }

    return diff;
  }

  /**
   * Optimized diff, which skips unnecessary comparsions.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @param depth {@link DepthCounter} container for current depths of both transaction cursors
   * @return kind of difference
   */
  DiffType optimizedDiff(final R newRtx, final R oldRtx, final DepthCounter depth) {
    assert newRtx != null;
    assert oldRtx != null;
    assert depth != null;

    DiffType diff = DiffType.SAMEHASH;

    // Check for modifications.
    if (newRtx.getNodeKey() != oldRtx.getNodeKey() || newRtx.getHash() != oldRtx.getHash()) {
      // Check if nodes are the same (even if subtrees may vary).
      if (checkNodes(newRtx, oldRtx)) {
        diff = DiffType.SAME;
        final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());
        fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
        emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
      } else {
        diff = diffAlgorithm(newRtx, oldRtx, depth);
      }
    } else {
      final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());
      fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
      emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
    }

    return diff;
  }

  /**
   * Whether two name keys of the two revisions stand for the same text (TXN-909 clause 9). A key says
   * nothing in another revision: it can belong to another name there, and a name can have another
   * key.
   *
   * @param newRtx read-only transaction on new revision
   * @param newKey the key in the new revision, -1 for no name
   * @param oldRtx read-only transaction on old revision
   * @param oldKey the key in the old revision, -1 for no name
   * @param kind the kind of both records, which selects the dictionary
   * @return {@code true} if both have the same text or both have none
   */
  final boolean isSameName(final R newRtx, final int newKey, final R oldRtx, final int oldKey, final NodeKind kind) {
    if (newKey == NO_NAME_KEY || oldKey == NO_NAME_KEY) {
      return newKey == oldKey;
    }
    final int slot = NamePage.dictionaryOffset(kind) * NameHash.PLACES + NameHash.place(newKey);
    final long pair = (long) newKey << Integer.SIZE | Integer.toUnsignedLong(oldKey);
    if (sameNames[slot] == pair) {
      return true;
    }
    if (!Arrays.equals(newRtx.getStorageEngineReader().getRawName(newKey, kind),
        oldRtx.getStorageEngineReader().getRawName(oldKey, kind))) {
      return false;
    }
    sameNames[slot] = pair;
    return true;
  }

  /**
   * Main algorithm to compute diffs between two nodes.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @param depth {@link DepthCounter} container for current depths of both transaction cursors
   * @return kind of diff
   */
  private DiffType diffAlgorithm(final R newRtx, final R oldRtx, final DepthCounter depth) {
    assert newRtx != null;
    assert oldRtx != null;
    assert depth != null;
    DiffType diff;

    if (depth.getOldDepth() > depth.getNewDepth()) { // Check if node has been deleted.
      diff = DiffType.DELETED;
      emitDiffs(diff);
    } else if (depth.getNewDepth() > depth.getOldDepth()) {
      // The old children of the new node's parent are exhausted, so the old cursor stands beside or
      // behind that parent. Its siblings say nothing about a node of another child list: matching a
      // node moved here against them would delete and re-insert the ones in between.
      diff = DiffType.INSERTED;
      emitDiffs(diff);
    } else if (checkUpdate(newRtx, oldRtx)) { // Check if node has been updated.
      diff = DiffType.UPDATED;
      final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());
      if (checkNodeNamesOrValues(newRtx, oldRtx)) {
        fireDiff(DiffType.SAME, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
      } else {
        fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
      }
      emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
    } else if (checkReplace(newRtx, oldRtx)) { // Check if node has been replaced.
      diff = DiffType.REPLACED;
    } else {
      final long oldKey = oldRtx.getNodeKey();
      final boolean movedOld = moveTo(oldRtx, newRtx.getNodeKey());
      moveTo(oldRtx, oldKey);

      final long newKey = newRtx.getNodeKey();
      final boolean movedNew = moveTo(newRtx, oldRtx.getNodeKey());
      moveTo(newRtx, newKey);

      if (!movedOld) {
        diff = DiffType.INSERTED;
      } else if (!movedNew) {
        diff = DiffType.DELETED;
      } else {
        // Determine if one of the right sibling matches.
        FoundMatchingNode found = FoundMatchingNode.FALSE;

        while (oldRtx.hasRightSibling() && moveToRightSibling(oldRtx) && found == FoundMatchingNode.FALSE) {
          // By its key alone: a node that also got a new name or value is still that node.
          if (newRtx.getNodeKey() == oldRtx.getNodeKey()) {
            found = FoundMatchingNode.TRUE;
          }
        }

        moveTo(oldRtx, oldKey);
        diff = found.kindOfDiff();
      }

      this.diff = diff;
      emitDiffs(diff);
    }

    assert diff != null;
    return diff;
  }

  /**
   * Emit diffs for {@code INSERTED} or {@code DELETED} nodes and traverse accordingly.
   *
   * @param diff kind of diff
   */
  private void emitDiffs(final DiffType diff) {
    final Revision revision = diff == DiffType.DELETED
        ? Revision.OLD
        : Revision.NEW;
    final int depth = diff == DiffType.DELETED
        ? this.depth.getOldDepth()
        : this.depth.getNewDepth();
    final R rtx = diff == DiffType.DELETED
        ? oldRtx
        : newRtx;

    if (skipSubtrees) {
      final DiffDepth diffDepth = new DiffDepth(this.depth.getNewDepth(), this.depth.getOldDepth());
      fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
      emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
      moveToFollowingNode(rtx, revision);
    } else {
      do {
        final DiffDepth diffDepth = new DiffDepth(this.depth.getNewDepth(), this.depth.getOldDepth());
        fireDiff(diff, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
        emitNonStructuralDiff(newRtx, oldRtx, diffDepth, diff);
      } while (moveCursor(rtx, revision, Move.DOCUMENT_ORDER)
          && ((diff == DiffType.INSERTED && this.depth.getNewDepth() > depth)
              || (diff == DiffType.DELETED && this.depth.getOldDepth() > depth)));
    }
  }

  /**
   * Check if nodes are equal excluding subtrees, including namespaces and attributes if full diffing
   * is done.
   *
   * @param newRtx transactional cursor on new revision
   * @param oldRtx transactional cursor on old revision
   * @return true if nodes are "equal", otherwise false
   */
  abstract boolean checkNodes(final R newRtx, final R oldRtx);

  /**
   * Emit non structural diffs, that is for XML attribute- and namespace- nodes.
   *
   * @param newRtx transactional cursor on new revision
   * @param oldRtx transactional cursor on old revision
   * @param depth the current depth
   * @param diff the diff type
   */
  abstract void emitNonStructuralDiff(final R newRtx, final R oldRtx, final DiffDepth depth, final DiffType diff);

  /**
   * Check for a replace of a node.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @return {@code true}, if node has been replaced, {@code false} otherwise
   */
  boolean checkReplace(final R newRtx, final R oldRtx) {
    boolean replaced = false;
    if (newRtx.getNodeKey() != oldRtx.getNodeKey()) {
      final long newKey = newRtx.getNodeKey();
      boolean movedNewRtx = moveToRightSibling(newRtx);
      final long oldKey = oldRtx.getNodeKey();
      boolean movedOldRtx = moveToRightSibling(oldRtx);
      if (movedNewRtx && movedOldRtx && newRtx.getNodeKey() == oldRtx.getNodeKey()) {
        replaced = true;
      } else if (!movedNewRtx && !movedOldRtx && (diff == DiffType.SAME || diff == DiffType.SAMEHASH)) {
        movedNewRtx = moveToParent(newRtx);
        movedOldRtx = moveToParent(oldRtx);

        if (movedNewRtx && movedOldRtx && newRtx.getNodeKey() == oldRtx.getNodeKey()) {
          replaced = true;
        }
      }
      moveTo(newRtx, newKey);
      moveTo(oldRtx, oldKey);

      if (replaced) {
        if (skipSubtrees) {
          final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());

          fireDiff(DiffType.REPLACEDOLD, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
          fireDiff(DiffType.REPLACEDNEW, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
          emitNonStructuralDiff(newRtx, oldRtx, diffDepth, DiffType.REPLACEDOLD);
        } else {
          final long newNodeKey = newRtx.getNodeKey();
          final long oldNodeKey = oldRtx.getNodeKey();
          final Axis oldAxis = new DescendantAxis(oldRtx, IncludeSelf.YES);
          final Axis newAxis = new DescendantAxis(newRtx, IncludeSelf.YES);
          while (oldAxis.hasNext()) {
            oldAxis.nextLong();

            final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());

            fireDiff(DiffType.REPLACEDOLD, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
            emitNonStructuralDiff(newRtx, oldRtx, diffDepth, DiffType.REPLACEDOLD);

            adjustDepth(oldRtx, oldNodeKey, Revision.OLD);
          }

          while (newAxis.hasNext()) {
            newAxis.nextLong();

            final DiffDepth diffDepth = new DiffDepth(depth.getNewDepth(), depth.getOldDepth());

            fireDiff(DiffType.REPLACEDNEW, newRtx.getNodeKey(), oldRtx.getNodeKey(), diffDepth);
            emitNonStructuralDiff(newRtx, oldRtx, diffDepth, DiffType.REPLACEDNEW);

            adjustDepth(newRtx, newNodeKey, Revision.NEW);
          }

          moveTo(newRtx, newNodeKey);
          moveTo(oldRtx, oldNodeKey);

          diff = DiffType.REPLACED;
        }
      }
    }

    return replaced;
  }

  /**
   * Adjust the depth.
   *
   * @param rtx the transaction to simulate moves
   * @param startNodeKey the start node key
   * @param revision revision to iterate over
   */
  private void adjustDepth(final R rtx, final long startNodeKey, final Revision revision) {
    assert rtx != null;
    assert revision != null;
    final long nodeKey = rtx.getNodeKey();
    if (rtx.hasFirstChild()) {
      switch (revision) {
        case NEW -> depth.incrementNewDepth();
        case OLD -> depth.incrementOldDepth();
        default -> {
          // Must not happen.
        }
      }
    } else {
      while (!rtx.hasRightSibling() && rtx.hasParent() && rtx.getNodeKey() != startNodeKey) {
        moveToParent(rtx);
        switch (revision) {
          case NEW -> depth.decrementNewDepth();
          case OLD -> depth.decrementOldDepth();
          default -> {
            // Must not happen.
          }
        }
      }
    }
    moveTo(rtx, nodeKey);
  }

  /**
   * Check for an update of a node.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @return kind of diff
   */
  boolean checkUpdate(final R newRtx, final R oldRtx) {
    if (isFirst) {
      return newRtx.getNodeKey() == oldRtx.getNodeKey();
    }
    return newRtx.getNodeKey() == oldRtx.getNodeKey() && newRtx.getParentKey() == oldRtx.getParentKey()
        && depth.getNewDepth() == depth.getOldDepth();
  }

  /**
   * Check names or values of nodes.
   *
   * @param newRtx read-only transaction on new revision
   * @param oldRtx read-only transaction on old revision
   * @return {@code true} if nodes are "equal" according to their names or values, depending on the
   *         type, {@code false} otherwise
   */
  abstract boolean checkNodeNamesOrValues(R newRtx, R oldRtx);

  /**
   * Get the document node kind.
   *
   * @return the document node kind
   */
  abstract NodeKind documentNode();
}
