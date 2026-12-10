package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import org.jspecify.annotations.Nullable;

public abstract class AbstractNodeHashing<N extends ImmutableNode, T extends NodeCursor & NodeReadOnlyTrx> {

  /**
   * Prime for computing the hash.
   */
  private static final long PRIME = 77081L;

  /**
   * The hash type.
   */
  private final HashType hashType;

  /**
   * The node read-only trx.
   */
  protected final T nodeReadOnlyTrx;

  /**
   * The storage engine writer.
   */
  private final StorageEngineWriter storageEngineWriter;

  /**
   * {@code true} if bulk inserting is enabled, {@code false} otherwise
   */
  private boolean bulkInsert;

  private boolean autoCommit;

  /**
   * Count maintenance of the owning transaction; it works only where no hash walk carries the counts
   * (counts stored, hash kind NONE). Set by the transaction right after construction.
   */
  private DescendantCountMaintenance countMaintenance;

  private final BytesOut<?> bytes = Bytes.elasticOffHeapByteBuffer();

  /**
   * Constructor.
   *
   * @param resourceConfig the resource configuration
   * @param nodeReadOnlyTrx the internal read-only node trx
   * @param storageEngineWriter the storage engine writer
   */
  protected AbstractNodeHashing(final ResourceConfiguration resourceConfig, final T nodeReadOnlyTrx,
      final StorageEngineWriter storageEngineWriter) {
    this.hashType = resourceConfig.hashType;
    this.nodeReadOnlyTrx = nodeReadOnlyTrx;
    this.storageEngineWriter = storageEngineWriter;
  }

  public void setBulkInsert(final boolean value) {
    this.bulkInsert = value;
  }

  public void setAutoCommit(final boolean value) {
    this.autoCommit = value;
  }

  public boolean isAutoCommit() {
    return autoCommit;
  }

  /**
   * Adapting the structure with a hash for all ancestors only with insert. Uses the current cursor
   * position as the start node. With hash kind NONE this maintains the ancestors' descendant counts
   * alone, so a counted resource without hashes is served by the same call; the subtree's parent and
   * size are then taken from the cursor, which the caller has just placed on the subtree's root.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithAdd() {
    if (!bulkInsert || autoCommit) {
      switch (hashType) {
        case ROLLING -> rollingAdd(nodeReadOnlyTrx.getNodeKey());
        case NONE -> countsAddAtCursor();
      }
    }
  }

  /**
   * Adapting the structure with a hash for all ancestors after the insert of one record that has no
   * descendants yet: a leaf or an empty container the transaction has just created below
   * {@code parentKey}. The cursor need not stand on it. With hash kind NONE this adds the one record
   * to the ancestors' descendant counts without reading it back.
   *
   * @param nodeKey the key of the created record
   * @param parentKey the key of its parent
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithAddedLeaf(final long nodeKey, final long parentKey) {
    if (!bulkInsert || autoCommit) {
      switch (hashType) {
        case ROLLING -> rollingAdd(nodeKey);
        case NONE -> countsAddLeaf(parentKey);
      }
    }
  }

  /**
   * Adapting the structure with a hash for all ancestors only with remove. With hash kind NONE this
   * maintains the ancestors' descendant counts alone, as the insert counterpart does; the removed
   * subtree's parent and size are taken from the cursor, which stands on the subtree's root.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithRemove() {
    if (!bulkInsert || autoCommit) {
      switch (hashType) {
        case ROLLING -> rollingRemove();
        case NONE -> countsRemoveAtCursor();
      }
    }
  }

  /**
   * Adapting the structure with a hash for all ancestors only with update.
   *
   * @param oldHash pOldHash to be removed
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashedWithUpdate(final long oldHash) {
    if (!bulkInsert || autoCommit) {
      switch (hashType) {
        case ROLLING -> rollingUpdate(oldHash);
        case NONE -> {
        }
      }
    }
  }

  protected abstract StructNode getStructuralNode();

  /**
   * The record at the cursor as a live view when it is a structural node, without a snapshot.
   *
   * @return the view, or {@code null} at an attribute or a namespace
   */
  protected abstract @Nullable StructNode structuralNodeViewOrNull();

  /**
   * Binds the owning transaction's count maintenance.
   *
   * @param countMaintenance the transaction's count maintenance
   */
  public void setCountMaintenance(final DescendantCountMaintenance countMaintenance) {
    this.countMaintenance = countMaintenance;
  }

  /**
   * Counts without hashes, insert: the subtree at the cursor joined its parent's chain. Attributes
   * and namespaces are not counted (TXN-901) and report nothing.
   */
  private void countsAddAtCursor() {
    final DescendantCountMaintenance counts = countMaintenance;
    if (counts == null || !counts.isEnabled()) {
      return;
    }
    final StructNode subtreeRoot = structuralNodeViewOrNull();
    if (subtreeRoot != null) {
      // Read before anything else touches a record: the view is live and not ours to keep.
      final long parentKey = subtreeRoot.getParentKey();
      final long descendantCount = subtreeRoot.getDescendantCount();
      counts.add(storageEngineWriter, parentKey, descendantCount + 1);
    }
  }

  /**
   * Counts without hashes, insert: one created record without descendants joined its parent's chain.
   */
  private void countsAddLeaf(final long parentKey) {
    final DescendantCountMaintenance counts = countMaintenance;
    if (counts == null || !counts.isEnabled()) {
      return;
    }
    counts.add(storageEngineWriter, parentKey, 1);
  }

  /** Counts without hashes, remove: the subtree at the cursor leaves its parent's chain. */
  private void countsRemoveAtCursor() {
    final DescendantCountMaintenance counts = countMaintenance;
    if (counts == null || !counts.isEnabled()) {
      return;
    }
    final StructNode subtreeRoot = structuralNodeViewOrNull();
    if (subtreeRoot != null) {
      final long parentKey = subtreeRoot.getParentKey();
      final long descendantCount = subtreeRoot.getDescendantCount();
      counts.add(storageEngineWriter, parentKey, -(descendantCount + 1));
    }
  }

  private void persistNode(final Node node) {
    // Ensure the mutated node is stored in the TIL's modified page.
    storageEngineWriter.persistRecord(node, IndexType.DOCUMENT, -1);
  }

  /**
   * Adapting the structure with a rolling hash for all ancestors only with update.
   *
   * @param oldHash pOldHash to be removed
   * @throws SirixIOException if anything weird happened
   */
  /**
   * Adapt the rolling hash of all ancestors after an in-place value UPDATE.
   *
   * <p>
   * CHAINS PER LEVEL, exactly like rollingAdd/rollingRemove: each ancestor's delta is its own CHILD's
   * (old, new) hash pair, so the change scales by PRIME per level (parent by PRIME·Δ, grandparent by
   * PRIME²·Δ, …). The previous code applied the LEAF's (oldHash, newHash) pair to every ancestor —
   * under-propagating at higher levels — so update-adapted ancestor hashes did not equal what an
   * equivalent remove+insert or a fresh recompute produces, weakening the "equal hash ⇒ equal
   * subtree" invariant the hashed diff relies on. (Pre-release, V0: stored hashes are recomputed by
   * this same convention on the next write of each node; the test corpus's expected hashes were
   * updated to the corrected values.)
   */
  private void rollingUpdate(final long oldHash) {
    long currentKey = nodeReadOnlyTrx.getNodeKey();
    final Node newNode = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
    final long newNodeKey = newNode.getNodeKey();
    final long newHash = newNode.computeHash(bytes);
    long childOldHash = oldHash;
    long childNewHash = newHash;
    long resultNew;

    // go the path to the root — track position via local key to avoid moveTo allocations
    do {
      final Node node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      if (node.getNodeKey() == newNodeKey) {
        resultNew = newHash;
      } else {
        final long ancestorOldHash = node.getHash();
        resultNew = ancestorOldHash - childOldHash * PRIME + childNewHash * PRIME;
        childOldHash = ancestorOldHash;
        childNewHash = resultNew;
      }
      node.setHash(resultNew);
      persistNode(node);
      currentKey = node.getParentKey();
    } while (currentKey >= 0);

    nodeReadOnlyTrx.moveTo(newNodeKey);
  }

  /**
   * Adapting the structure with a rolling hash for all ancestors only with remove.
   */
  private void rollingRemove() {
    final Node startNode =
        storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
    final long startNodeKey = startNode.getNodeKey();
    // Capture all needed values from startNode before any subsequent prepareRecordForModification
    // calls, which may return the same write-path singleton and overwrite startNode's fields.
    final long startParentKey = startNode.getParentKey();
    final boolean startNodeIsStruct = startNode instanceof StructNode;
    final long startDescendantCount = startNodeIsStruct
        ? ((StructNode) startNode).getDescendantCount()
        : 0;
    long hashToRemove = startNode.getHash() == 0L
        ? startNode.computeHash(bytes)
        : startNode.getHash();
    long hashToAdd = 0;
    long newHash;
    // go the path to the root — track position via local key to avoid moveTo allocations
    long currentKey = nodeReadOnlyTrx.getNodeKey();
    do {
      final Node node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      if (node.getNodeKey() == startNodeKey) {
        // the hash for the start node is always 0
        newHash = 0L;
      } else if (node.getNodeKey() == startParentKey) {
        // the parent node is just removed
        newHash = node.getHash() - hashToRemove * PRIME;
        hashToRemove = node.getHash();
        if (startNodeIsStruct) {
          setRemoveDescendants(startDescendantCount, node);
        }
      } else {
        // the ancestors are all touched regarding the modification
        newHash = node.getHash() - hashToRemove * PRIME;
        newHash = newHash + hashToAdd * PRIME;
        hashToRemove = node.getHash();
        if (startNodeIsStruct) {
          setRemoveDescendants(startDescendantCount, node);
        }
      }
      node.setHash(newHash);
      persistNode(node);
      hashToAdd = newHash;
      currentKey = node.getParentKey();
    } while (currentKey >= 0);

    nodeReadOnlyTrx.moveTo(startNodeKey);
  }

  /**
   * Set new descendant count of ancestor after a remove-operation.
   *
   * @param startDescendantCount the descendant count of the removed node (pre-captured as local)
   * @param ancestorNode the ancestor node to update (from prepareRecordForModification)
   */
  private void setRemoveDescendants(final long startDescendantCount, final Node ancestorNode) {
    if (ancestorNode instanceof StructNode structAncestor) {
      final long count = structAncestor.getDescendantCount();
      final long updated = count - startDescendantCount - 1;
      if (updated < 0) {
        throw negativeCount(ancestorNode.getNodeKey(), count, updated - count);
      }
      structAncestor.setDescendantCount(updated);
    }
  }

  /**
   * The refusal of a count below zero (TXN-902), raised through the owning transaction's count
   * maintenance so that every refusal, whichever walk carries the counts, marks that transaction
   * rollback-only. The transaction binds its maintenance right after constructing this hashing and
   * again after every reinstantiation, so a hash walk always has one.
   *
   * @param key the container whose count would become negative
   * @param count its stored count
   * @param delta the change asked for
   * @return the failure to throw
   */
  public final IllegalStateException negativeCount(final long key, final long count, final long delta) {
    return countMaintenance.refuseNegative(key, count, delta);
  }

  /**
   * Adapting the structure with a rolling hash for all ancestors only with insert.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  private void rollingAdd(final long startNodeKey) {
    // Position cursor on start node — needed for getStructuralNode().getDescendantCount()
    // and to restore position at end. The caller eliminated the moveTo before adaptForInsert
    // which is the bigger win (adaptForInsert is called unconditionally; rollingAdd only
    // when hashing is enabled).
    nodeReadOnlyTrx.moveTo(startNodeKey);
    // start with hash to add — startNodeKey passed directly
    final Node startNode = storageEngineWriter.prepareRecordForModification(startNodeKey, IndexType.DOCUMENT, -1);
    // Capture all needed values from startNode before any subsequent prepareRecordForModification
    // calls, which may return the same write-path singleton and overwrite startNode's fields.
    final long startParentKey = startNode.getParentKey();
    final NodeKind startNodeKind = startNode.getKind();
    final boolean startIsStruct = startNode instanceof StructNode;
    final long oldDescendantCount = getStructuralNode().getDescendantCount();
    final long descendantCount = oldDescendantCount == 0
        ? 1
        : oldDescendantCount + 1;
    bytes.clear();
    long hashToAdd;
    long newHash;
    long possibleOldHash = 0L;

    long currentKey;
    if (isValueNode(startNodeKind)) {
      hashToAdd = startNode.computeHash(bytes);
      // Set hash on value node so it can be serialized with metadata
      final Node valueNode = storageEngineWriter.prepareRecordForModification(startNodeKey, IndexType.DOCUMENT, -1);
      valueNode.setHash(hashToAdd);
      persistNode(valueNode);
      currentKey = startParentKey;
    } else {
      if (startNode.getHash() == 0L) {
        hashToAdd = startNode.computeHash(bytes);
        startNode.setHash(hashToAdd);
        persistNode(startNode);
      } else {
        hashToAdd = startNode.getHash();
      }
      currentKey = startNodeKey;
    }

    // go the path to the root — track position via local key to avoid moveTo allocations
    Node node;
    long nodeParentKey;
    do {
      node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      nodeParentKey = node.getParentKey();
      if (node.getNodeKey() == startNodeKey) {
        // first, take the hashcode of the node only
        newHash = hashToAdd;
      } else if (node.getNodeKey() == startParentKey) {
        // at the parent level, just add the node
        final long newMultipliedHash = hashToAdd * PRIME;
        possibleOldHash = node.getHash();
        newHash = possibleOldHash + newMultipliedHash;
        hashToAdd = newHash;
        setAddDescendants(startIsStruct, node, descendantCount);
      } else {
        // at the rest, remove the existing old key for this element and add the new one
        final long oldMultipliedHash = possibleOldHash * PRIME;
        final long newMultipliedHash = hashToAdd * PRIME;
        newHash = node.getHash() - oldMultipliedHash + newMultipliedHash;
        hashToAdd = newHash;
        possibleOldHash = node.getHash();
        setAddDescendants(startIsStruct, node, descendantCount);
      }
      node.setHash(newHash);
      persistNode(node);
      currentKey = nodeParentKey;
    } while (currentKey >= 0);
    nodeReadOnlyTrx.moveTo(startNodeKey);
  }

  private static boolean isValueNode(final NodeKind kind) {
    return kind == NodeKind.STRING_VALUE || kind == NodeKind.BOOLEAN_VALUE || kind == NodeKind.NUMBER_VALUE
        || kind == NodeKind.NULL_VALUE || kind == NodeKind.ATTRIBUTE || kind == NodeKind.TEXT
        || kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION;
  }

  /**
   * Add a hash and descendant count from a pre-captured start node to the current parent. Values are
   * pre-captured to avoid singleton aliasing — the start node's singleton may be overwritten by
   * prepareRecordForModification for the parent.
   *
   * @param hashToAdd pre-computed hash of the start node
   * @param startIsStruct whether the start node is a StructNode
   * @param startDescendantCount descendant count of the start node (only used if startIsStruct)
   */
  public void addParentHash(final long hashToAdd, final boolean startIsStruct, final long startDescendantCount) {
    switch (hashType) {
      case ROLLING:
        final Node parentNode =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        final long hash = parentNode.getHash();
        parentNode.setHash(hash + hashToAdd * PRIME);
        if (startIsStruct && parentNode instanceof StructNode parentStruct) {
          parentStruct.setDescendantCount(parentStruct.getDescendantCount() + startDescendantCount + 1);
        }
        persistNode(parentNode);
        break;
      case NONE:
      default:
    }
  }

  /**
   * Add a hash and the descendant count. Called during postorder traversal to compute hashes from
   * leaves to root.
   */
  public void addHashAndDescendantCount() {
    switch (hashType) {
      case ROLLING -> {
        // Setup.
        final Node startNode =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        final long startNodeKey = startNode.getNodeKey();
        // Capture all needed values from startNode before any subsequent prepareRecordForModification
        // calls, which may return the same write-path singleton and overwrite startNode's fields.
        final boolean startHasParent = startNode.hasParent();
        final long startParentKey = startNode.getParentKey();
        final boolean startIsStruct = startNode instanceof StructNode;
        final long oldDescendantCount = getStructuralNode().getDescendantCount();
        final long descendantCount = oldDescendantCount == 0
            ? 1
            : oldDescendantCount + 1;

        // Set start node's hash.
        // If hash is already set (from child processing), use it as-is.
        // The parent's computeHash() was already added when the first child was processed.
        // If hash is 0 (leaf node), compute it now.
        long hashToAdd = startNode.getHash() == 0L
            ? startNode.computeHash(bytes)
            : startNode.getHash(); // Already includes own data hash from child processing
        Node node =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        node.setHash(hashToAdd);
        persistNode(node);

        // Set parent node's hash.
        if (startHasParent) {
          nodeReadOnlyTrx.moveTo(startParentKey);
          node = storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
          final long currentNodeHash = node.getHash();
          // If parent's hash is 0, initialize with its own data hash.
          // Otherwise, use existing hash (which already includes parent's data hash).
          long hash = currentNodeHash == 0L
              ? node.computeHash(bytes)
              : currentNodeHash;
          node.setHash(hash + hashToAdd * PRIME);

          setAddDescendants(startIsStruct, node, descendantCount);
          persistNode(node);
        }
        nodeReadOnlyTrx.moveTo(startNodeKey);
      }
      case NONE -> {
      }
    }
  }

  /**
   * Set new descendant count of ancestor after an add-operation.
   *
   * @param startIsStruct whether the start node is a StructNode (pre-captured as local)
   * @param nodeToModify node to modify
   * @param descendantCount the descendantCount to add
   */
  private static void setAddDescendants(final boolean startIsStruct, final Node nodeToModify,
      final long descendantCount) {
    assert nodeToModify != null;
    if (startIsStruct && nodeToModify instanceof StructNode node) {
      final long oldDescendantCount = node.getDescendantCount();
      node.setDescendantCount(oldDescendantCount + descendantCount);
    }
  }

  /**
   * Returns the shared bytes buffer used for hash computation. Exposed for callers that need to
   * pre-compute hashes before traversal.
   */
  public BytesOut<?> getBytes() {
    return bytes;
  }

  public boolean isBulkInsert() {
    return bulkInsert;
  }

}
