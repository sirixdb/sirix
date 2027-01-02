package io.sirix.access.trx.node.xml;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeHashing;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.index.name.NameHash;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;

import java.util.Arrays;

final class XmlNodeHashing extends AbstractNodeHashing<ImmutableXmlNode, XmlNodeReadOnlyTrx> {

  private final InternalXmlNodeReadOnlyTrx nodeReadOnlyTrx;

  // One reusable frame per open element. Frame zero collects the forest at its existing parent.
  private static final int COUNT = 1;
  private static final int HASH_SUM = 2;
  private static final int FRAME = 3;
  private long[] open;
  private int top;
  private long boundaryOwnHash;

  /**
   * Constructor.
   *
   * @param resourceConfig the resource configuration
   * @param nodeReadOnlyTrx the internal read-only node trx
   * @param storageEngineWriter the storage engine writer
   */
  XmlNodeHashing(final ResourceConfiguration resourceConfig, final InternalXmlNodeReadOnlyTrx nodeReadOnlyTrx,
      final StorageEngineWriter storageEngineWriter) {
    super(resourceConfig, nodeReadOnlyTrx, storageEngineWriter);
    this.nodeReadOnlyTrx = nodeReadOnlyTrx;
  }

  @Override
  protected StructNode getStructuralNode() {
    return nodeReadOnlyTrx.getStructuralNode();
  }

  boolean maintainsLinks() {
    return hashType == HashType.ROLLING && !isRefreshingOwnHashes();
  }

  private boolean streaming() {
    return isBulkInsert() && !isAutoCommit();
  }

  /** Only the first imported root needs the insertion parent's original fields. */
  long beforeRelink(final StructNode parent) {
    if (top != 0) {
      return 0;
    }
    // A virgin document has no stored contribution yet. An emptied document does.
    return parent.getKind() == NodeKind.XML_DOCUMENT && !parent.hasFirstChild() && parent.getHash() == 0
        ? 0
        : parent.computeHash(getBytes());
  }

  /** Replace the neighbour's own part while the pointer update already has it bound. */
  long relinkLeft(final StructNode neighbour, final long leftKey) {
    final long before = neighbour.computeHash(getBytes());
    neighbour.setLeftSiblingKey(leftKey);
    final long delta = neighbour.computeHash(getBytes()) - before;
    if (!isValueNode(neighbour.getKind())) {
      neighbour.setHash(neighbour.getHash() + delta);
    }
    return delta;
  }

  /** Fold a structural insert or removal into its parent and each ancestor once (TXN-909). */
  void applyChange(final long parentKey, final long parentBefore, final long sizeDelta, final long childDelta) {
    long key = parentKey;
    long carry = childDelta;
    do {
      final StructNode node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
      final long before = key == parentKey
          ? parentBefore
          : node.computeHash(getBytes());
      final long count = node.getDescendantCount();
      if (count + sizeDelta < 0) {
        throw negativeCount(key, count, sizeDelta);
      }
      node.setDescendantCount(count + sizeDelta);
      carry = PRIME * carry + node.computeHash(getBytes()) - before;
      node.setHash(node.getHash() + carry);
      persistIfDetached(node);
      key = node.getParentKey();
    } while (key >= 0);
  }

  /**
   * The name part a removal takes off the ancestors, read while the record has its name.
   *
   * @param node the record to remove
   * @return the part, or 0 without hashes and for a record that stores its whole hash
   */
  long namePartOfRemoved(final Node node) {
    return hashType == HashType.ROLLING
        ? namePartOfLeaf(node)
        : 0L;
  }

  /**
   * The hash the ancestors of a record hold for it.
   *
   * @param key the record
   * @param namePart its {@linkplain #namePartOfLeaf name part}, read before its name was released
   */
  long removedHash(final long key, final long namePart) {
    final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    return node.getHash() + namePart;
  }

  void inserted(final long key, final NodeKind kind, final long parentKey, final long parentBefore,
      final long neighbourDelta) {
    if (!streaming()) {
      applyChange(parentKey, parentBefore, 1, initialHash(key) + neighbourDelta);
      return;
    }
    if (top == 0) {
      boundaryOwnHash = parentBefore;
      push(parentKey);
    }
    // Shredding is in document order. The next sibling closes all intervening elements.
    while (open[top - FRAME] != parentKey) {
      if (top == FRAME) {
        throw new IllegalStateException("XML import left its insertion parent");
      }
      closeElement();
    }
    open[top - FRAME + HASH_SUM] += neighbourDelta;
    if (kind == NodeKind.ELEMENT) {
      push(key);
    } else {
      open[top - FRAME + HASH_SUM] += initialHash(key);
      open[top - FRAME + COUNT]++;
    }
  }

  private long initialHash(final long key) {
    final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    final long hash = node.computeHash(getBytes()) + NameHash.partOf(storageEngineWriter, node);
    if (!isValueNode(node.getKind())) {
      node.setHash(hash);
    }
    return hash;
  }

  /** Attributes and namespaces contribute a hash but no structural count. */
  void insertedNonStructural(final long key) {
    if (hashType == HashType.ROLLING && streaming()) {
      open[top - FRAME + HASH_SUM] += initialHash(key);
    } else {
      adaptHashesWithAdd(key);
    }
  }

  private void push(final long key) {
    if (open == null) {
      open = new long[16 * FRAME];
    } else if (top == open.length) {
      open = Arrays.copyOf(open, top * 2);
    }
    open[top] = key;
    open[top + COUNT] = 0;
    open[top + HASH_SUM] = 0;
    top += FRAME;
  }

  private void closeElement() {
    top -= FRAME;
    final StructNode element = storageEngineWriter.prepareRecordForModification(open[top], IndexType.DOCUMENT, -1);
    final long descendants = open[top + COUNT];
    if (descendants != 0) {
      element.setDescendantCount(descendants);
    }
    final long hash = element.computeHash(getBytes()) + NameHash.partOf(storageEngineWriter, element)
        + PRIME * open[top + HASH_SUM];
    element.setHash(hash);
    persistIfDetached(element);
    open[top - FRAME + COUNT] += descendants + 1;
    open[top - FRAME + HASH_SUM] += hash;
  }

  /** All roots, including leading comments and PIs, share one walk to the document root. */
  void finishImport() {
    if (top == 0) {
      return;
    }
    while (top > FRAME) {
      closeElement();
    }
    applyChange(open[0], boundaryOwnHash, open[COUNT], open[HASH_SUM]);
    top = 0;
  }
}
