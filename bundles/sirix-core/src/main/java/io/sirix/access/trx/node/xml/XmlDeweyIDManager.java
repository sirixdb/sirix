package io.sirix.access.trx.node.xml;

import io.sirix.access.trx.node.AbstractDeweyIDManager;
import io.sirix.api.StorageEngineWriter;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.exception.SirixException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.settings.Fixed;

/**
 * Gives the nodes of an XML resource their DeweyIDs.
 *
 * <p>
 * A commit, a rollback and a revert replace the storage engine writer of the node transaction this
 * manager lives as long as, so the writer is asked for at the start of each operation and never
 * kept.
 */
final class XmlDeweyIDManager extends AbstractDeweyIDManager<InternalXmlNodeTrx> {
  private final InternalXmlNodeTrx nodeTrx;

  public XmlDeweyIDManager(InternalXmlNodeTrx nodeTrx) {
    super(nodeTrx);
    this.nodeTrx = nodeTrx;
  }

  /**
   * Compute the new DeweyIDs of a moved subtree. The cursor has to be on its root, at the new place,
   * and is there again afterwards.
   *
   * @throws SirixException if anything went wrong
   */
  public void computeNewDeweyIDs() {
    final StorageEngineWriter storageEngineWriter = nodeTrx.getStorageEngineWriter();
    final long rootKey = nodeTrx.getNodeKey();
    final SirixDeweyID rootId;
    if (nodeTrx.hasLeftSibling() && nodeTrx.hasRightSibling()) {
      rootId = SirixDeweyID.newBetween(nodeTrx.getLeftSiblingDeweyID(), nodeTrx.getRightSiblingDeweyID());
    } else if (nodeTrx.hasLeftSibling()) {
      rootId = SirixDeweyID.newBetween(nodeTrx.getLeftSiblingDeweyID(), null);
    } else if (nodeTrx.hasRightSibling()) {
      rootId = SirixDeweyID.newBetween(null, nodeTrx.getRightSiblingDeweyID());
    } else {
      rootId = nodeTrx.getParentDeweyID().getNewChildID();
    }

    setDeweyID(storageEngineWriter, rootKey, rootId);
    // A longer DeweyID can move the record to a new page frame: bind the cursor to the new one.
    nodeTrx.moveTo(rootKey);
    if (nodeTrx.isElement()) {
      renumberNamespacesAndAttributes(storageEngineWriter, rootKey, rootId);
    }

    if (nodeTrx.moveToFirstChild()) {
      renumberDescendants(storageEngineWriter);
    }
    nodeTrx.moveTo(rootKey);
  }

  /** The cursor is on the element, before and after. */
  private void renumberNamespacesAndAttributes(final StorageEngineWriter storageEngineWriter, final long elementKey,
      final SirixDeweyID elementId) {
    SirixDeweyID id = null;
    for (int i = 0, count = nodeTrx.getNamespaceCount(); i < count; i++) {
      nodeTrx.moveToNamespace(i);
      id = id == null
          ? elementId.getNewNamespaceID()
          : SirixDeweyID.newBetween(id, null);
      setDeweyID(storageEngineWriter, nodeTrx.getNodeKey(), id);
      nodeTrx.moveTo(elementKey);
    }

    id = null;
    for (int i = 0, count = nodeTrx.getAttributeCount(); i < count; i++) {
      nodeTrx.moveToAttribute(i);
      id = id == null
          ? elementId.getNewAttributeID()
          : SirixDeweyID.newBetween(id, null);
      setDeweyID(storageEngineWriter, nodeTrx.getNodeKey(), id);
      nodeTrx.moveTo(elementKey);
    }
  }

  /**
   * The cursor is on the first child of the moved node. In level order a parent comes before what is
   * below it, and the namespaces of one element, its attributes and its children are three
   * uninterrupted runs. So a node either continues the run of the node before it or starts one below
   * its parent. Neighbouring runs of the same kind can belong to different elements.
   */
  private void renumberDescendants(final StorageEngineWriter storageEngineWriter) {
    long previousParentKey = Fixed.NULL_NODE_KEY.getStandardProperty();
    NodeKind previousRun = null;
    SirixDeweyID id = null;

    final var axis = LevelOrderAxis.newBuilder(nodeTrx).includeNonStructuralNodes().includeSelf().build();
    while (axis.hasNext()) {
      final long nodeKey = axis.nextLong();
      final long parentKey = nodeTrx.getParentKey();
      final NodeKind run = nodeTrx.isAttribute()
          ? NodeKind.ATTRIBUTE
          : nodeTrx.isNamespace()
              ? NodeKind.NAMESPACE
              : NodeKind.ELEMENT;

      if (parentKey == previousParentKey && run == previousRun) {
        id = SirixDeweyID.newBetween(id, null);
      } else {
        final SirixDeweyID parentId = nodeTrx.getParentDeweyID();
        id = switch (run) {
          case ATTRIBUTE -> parentId.getNewAttributeID();
          case NAMESPACE -> parentId.getNewNamespaceID();
          default -> parentId.getNewChildID();
        };
      }

      setDeweyID(storageEngineWriter, nodeKey, id);
      previousParentKey = parentKey;
      previousRun = run;
    }
  }

  /**
   * Get an optional namespace {@link SirixDeweyID} reference.
   *
   * @return optional namespace {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  SirixDeweyID newNamespaceID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      if (nodeTrx.hasNamespaces()) {
        nodeTrx.moveToNamespace(nodeTrx.getNamespaceCount() - 1);
        id = SirixDeweyID.newBetween(nodeTrx.getDeweyID(), null);
        nodeTrx.moveToParent();
      } else {
        id = nodeTrx.getDeweyID().getNewNamespaceID();
      }
    }
    return id;
  }

  /**
   * Get an optional attribute {@link SirixDeweyID} reference.
   *
   * @return optional attribute {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  SirixDeweyID newAttributeID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      if (nodeTrx.hasAttributes()) {
        nodeTrx.moveToAttribute(nodeTrx.getAttributeCount() - 1);
        id = SirixDeweyID.newBetween(nodeTrx.getDeweyID(), null);
        nodeTrx.moveToParent();
      } else {
        id = nodeTrx.getDeweyID().getNewAttributeID();
      }
    }
    return id;
  }

  private static void setDeweyID(final StorageEngineWriter storageEngineWriter, final long nodeKey,
      final SirixDeweyID id) {
    final Node node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    node.setDeweyID(id);
    if (node instanceof FlyweightNode fn && fn.isWriteSingleton() && fn.getOwnerPage() != null) {
      return; // Bound write singleton: the setter already wrote to the page.
    }
    // Ensure the mutated record is stored in the TIL's modified page.
    storageEngineWriter.persistRecord(node, IndexType.DOCUMENT, -1);
  }
}
