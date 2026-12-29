package io.sirix.access.trx.node.xml;

import io.sirix.access.trx.node.AbstractDeweyIDManager;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.exception.SirixException;
import io.sirix.index.IndexType;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.xml.ElementNode;

/**
 * Lives as long as its transaction, so it asks for the storage writer each time: every commit
 * replaces it.
 */
final class XmlDeweyIDManager extends AbstractDeweyIDManager<InternalXmlNodeTrx> {
  private final InternalXmlNodeTrx nodeTrx;

  public XmlDeweyIDManager(InternalXmlNodeTrx nodeTrx) {
    super(nodeTrx);
    this.nodeTrx = nodeTrx;
  }

  /**
   * Compute the new DeweyIDs.
   *
   * @throws SirixException if anything went wrong
   */
  public void computeNewDeweyIDs() {
    SirixDeweyID id;
    if (nodeTrx.hasLeftSibling() && nodeTrx.hasRightSibling()) {
      id = SirixDeweyID.newBetween(nodeTrx.getLeftSiblingDeweyID(), nodeTrx.getRightSiblingDeweyID());
    } else if (nodeTrx.hasLeftSibling()) {
      id = SirixDeweyID.newBetween(nodeTrx.getLeftSiblingDeweyID(), null);
    } else if (nodeTrx.hasRightSibling()) {
      id = SirixDeweyID.newBetween(null, nodeTrx.getRightSiblingDeweyID());
    } else {
      id = nodeTrx.getParentDeweyID().getNewChildID();
    }

    final long nodeKey = nodeTrx.getNodeKey();

    final StructNode root =
        nodeTrx.getStorageEngineWriter().prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    root.setDeweyID(id);
    persistUpdatedRecord(root);

    adaptNonStructuralNodes(root);

    if (root.hasFirstChild()) {
      nodeTrx.moveTo(root.getFirstChildKey());

      // The walk reaches siblings from left to right, so the left one already has its new ID. Attributes
      // and namespaces
      // are left to their element: the walk would mix those of all elements of a level.
      final var axis = LevelOrderAxis.newBuilder(nodeTrx).includeSelf().build();
      while (axis.hasNext()) {
        axis.nextLong();
        final SirixDeweyID deweyID = nodeTrx.hasLeftSibling()
            ? SirixDeweyID.newBetween(nodeTrx.getLeftSiblingDeweyID(), null)
            : nodeTrx.getParentDeweyID().getNewChildID();

        final Node node =
            nodeTrx.getStorageEngineWriter().prepareRecordForModification(nodeTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        node.setDeweyID(deweyID);
        persistUpdatedRecord(node);

        adaptNonStructuralNodes(node);
      }
    }
    nodeTrx.moveTo(nodeKey);
  }

  public void adaptNonStructuralNodes(DataRecord root) {
    if (nodeTrx.isElement()) {
      final ElementNode element = (ElementNode) root;
      for (int i = 0, attLength = element.getAttributeCount(); i < attLength; i++) {
        SirixDeweyID deweyID;
        if (i == 0) {
          nodeTrx.moveToAttribute(i);
          deweyID = nodeTrx.getParentDeweyID().getNewAttributeID();
        } else {
          nodeTrx.moveToAttribute(i - 1);
          deweyID = SirixDeweyID.newBetween(nodeTrx.getDeweyID(), null);
        }
        nodeTrx.moveToParent();
        nodeTrx.moveToAttribute(i);

        final Node node =
            nodeTrx.getStorageEngineWriter().prepareRecordForModification(nodeTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        node.setDeweyID(deweyID);
        persistUpdatedRecord(node);

        nodeTrx.moveToParent();
      }

      for (int i = 0, nspLength = element.getNamespaceCount(); i < nspLength; i++) {
        SirixDeweyID deweyID;
        if (i == 0) {
          nodeTrx.moveToNamespace(i);
          deweyID = nodeTrx.getParentDeweyID().getNewNamespaceID();
        } else {
          nodeTrx.moveToNamespace(i - 1);
          deweyID = SirixDeweyID.newBetween(nodeTrx.getDeweyID(), null);
        }
        nodeTrx.moveToParent();
        nodeTrx.moveToNamespace(i);

        final Node node =
            nodeTrx.getStorageEngineWriter().prepareRecordForModification(nodeTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        node.setDeweyID(deweyID);
        persistUpdatedRecord(node);

        nodeTrx.moveToParent();
      }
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

  private void persistUpdatedRecord(final DataRecord record) {
    if (record instanceof FlyweightNode fn && fn.isWriteSingleton() && fn.getOwnerPage() != null) {
      return; // Bound write singleton — mutations already on heap via inlined setters
    }
    // Ensure the mutated record is stored in the TIL's modified page.
    nodeTrx.getStorageEngineWriter().persistRecord(record, IndexType.DOCUMENT, -1);
  }

}
