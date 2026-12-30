package io.sirix.access.trx.node;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.DeweyIDEncoder;
import io.sirix.node.SirixDeweyID;

public abstract class AbstractDeweyIDManager<W extends NodeTrx & NodeCursor> {

  /** The node transaction. */
  protected final W nodeTrx;

  /** The longest encoded DeweyID a page of the resource can hold. */
  private final int maxIdBytes;
  private final int guaranteedDivisionCount;

  /**
   * Constructor.
   * 
   * @param nodeTrx the node transaction
   * @param maxIdBytes the longest encoded DeweyID a page of the resource can hold
   */
  protected AbstractDeweyIDManager(W nodeTrx, int maxIdBytes) {
    this.nodeTrx = nodeTrx;
    this.maxIdBytes = maxIdBytes;
    this.guaranteedDivisionCount = DeweyIDEncoder.guaranteedDivisionCount(maxIdBytes);
  }

  /**
   * Refuses a DeweyID no page can hold, in the edit that needs it: the commit would fail on it. The
   * edit may already have changed the path summary or the links, so only a rollback is left.
   *
   * @param id the new DeweyID
   * @return {@code id}
   * @throws SirixUsageException if the encoded DeweyID is too long or a division overflowed
   */
  protected final SirixDeweyID requireStorable(final SirixDeweyID id) {
    final int[] divisions = id.getDivisionValues();
    // Counted, not encoded: a move writes most DeweyIDs without ever asking for their byte array.
    if (divisions[divisions.length - 1] >= 0 && DeweyIDEncoder.encodedLength(divisions) <= maxIdBytes) {
      return id;
    }
    throw unstorable(divisions.length);
  }

  /** The node factory will request the encoded bytes, so a deep insert can reuse that encoding. */
  protected final SirixDeweyID requireInsertStorable(final SirixDeweyID id) {
    final int[] divisions = id.getDivisionValues();
    if (divisions[divisions.length - 1] >= 0
        && (divisions.length - 1 <= guaranteedDivisionCount || id.toBytes().length <= maxIdBytes)) {
      return id;
    }
    throw unstorable(divisions.length);
  }

  private SirixUsageException unstorable(final int divisions) {
    final SirixUsageException refusal = new SirixUsageException("The place needs a DeweyID that cannot be stored: "
        + divisions + " divisions, at most " + maxIdBytes + " encoded bytes. Rollback is required.");
    nodeTrx.markRollbackOnly(refusal);
    return refusal;
  }

  /**
   * Get an optional first child {@link SirixDeweyID} reference.
   *
   * @return optional first child {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  public SirixDeweyID newFirstChildID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      if (nodeTrx.hasFirstChild()) {
        nodeTrx.moveToFirstChild();
        id = requireInsertStorable(SirixDeweyID.newBetween(null, nodeTrx.getDeweyID()));
      } else {
        id = requireInsertStorable(nodeTrx.getDeweyID().getNewChildID());
      }
    }
    return id;
  }

  /**
   * Get an optional last child {@link SirixDeweyID} reference.
   *
   * @return optional last child {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  public SirixDeweyID newLastChildID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      if (nodeTrx.hasLastChild()) {
        nodeTrx.moveToLastChild();
        id = requireInsertStorable(SirixDeweyID.newBetween(nodeTrx.getDeweyID(), null));
      } else {
        id = requireInsertStorable(nodeTrx.getDeweyID().getNewChildID());
      }
    }
    return id;
  }

  /**
   * Get an optional left sibling {@link SirixDeweyID} reference.
   *
   * @return optional left sibling {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  public SirixDeweyID newLeftSiblingID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      final SirixDeweyID currID = nodeTrx.getDeweyID();
      if (nodeTrx.hasLeftSibling()) {
        nodeTrx.moveToLeftSibling();
        id = requireInsertStorable(SirixDeweyID.newBetween(nodeTrx.getDeweyID(), currID));
        nodeTrx.moveToRightSibling();
      } else {
        id = requireInsertStorable(SirixDeweyID.newBetween(null, currID));
      }
    }
    return id;
  }

  /**
   * Get an optional right sibling {@link SirixDeweyID} reference.
   *
   * @return optional right sibling {@link SirixDeweyID} reference
   * @throws SirixException if generating an ID fails
   */
  public SirixDeweyID newRightSiblingID() {
    SirixDeweyID id = null;
    if (nodeTrx.storeDeweyIDs()) {
      final SirixDeweyID currID = nodeTrx.getDeweyID();
      if (nodeTrx.hasRightSibling()) {
        nodeTrx.moveToRightSibling();
        id = requireInsertStorable(SirixDeweyID.newBetween(currID, nodeTrx.getDeweyID()));
        nodeTrx.moveToLeftSibling();
      } else {
        id = requireInsertStorable(SirixDeweyID.newBetween(currID, null));
      }
    }
    return id;
  }
}
