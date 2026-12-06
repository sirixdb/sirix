package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.json.ForwardingJsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.SirixDeweyID;

/**
 * Request-owned diff cursor. A borrowed instance can feed the existing plain fragment serializer
 * without adding cancellation branches to the cursor or serializer used by ordinary resource reads.
 */
final class DiffReadCursor implements ForwardingJsonNodeReadOnlyTrx {
  private final JsonNodeReadOnlyTrx reader;
  private final DiffReadWork work;
  private final DiffReadWork.Purpose purpose;
  private boolean closed;

  DiffReadCursor(final JsonNodeReadOnlyTrx reader, final DiffReadWork work, final DiffReadWork.Purpose purpose) {
    this.reader = reader;
    this.work = work;
    this.purpose = purpose;
    work.readerOpened();
  }

  @Override
  public JsonNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
    return reader;
  }

  @Override
  public SirixDeweyID getDeweyID() {
    return reader.getDeweyID();
  }

  @Override
  public boolean moveTo(final long key) {
    work.position(key, purpose, reader);
    return reader.moveTo(key);
  }

  @Override
  public boolean moveToDocumentRoot() {
    work.position(0, purpose, reader);
    return reader.moveToDocumentRoot();
  }

  @Override
  public boolean moveToFirstChild() {
    work.position(reader.getFirstChildKey(), purpose, reader);
    return reader.moveToFirstChild();
  }

  @Override
  public boolean moveToRightSibling() {
    work.position(reader.getRightSiblingKey(), purpose, reader);
    return reader.moveToRightSibling();
  }

  @Override
  public boolean moveToLeftSibling() {
    work.position(reader.getLeftSiblingKey(), purpose, reader);
    return reader.moveToLeftSibling();
  }

  @Override
  public boolean moveToParent() {
    work.position(reader.getParentKey(), purpose, reader);
    return reader.moveToParent();
  }

  @Override
  public void close() {
    if (!closed) {
      closed = true;
      try {
        reader.close();
      } finally {
        work.readerClosed();
      }
    }
  }
}
