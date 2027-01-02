package io.sirix.query;

import io.brackit.query.jdm.StructuredItem;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;

public interface StructuredDBItem<R extends NodeReadOnlyTrx & NodeCursor> extends StructuredItem {
  /**
   * The transaction this item belongs to, with its cursor on this item. Other items of the query may
   * use the same cursor, so what is read of it has to be read before another item is asked (QRY-930).
   * A closed transaction is returned as it is.
   *
   * @return the transaction, positioned on {@link #getNodeKey()} unless it is closed
   */
  R getTrx();

  /**
   * The transaction this item belongs to, with its cursor wherever the item read last has left it.
   * For what does not depend on the cursor, such as the revision, the reader and the session: a path
   * that serves many rows from an index does not go back to its document for each of them.
   *
   * @return the transaction, positioned anywhere
   */
  default R getTrxUnpositioned() {
    return getTrx();
  }

  long getNodeKey();
}
