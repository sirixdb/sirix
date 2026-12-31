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

  long getNodeKey();
}
