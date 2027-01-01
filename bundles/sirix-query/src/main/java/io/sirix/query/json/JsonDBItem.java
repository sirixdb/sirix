package io.sirix.query.json;

import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.UpdatableJsonItem;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.StructuredDBItem;

public interface JsonDBItem extends UpdatableJsonItem, StructuredDBItem<JsonNodeReadOnlyTrx> {
  JsonResourceSession getResourceSession();

  /**
   * The transaction this item belongs to, with its cursor on this item unless it is closed. Other
   * items of the query may use the same cursor (QRY-930).
   *
   * @return the transaction
   */
  JsonNodeReadOnlyTrx getTrx();

  long getNodeKey();

  JsonDBCollection getCollection();

  /**
   * Default implementation of replaceValue that navigates to parent and performs replacement. This
   * enables the use of sdb:select-item with replace expressions.
   * 
   * If the source document is from a historical revision, the write transaction is reverted to that
   * revision before applying the change, enabling branching from history.
   */
  @Override
  default void replaceValue(Sequence newValue) {
    final Sequence content = ContentOfWriter.detached(getTrxUnpositioned(), newValue);
    final JsonNodeTrx wtx = StoredItems.writerOn(getTrxUnpositioned(), getNodeKey(), getCollection());
    if (wtx != null) {
      JsonItemSequence.replaceValue(wtx, content, getCollection());
    }
  }

  /**
   * Default implementation of delete that removes this item from its parent. This enables the use of
   * sdb:select-item with delete expressions.
   * 
   * If the source document is from a historical revision, the write transaction is reverted to that
   * revision before applying the change, enabling branching from history.
   */
  @Override
  default void delete() {
    final JsonNodeTrx wtx = StoredItems.writerOn(getTrxUnpositioned(), getNodeKey(), getCollection());
    if (wtx != null) {
      wtx.remove();
    }
  }
}
