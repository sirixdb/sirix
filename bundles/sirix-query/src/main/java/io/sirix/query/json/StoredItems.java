package io.sirix.query.json;

import io.brackit.query.QueryException;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.function.jn.JNFun;
import org.jspecify.annotations.Nullable;

/** What the arrays and objects of a stored document have in common: their writer. */
final class StoredItems {

  private StoredItems() {}

  /**
   * The writer for an update of an item, standing on the item (QRY-950). It works on the revision
   * that the item was read from: if that is not the one the writer builds on, the writer is reverted
   * to it first, once for all updates of a query.
   *
   * @param reader the transaction the item was read with
   * @param nodeKey the node of the item
   * @param collection the collection of the item
   * @return the writer, or {@code null} if an update before this one has removed the item, so that
   *         this one has no effect
   * @throws QueryException if the writer holds changes of another revision, which a revert would drop
   */
  static @Nullable JsonNodeTrx writerOn(final JsonNodeReadOnlyTrx reader, final long nodeKey,
      final JsonDBCollection collection) {
    final JsonResourceSession session = reader.getResourceSession();
    final JsonNodeTrx writer = session.getNodeTrx().orElseGet(session::beginNodeTrx);
    final JsonDBStore store = collection.getJsonDBStore();
    if (store != null) {
      store.registerWriteSession(session);
    }
    if (!(reader instanceof JsonNodeTrx)) {
      final int revision = reader.getRevisionNumber();
      final int base = writer.getStorageEngineWriter().getRevisionToRepresent();
      if (revision != base) {
        if (writer.hasUncommittedChanges()) {
          throw new QueryException(JNFun.ERR_UPDATES_OF_TWO_REVISIONS,
              "An update of revision %s of the resource '%s' cannot be combined with uncommitted changes of revision %s.",
              revision, session.getResourceConfig().getName(), base);
        }
        writer.revertTo(revision);
      }
    }
    return writer.moveTo(nodeKey)
        ? writer
        : null;
  }
}
