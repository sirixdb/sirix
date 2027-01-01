package io.sirix.query.json;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import org.jspecify.annotations.Nullable;

/** What the arrays and objects of a stored document have in common: their writer. */
final class StoredItems {

  private StoredItems() {}

  /**
   * The writer for an update of an item, standing on the item (QRY-950). It is reverted to the
   * revision that the item was read from, if that is not the newest one.
   *
   * @param reader the transaction the item was read with
   * @param nodeKey the node of the item
   * @param collection the collection of the item
   * @return the writer, or {@code null} if an update before this one has removed the item, so that
   *         this one has no effect
   */
  static @Nullable JsonNodeTrx writerOn(final JsonNodeReadOnlyTrx reader, final long nodeKey,
      final JsonDBCollection collection) {
    final JsonResourceSession session = reader.getResourceSession();
    final JsonNodeTrx writer = session.getNodeTrx().orElseGet(session::beginNodeTrx);
    final JsonDBStore store = collection.getJsonDBStore();
    if (store != null) {
      store.registerWriteSession(session);
    }
    final int revision = reader.getRevisionNumber();
    if (revision < session.getMostRecentRevisionNumber()) {
      writer.revertTo(revision);
    }
    return writer.moveTo(nodeKey)
        ? writer
        : null;
  }
}
