package io.sirix.query.json;

import io.brackit.query.QueryException;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.WriterAdmission;
import org.jspecify.annotations.Nullable;

/**
 * What the arrays and objects of a stored document have in common: their identity and their writer.
 */
final class StoredItems {

  private StoredItems() {}

  /**
   * Whether two transactions see the same state of the same resource (QRY-951). It reads no page and
   * allocates nothing, and it may be asked of closed transactions: of two different ones, one of
   * which is closed, it says no.
   *
   * @param one a transaction
   * @param other another one, or the same
   * @return {@code true} for the same revision of the same resource, read by two readers or by two
   *         writers
   */
  static boolean sameState(final JsonNodeReadOnlyTrx one, final JsonNodeReadOnlyTrx other) {
    if (one == other) {
      return true;
    }
    if (one.isClosed() || other.isClosed() || one.getRevisionNumber() != other.getRevisionNumber()
        || one instanceof JsonNodeTrx != other instanceof JsonNodeTrx) {
      return false;
    }
    final JsonResourceSession session = one.getResourceSession();
    final JsonResourceSession otherSession = other.getResourceSession();
    // The directory of a resource lies in the one of its database, so it names both.
    return session == otherSession
        || session.getResourceConfig().getResource().equals(otherSession.getResourceConfig().getResource());
  }

  /**
   * The writer for an update of an item, standing on the item (QRY-950). It holds the content that the
   * update starts from: all updates of a query that start from one revision go into it.
   *
   * @param reader the transaction the item was read with
   * @param nodeKey the node of the item
   * @param collection the collection of the item
   * @return the writer, or {@code null} if an update before this one has removed the item, so that
   *         this one has no effect
   * @throws QueryException if the update may not go into the writer, see {@link WriterAdmission}
   */
  static @Nullable JsonNodeTrx writerOn(final JsonNodeReadOnlyTrx reader, final long nodeKey,
      final JsonDBCollection collection) {
    final JsonResourceSession session = reader.getResourceSession();
    final JsonNodeTrx writer = WriterAdmission.admit(session, reader);
    final JsonDBStore store = collection.getJsonDBStore();
    if (store != null) {
      store.registerWriteSession(session);
    }
    return writer.moveTo(nodeKey)
        ? writer
        : null;
  }
}
