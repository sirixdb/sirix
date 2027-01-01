package io.sirix.query.json;

import io.brackit.query.QueryException;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.query.function.jn.JNFun;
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
   * The writer for an update of an item, standing on the item (QRY-950). It works on the revision
   * that the item was read from: if that is not the one the writer builds on, the writer is reverted
   * to it first, once for all updates of a query.
   *
   * @param reader the transaction the item was read with
   * @param nodeKey the node of the item
   * @param collection the collection of the item
   * @return the writer, or {@code null} if an update before this one has removed the item, so that
   *         this one has no effect
   * @throws CommitOutcomeUnknownException if the outcome of the writer's last commit is unknown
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
    // Asked first: a writer whose last commit has an unknown outcome reports that and cannot be read.
    final boolean hasChanges = writer.hasUncommittedChanges();
    if (!(reader instanceof JsonNodeTrx)) {
      final int revision = reader.getRevisionNumber();
      final int base = writer.getStorageEngineWriter().getRevisionToRepresent();
      if (revision != base) {
        if (hasChanges) {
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
