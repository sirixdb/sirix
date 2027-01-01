package io.sirix.query;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.ResourceSession;

/**
 * A resource across all sessions and database handles that have it open. A session that is closed
 * still has one: a compiled query can answer from what its executor keeps after the store was
 * closed. The incarnation also tells a restored backup from its original, which have the same
 * numbers.
 */
record ResourceId(long incarnationId) {

  static ResourceId of(final ResourceSession<?, ?> session) {
    return new ResourceId(session instanceof InternalResourceSession<?, ?> own
        ? own.getIncarnationId()
        : session.getResourceConfig().getIncarnationId());
  }
}
