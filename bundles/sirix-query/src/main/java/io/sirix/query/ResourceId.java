package io.sirix.query;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;

/** A resource across all sessions and database handles that have it open. */
record ResourceId(long databaseId, long resourceId) {

  static ResourceId of(final ResourceSession<?, ?> session) {
    final ResourceConfiguration configuration = session.getResourceConfig();
    return new ResourceId(configuration.getDatabaseId(), configuration.getID());
  }
}
