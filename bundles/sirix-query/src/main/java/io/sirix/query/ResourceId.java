package io.sirix.query;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.ResourceSession;

/**
 * A resource across all sessions and database handles that have it open. A session that is closed
 * still has one: a compiled query can answer from what its executor keeps after the store was
 * closed. The incarnation tells a restored backup from its original, which have the same numbers.
 *
 * <p>
 * Whoever takes the writers of several resources takes them in the order of these ids
 * ({@code spec: QRY-815}).
 * </p>
 *
 * @param databaseId the id of the database
 * @param resourceId the id of the resource in its database
 * @param incarnationId the number of this life of the resource
 */
public record ResourceId(long databaseId, long resourceId, long incarnationId) implements Comparable<ResourceId> {

  /** The resource a session has open. */
  public static ResourceId of(final ResourceSession<?, ?> session) {
    return of(session instanceof InternalResourceSession<?, ?> own
        ? own.getRetainedConfig()
        : session.getResourceConfig());
  }

  /** The resource with these settings. */
  public static ResourceId of(final ResourceConfiguration configuration) {
    return new ResourceId(configuration.getDatabaseId(), configuration.getID(), configuration.getIncarnationId());
  }

  @Override
  public int compareTo(final ResourceId other) {
    int order = Long.compare(databaseId, other.databaseId);
    if (order == 0) {
      order = Long.compare(resourceId, other.resourceId);
    }
    return order == 0
        ? Long.compare(incarnationId, other.incarnationId)
        : order;
  }
}
