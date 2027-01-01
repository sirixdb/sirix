package io.sirix.query;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;

/**
 * A resource across all sessions and database handles that have it open. Whoever takes the writers of
 * several resources takes them in the order of these ids ({@code spec: QRY-815}).
 *
 * @param databaseId the id of the database, which no other open database has
 * @param resourceId the id of the resource in its database
 */
public record ResourceId(long databaseId, long resourceId) implements Comparable<ResourceId> {

  /** The resource a session has open. */
  public static ResourceId of(final ResourceSession<?, ?> session) {
    return of(session.getResourceConfig());
  }

  /** The resource with these settings. */
  public static ResourceId of(final ResourceConfiguration configuration) {
    return new ResourceId(configuration.getDatabaseId(), configuration.getID());
  }

  @Override
  public int compareTo(final ResourceId other) {
    final int databases = Long.compare(databaseId, other.databaseId);
    return databases == 0
        ? Long.compare(resourceId, other.resourceId)
        : databases;
  }
}
