package io.sirix.query.function;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.sirix.api.Database;
import io.sirix.api.ResourceReplacement;
import io.sirix.exception.SirixUsageException;
import io.sirix.query.MutationAuthorization;

import java.util.Objects;

/**
 * The shared part of {@code jn:replace-resource}, {@code xn:replace-resource} and their
 * {@code -from} variants: authorize the replacement, refuse an absent target, then write the new
 * content under the staging name and publish it atomically (docs/STORE_LOAD_FUNCTIONS_SPEC.md,
 * TXN-405).
 *
 * @author Johannes Lichtenberger
 */
public final class ResourceReplacements {

  /** Writes the replacement's content into the resource it is handed. */
  @FunctionalInterface
  public interface StagedWriter {
    /**
     * Write the new content into {@code stagedResourceName}, which exists only until the replacement is
     * published or discarded.
     *
     * @param stagedResourceName the staging resource to write
     */
    void write(String stagedResourceName);
  }

  private ResourceReplacements() {
    throw new AssertionError("No instances");
  }

  /**
   * Authorize a replacement: it discards a history, so it needs CREATE, MODIFY and DELETE on the
   * database, all checked before anything is read or written.
   *
   * @param ctx the query context the function was handed
   * @param collectionName the database the replacement targets
   * @param resourceName the resource the replacement targets
   */
  public static void authorize(final QueryContext ctx, final String collectionName, final String resourceName) {
    Objects.requireNonNull(collectionName, "collectionName");
    Objects.requireNonNull(resourceName, "resourceName");
    MutationAuthorization.requireCreate(ctx, collectionName, resourceName);
    MutationAuthorization.requireWritable(ctx, collectionName, resourceName);
    MutationAuthorization.requireDelete(ctx, collectionName);
  }

  /**
   * Replace {@code resourceName} with what {@code writer} stages.
   *
   * @param resourceNotFound the error raised when the resource does not exist
   * @param collectionName the database name the query used
   * @param database the open database
   * @param resourceName the resource to replace
   * @param releaseHeldSession releases the caller's cached readers before replacement
   * @param writer writes the new content into the staging resource
   * @throws QueryException with code {@code resourceNotFound} if the resource does not exist, and
   *         with an uncoded message for an engine usage refusal; publication failures follow the
   *         recovery contract of {@link ResourceReplacement}
   */
  public static void replace(final QNm resourceNotFound, final String collectionName, final Database<?> database,
      final String resourceName, final Runnable releaseHeldSession, final StagedWriter writer) {
    Objects.requireNonNull(resourceNotFound, "resourceNotFound");
    Objects.requireNonNull(collectionName, "collectionName");
    Objects.requireNonNull(database, "database");
    Objects.requireNonNull(resourceName, "resourceName");
    Objects.requireNonNull(releaseHeldSession, "releaseHeldSession");
    Objects.requireNonNull(writer, "writer");
    requireExistingResource(resourceNotFound, collectionName, database, resourceName);
    // Release the session this store holds for the target first, as jn:drop-resource does before
    // removing a resource: a replacement must not be blocked by the caller's own earlier read,
    // while a session another handle holds still refuses it (TXN-405).
    releaseHeldSession.run();
    try (ResourceReplacement replacement = database.beginResourceReplacement(resourceName)) {
      writer.write(replacement.stagedResourceName());
      replacement.publish();
    } catch (final SirixUsageException refusal) {
      // The target is held by a session, internal or in-memory: nothing was published.
      throw new QueryException(refusal, new QNm(refusal.getMessage()));
    }
  }

  /**
   * Require that {@code resourceName} exists in {@code database}: a replacement never creates a
   * resource, so a caller that wanted creation uses {@code store}/{@code load} and is refused with
   * {@code SIRIXDBF0006} when the name is taken.
   *
   * @param resourceNotFound the error raised when the resource does not exist
   * @param collectionName the database name the query used
   * @param database the open database
   * @param resourceName the resource to replace
   * @throws QueryException with code {@code resourceNotFound}; nothing is changed then
   */
  public static void requireExistingResource(final QNm resourceNotFound, final String collectionName,
      final Database<?> database, final String resourceName) {
    if (!database.existsResource(resourceName)) {
      throw new QueryException(resourceNotFound,
          "Resource '%s' does not exist in database '%s'; use jn:store/xn:store to add it", resourceName,
          collectionName);
    }
  }
}
