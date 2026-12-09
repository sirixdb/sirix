package io.sirix.query;

import org.jspecify.annotations.Nullable;

/**
 * Authorizes a mutation that a query is about to perform on a database or one of its resources.
 *
 * <p>
 * A query store implements this when the caller's identity decides whether a mutation may happen at
 * all. The REST API's session stores do: they are created per request and hold the authenticated
 * user, so they can answer for the database the mutation targets. Stores used by embedded callers
 * (the CLI, benchmarks, tests) do not implement it, and {@link MutationAuthorization} then performs
 * no check — an embedded caller already holds the database.
 * </p>
 *
 * <p>
 * This is the authorization point for mutating function calls such as index DDL, {@code sdb:commit}
 * and {@code sdb:rollback}. A query-level {@code isUpdating} check alone does not reliably identify
 * these calls, so permission must be checked at the mutation itself.
 * </p>
 *
 * <p>
 * For the same reason an implementation may refuse a mutation the request as a whole must not
 * perform, not only one its caller lacks the role for: the REST session stores refuse every
 * mutation of a request served as a window of its result sequence, because such a request is
 * evaluated once per window (REST-219). An implementation therefore answers for the request, and
 * the authorizers a request binds to its stores and collections must all answer for that one
 * request.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public interface MutationAuthorizer {

  /**
   * Authorize a mutation of {@code resourceName} in {@code databaseName}, which must happen before
   * the mutation takes any effect — before a write transaction is begun, reverted or committed.
   *
   * @param databaseName the target's full collection name used for REST roles, never a path basename
   * @param resourceName the resource the mutation targets
   * @throws RuntimeException if the mutation is refused, whether for the caller's role or for the
   *         request; the implementation chooses the type
   */
  void authorizeWrite(String databaseName, String resourceName);

  void authorizeDelete(String databaseName);

  /**
   * Authorize creating {@code resourceName} in {@code databaseName}, which must happen before the
   * resource or its database is created and before any input is read.
   *
   * <p>
   * Separate from {@link #authorizeWrite}, because creating a resource and modifying an existing
   * resource require different permissions. Query store/load target selection is documented in the
   * repository README.
   * </p>
   *
   * @param databaseName the target's full collection name used for REST roles, never a path basename
   * @param resourceName the resource to create, or {@code null} when the store generates the name
   * @throws RuntimeException if the creation is refused, whether for the caller's role or for the
   *         request; the implementation chooses the type
   */
  void authorizeCreate(String databaseName, @Nullable String resourceName);
}
