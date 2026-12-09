package io.sirix.query.json;

import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * The indexes a store-layer creation builds in the transaction that writes a resource's content,
 * before that transaction's final commit: the valid-time indexes when configured and the requested
 * name indexes (docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option). Every creation path
 * calls this one method, so the paths cannot drift.
 */
final class CreationIndexes {

  private CreationIndexes() {
    throw new AssertionError("May not be instantiated!");
  }

  /**
   * Build the indexes {@code options} ask for in {@code wtx}. Does not commit.
   *
   * @param options the resolved creation options
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction holding the content
   * @param databaseName the database (collection) name for statistics invalidation, may be
   *        {@code null}
   */
  static void createBeforeCommit(final Options options, final JsonResourceSession resourceSession,
      final JsonNodeTrx wtx, final @Nullable String databaseName) {
    requireNonNull(options, "options must not be null");
    if (options.shouldAutoCreateValidTimeIndex()) {
      ValidTimeIndexes.createValidTimeIndexesIfConfigured(resourceSession, wtx, databaseName);
    }
    NameIndexes.createNameIndexes(resourceSession, wtx, options.nameIndexes());
  }
}
