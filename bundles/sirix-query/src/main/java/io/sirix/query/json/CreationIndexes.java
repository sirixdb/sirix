package io.sirix.query.json;

import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.query.compiler.optimizer.PlanCache;
import org.jspecify.annotations.Nullable;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * The indexes a creation builds in the transaction that writes a resource's content, before that
 * transaction's final commit: the valid-time indexes when configured and the requested name indexes
 * (REST-221, docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option). Every creation path calls
 * this one method, so the paths cannot drift, and every definition goes into ONE
 * {@code createIndexes} call, so the freshly written content is traversed once for every builder.
 */
public final class CreationIndexes {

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
    createBeforeCommit(resourceSession, wtx, databaseName, options.shouldAutoCreateValidTimeIndex(),
        options.nameIndexes());
  }

  /**
   * Build the requested indexes in {@code wtx}, from the content it holds, in one traversal. Does not
   * commit: the caller's commit stores the content and the indexes together. A no-op when nothing is
   * requested, so no caller needs its own emptiness check.
   *
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction holding the content
   * @param databaseName the database (collection) name for statistics invalidation, may be
   *        {@code null}
   * @param autoCreateValidTimeIndex whether a valid-time configuration auto-creates its indexes
   * @param nameIndexFields the fields that each get a name index, in order, already validated by
   *        {@link NameIndexes#requireValidFields(List, String)}
   */
  public static void createBeforeCommit(final JsonResourceSession resourceSession, final JsonNodeTrx wtx,
      final @Nullable String databaseName, final boolean autoCreateValidTimeIndex, final List<String> nameIndexFields) {
    requireNonNull(resourceSession, "resourceSession must not be null");
    requireNonNull(wtx, "wtx must not be null");
    requireNonNull(nameIndexFields, "nameIndexFields must not be null");

    final Set<IndexDef> indexDefs = new LinkedHashSet<>();
    if (autoCreateValidTimeIndex) {
      indexDefs.addAll(ValidTimeIndexes.validTimeIndexDefsIfConfigured(resourceSession, wtx));
    }
    final boolean createsValidTimeIndexes = !indexDefs.isEmpty();
    indexDefs.addAll(NameIndexes.nameIndexDefs(resourceSession, wtx, nameIndexFields));
    if (indexDefs.isEmpty()) {
      return;
    }

    final JsonIndexController controller = resourceSession.getWtxIndexController(wtx.getRevisionNumber());
    controller.createIndexes(indexDefs, wtx);

    // Invalidate cached query plans so the optimizer considers the new indexes.
    PlanCache.signalIndexSchemaChange();

    // Name indexes invalidate no statistics: a resource being created (a replacement writes under
    // its staged name) has none recorded. The valid-time indexes keep their best-effort
    // invalidation, which also covers the own-revision creation path.
    if (createsValidTimeIndexes) {
      ValidTimeIndexes.invalidateStatistics(databaseName, resourceSession.getResourceConfig().getName());
    }
  }
}
