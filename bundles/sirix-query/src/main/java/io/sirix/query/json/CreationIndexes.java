package io.sirix.query.json;

import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.query.compiler.optimizer.PlanCache;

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
   */
  static void createBeforeCommit(final Options options, final JsonResourceSession resourceSession,
      final JsonNodeTrx wtx) {
    requireNonNull(options, "options must not be null");
    createBeforeCommit(resourceSession, wtx, options.shouldAutoCreateValidTimeIndex(), options.nameIndexes());
  }

  /**
   * Build the requested indexes in {@code wtx}, from the content it holds, in one traversal. Does not
   * commit: the caller's commit stores the content and the indexes together. A no-op when nothing is
   * requested, so no caller needs its own emptiness check.
   *
   * <p>Signals the plan cache, so the optimizer stops reusing plans compiled without these indexes.
   * Invalidates no histogram statistics: this transaction is the one that writes the resource's
   * content (a replacement writes under its staged name), so the catalogue records none for it.
   * {@code jn:create-name-index} and {@code jn:create-valid-time-index}, which index a resource
   * that already holds data, invalidate them where they create the index.
   *
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction holding the content
   * @param autoCreateValidTimeIndex whether a valid-time configuration auto-creates its indexes
   * @param nameIndexFields the fields that each get a name index, in order, already validated by
   *        {@link NameIndexes#requireValidFields(List, String)}
   */
  public static void createBeforeCommit(final JsonResourceSession resourceSession, final JsonNodeTrx wtx,
      final boolean autoCreateValidTimeIndex, final List<String> nameIndexFields) {
    requireNonNull(resourceSession, "resourceSession must not be null");
    requireNonNull(wtx, "wtx must not be null");
    requireNonNull(nameIndexFields, "nameIndexFields must not be null");

    final Set<IndexDef> indexDefs = new LinkedHashSet<>();
    if (autoCreateValidTimeIndex) {
      indexDefs.addAll(ValidTimeIndexes.validTimeIndexDefsIfConfigured(resourceSession, wtx));
    }
    indexDefs.addAll(NameIndexes.nameIndexDefs(resourceSession, wtx, nameIndexFields));
    if (indexDefs.isEmpty()) {
      return;
    }

    final JsonIndexController controller = resourceSession.getWtxIndexController(wtx.getRevisionNumber());
    controller.createIndexes(indexDefs, wtx);

    // Invalidate cached query plans so the optimizer considers the new indexes.
    PlanCache.signalIndexSchemaChange();
  }
}
