package io.sirix.query.json;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.query.compiler.optimizer.PlanCache;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Shared recipe for creating the valid-time (bitemporal) interval index — the persistent
 * Relational-Interval-Tree over each record's {@code [validFrom, validTo]} interval. Used both by
 * the explicit {@code jn:create-valid-time-index} function and by the store layer's auto-creation
 * when a resource is created with a {@link ValidTimeConfig} (e.g. via the {@code jn:store}/
 * {@code jn:load} options {@code validFromPath}/{@code validToPath} or
 * {@code useConventionalValidTime}), so the two creation paths cannot drift.
 *
 * @author Johannes Lichtenberger
 */
public final class ValidTimeIndexes {

  private ValidTimeIndexes() {
    throw new AssertionError("May not be instantiated!");
  }

  /**
   * Derive the default indexed paths {@code /[]/<validFrom>} and {@code /[]/<validTo>} from the
   * resource's valid-time field configuration. Dotted (nested) configured paths such as
   * {@code $.meta.validFrom} are split into individual steps so the derived path always parses. The
   * builder/listener match valid-time fields by NAME from the resource's {@link ValidTimeConfig}, so
   * the exact path only serves index identification/serialization.
   *
   * @param validTimeConfig the resource's valid-time configuration
   * @return the two default paths, in validFrom/validTo order
   */
  public static Set<Path<QNm>> defaultPaths(final ValidTimeConfig validTimeConfig) {
    requireNonNull(validTimeConfig, "validTimeConfig must not be null");
    final Set<Path<QNm>> paths = new LinkedHashSet<>(4);
    paths.add(toArrayFieldPath(validTimeConfig.getNormalizedValidFromPath()));
    paths.add(toArrayFieldPath(validTimeConfig.getNormalizedValidToPath()));
    return paths;
  }

  private static Path<QNm> toArrayFieldPath(final String fieldPath) {
    return Path.parse("/[]/" + ValidTimeConfig.toSlashSeparatedPath(fieldPath), PathParser.Type.JSON);
  }

  /**
   * Create a valid-time interval index over the given paths within the given write transaction:
   * registers the index definition, builds the index from the transaction's current data and attaches
   * a change listener for subsequent modifications. Also invalidates cached query plans and
   * (best-effort) stale histogram statistics. Does NOT commit — the caller owns the transaction
   * lifecycle.
   *
   * @param controller the write-transaction index controller
   * @param wtx the open write transaction
   * @param paths the indexed paths (see {@link #defaultPaths(ValidTimeConfig)})
   * @param databaseName the database name for statistics invalidation, may be {@code null}
   * @param resourceName the resource name for statistics invalidation, may be {@code null}
   * @return the created index definition
   */
  public static IndexDef createIntervalIndex(final JsonIndexController controller, final JsonNodeTrx wtx,
      final Set<Path<QNm>> paths, final @Nullable String databaseName, final @Nullable String resourceName) {
    requireNonNull(controller, "controller must not be null");
    requireNonNull(wtx, "wtx must not be null");
    requireNonNull(paths, "paths must not be null");

    final var storageEngineWriter = wtx.getStorageEngineWriter();
    final int indexDefNo = storageEngineWriter.getValidTimeIndexPage(storageEngineWriter.getActualRevisionRootPage())
                                              .nextUnallocatedIndex();
    final IndexDef validTimeIdxDef = IndexDefs.createValidTimeIdxDef(paths, indexDefNo, IndexDef.DbType.JSON);
    controller.createIndexes(Set.of(validTimeIdxDef), wtx);

    // Invalidate cached query plans so the optimizer considers the new index.
    PlanCache.signalIndexSchemaChange();

    invalidateStatistics(databaseName, resourceName);

    return validTimeIdxDef;
  }

  /**
   * Invalidate stale histogram statistics since the index schema changed. Best-effort; must not
   * prevent index creation.
   */
  private static void invalidateStatistics(final @Nullable String databaseName, final @Nullable String resourceName) {
    if (databaseName != null && resourceName != null) {
      try {
        StatisticsCatalog.getInstance().invalidate(databaseName, resourceName);
      } catch (final Exception e) {
        // Histogram invalidation is best-effort.
      }
    }
  }

  /**
   * Create the valid-time indexes within the given write transaction when the resource is configured
   * with valid-time paths (idempotent per index kind): the persistent interval index plus one
   * {@code xs:dateTime} CAS index per valid-time field. Delegates to {@link CreationIndexes}, the one
   * place that turns creation-time definitions into indexes, so all definitions are created in ONE
   * {@code createIndexes} call and the document is traversed once for every builder. Does not commit
   * — the caller owns the transaction lifecycle, so data shred and index creation can land in one
   * revision.
   *
   * <p>Invalidates no histogram statistics: this transaction is the one that writes the resource's
   * content, so the catalogue records none for it yet. {@code jn:create-valid-time-index} on a
   * resource that already holds data invalidates them through
   * {@link #createIntervalIndex(JsonIndexController, JsonNodeTrx, Set, String, String)}.
   *
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction (data may already be inserted but not yet committed)
   * @param databaseName the database (collection) name the resource belongs to, may be
   *        {@code null}; not read, because this path invalidates no statistics
   */
  public static void createValidTimeIndexesIfConfigured(final JsonResourceSession resourceSession,
      final JsonNodeTrx wtx, final @Nullable String databaseName) {
    CreationIndexes.createBeforeCommit(resourceSession, wtx, true, List.of());
  }

  /**
   * The valid-time definitions to create for the given write transaction: the persistent interval
   * index plus one {@code xs:dateTime} CAS index per valid-time field — the semantically correct
   * content type for timestamps (values that fail the xs:dateTime cast are skipped by the CAS
   * builder, never aborting the insert). Empty when the resource has no valid-time configuration or
   * already carries the indexes. Collecting is separate from creating so {@link CreationIndexes} can
   * build these together with the requested name indexes in one traversal of the content.
   *
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction (data may already be inserted but not yet committed)
   * @return the definitions to create, empty when there is nothing to create
   */
  static Set<IndexDef> validTimeIndexDefsIfConfigured(final JsonResourceSession resourceSession,
      final JsonNodeTrx wtx) {
    requireNonNull(resourceSession, "resourceSession must not be null");
    requireNonNull(wtx, "wtx must not be null");

    final ValidTimeConfig validTimeConfig = resourceSession.getResourceConfig().getValidTimeConfig();
    if (validTimeConfig == null) {
      return Set.of();
    }

    final JsonIndexController controller = resourceSession.getWtxIndexController(wtx.getRevisionNumber());

    final Set<IndexDef> indexDefsToCreate = new LinkedHashSet<>(4);
    final var storageEngineWriter = wtx.getStorageEngineWriter();
    final var revisionRootPage = storageEngineWriter.getActualRevisionRootPage();
    if (controller.getIndexes().getNrOfIndexDefsWithType(IndexType.VALIDTIME) == 0) {
      final int validTimeIndexDefNo =
          storageEngineWriter.getValidTimeIndexPage(revisionRootPage).nextUnallocatedIndex();
      indexDefsToCreate.add(
          IndexDefs.createValidTimeIdxDef(defaultPaths(validTimeConfig), validTimeIndexDefNo, IndexDef.DbType.JSON));
    }
    if (controller.getIndexes().getNrOfIndexDefsWithType(IndexType.CAS) == 0) {
      final var casPage = storageEngineWriter.getCASPage(revisionRootPage);
      final var validTimePaths = defaultPaths(validTimeConfig);
      int casIndexDefNo = casPage.nextUnallocatedIndex();
      int remainingPaths = validTimePaths.size();
      for (final Path<QNm> path : validTimePaths) {
        indexDefsToCreate.add(
            IndexDefs.createCASIdxDef(false, Type.DATI, Set.of(path), casIndexDefNo, IndexDef.DbType.JSON));
        remainingPaths--;
        if (remainingPaths > 0) {
          if (casIndexDefNo == Constants.INP_REFERENCE_COUNT - 1) {
            throw new IllegalStateException("CAS index reference space exhausted while reserving valid-time indexes");
          }
          casIndexDefNo = casPage.nextUnallocatedIndex(casIndexDefNo + 1);
        }
      }
    }
    return indexDefsToCreate;
  }
}
