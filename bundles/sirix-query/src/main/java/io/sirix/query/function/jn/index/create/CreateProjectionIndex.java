package io.sirix.query.function.jn.index.create;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionTemporalCodec;
import io.sirix.query.function.projection.JsonProjectionDialect;
import io.sirix.query.function.projection.ProjectionIndexDdl;

/**
 * Function for creating a columnar <em>projection index</em> over a set of record fields — the
 * analytical fast path behind aggregate / filter / group-by queries. Supported signatures:
 * <ul>
 * <li><code>jn:create-projection-index($doc as json-item(), $rootPath as xs:string,
 * $fields as xs:string*, $types as xs:string*, $sortColumns as xs:string*) as json-item()</code></li>
 * <li><code>jn:create-projection-index($doc as json-item(), $rootPath as xs:string,
 * $fields as xs:string*, $types as xs:string*) as json-item()</code></li>
 * <li><code>jn:create-projection-index($doc as json-item(), $rootPath as xs:string,
 * $fields as xs:string*) as json-item()</code> — every field typed as {@code string}</li>
 * </ul>
 *
 * <p>
 * {@code $rootPath} selects the record set (e.g. {@code /[]} for a top-level array,
 * {@code /wrapper/records/[]} for a nested one); {@code $fields} are the projected column paths
 * relative to the document root; {@code $types} declare the per-column primitive shape —
 * {@code "long"} ({@code integer}/{@code int}), {@code "double"} ({@code float}), {@code "decimal"}
 * ({@code dec}), {@code "boolean"} ({@code bool}), {@code "string"} ({@code str}),
 * {@code "timestamp"} ({@code datetime}) or {@code "date"}, exactly as {@link ProjectionIndexDdl} accepts them
 * and its rejection message lists them. Double/decimal columns store exact doubles in an
 * order-preserving encoding; a decimal not exactly representable as a double marks the column
 * not-value-exact and value-exact consumers decline it (fail-closed). Temporal input shapes, text
 * reconstruction and the string-column kill switch are defined by {@link ProjectionTemporalCodec}.
 *
 * <p>
 * {@code $sortColumns}, when non-empty, additionally declares a sorted view of every record ordered
 * by those columns, like a table's {@code ORDER BY} key. Each entry names one of {@code $fields},
 * spelled as a field path that parses to the same path; the columns must be string, long, boolean
 * or temporal. A query whose string equality filter covers a leading run of the sort columns,
 * grouping by the next column and taking the extremum of the last, is answered from that key range.
 * Sort columns refine a projection's identity only when they are given: a call with sort columns
 * reuses only a same-shape projection with exactly those sort columns, while a call without them
 * reuses any same-shape projection, sorted or not.
 *
 * <p>
 * Projection indexes work like the other index families ({@code jn:create-path-index} etc.): each
 * definition is catalogued in the resource's index set with its own id (numbered within the
 * PROJECTION type), a resource can carry SEVERAL projections side by side, and the analytical
 * executor discovers them through the revision-scoped catalog and page layer
 * ({@code ProjectionIndexCatalog}) — after re-opening a database, queries use persisted projections
 * WITHOUT re-running this function. Calling it with an already-catalogued shape verifies the
 * persisted columns and returns. A stale, missing, or unreadable store is never rebuilt in place:
 * the caller must drop and commit the unusable definition before creating a replacement, which gets
 * a previously unallocated projection tree. A different shape likewise creates an additional
 * projection. Shape comparison uses the parsed paths' canonical form, so spelling variants that
 * parse to the same path match.
 *
 * <p>
 * The projection is built over the passed document's revision — like the sibling functions, a
 * document bound to an older revision reverts the write transaction to that revision first — and
 * written in the one segmented projection format (see {@code ProjectionIndexColumnSegmentCodec})
 * together with a self-describing {@link ProjectionIndexMetadata} payload into the session's write
 * transaction: call {@code sdb:commit($doc)} afterwards to persist.
 *
 * <p>
 * <b>Experimental.</b> Once built, the projection is maintained INCREMENTALLY by the update
 * transactions that touch the record set — inserts, updates, deletes and moves rewrite only the
 * touched persistent units, so re-running this function is never needed to keep it current (see
 * {@code ProjectionIndexChangeListener} and {@code docs/PROJECTION_INDEXES.md}). A touched unit the
 * listener cannot attribute or read fails that transaction rather than degrading the index. The
 * resource must be created with a path summary. Column lookup is by the declared path relative to
 * the record set, so nested declarations that merely share a trailing name with another path are
 * accepted; see {@link JsonProjectionDialect} for the one shape still rejected.
 *
 * @author Johannes Lichtenberger
 */
public final class CreateProjectionIndex extends AbstractFunction {

  /** Projection index function name. */
  public static final QNm CREATE_PROJECTION_INDEX =
      new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "create-projection-index");

  public CreateProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.create(JsonProjectionDialect.INSTANCE, sctx, ctx, args);
  }
}
