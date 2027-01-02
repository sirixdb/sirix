package io.sirix.query.function.jn.index.find;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.function.projection.JsonProjectionDialect;
import io.sirix.query.function.projection.ProjectionIndexDdl;

/**
 * <p>
 * Function for finding a projection index by its shape — the projection sibling of
 * {@code jn:find-path-index}. Returns the index definition number, or {@code -1} if no projection
 * with that shape is catalogued at the document's revision. Supported signature:
 * </p>
 * <ul>
 * <li><code>jn:find-projection-index($doc as json-item(), $rootPath as
 * xs:string, $fields as xs:string*) as xs:int</code></li>
 * </ul>
 *
 * <p>
 * Matching uses the parsed paths' canonical form (same identity rule as
 * {@code jn:create-projection-index}); declared column types are not part of the lookup key here —
 * shapes differing only in types are rare and the id feeds {@code jn:drop-projection-index}, where
 * dropping either is intended. A sorted-view declaration is not part of the key either: the
 * function returns the first catalogued projection of the shape, sorted or not.
 * {@code jn:create-projection-index} without sort columns reuses that same projection, so one shape
 * normally has one definition; a second one exists only when it was created with different sort
 * columns.
 *
 * @author Johannes Lichtenberger
 */
public final class FindProjectionIndex extends AbstractFunction {

  /** Projection index FIND function name. */
  public static final QNm FIND_PROJECTION_INDEX =
      new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "find-projection-index");

  public FindProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.find(JsonProjectionDialect.INSTANCE, sctx, args);
  }
}
