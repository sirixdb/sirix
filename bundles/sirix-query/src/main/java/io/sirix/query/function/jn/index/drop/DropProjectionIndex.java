package io.sirix.query.function.jn.index.drop;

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
 * Function for dropping projection indexes from a stored document — the projection sibling of
 * {@code jn:drop-valid-time-index}. If successful, this function returns the document node.
 * Supported signatures:
 * </p>
 * <ul>
 * <li><code>jn:drop-projection-index($doc as json-item()) as json-item()</code> — drops ALL
 * projection indexes on the resource.</li>
 * <li><code>jn:drop-projection-index($doc as json-item(), $idx-no as xs:int)
 * as json-item()</code> — drops the projection index with the given id (see
 * {@code jn:find-projection-index}).</li>
 * </ul>
 *
 * <p>
 * The definition is removed from the catalogue; its immutable historical tree is left untouched.
 * Projection tree ids are never reused while their physical reference exists, so a later creation
 * receives a new, empty tree and cannot mistake unmaintained pre-drop columns for current data. The
 * catalogue change rides the session's write transaction — call {@code sdb:commit($doc)} to
 * persist. Revisions committed BEFORE the drop keep their catalogue entry and payloads, so
 * time-travel queries at those revisions continue to be served by the projection.
 *
 * @author Johannes Lichtenberger
 */
public final class DropProjectionIndex extends AbstractFunction {

  /** Projection index DROP function name. */
  public static final QNm DROP_PROJECTION_INDEX =
      new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "drop-projection-index");

  public DropProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public boolean isUpdating() {
    return true;
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.drop(JsonProjectionDialect.INSTANCE, ctx, args);
  }
}
