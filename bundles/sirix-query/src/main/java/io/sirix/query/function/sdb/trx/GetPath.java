package io.sirix.query.function.sdb.trx;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonItemPaths;
import org.jspecify.annotations.Nullable;

/**
 * <p>
 * Function for getting a path. The result is the path of the item from the root of its document on,
 * for a JSON item with the position of every array element (QRY-931). It is empty for an item
 * without a step of its own, such as the document node, and in a resource without a path summary.
 * Supported signature is:
 * </p>
 * <ul>
 * <li><code>sdb:path($doc as xs:structured-item) as xs:string?</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class GetPath extends AbstractFunction {

  /**
   * Get path function name.
   */
  public final static QNm GET_PATH = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "path");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public GetPath(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final StructuredDBItem<?> item = ((StructuredDBItem<?>) args[0]);
    final NodeReadOnlyTrx rtx = item.getTrx();

    if (!rtx.getResourceSession().getResourceConfig().withPathSummary) {
      return null;
    }
    if (rtx instanceof final JsonNodeReadOnlyTrx jsonRtx) {
      final JsonItemPaths paths = ctx instanceof final SirixQueryContext context
          ? context.jsonItemPaths()
          : new JsonItemPaths();
      final String path = paths.pathOf(jsonRtx);
      return path == null
          ? null
          : new Str(path);
    }
    return pathOfXmlNode(rtx);
  }

  private static @Nullable Str pathOfXmlNode(final NodeReadOnlyTrx rtx) {
    try (
        final PathSummaryReader pathSummaryReader = rtx.getResourceSession().openPathSummary(rtx.getRevisionNumber())) {
      // QRY-809: the document node has no path. The reader would answer for its first path instead.
      if (!pathSummaryReader.moveTo(rtx.getPathNodeKey()) || pathSummaryReader.getPathNode() == null) {
        return null;
      }
      final Path<QNm> path = pathSummaryReader.getPath();
      return path == null
          ? null
          : new Str(path.toString());
    }
  }
}
