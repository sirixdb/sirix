package io.sirix.query.function.xml.index.create;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.function.projection.ProjectionIndexDdl;
import io.sirix.query.function.projection.XmlProjectionDialect;
import io.sirix.query.function.xml.XMLFun;

/**
 * {@code xn:create-projection-index($doc, $records, $fields[, $types[, $sort]])}: a projection
 * index with one row for each element that the path {@code $records} selects, and one column for
 * each of the paths {@code $fields} to attributes and elements below it, for example
 *
 * <pre>
 * xn:create-projection-index($doc, '/orders/order', ('/orders/order/@id', '/orders/order/total'),
 *     ('long', 'double'))
 * </pre>
 *
 * The types and sort columns are those of {@code jn:create-projection-index}; without types every
 * field is a string. Call {@code sdb:commit($doc)} afterwards. Rows and values follow TXN-916, the
 * function QRY-911.
 */
public final class CreateProjectionIndex extends AbstractFunction {

  public static final QNm CREATE_PROJECTION_INDEX =
      new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "create-projection-index");

  public CreateProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.create(XmlProjectionDialect.INSTANCE, sctx, ctx, args);
  }
}
