package io.sirix.query.function.xml.index.drop;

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
 * {@code xn:drop-projection-index($doc[, $number])}: drops all projection indexes, or the one with the
 * number, and returns the document. Older revisions keep them (QRY-911).
 */
public final class DropProjectionIndex extends AbstractFunction {

  public static final QNm DROP_PROJECTION_INDEX = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "drop-projection-index");

  public DropProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public boolean isUpdating() {
    return true;
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.drop(XmlProjectionDialect.INSTANCE, ctx, args);
  }
}
