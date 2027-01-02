package io.sirix.query.function.xml.index.find;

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
 * {@code xn:find-projection-index($doc, $records, $fields)}: the number of the first projection
 * index with these paths, or -1 (QRY-911).
 */
public final class FindProjectionIndex extends AbstractFunction {

  public static final QNm FIND_PROJECTION_INDEX = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "find-projection-index");

  public FindProjectionIndex(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ProjectionIndexDdl.find(XmlProjectionDialect.INSTANCE, sctx, args);
  }
}
