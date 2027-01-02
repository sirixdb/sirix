package io.sirix.query.function.xml.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.RevisionOrigin;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.XmlDBCollection;

import java.time.Instant;

/**
 * Opens an XML resource at a point in time.
 *
 * @see XMLFun
 * @see DateTimeToInstant
 *
 * @author Max Bechtold
 * @author Johannes Lichtenberger
 *
 */
public final class DocByPointInTime extends AbstractFunction {

  /** Open function name. */
  public final static QNm OPEN = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "open");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public DocByPointInTime(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    if (args.length < 3 || args.length > 4) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final XmlDBCollection col = (XmlDBCollection) ctx.getNodeStore().lookup(((Str) args[0]).stringValue());

    if (col == null) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final String expResName = ((Str) args[1]).stringValue();
    final DateTime dateTime = (DateTime) args[2];
    if (dateTime == null) {
      return RevisionOrigin.read(ctx, col.getDocument(expResName));
    }
    final Instant pointInTime = dateTimeToInstant.convert(dateTime);

    return col.getDocument(expResName, pointInTime);
  }
}
