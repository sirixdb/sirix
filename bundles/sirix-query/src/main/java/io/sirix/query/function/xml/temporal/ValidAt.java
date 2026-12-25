package io.sirix.query.function.xml.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.function.xml.XMLFun;
import java.time.Instant;

/**
 * {@code xn:valid-at($coll as xs:string, $res as xs:string, $validTime as xs:dateTime) as element()*}:
 * the records of the latest revision with start &lt;= {@code $validTime} &lt;= end, the XML
 * counterpart of {@code jn:valid-at} (QRY-910).
 */
public final class ValidAt extends AbstractFunction {

  /** Function name. */
  public static final QNm VALID_AT = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "valid-at");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public ValidAt(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final Instant validTime = dateTimeToInstant.convert((DateTime) args[2]);
    return XmlTemporalSource.records(ctx, args, null, validTime, false);
  }
}
