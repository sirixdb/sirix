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
 * {@code xn:open-bitemporal($coll as xs:string, $res as xs:string, $transactionTime as xs:dateTime,
 * $validTime as xs:dateTime) as element()*}: the records of the revision current at the transaction
 * time with start &lt;= {@code $validTime} &lt; end, the XML counterpart of
 * {@code jn:open-bitemporal} (QRY-910).
 */
public final class OpenBitemporal extends AbstractFunction {

  /** Function name. */
  public static final QNm OPEN_BITEMPORAL = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "open-bitemporal");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public OpenBitemporal(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final Instant transactionTime = dateTimeToInstant.convert((DateTime) args[2]);
    final Instant validTime = dateTimeToInstant.convert((DateTime) args[3]);
    return XmlTemporalSource.records(ctx, args, transactionTime, validTime, true);
  }
}
