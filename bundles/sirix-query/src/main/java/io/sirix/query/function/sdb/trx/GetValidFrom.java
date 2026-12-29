package io.sirix.query.function.sdb.trx;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.function.sdb.SDBFun;

/**
 * <p>
 * Function for retrieving the validFrom timestamp from a node. Supported signatures:
 * </p>
 * <ul>
 * <li><code>sdb:valid-from($node as item()) as xs:dateTime?</code></li>
 * </ul>
 *
 * <p>
 * Returns the validFrom timestamp of a JSON object or an XML element, found by the path the
 * resource is configured with, or the empty sequence if it has none, if the value is no timestamp
 * or if the resource is not configured for valid time.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class GetValidFrom extends AbstractFunction {

  /**
   * Function name.
   */
  public static final QNm VALID_FROM = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "valid-from");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public GetValidFrom(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    return ValidTimeBoundReader.read(args, true);
  }
}
