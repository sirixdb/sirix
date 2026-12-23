package io.sirix.query.function.jn.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.Stream;
import io.brackit.query.module.StaticContext;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.sequence.LazySequence;

/**
 * <p>
 * Temporal semantics are specified in {@code docs/TEMPORAL_FUNCTIONS_SPEC.md}. Supported signature
 * is:
 * </p>
 * <ul>
 * <li><code>jn:all-times($doc as json-item()) as json-item()*</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 *
 */
public final class AllTimes extends AbstractFunction {

  /** Function name. */
  public final static QNm ALL_TIMES = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "all-times");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public AllTimes(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final Sequence item = TemporalNavigation.requireStored(ALL_TIMES, args[0]);

    return new LazySequence() {
      @Override
      public Iter iterate() {
        return new BaseIter() {
          Stream<? extends Item> stream;

          @Override
          public Item next() {
            if (stream == null) {
              stream = TemporalNavigation.range(TemporalNavigation.Range.ALL_TIMES, item, false, ctx);
            }
            return stream.next();
          }

          @Override
          public void close() {
            if (stream != null) {
              stream.close();
            }
          }
        };
      }
    };
  }
}
