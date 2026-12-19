package io.sirix.query.function.jn.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DTD;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.utils.CommitTimestamps;

import java.time.Instant;

public final class OpenRevisions extends AbstractFunction {

  /** Doc function name. */
  public final static QNm OPEN_REVISIONS = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "open-revisions");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public OpenRevisions(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    if (args.length != 4) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final var collection = (JsonDBCollection) ctx.getJsonItemStore().lookup(((Str) args[0]).stringValue());

    if (collection == null) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final var resourceName = ((Str) args[1]).stringValue();
    // VER-201 stores commit timestamps in microseconds, so the start bound keeps microsecond
    // precision: DTD's last component is microseconds, and dividing by one microsecond yields the
    // epoch-microsecond count instead of truncating the bound to a millisecond.
    final var epochMicros = ((DateTime) args[2]).subtract(new DateTime("1970-01-01T00:00:00-00:00"))
                                                .divide(new DTD(false, (byte) 0, (byte) 0, (byte) 0, 1))
                                                .longValue();

    final var startPointInTime = CommitTimestamps.toInstant(epochMicros);
    final var endDateTime = ((DateTime) args[3]).stringValue();
    final var endPointInTime = Instant.parse(endDateTime);

    if (!startPointInTime.isBefore(endPointInTime))
      throw new QueryException(new QNm("No valid arguments specified!"));

    // One range operation for every collection: a decorator that guards mutations delegates this
    // read like any other, so authorization, the revision ceiling and reader ownership are shared.
    final Sequence result = collection.openRevisions(resourceName, startPointInTime, endPointInTime);

    // NULL means even the earliest revision postdates the requested start instant. Dereferencing a
    // start document unconditionally once NPE'd (HTTP 500) there; raise a clean query error.
    if (result == null) {
      throw new QueryException(
          new QNm("No revision exists at the given point(s) in time (the resource was created later)."));
    }

    return result;
  }
}
