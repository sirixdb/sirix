package io.sirix.query.function.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Type;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.index.IndexDef;

import java.util.List;

/**
 * What differs between a JSON and an XML document when {@link ProjectionIndexDdl} creates, finds or
 * drops a projection index.
 *
 * @param <R> the read transaction of the document
 * @param <W> its write transaction
 */
public abstract sealed class ProjectionDialect<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    permits JsonProjectionDialect, XmlProjectionDialect {

  /** The prefix of the functions, for messages: {@code jn} or {@code xn}. */
  abstract String functionPrefix();

  abstract IndexDef.DbType dbType();

  abstract R trx(Item document);

  abstract ResourceSession<R, W> session(Item document);

  /** Parse a declared path with the names as the calling query means them. */
  abstract Path<QNm> path(StaticContext context, String declared);

  abstract boolean samePath(Path<QNm> first, Path<QNm> second);

  /** Refuse fields that cannot be columns, or that are the same column. */
  abstract void requireFields(List<String> declared, List<Path<QNm>> fields);

  /** The types of the fields when the call names none. */
  abstract List<Type> defaultTypes(ResourceSession<R, W> session, int revision, List<Path<QNm>> fields);

  /**
   * Refuse a declaration that could not be built or looked up, before any write transaction is
   * touched.
   */
  abstract void requireBuildable(ResourceSession<R, W> session, int revision, Path<QNm> records, List<Path<QNm>> fields,
      List<Type> types);
}
