package io.sirix.query;

import io.brackit.query.QueryExecution;
import io.brackit.query.compiler.optimizer.SourceRef;
import io.brackit.query.QueryContext;
import io.brackit.query.jdm.Sequence;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.XmlDBNode;
import org.jspecify.annotations.Nullable;

import java.util.function.Supplier;

/**
 * Whether a query asked for the revision of a reader it opens ({@code spec: QRY-814}). An update of
 * an item starts from a revision that was asked for; otherwise it belongs to the newest revision.
 */
public final class RevisionOrigin {

  /** Bound while a scan runs whose source names no revision. */
  private static final ScopedValue<Boolean> IMPLICIT_SCAN = ScopedValue.newInstance();

  private RevisionOrigin() {
    throw new AssertionError();
  }

  /**
   * Marks {@code reader} if the query asked for its revision.
   *
   * @param reader a reader that was just opened
   * @param requested whether its revision was asked for
   * @param <T> the type of the reader
   * @return {@code reader}
   */
  public static <T extends NodeReadOnlyTrx> T of(final T reader, final boolean requested) {
    if (requested) {
      reader.markRevisionRequested();
    }
    return reader;
  }

  /**
   * Notes that a query has read an item it got without naming a revision: what it computes from it is
   * not written into a newer revision.
   *
   * @param context the context of the query
   * @param read what the query has opened or resolved, or {@code null}
   * @param <T> the type of the value
   * @return {@code read}
   */
  public static <T extends Sequence> T read(final QueryContext context, final T read) {
    final NodeReadOnlyTrx reader = switch (read) {
      case JsonDBItem item -> item.getTrxUnpositioned();
      case XmlDBNode node -> node.getTrxUnpositioned();
      case null, default -> null;
    };
    final EvaluationRecord record = reader == null
        ? null
        : recordOf(context);
    if (record != null && !reader.isClosed() && !reader.isRevisionRequested()) {
      record.read(reader.getResourceSession(), reader.getRevisionNumber());
    }
    return read;
  }

  /**
   * Notes that a query has read a revision it did not name.
   *
   * @param context the context of the query
   * @param session a session of the resource
   * @param revision the revision
   */
  public static void read(final QueryContext context, final ResourceSession<?, ?> session, final int revision) {
    final EvaluationRecord record = recordOf(context);
    if (record != null) {
      record.read(session, revision);
    }
  }

  /** The record of the evaluation {@code context} belongs to, without that of an earlier one. */
  static @Nullable EvaluationRecord recordOf(final QueryContext context) {
    final SirixQueryContext root = NestedQueryContext.rootOf(context);
    if (root == null) {
      return null;
    }
    final EvaluationRecord record = root.evaluationRecord();
    // A nested evaluation has an execution of its own and belongs to the one of its caller.
    if (root == context) {
      record.enter(QueryExecution.current());
    }
    return record;
  }

  /**
   * Runs a scan whose source names no revision. The executor it reaches knows the revision and notes
   * it with {@link #scanned}.
   *
   * @param scan the scan
   * @return its result
   */
  public static Sequence scanImplicitly(final Supplier<Sequence> scan) {
    return ScopedValue.where(IMPLICIT_SCAN, Boolean.TRUE).call(scan::get);
  }

  /**
   * Notes the revision an executor scans, if the scan was started by {@link #scanImplicitly}.
   *
   * @param context the context of the query
   * @param session a session of the resource
   * @param revision the revision
   */
  public static void scanned(final QueryContext context, final ResourceSession<?, ?> session, final int revision) {
    if (IMPLICIT_SCAN.isBound()) {
      read(context, session, revision);
    }
  }

  /**
   * Notes that a query has committed a resource itself: what it read before is not overtaken by that.
   *
   * @param context the context of the query
   * @param session a session of the resource, whose writer still is the query's
   */
  public static void committed(final QueryContext context, final ResourceSession<?, ?> session) {
    final EvaluationRecord record = recordOf(context);
    if (record != null) {
      record.committed(session);
    }
  }

  /**
   * Opens another reader of the revision {@code source} reads, with the same origin.
   *
   * @param source the reader of the item a query started from
   * @return the new reader, which the caller closes
   */
  public static JsonNodeReadOnlyTrx openLike(final JsonNodeReadOnlyTrx source) {
    return of(source.getResourceSession().beginNodeReadOnlyTrx(source.getRevisionNumber()),
        source.isRevisionRequested());
  }

  /**
   * Whether a scan reads a revision its query asked for.
   *
   * @param source what the scan reads; {@code null} if the query does not say
   * @param context the context that holds a bound source
   * @return {@code true} for a document opened with a revision number, and for a bound item whose
   *         reader says so
   */
  public static boolean isRequested(final SourceRef source, final QueryContext context) {
    if (source == null) {
      return false;
    }
    return switch (source.kind()) {
      case DOCUMENT -> !source.opensLatestRevision();
      case VARIABLE -> isRequested(context.resolve(source.variableName()));
      case CONTEXT_ITEM -> isRequested(context.getContextItem());
      case UNKNOWN -> false;
    };
  }

  private static boolean isRequested(final Sequence bound) {
    return bound instanceof JsonDBItem item && item.getTrxUnpositioned().isRevisionRequested();
  }
}
