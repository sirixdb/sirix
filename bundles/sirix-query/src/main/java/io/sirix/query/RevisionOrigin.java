package io.sirix.query;

import io.brackit.query.compiler.optimizer.SourceRef;
import io.brackit.query.QueryContext;
import io.brackit.query.jdm.Sequence;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.json.JsonDBItem;

/**
 * Whether a query asked for the revision of a reader it opens ({@code spec: QRY-811}). An update of an
 * item starts from a revision that was asked for; otherwise it belongs to the newest revision.
 */
public final class RevisionOrigin {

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
    return bound instanceof JsonDBItem item && item.getTrx().isRevisionRequested();
  }
}
