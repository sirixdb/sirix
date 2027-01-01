package io.sirix.query.function.jn.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.JsonItem;
import io.brackit.query.module.StaticContext;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.query.json.JsonDBItem;

/**
 * <p>
 * Function for selecting a node in the revision it most-recently existed. The parameter is the
 * context node. Supported signature is:
 * </p>
 * <ul>
 * <li><code>jn:last-existing($doc as json-item()) as json-item()*</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class LastExisting extends AbstractFunction {

  /**
   * Function name.
   */
  public final static QNm LAST_EXISTING = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "last-existing");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public LastExisting(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final JsonDBItem item = (JsonDBItem) args[0];

    final var resourceSession = item.getTrx().getResourceSession();
    // QRY-801: the store's implicit revision is the most recent one this query sees; the record's
    // revision list read there holds no later revision.
    final int mostRecent = ImplicitRevisionResolver.forItem(ctx, item);
    if (mostRecent == 0) {
      return null;
    }

    final int[] revisions;
    try (final var pageReadOnlyTrx = resourceSession.beginStorageEngineReader(mostRecent)) {
      revisions = RecordRevisionsLookup.revisionsFor(pageReadOnlyTrx, item.getNodeKey());
    } catch (final Exception e) {
      throw new QueryException(new QNm(e.getMessage()), e);
    }

    if (revisions != null) {
      final int revision = revisions[revisions.length - 1];
      if (revision < mostRecent) {
        // Has been inserted, but never been removed, thus open most recent revision.
        return TemporalNavigation.itemIn(item, exists(resourceSession, revision, item.getNodeKey())
            ? mostRecent
            : revision - 1, mostRecent);
      }
      final JsonItem changed = TemporalNavigation.itemIn(item, revision, mostRecent);
      return changed == null
          ? TemporalNavigation.itemIn(item, revision - 1, mostRecent)
          : changed;
    }

    // Revision 1 is the first revision a resource can hold a record in; revision 0 is the empty
    // bootstrap revision, which the guard above already answers for.
    for (int revisionNumber = mostRecent; revisionNumber >= 1; revisionNumber--) {
      final JsonItem found = TemporalNavigation.itemIn(item, revisionNumber, mostRecent);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  /** Whether {@code revision} holds the node; {@code false} for the revision that removed it. */
  private static boolean exists(final JsonResourceSession session, final int revision, final long nodeKey) {
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      return rtx.moveTo(nodeKey);
    }
  }
}
