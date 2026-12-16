package io.sirix.query.function.sdb.trx;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.api.ResourceSession;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.function.sdb.SDBFun;

/**
 * <p>
 * Function for determining if the item has been deleted or not. Supported signature is:
 * </p>
 * <ul>
 * <li><code>sdb:is-deleted($item as xs:structured-item) as xs:boolean</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class IsDeleted extends AbstractFunction {

  /**
   * Get function name.
   */
  public final static QNm IS_DELETED = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "is-deleted");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public IsDeleted(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final StructuredDBItem<?> item = ((StructuredDBItem<?>) args[0]);
    final NodeReadOnlyTrx rtx = item.getTrx();

    final var resourceSession = rtx.getResourceSession();
    // QRY-801: the store's implicit revision is the most recent one this query sees.
    final var mostRecentRevisionNumber = ImplicitRevisionResolver.forItem(ctx, item);
    if (mostRecentRevisionNumber == 0) {
      return Bool.TRUE;
    }
    // Close the temporary transactions (try-with-resources): they used to leak unbounded within
    // a long-lived session when sdb:is-deleted was called repeatedly (ItemHistory closes
    // correctly; this function didn't).
    try (final NodeReadOnlyTrx rtxInMostRecentRevision = getTrx(resourceSession, mostRecentRevisionNumber)) {
      // RecordRevisionsLookup owns the storeNodeHistory/stale-record guards — the previous raw
      // getRecord + unchecked assignment threw a ClassCastException on resources without
      // storeNodeHistory (the shared trie can return an unrelated record kind).
      final int[] revisions = RecordRevisionsLookup.revisionsFor(rtxInMostRecentRevision, item.getNodeKey());

      if (revisions == null) {
        return rtxInMostRecentRevision.moveTo(item.getNodeKey())
            ? Bool.FALSE
            : Bool.TRUE;
      } else {
        final var mostRecentRevisionOfItem = revisions[revisions.length - 1];
        try (final NodeReadOnlyTrx rtxInMostRecentRevisionOfItem = getTrx(resourceSession, mostRecentRevisionOfItem)) {
          return rtxInMostRecentRevisionOfItem.moveTo(item.getNodeKey())
              ? Bool.FALSE
              : Bool.TRUE;
        }
      }
    }
  }

  private NodeReadOnlyTrx getTrx(ResourceSession<?, ?> resourceSession, int mostRecentRevisionOfItem) {
    return resourceSession.beginNodeReadOnlyTrx(mostRecentRevisionOfItem);
  }
}
