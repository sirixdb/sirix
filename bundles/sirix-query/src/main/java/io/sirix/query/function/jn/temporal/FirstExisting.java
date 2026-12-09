package io.sirix.query.function.jn.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonItemFactory;

/**
 * <p>
 * Function for selecting a node in the revision it first existed. The parameter is the context
 * node. Supported signature is:
 * </p>
 * <ul>
 * <li><code>jn:first-existing($doc as json-item()) as json-item()*</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class FirstExisting extends AbstractFunction {

  /**
   * Function name.
   */
  public final static QNm FIRST_EXISTING = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "first-existing");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public FirstExisting(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final JsonDBItem item = (JsonDBItem) args[0];
    final var resourceSession = item.getTrx().getResourceSession();
    // QRY-801: the store's implicit revision is the most recent one this query sees.
    final int mostRecent = ImplicitRevisionResolver.forItem(ctx, item);

    final RevisionReferencesNode indexNode =
        item.getTrx().getStorageEngineReader().getRecord(item.getNodeKey(), IndexType.RECORD_TO_REVISIONS, 0);

    if (indexNode != null) {
      final var revision = indexNode.getRevisions()[0];
      if (revision > mostRecent) {
        return null;
      }
      final var rtx = resourceSession.beginNodeReadOnlyTrx(revision);
      rtx.moveTo(item.getNodeKey());
      return new JsonItemFactory().getSequence(rtx, item.getCollection());
    }

    for (int revisionNumber = 1; revisionNumber <= mostRecent; revisionNumber++) {
      final var rtx = resourceSession.beginNodeReadOnlyTrx(revisionNumber);
      if (rtx.moveTo(item.getNodeKey())) {
        return new JsonItemFactory().getSequence(rtx, item.getCollection());
      } else {
        rtx.close();
      }
    }
    return null;
  }
}
