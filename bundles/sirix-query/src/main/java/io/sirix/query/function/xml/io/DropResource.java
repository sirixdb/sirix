package io.sirix.query.function.xml.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.node.XmlDBStore;

/**
 * <p>
 * Function for removing one resource of a collection, with its history. The supported signature is:
 * </p>
 *
 * <pre>
 * <code>xn:drop-resource($coll as xs:string, $res as xs:string) as empty-sequence()</code>
 * </pre>
 *
 * <p>
 * The XML counterpart of {@code jn:drop-resource}: it is what the migration message of the removed
 * {@code $create-new} argument names for XML callers who used the flag to put unrelated content
 * under a name (docs/STORE_LOAD_FUNCTIONS_SPEC.md). Every other resource of the collection keeps
 * its content, revisions and indexes, and an absent resource is refused with
 * {@code SIRIXDBF0007}.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
@FunctionAnnotation(
    description = "Remove one resource of a collection with its history. Every other resource is "
        + "kept; an absent resource is refused with SIRIXDBF0007. Requires DELETE.",
    parameters = {"$coll", "$res"})
public final class DropResource extends AbstractFunction {

  /** Drop-resource function name. */
  public static final QNm DROP_RESOURCE = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "drop-resource");

  /**
   * Constructor.
   *
   * @param name the function name
   * @param signature the signature
   */
  public DropResource(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final String collectionName = FunUtil.getString(args, 0, "collName", "collection", null, true);
    final String resourceName = FunUtil.getString(args, 1, "resName", null, null, true);

    // Dropping discards a history, so it needs DELETE before anything is removed.
    MutationAuthorization.requireDelete(ctx, collectionName);

    final XmlDBCollection collection = ((XmlDBStore) ctx.getNodeStore()).lookup(collectionName);
    if (collection == null) {
      throw new QueryException(XMLFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
    }
    if (!collection.getDatabase().existsResource(resourceName)) {
      throw new QueryException(XMLFun.ERR_RESOURCE_NOT_FOUND, "Resource '%s' does not exist in database '%s'",
          resourceName, collectionName);
    }
    // Release the session this store holds for the resource before removing it, and remove it
    // through the collection so its cached documents go with it, as jn:drop-resource does.
    final long id;
    try (final XmlResourceSession session = collection.getDocument(resourceName).getTrx().getResourceSession()) {
      id = session.getResourceConfig().getID();
    }
    collection.remove(id);
    return null;
  }

  @Override
  public boolean isUpdating() {
    return true;
  }
}
