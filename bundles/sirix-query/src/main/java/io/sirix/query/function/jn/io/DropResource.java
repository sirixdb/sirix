package io.sirix.query.function.jn.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.sirix.access.ResourceConfiguration;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBItem;

/**
 * <p>
 * Function for removing a resource within a database. Supported signature is:
 * </p>
 * <ul>
 * <li><code>jn:drop-resource($coll as xs:string, $res as xs:string)</code></li>
 * </ul>
 *
 * <p>
 * The resource and its history are removed; every other resource keeps its content, revisions and
 * indexes. An absent database or resource is refused with {@code SIRIXDBF0007}, and the drop needs
 * DELETE (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Drop").
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class DropResource extends AbstractFunction {

  /**
   * Doc function name.
   */
  public final static QNm DROP_RESOURCE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "drop-resource");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public DropResource(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    if (args.length != 2) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final String collectionName = ((Str) args[0]).stringValue();

    // Dropping discards a history, so it needs DELETE before anything is opened or removed
    // (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Authorization"), as xn:drop-resource does.
    MutationAuthorization.requireDelete(ctx, collectionName);

    final JsonDBCollection collection = (JsonDBCollection) ctx.getJsonItemStore().lookup(collectionName);
    final String resourceName = ((Str) args[1]).stringValue();

    // An absent target is refused with the same code as the replace functions use, so a caller
    // learns which half of the name was wrong instead of reading "no valid arguments".
    if (collection == null) {
      throw new QueryException(JNFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
    }
    if (!collection.getDatabase().existsResource(resourceName)) {
      throw new QueryException(JNFun.ERR_RESOURCE_NOT_FOUND, "Resource '%s' does not exist in database '%s'",
          resourceName, collectionName);
    }

    JsonDBItem document = collection.getDocument(resourceName);

    long id;
    try (final var resourceSession = document.getResourceSession()) {
      id = resourceSession.getResourceConfig().getID();
    }

    collection.remove(id);

    return null;
  }

  @Override
  public boolean isUpdating() {
    return true;
  }
}
