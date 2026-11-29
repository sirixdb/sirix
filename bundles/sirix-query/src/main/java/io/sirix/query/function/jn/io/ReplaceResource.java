package io.sirix.query.function.jn.io;

import com.google.gson.stream.JsonReader;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.ImportInput;
import io.sirix.query.function.ResourceReplacements;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;

/**
 * <p>
 * Replace one resource of a collection with new content, atomically and with a fresh history. The
 * supported signatures are:
 * </p>
 *
 * <pre>
 * <code>jn:replace-resource($coll as xs:string, $res as xs:string, $fragment as xs:string) as json-item()?</code>
 * <code>jn:replace-resource($coll as xs:string, $res as xs:string, $fragment as xs:string, $options as object()?) as json-item()?</code>
 * </pre>
 *
 * <p>
 * The replaced revisions are discarded and the new content becomes revision 1 of a new history. The
 * atomicity and recovery contract is TXN-405; a replacement is refused while another session holds
 * the resource, and it requires CREATE, MODIFY and DELETE. An absent resource is refused with
 * {@code SIRIXDBF0007}: use {@code jn:store} to add one. The contract is specified in
 * {@code docs/STORE_LOAD_FUNCTIONS_SPEC.md}.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
@FunctionAnnotation(
    description = "Replace one resource of a collection with the given fragment, atomically and "
        + "with a fresh history: the old revisions are discarded and the new content becomes "
        + "revision 1. A failure before publication leaves the replaced resource unchanged. After "
        + "publication the new content is the resource even if cleanup of the superseded copy fails. "
        + "An interrupted publish is resolved when the database is next opened (TXN-405). Requires "
        + "CREATE, MODIFY and DELETE; an absent resource is refused with SIRIXDBF0007.",
    parameters = {"$coll", "$res", "$fragment", "$options"})
public final class ReplaceResource extends AbstractFunction {

  /** Replace-resource function name. */
  public static final QNm REPLACE_RESOURCE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "replace-resource");

  /**
   * Constructor.
   *
   * @param name the function name
   * @param signature the signature
   */
  public ReplaceResource(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    try {
      final String collectionName = FunUtil.getString(args, 0, "collectionName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resourceName", "resource", null, true);
      final Sequence content = args[2];
      if (content == null) {
        throw new QueryException(new QNm("No fragment to replace the resource with specified!"));
      }
      final Object options = args.length >= 4 && args[3] != null
          ? (Object) args[3]
          : new ArrayObject(new QNm[0], new Sequence[0]);

      // Replacing discards a history: authorize before the store, the target or the input is
      // touched, as the store and load functions authorize creation.
      ResourceReplacements.authorize(ctx, collectionName, resourceName);
      // Acquire and validate the content before the target is prepared, as a load acquires its
      // sources: invalid or unreadable input must leave the replaced resource alone.
      final Sequence snapshot = ImportInput.snapshotStrings(content);
      final String fragment = snapshot instanceof Str string && string.stringValue().isEmpty()
          ? ""
          : ImportInput.json(snapshot);

      final JsonDBStore store = (JsonDBStore) ctx.getJsonItemStore();
      final JsonDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        throw new QueryException(JNFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
      }
      ResourceReplacements.replace(JNFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(), resourceName,
          () -> releaseSession(collection, resourceName), staged -> write(collection, staged, fragment, options));
      return null;
    } catch (final QueryException refusal) {
      throw refusal;
    } catch (final Exception e) {
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }

  private static void write(final JsonDBCollection collection, final String stagedResourceName, final String fragment,
      final Object options) {
    if (fragment.isEmpty()) {
      collection.importResource(stagedResourceName, null, options);
      return;
    }
    try (final JsonReader reader = JsonShredder.createStringReader(fragment)) {
      collection.importResource(stagedResourceName, reader, options);
    } catch (final Exception e) {
      throw new QueryException(e, new QNm("Failed to insert subtree: " + e.getMessage()));
    }
  }

  /**
   * Close the session this store holds for the target, so the caller's own earlier read of the
   * resource does not block its replacement. {@code jn:drop-resource} releases the session the same
   * way before removing a resource.
   */
  static void releaseSession(final JsonDBCollection collection, final String resourceName) {
    collection.getDatabase().beginResourceSession(resourceName).close();
  }
}
