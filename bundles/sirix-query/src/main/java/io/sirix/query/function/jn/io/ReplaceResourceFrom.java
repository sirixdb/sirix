package io.sirix.query.function.jn.io;

import com.google.gson.stream.JsonReader;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.ResourceReplacements;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.sirix.service.json.shredder.WaitingJsonReader;
import io.brackit.query.util.io.URIHandler;

import java.io.InputStreamReader;

/**
 * <p>
 * Replace one resource of a collection with the document behind a file or URI source, atomically
 * and with a fresh history. The supported signatures are:
 * </p>
 *
 * <pre>
 * <code>jn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string) as json-item()?</code>
 * <code>jn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string, $options as object()?) as json-item()?</code>
 * </pre>
 *
 * <p>
 * This is {@link ReplaceResource} with a source instead of inline content, so it stands to
 * {@code jn:load} as {@code jn:replace-resource} stands to {@code jn:store}: the source is acquired
 * before the target is prepared, so an unavailable source leaves the replaced resource unchanged.
 * Over REST the argument is inline content, never a server path or URL, as {@code jn:load}'s is.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
@FunctionAnnotation(
    description = "Replace one resource of a collection with the document behind the given file or "
        + "URI source, atomically and with a fresh history. The source is acquired before the "
        + "target is prepared, so an unavailable source changes nothing. Requires CREATE, MODIFY "
        + "and DELETE; an absent resource is refused with SIRIXDBF0007.",
    parameters = {"$coll", "$res", "$source", "$options"})
public final class ReplaceResourceFrom extends AbstractFunction {

  /** Replace-resource-from function name. */
  public static final QNm REPLACE_RESOURCE_FROM =
      new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "replace-resource-from");

  /**
   * Constructor.
   *
   * @param name the function name
   * @param signature the signature
   */
  public ReplaceResourceFrom(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final JsonDBStore store = (JsonDBStore) ctx.getJsonItemStore();
    if (store instanceof ContentOnlyStore) {
      // REST: the argument is supplied content, not a source the server reads (REST-210).
      new ReplaceResource(ReplaceResource.REPLACE_RESOURCE, getSignature()).execute(sctx, ctx, args);
      return null;
    }
    try {
      final String collectionName = FunUtil.getString(args, 0, "collectionName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resourceName", "resource", null, true);
      final String source = FunUtil.getString(args, 2, "source", null, null, true);
      final Object options = args.length >= 4 && args[3] != null
          ? (Object) args[3]
          : new ArrayObject(new QNm[0], new Sequence[0]);

      ResourceReplacements.authorize(ctx, collectionName, resourceName);
      final JsonDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        throw new QueryException(JNFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
      }
      ResourceReplacements.requireExistingResource(JNFun.ERR_RESOURCE_NOT_FOUND, collectionName,
          collection.getDatabase(), resourceName);

      // Acquire the source before the target is prepared (REST-210): an unavailable source must
      // leave the replaced resource and its revisions unchanged.
      try (final JsonReader reader = new WaitingJsonReader(new InputStreamReader(URIHandler.getInputStream(source)))) {
        ResourceReplacements.replace(JNFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
            resourceName, () -> ReplaceResource.releaseSession(collection, resourceName),
            staged -> collection.importResource(staged, reader, options));
      }
      return null;
    } catch (final QueryException refusal) {
      throw refusal;
    } catch (final Exception e) {
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }
}
