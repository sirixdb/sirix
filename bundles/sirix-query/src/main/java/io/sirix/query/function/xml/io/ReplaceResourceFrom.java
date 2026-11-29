package io.sirix.query.function.xml.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.ImportInput;
import io.sirix.query.function.ResourceReplacements;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBStore;
import io.brackit.query.util.io.URIHandler;

import java.io.InputStream;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * <p>
 * Replace one resource of a collection with the document behind a file or URI source, atomically
 * and with a fresh history. The supported signatures are:
 * </p>
 *
 * <pre>
 * <code>xn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string) as node()?</code>
 * <code>xn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string, $commit-message as xs:string) as node()?</code>
 * <code>xn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string, $commit-message as xs:string, $commit-timestamp as xs:dateTime) as node()?</code>
 * </pre>
 *
 * <p>
 * This is {@link ReplaceResource} with a source instead of a node, so it stands to {@code xn:load}
 * as {@code xn:replace-resource} stands to {@code xn:store}: the source is acquired before the
 * target is prepared, so an unavailable source leaves the replaced resource unchanged. Over REST
 * the argument is inline content, never a server path or URL, as {@code xn:load}'s is.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
@FunctionAnnotation(
    description = "Replace one resource of a collection with the document behind the given file or "
        + "URI source, atomically and with a fresh history. The source is acquired before the "
        + "target is prepared, so an unavailable source changes nothing. Requires CREATE, MODIFY "
        + "and DELETE; an absent resource is refused with SIRIXDBF0007.",
    parameters = {"$coll", "$res", "$source", "$commit-message", "$commit-timestamp"})
public final class ReplaceResourceFrom extends AbstractFunction {

  /** Replace-resource-from function name. */
  public static final QNm REPLACE_RESOURCE_FROM =
      new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "replace-resource-from");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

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
    final XmlDBStore store = (XmlDBStore) ctx.getNodeStore();
    try {
      final String collectionName = FunUtil.getString(args, 0, "collName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resName", null, null, true);
      final String commitMessage = args.length >= 4
          ? FunUtil.getString(args, 3, "commitMessage", null, null, false)
          : null;
      final Instant commitTimestamp = args.length >= 5
          ? dateTimeToInstant.convert((DateTime) args[4])
          : null;

      ResourceReplacements.authorize(ctx, collectionName, resourceName);
      final XmlDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        throw new QueryException(XMLFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
      }
      ResourceReplacements.requireExistingResource(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName,
          collection.getDatabase(), resourceName);

      if (store instanceof ContentOnlyStore) {
        final Sequence validated = ImportInput.strings(args[2], true);
        if (!(validated instanceof Atomic document)) {
          throw new QueryException(new QNm("Exactly one document replaces a resource"));
        }
        final NodeSubtreeParser parser = new DocumentParser(document.stringValue());
        ResourceReplacements.replace(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
            resourceName, () -> ReplaceResource.releaseSession(collection, resourceName),
            staged -> write(collection, staged, parser, commitMessage, commitTimestamp));
        return null;
      }

      final String source = FunUtil.getString(args, 2, "source", null, null, true);
      // Acquire the source before the target is prepared (REST-210).
      try (final InputStream input = URIHandler.getInputStream(source)) {
        final NodeSubtreeParser parser = new DocumentParser(input);
        ResourceReplacements.replace(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
            resourceName, () -> ReplaceResource.releaseSession(collection, resourceName),
            staged -> write(collection, staged, parser, commitMessage, commitTimestamp));
      }
      return null;
    } catch (final QueryException refusal) {
      throw refusal;
    } catch (final Exception e) {
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }

  private static void write(final XmlDBCollection collection, final String stagedResourceName,
      final NodeSubtreeParser parser, final @Nullable String commitMessage,
      final @Nullable Instant commitTimestamp) {
    collection.importResource(stagedResourceName, parser, commitMessage, commitTimestamp);
  }
}
