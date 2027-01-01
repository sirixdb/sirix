package io.sirix.query.function.xml.io;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.module.StaticContext;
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
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.query.node.XmlStoreOptions;
import io.brackit.query.util.io.URIHandler;

import java.io.InputStream;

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
 * <code>xn:replace-resource-from($coll as xs:string, $res as xs:string, $source as xs:string, $options as object()) as node()?</code>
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
        + "and DELETE; an absent resource is refused with SIRIXDBF0007. The fourth argument is the commit "
        + "message or an options object with the members dropWhitespaceOnlyText, "
        + "ignoreExternalDefinitions, commitMessage and commitTimestamp.",
    parameters = {"$coll", "$res", "$source", "$commit-message-or-options", "$commit-timestamp"})
public final class ReplaceResourceFrom extends AbstractFunction {

  /** Replace-resource-from function name. */
  public static final QNm REPLACE_RESOURCE_FROM = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "replace-resource-from");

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
      final XmlStoreOptions options = options(args);

      ResourceReplacements.authorize(ctx, collectionName, resourceName);
      final XmlDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        throw new QueryException(XMLFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
      }
      ResourceReplacements.requireExistingResource(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName,
          collection.getDatabase(), resourceName);

      if (store instanceof ContentOnlyStore) {
        final Sequence validated = ImportInput.xmlStrings(args[2], options.loadOptions());
        if (!(validated instanceof Atomic document)) {
          throw new QueryException(new QNm("Exactly one document replaces a resource"));
        }
        final NodeSubtreeParser parser = new XmlDocumentParser(document.stringValue(), options.loadOptions());
        ResourceReplacements.replace(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
            resourceName, () -> ReplaceResource.releaseSession(collection, resourceName),
            staged -> write(collection, staged, parser, options));
        return null;
      }

      final String source = FunUtil.getString(args, 2, "source", null, null, true);
      // Acquire the source before the target is prepared (REST-210).
      try (final InputStream input = URIHandler.getInputStream(source)) {
        final NodeSubtreeParser parser = new XmlDocumentParser(input, options.loadOptions());
        ResourceReplacements.replace(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
            resourceName, () -> ReplaceResource.releaseSession(collection, resourceName),
            staged -> write(collection, staged, parser, options));
      }
      return null;
    } catch (final QueryException refusal) {
      throw refusal;
    } catch (final Exception e) {
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }

  /**
   * The fourth argument is the commit message or the options object, validated before anything is
   * touched.
   */
  private XmlStoreOptions options(final Sequence[] args) {
    final Sequence fourth = args.length >= 4
        ? args[3]
        : null;
    if (fourth instanceof Object object) {
      if (args.length >= 5) {
        throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
            "With an options object the commit timestamp of xn:replace-resource-from is its commitTimestamp member, "
                + "not a fifth argument");
      }
      return XmlStoreOptions.ofReplacement(object, "xn:replace-resource-from");
    }
    if (args.length < 4) {
      return XmlStoreOptions.none();
    }
    if (!(fourth instanceof Item message) || !(message.atomize() instanceof Str commitMessage)) {
      throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
          "The fourth argument of xn:replace-resource-from is the string commit message or the options object");
    }
    return XmlStoreOptions.ofCommit(commitMessage.stringValue(), args.length >= 5
        ? dateTimeToInstant.convert((DateTime) args[4])
        : null);
  }

  private static void write(final XmlDBCollection collection, final String stagedResourceName,
      final NodeSubtreeParser parser, final XmlStoreOptions options) {
    collection.importResource(stagedResourceName, parser, options.commitMessage(), options.commitTimestamp());
  }
}
