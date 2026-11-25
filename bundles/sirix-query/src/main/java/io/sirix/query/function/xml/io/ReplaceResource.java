package io.sirix.query.function.xml.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.DocumentParser;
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

import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * <p>
 * Replace one resource of a collection with new content, atomically and with a fresh history. The
 * supported signatures are:
 * </p>
 *
 * <pre>
 * <code>xn:replace-resource($coll as xs:string, $res as xs:string, $node as node()) as node()?</code>
 * <code>xn:replace-resource($coll as xs:string, $res as xs:string, $node as node(), $commit-message as xs:string) as node()?</code>
 * <code>xn:replace-resource($coll as xs:string, $res as xs:string, $node as node(), $commit-message as xs:string, $commit-timestamp as xs:dateTime) as node()?</code>
 * </pre>
 *
 * <p>
 * The replaced revisions are discarded and the new content becomes revision 1 of a new history. The
 * replaced resource stays complete and readable until the new one is written, so a failure leaves
 * it untouched (TXN-405); a replacement is refused while another session holds the resource, and it
 * requires CREATE, MODIFY and DELETE. An absent resource is refused with {@code SIRIXDBF0007}: use
 * {@code xn:store} to add one. The contract is specified in
 * {@code docs/STORE_LOAD_FUNCTIONS_SPEC.md}.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
@FunctionAnnotation(
    description = "Replace one resource of a collection with the given node, atomically and with a "
        + "fresh history: the old revisions are discarded and the new content becomes revision 1. "
        + "The replaced resource survives a failed replacement unchanged. Requires CREATE, MODIFY "
        + "and DELETE; an absent resource is refused with SIRIXDBF0007.",
    parameters = {"$coll", "$res", "$node", "$commit-message", "$commit-timestamp"})
public final class ReplaceResource extends AbstractFunction {

  /** Replace-resource function name. */
  public static final QNm REPLACE_RESOURCE = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "replace-resource");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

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
      final String collectionName = FunUtil.getString(args, 0, "collName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resName", null, null, true);
      final Sequence content = args[2];
      if (content == null) {
        throw new QueryException(new QNm("No node to replace the resource with specified!"));
      }
      final String commitMessage = args.length >= 4
          ? FunUtil.getString(args, 3, "commitMessage", null, null, false)
          : null;
      final Instant commitTimestamp = args.length >= 5
          ? dateTimeToInstant.convert((DateTime) args[4])
          : null;

      // Replacing discards a history: authorize before the store, the target or the input is
      // touched, as the store and load functions authorize creation.
      ResourceReplacements.authorize(ctx, collectionName, resourceName);

      final XmlDBStore store = (XmlDBStore) ctx.getNodeStore();
      final XmlDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        throw new QueryException(XMLFun.ERR_RESOURCE_NOT_FOUND, "Database '%s' does not exist", collectionName);
      }
      // Acquire and validate the input before the target is prepared: over REST the argument is
      // supplied content, never a server path (REST-210).
      final NodeSubtreeParser parser = parserOf(content, store instanceof ContentOnlyStore);
      ResourceReplacements.replace(XMLFun.ERR_RESOURCE_NOT_FOUND, collectionName, collection.getDatabase(),
          resourceName, () -> releaseSession(collection, resourceName),
          staged -> write(collection, staged, parser, commitMessage, commitTimestamp));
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

  /** Exactly one node, or one inline document over REST, replaces one resource. */
  private static NodeSubtreeParser parserOf(final Sequence content, final boolean contentOnly) {
    if (contentOnly) {
      final Sequence validated = ImportInput.strings(content, true);
      if (!(validated instanceof Atomic document)) {
        throw new QueryException(new QNm("Exactly one document replaces a resource"));
      }
      return new DocumentParser(document.stringValue());
    }
    try (final Iter iterator = content.iterate()) {
      final Item item = iterator.next();
      if (!(item instanceof Node<?> node)) {
        throw new QueryException(new QNm("Exactly one node replaces a resource"));
      }
      if (iterator.next() != null) {
        throw new QueryException(new QNm("Exactly one node replaces a resource"));
      }
      return new Store.StoreParser(node);
    }
  }

  /**
   * Close the session this store holds for the target, so the caller's own earlier read of the
   * resource does not block its replacement. {@code jn:drop-resource} releases the session the same
   * way before removing a resource.
   */
  static void releaseSession(final XmlDBCollection collection, final String resourceName) {
    collection.getDocument(resourceName).getTrx().getResourceSession().close();
  }
}
