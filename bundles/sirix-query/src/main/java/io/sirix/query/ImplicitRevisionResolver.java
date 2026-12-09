package io.sirix.query;

import io.brackit.query.QueryContext;
import io.brackit.query.jdm.Item;
import io.sirix.api.ResourceSession;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.query.node.XmlDBStore;

/**
 * The revision a selection reads when the query names none (QRY-801, spec/QRY-query-execution.md).
 *
 * <p>
 * A query's store carries one resolver ({@link JsonDBStore#implicitRevisions()},
 * {@link XmlDBStore#implicitRevisions()}). Every read path that selects a revision the query does
 * not name asks it: {@code jn:doc} / {@code xn:doc} without a revision, a collection's documents,
 * the optimizer's index and vectorized routes, and the functions that start from the most recent
 * revision. The default, {@link #MOST_RECENT}, answers the most recent revision; a REST snapshot
 * answers the revision it pins (REST-403).
 * </p>
 */
@FunctionalInterface
public interface ImplicitRevisionResolver {

  /** The most recent revision: what an implicit selection reads without another resolver. */
  ImplicitRevisionResolver MOST_RECENT = (database, resource, session) -> session.getMostRecentRevisionNumber();

  /**
   * The revision an implicit selection of {@code resource} reads.
   *
   * @param database the database (collection) name
   * @param resource the resource name
   * @param session the resource's session
   * @return a revision of the resource, at most its most recent one
   */
  int revision(String database, String resource, ResourceSession<?, ?> session);

  /**
   * The revision the functions that start from the most recent revision treat as the most recent one
   * for {@code item}'s resource: its store's resolver, or the most recent revision when the query has
   * no store for the item.
   *
   * @param context the query context
   * @param item a stored JSON item or XML node
   * @return the resolved revision of the item's resource
   * @throws IllegalArgumentException if {@code item} is not stored
   */
  static int forItem(final QueryContext context, final Item item) {
    if (item instanceof JsonDBItem json) {
      final ResourceSession<?, ?> session = json.getTrx().getResourceSession();
      final JsonDBStore store = context instanceof SirixQueryContext sirixContext
          ? sirixContext.getJsonItemStore()
          : null;
      return store == null
          ? session.getMostRecentRevisionNumber()
          : store.implicitRevisions().revision(json.getCollection().getName(), resourceName(session), session);
    }
    if (item instanceof XmlDBNode xml) {
      final ResourceSession<?, ?> session = xml.getTrx().getResourceSession();
      final XmlDBStore store = context instanceof SirixQueryContext sirixContext
          ? sirixContext.getNodeStore()
          : null;
      return store == null
          ? session.getMostRecentRevisionNumber()
          : store.implicitRevisions().revision(xml.getCollection().getName(), resourceName(session), session);
    }
    throw new IllegalArgumentException("Not a stored item: " + item);
  }

  private static String resourceName(final ResourceSession<?, ?> session) {
    return session.getResourceConfig().getResource().getFileName().toString();
  }
}
