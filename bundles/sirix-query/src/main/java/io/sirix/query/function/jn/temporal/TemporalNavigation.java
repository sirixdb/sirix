package io.sirix.query.function.jn.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.AbstractJsonDBArray;
import io.sirix.query.json.FieldNameJsonDBItem;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.json.TemporalJsonDBItem;
import io.sirix.query.stream.json.TemporalSirixJsonItemStream;

/**
 * The single dispatch point of the temporal navigation functions (spec:
 * {@code docs/TEMPORAL_FUNCTIONS_SPEC.md}).
 *
 * <p>
 * Every item read from a Sirix store has a node key that is stable across revisions, so the
 * temporal axes apply to all of them. Objects and arrays implement {@link TemporalJsonDBItem} and
 * keep their own result views (object, array, slice, key array). Every other stored item - numbers,
 * strings, booleans, {@code null} and object field names - is routed through its node key and
 * re-materialized per revision by {@link JsonItemFactory}, so a value comes back with the type and
 * value it has in that revision. Items not backed by a store node raise
 * {@link JNFun#ERR_NOT_A_STORED_ITEM}.
 * </p>
 *
 * <p>
 * A navigation forward in time stops at the query's implicit revision for the item's resource
 * (QRY-801): the store's resolver answers the most recent revision by default, so an unpinned query
 * walks to the real head as it always did, while a REST snapshot (REST-403) answers the revision it
 * pins and no later revision becomes reachable. Navigating backwards needs no ceiling - the first,
 * previous and past axes never reach a revision later than the item's own.
 * </p>
 */
final class TemporalNavigation {

  /** A navigation to at most one other revision. */
  enum Step {
    FIRST, PREVIOUS, NEXT
  }

  /** A navigation over a run of revisions. */
  enum Range {
    PAST, FUTURE, ALL_TIMES
  }

  private TemporalNavigation() {}

  /**
   * Validates the argument of a temporal function eagerly, before any lazy evaluation.
   *
   * @param function the function name, for the error message
   * @param argument the function argument
   * @return the argument, a {@link JsonDBItem} (objects and arrays are also
   *         {@link TemporalJsonDBItem}s)
   * @throws QueryException {@link JNFun#ERR_NOT_A_STORED_ITEM} if the argument is not a stored item
   */
  static Sequence requireStored(final QNm function, final Sequence argument) {
    if (argument instanceof JsonDBItem) {
      return argument;
    }
    final String type = argument instanceof Item item
        ? item.itemType().toString()
        : String.valueOf(argument);
    throw new QueryException(JNFun.ERR_NOT_A_STORED_ITEM,
        "%s requires an item read from a Sirix store (it navigates the item's node history), but got a computed %s",
        function, type);
  }

  /**
   * Navigates to the same node in at most one other revision.
   *
   * @param function the function name, for the error message
   * @param step which revision
   * @param argument the function argument
   * @param context the query context, for the implicit revision a forward step stops at
   * @return the node's item in that revision, or {@code null} (empty) if the node is absent there
   */
  static Sequence step(final QNm function, final Step step, final Sequence argument, final QueryContext context) {
    final JsonDBItem item = (JsonDBItem) requireStored(function, argument);
    if (step == Step.NEXT && item.getTrx().getRevisionNumber() >= ImplicitRevisionResolver.forItem(context, item)) {
      return null;
    }
    if (item instanceof TemporalJsonDBItem<?> temporal) {
      return switch (step) {
        case FIRST -> temporal.getFirst();
        case PREVIOUS -> temporal.getPrevious();
        case NEXT -> temporal.getNext();
      };
    }
    final JsonNodeReadOnlyTrx rtx = positionedTrx(item);
    final JsonResourceSession session = rtx.getResourceSession();
    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = switch (step) {
      case FIRST -> new FirstAxis<>(session, rtx);
      case PREVIOUS -> new PreviousAxis<>(session, rtx);
      case NEXT -> new NextAxis<>(session, rtx);
    };
    if (axis.hasNext()) {
      return JsonItemFactory.INSTANCE.getSequence(axis.next(), item.getCollection(), isFieldName(item));
    }
    return null;
  }

  /**
   * The item's node in the last revision the query may read, the resolved implicit revision
   * (QRY-801), or {@code null} (empty) when the node does not exist there.
   *
   * <p>
   * The resolved revision is the ceiling, so the most recent revision is never read: reading it to
   * decide whether the ceiling binds would let a commit between that read and the axis' own read of
   * it escape the pin. When the resolver answers the most recent revision this is what
   * {@link LastAxis} does, the revision it opens included.
   * </p>
   *
   * @param function the function name, for the error message
   * @param argument the function argument
   * @param context the query context, for the resolved revision
   * @return the node's item in the resolved revision, or {@code null} (empty) if absent there
   */
  static Sequence last(final QNm function, final Sequence argument, final QueryContext context) {
    final JsonDBItem item = (JsonDBItem) requireStored(function, argument);
    return inRevision(item, ImplicitRevisionResolver.forItem(context, item));
  }

  /**
   * Navigates to the same node over a run of revisions.
   *
   * @param range which revisions
   * @param argument the function argument, already checked by {@link #requireStored}
   * @param includeSelf whether {@link Range#PAST}/{@link Range#FUTURE} include the item's own
   *        revision; ignored for {@link Range#ALL_TIMES}
   * @param context the query context, for the implicit revision a forward run stops at
   * @return a stream of the node's items, one per revision
   */
  // Producer covariance preserves each structural view without an adapter or unchecked cast.
  @SuppressWarnings("java:S1452")
  static Stream<? extends Item> range(final Range range, final Sequence argument, final boolean includeSelf,
      final QueryContext context) {
    if (range == Range.PAST) {
      return revisions(range, argument, includeSelf);
    }
    final int ceiling = ImplicitRevisionResolver.forItem(context, (JsonDBItem) argument);
    return new CeilingStream(revisions(range, argument, includeSelf), ceiling);
  }

  @SuppressWarnings("java:S1452")
  private static Stream<? extends Item> revisions(final Range range, final Sequence argument,
      final boolean includeSelf) {
    if (argument instanceof TemporalJsonDBItem<?> temporal) {
      return switch (range) {
        case PAST -> temporal.getEarlier(includeSelf);
        case FUTURE -> temporal.getFuture(includeSelf);
        case ALL_TIMES -> temporal.getAllTimes();
      };
    }
    final JsonDBItem item = (JsonDBItem) argument;
    final JsonNodeReadOnlyTrx rtx = positionedTrx(item);
    final JsonResourceSession session = rtx.getResourceSession();
    final IncludeSelf include = includeSelf
        ? IncludeSelf.YES
        : IncludeSelf.NO;
    final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = switch (range) {
      case PAST -> new PrefetchedPastAxis<>(session, rtx, include);
      case FUTURE -> new PrefetchedFutureAxis<>(session, rtx, include);
      case ALL_TIMES -> new PrefetchedAllTimeAxis<>(session, rtx);
    };
    return new TemporalSirixJsonItemStream(axis, item.getCollection(), isFieldName(item));
  }

  /**
   * The item's node in {@code revision}: {@code null} (empty) when the node does not exist there.
   *
   * <p>
   * {@link JsonItemFactory} dispatches on the node kind alone, which answers an array node with the
   * whole array. An item that is a view of its array - a positional slice, an object's key or value
   * array - therefore rebuilds its own view, as every other temporal navigation of it does. Every
   * other item is the node itself, which the factory materializes for the revision.
   * </p>
   */
  private static Sequence inRevision(final JsonDBItem item, final int revision) {
    final long nodeKey = item.getNodeKey();
    final JsonNodeReadOnlyTrx rtx = item.getTrx().getResourceSession().beginNodeReadOnlyTrx(revision);
    if (!rtx.moveTo(nodeKey)) {
      rtx.close();
      return null;
    }
    return item instanceof AbstractJsonDBArray<?> array
        ? array.createInstance(rtx, array.getCollection())
        : JsonItemFactory.INSTANCE.getSequence(rtx, item.getCollection(), isFieldName(item));
  }

  /**
   * The item's cursor, positioned on its node: the axes read the node key and revision from it. A
   * value item's {@code getTrx()} moves the shared cursor back to the item's node.
   */
  private static JsonNodeReadOnlyTrx positionedTrx(final JsonDBItem item) {
    return item.getTrx();
  }

  private static boolean isFieldName(final JsonDBItem item) {
    return item instanceof FieldNameJsonDBItem;
  }

  /**
   * A forward run of revisions cut at the ceiling. The temporal axes ascend, so the first item past
   * it ends the run: the underlying stream is closed right there instead of being walked to the
   * head, and only one wrapper per call is allocated, never one per revision.
   */
  private static final class CeilingStream implements Stream<Item> {

    private final Stream<? extends Item> revisions;

    private final int ceiling;

    private boolean done;

    CeilingStream(final Stream<? extends Item> revisions, final int ceiling) {
      this.revisions = revisions;
      this.ceiling = ceiling;
    }

    @Override
    public Item next() {
      if (done) {
        return null;
      }
      final Item item = revisions.next();
      if (item == null) {
        done = true;
        return null;
      }
      // Every item a temporal axis yields is a stored item: it carries the cursor it was read with.
      if (((StructuredDBItem<?>) item).getTrx().getRevisionNumber() > ceiling) {
        done = true;
        revisions.close();
        return null;
      }
      return item;
    }

    @Override
    public void close() {
      revisions.close();
    }
  }
}
