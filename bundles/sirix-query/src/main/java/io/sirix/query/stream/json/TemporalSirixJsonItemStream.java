package io.sirix.query.stream.json;

import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.JsonItem;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.query.json.AbstractJsonDBArray;
import io.sirix.query.json.FieldNameJsonDBItem;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonItemFactory;

import static java.util.Objects.requireNonNull;

/**
 * {@link Stream} over a temporal axis that yields, per revision, the navigated item as that
 * revision holds it: a number, string, boolean or {@code null} value, an object field name, an
 * object or an array, and for an item that is a view of its array - a positional slice, an object's
 * key or value array - that same view.
 */
public final class TemporalSirixJsonItemStream implements Stream<JsonItem> {

  /** Temporal axis positioning one read-only transaction per revision on the node. */
  private final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis;

  /** The navigated item, whose collection and structural view each revision's item keeps. */
  private final JsonDBItem item;

  /**
   * Constructor.
   *
   * @param axis the temporal axis
   * @param item the navigated item
   */
  public TemporalSirixJsonItemStream(final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis,
      final JsonDBItem item) {
    this.axis = requireNonNull(axis);
    this.item = requireNonNull(item);
  }

  /**
   * The item's node as the revision of {@code rtx} holds it.
   *
   * <p>
   * {@link JsonItemFactory} dispatches on the node kind alone, which answers an array node with the
   * whole array. An item that is a view of its array - a positional slice, an object's key or value
   * array - therefore rebuilds its own view, as every temporal navigation of it does. Every other
   * item is the node itself, which the factory materializes for the revision, a field name as a
   * name and every other stored item as its value.
   * </p>
   *
   * @param item the navigated item
   * @param rtx a read-only transaction positioned on the item's node
   * @return the item of that revision
   */
  public static JsonItem materialize(final JsonDBItem item, final JsonNodeReadOnlyTrx rtx) {
    return item instanceof AbstractJsonDBArray<?> array
        ? array.createInstance(rtx, array.getCollection())
        : JsonItemFactory.INSTANCE.getSequence(rtx, item.getCollection(), item instanceof FieldNameJsonDBItem);
  }

  @Override
  public JsonItem next() {
    return axis.hasNext()
        ? materialize(item, axis.next())
        : null;
  }

  @Override
  public void close() {
    axis.close();
  }
}
