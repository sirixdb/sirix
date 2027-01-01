package io.sirix.query;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.IntNumeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jsonitem.array.AbstractArray;
import io.brackit.query.jsonitem.object.AbstractObject;
import io.brackit.query.sequence.AbstractSequence;
import io.brackit.query.sequence.BaseIter;
import io.sirix.query.json.JsonDBDocument;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * Shows the printer of the query library the value of a JSON document in place of its document
 * node, at the top and inside constructed objects, arrays and sequences (QRY-811). The library
 * cannot print the document node, and it is no object, array or atomic value that it could be taken
 * for.
 *
 * <p>
 * The printer goes through a value depth first and is done with a member before it asks for the
 * next one. So one view for each depth serves every constructed value, and printing a constructed
 * value allocates nothing here but the views of the first one. A stored value holds no document
 * node and is passed on.
 */
final class DocumentValues {

  /** The views of one depth. */
  private final class Level {
    private final ObjectView object;
    private final ArrayView array;

    private Level(final int depth) {
      object = new ObjectView(depth);
      array = new ArrayView(depth);
    }
  }

  private final List<Level> levels = new ArrayList<>(4);

  /** The item to print for an item of a result; valid until the next call. */
  Item of(final Item item) {
    return (Item) of(item, 0);
  }

  private Sequence of(final Sequence value, final int depth) {
    if (value instanceof Atomic) {
      return value;
    }
    if (value instanceof final JsonDBDocument document) {
      return document.rootValue();
    }
    if (value instanceof StructuredDBItem<?> || value instanceof ColumnarRecordSequence.RowRecord
        || value instanceof Node<?>) {
      return value;
    }
    if (value instanceof final Object object) {
      return level(depth).object.show(object);
    }
    if (value instanceof final Array array) {
      return level(depth).array.show(array);
    }
    return value instanceof Item
        ? value
        : new Members(value, depth);
  }

  private @Nullable Sequence member(final @Nullable Sequence value, final int depth) {
    return value == null
        ? null
        : of(value, depth + 1);
  }

  private Level level(final int depth) {
    if (depth == levels.size()) {
      levels.add(new Level(depth));
    }
    return levels.get(depth);
  }

  private static UnsupportedOperationException onlyPrinted() {
    return new UnsupportedOperationException("This view is only printed.");
  }

  private final class ObjectView extends AbstractObject {
    private final int depth;
    private @Nullable Object shown;

    private ObjectView(final int depth) {
      this.depth = depth;
    }

    private ObjectView show(final Object object) {
      shown = object;
      return this;
    }

    private Object shown() {
      if (shown == null) {
        throw new IllegalStateException("The view shows no object.");
      }
      return shown;
    }

    @Override
    public int len() {
      return shown().len();
    }

    @Override
    public QNm name(final int index) {
      return shown().name(index);
    }

    @Override
    public @Nullable Sequence value(final int index) {
      return member(shown().value(index), depth);
    }

    @Override
    public IntNumeric length() {
      throw onlyPrinted();
    }

    @Override
    public QNm name(final IntNumeric index) {
      throw onlyPrinted();
    }

    @Override
    public Sequence value(final IntNumeric index) {
      throw onlyPrinted();
    }

    @Override
    public Sequence get(final QNm name) {
      throw onlyPrinted();
    }

    @Override
    public Array names() {
      throw onlyPrinted();
    }

    @Override
    public Array values() {
      throw onlyPrinted();
    }

    @Override
    public Object replace(final QNm name, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Object rename(final QNm name, final QNm newName) {
      throw onlyPrinted();
    }

    @Override
    public Object insert(final QNm name, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Object remove(final QNm name) {
      throw onlyPrinted();
    }

    @Override
    public Object remove(final IntNumeric index) {
      throw onlyPrinted();
    }

    @Override
    public Object remove(final int index) {
      throw onlyPrinted();
    }
  }

  private final class ArrayView extends AbstractArray {
    private final int depth;
    private @Nullable Array shown;

    private ArrayView(final int depth) {
      this.depth = depth;
    }

    private ArrayView show(final Array array) {
      shown = array;
      return this;
    }

    private Array shown() {
      if (shown == null) {
        throw new IllegalStateException("The view shows no array.");
      }
      return shown;
    }

    @Override
    public int len() {
      return shown().len();
    }

    @Override
    public @Nullable Sequence at(final int index) {
      return member(shown().at(index), depth);
    }

    @Override
    public IntNumeric length() {
      throw onlyPrinted();
    }

    @Override
    public Sequence at(final IntNumeric index) {
      throw onlyPrinted();
    }

    @Override
    public List<Sequence> values() {
      throw onlyPrinted();
    }

    @Override
    public Array range(final IntNumeric from, final IntNumeric to) {
      throw onlyPrinted();
    }

    @Override
    public Array replaceAt(final IntNumeric index, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Array replaceAt(final int index, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Array insert(final IntNumeric index, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Array insert(final int index, final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Array append(final Sequence value) {
      throw onlyPrinted();
    }

    @Override
    public Array remove(final int index) {
      throw onlyPrinted();
    }

    @Override
    public Array remove(final IntNumeric index) {
      throw onlyPrinted();
    }
  }

  /** A member that is a sequence of several items. */
  private final class Members extends AbstractSequence {
    private final Sequence items;
    private final int depth;

    private Members(final Sequence items, final int depth) {
      this.items = items;
      this.depth = depth;
    }

    @Override
    public int getSize() {
      return items.getSize();
    }

    @Override
    public Iter iterate() {
      final Iter iterator = items.iterate();
      return new BaseIter() {
        @Override
        public @Nullable Item next() {
          return (Item) member(iterator.next(), depth);
        }

        @Override
        public void close() {
          iterator.close();
        }
      };
    }
  }
}
