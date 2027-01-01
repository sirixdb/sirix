package io.sirix.query.json;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * Content of an update that is read through the writer that stores it. The writer has one cursor
 * and one state: it would lose its place between reading and writing, and an item that is inserted
 * into itself would grow while it is read. Such content is copied before the update (QRY-951).
 */
final class ContentOfWriter {

  private ContentOfWriter() {}

  /**
   * The content to store: a copy in memory if an item of a writer is in it, else the content itself.
   * Items of a writer come from a program that made them; a query reads a committed revision. So only
   * an update of such an item looks for others inside of the content.
   *
   * @param target the transaction that the updated item was read with
   * @param content the value to store
   */
  static @Nullable Sequence detached(final JsonNodeReadOnlyTrx target, final @Nullable Sequence content) {
    final boolean isToCopy = target instanceof JsonNodeTrx
        ? holdsItemOfWriter(content)
        : isItemOfWriter(content);
    return isToCopy
        ? copy(content)
        : content;
  }

  private static boolean isItemOfWriter(final @Nullable Sequence value) {
    return value instanceof final JsonDBItem item && item.getTrxUnpositioned() instanceof JsonNodeTrx;
  }

  private static boolean holdsItemOfWriter(final @Nullable Sequence value) {
    if (value instanceof JsonDBItem) {
      return isItemOfWriter(value);
    }
    if (value instanceof final Array array) {
      for (int i = 0, length = array.len(); i < length; i++) {
        if (holdsItemOfWriter(array.at(i))) {
          return true;
        }
      }
    } else if (value instanceof final Object object) {
      for (int i = 0, length = object.len(); i < length; i++) {
        if (holdsItemOfWriter(object.value(i))) {
          return true;
        }
      }
    }
    return false;
  }

  private static @Nullable Sequence copy(final @Nullable Sequence value) {
    if (value instanceof final Array array) {
      final int length = array.len();
      final List<Sequence> items = new ArrayList<>(length);
      for (int i = 0; i < length; i++) {
        items.add(copy(array.at(i)));
      }
      return new DArray(items);
    }
    if (value instanceof final Object object) {
      final QNm[] names = new QNm[object.len()];
      final Sequence[] values = new Sequence[names.length];
      for (int i = 0; i < names.length; i++) {
        names[i] = object.name(i);
        values[i] = copy(object.value(i));
      }
      return new ArrayObject(names, values);
    }
    return value;
  }
}
