package io.sirix.transfer;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/** A JSON document as plain objects: the model the random histories are checked against. */
final class PlainDocument {

  /** A value, or a field with its value. */
  static final class Item {
    @Nullable
    String name;
    /** {@code null} for an object or an array. */
    @Nullable
    String literal;
    boolean object;
    final List<Item> children = new ArrayList<>();

    static Item scalar(final @Nullable String name, final String literal) {
      final var item = new Item();
      item.name = name;
      item.literal = literal;
      return item;
    }

    static Item container(final @Nullable String name, final boolean object, final Item... children) {
      final var item = new Item();
      item.name = name;
      item.object = object;
      item.children.addAll(List.of(children));
      return item;
    }

    boolean isContainer() {
      return literal == null;
    }

    boolean hasField(final @Nullable String field) {
      return object && children.stream().anyMatch(child -> child.name != null && child.name.equals(field));
    }

    Item copy() {
      final var item = new Item();
      item.name = name;
      item.literal = literal;
      item.object = object;
      children.forEach(child -> item.children.add(child.copy()));
      return item;
    }

    void write(final StringBuilder out) {
      if (name != null) {
        out.append(quoted(name)).append(':');
      }
      if (literal != null) {
        out.append(literal);
        return;
      }
      out.append(object
          ? '{'
          : '[');
      for (int i = 0; i < children.size(); i++) {
        if (i > 0) {
          out.append(',');
        }
        children.get(i).write(out);
      }
      out.append(object
          ? '}'
          : ']');
    }
  }

  static String quoted(final String text) {
    return '"' + text.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + '"';
  }

  final List<Item> top = new ArrayList<>();

  PlainDocument copy() {
    final var document = new PlainDocument();
    top.forEach(item -> document.top.add(item.copy()));
    return document;
  }

  /** The items in document order. */
  List<Item> items(final Predicate<Item> filter) {
    final List<Item> items = new ArrayList<>();
    collect(top, filter, items);
    return items;
  }

  private static void collect(final List<Item> from, final Predicate<Item> filter, final List<Item> into) {
    for (final Item item : from) {
      if (filter.test(item)) {
        into.add(item);
      }
      collect(item.children, filter, into);
    }
  }

  /** The list that holds an item. */
  List<Item> siblings(final Item item) {
    if (top.contains(item)) {
      return top;
    }
    return parent(item).children;
  }

  Item parent(final Item item) {
    return items(candidate -> candidate.children.contains(item)).getFirst();
  }

  boolean isTop(final Item item) {
    return top.contains(item);
  }

  /** The text the serializer writes, which writes a document without content as {@code null}. */
  @Override
  public String toString() {
    if (top.isEmpty()) {
      return "null";
    }
    final var out = new StringBuilder();
    top.forEach(item -> item.write(out));
    return out.toString();
  }
}
