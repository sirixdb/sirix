/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * A JSON document as plain objects outside the store. It knows of the store only the node keys that
 * inserts gave out, and compares a whole revision with itself, link by link and value by value.
 */
final class ModelDocument {

  /** What a node is, beside its name. */
  enum Kind {
    OBJECT(NodeKind.OBJECT, NodeKind.OBJECT_NAMED_OBJECT), ARRAY(NodeKind.ARRAY, NodeKind.OBJECT_NAMED_ARRAY), STRING(
        NodeKind.STRING_VALUE, NodeKind.OBJECT_NAMED_STRING), NUMBER(NodeKind.NUMBER_VALUE,
            NodeKind.OBJECT_NAMED_NUMBER), BOOLEAN(NodeKind.BOOLEAN_VALUE, NodeKind.OBJECT_NAMED_BOOLEAN), NULL(
                NodeKind.NULL_VALUE, NodeKind.OBJECT_NAMED_NULL);

    private final NodeKind plain;
    private final NodeKind named;

    Kind(final NodeKind plain, final NodeKind named) {
      this.plain = plain;
      this.named = named;
    }

    boolean isContainer() {
      return this == OBJECT || this == ARRAY;
    }
  }

  static final class Node {
    final Kind kind;
    /** The name of a field, {@code null} for an element of an array. */
    @Nullable String name;
    @Nullable Object value;
    @Nullable Node parent;
    long key = -1;
    final List<Node> children = new ArrayList<>();

    Node(final Kind kind, final @Nullable String name, final @Nullable Object value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    boolean hasField(final String field) {
      return children.stream().anyMatch(child -> field.equals(child.name));
    }

    void add(final int position, final Node child) {
      child.parent = this;
      children.add(position, child);
    }

    long descendants() {
      long count = children.size();
      for (final Node child : children) {
        count += child.descendants();
      }
      return count;
    }

    boolean isInside(final Node other) {
      for (Node node = this; node != null; node = node.parent) {
        if (node == other) {
          return true;
        }
      }
      return false;
    }

    private Node copy() {
      final Node copy = new Node(kind, name, value);
      copy.key = key;
      for (final Node child : children) {
        copy.add(copy.children.size(), child.copy());
      }
      return copy;
    }

    @Override
    public String toString() {
      final String text = String.valueOf(value);
      return kind + " " + key + (name == null
          ? ""
          : " \"" + name + "\"") + " = " + (value == null
              ? ""
              : value.getClass().getSimpleName() + " ") + (text.length() > 60
                  ? text.substring(0, 60) + "... (" + text.length() + ")"
                  : text);
    }
  }

  /** The array at the top. */
  final Node root;

  ModelDocument(final Node root) {
    this.root = root;
  }

  ModelDocument copy() {
    return new ModelDocument(root.copy());
  }

  List<Node> nodes() {
    final List<Node> nodes = new ArrayList<>();
    collect(root, nodes);
    return nodes;
  }

  /** The nodes by their keys. */
  Map<Long, Node> byKey() {
    final Map<Long, Node> keys = new TreeMap<>();
    nodes().forEach(node -> keys.put(node.key, node));
    return keys;
  }

  /** What a cursor on a node says of its name and value, against the model. */
  static void requireNode(final JsonNodeReadOnlyTrx reader, final Node node) {
    requireEqual(node.key, reader.getNodeKey(), node, "key");
    requireEqual(node.name == null
        ? node.kind.plain
        : node.kind.named, reader.getKind(), node, "kind");
    if (node.name != null) {
      requireEqual(node.name, Objects.requireNonNull(reader.getName()).getLocalName(), node, "name");
    }
    requireValue(reader, node);
  }

  private static void requireValue(final JsonNodeReadOnlyTrx reader, final Node node) {
    switch (node.kind) {
      case STRING -> requireEqual(node.value, reader.getValue(), node, "text");
      case NUMBER -> requireEqual(node.value, reader.getNumberValue(), node, "number");
      case BOOLEAN -> requireEqual(node.value, reader.getBooleanValue(), node, "boolean");
      default -> { // nothing to do for the others
      }
    }
  }

  private static void collect(final Node node, final List<Node> nodes) {
    nodes.add(node);
    for (final Node child : node.children) {
      collect(child, nodes);
    }
  }

  /** Give the nodes of an inserted subtree the keys that the store gave them; the shapes must agree. */
  static void learnKeys(final JsonNodeReadOnlyTrx reader, final Node node, final long key) {
    node.key = key;
    require(reader.moveTo(key), node, "is not in the store");
    long next = node.kind.isContainer()
        ? reader.getFirstChildKey()
        : -1;
    for (final Node child : node.children) {
      learnKeys(reader, child, next);
      reader.moveTo(child.key);
      next = reader.getRightSiblingKey();
    }
  }

  /**
   * Compare a revision of the store with the document.
   *
   * @return a line per node with what the model does not know: its revision numbers and its path
   */
  List<String> requireSame(final JsonNodeReadOnlyTrx reader) {
    final List<String> notes = new ArrayList<>();
    reader.moveToDocumentRoot();
    requireEqual(root.key, reader.getFirstChildKey(), root, "first child of the document");
    requireEqual(1L, reader.getChildCount(), root, "child count of the document");
    requireEqual(root.descendants() + 1, reader.getDescendantCount(), root, "descendant count of the document");
    compare(reader, root, 0, -1, -1, notes);
    return notes;
  }

  private static void compare(final JsonNodeReadOnlyTrx reader, final Node node, final long parent, final long left,
      final long right, final List<String> notes) {
    require(reader.moveTo(node.key), node, "is not in the store");
    requireEqual(node.key, reader.getNodeKey(), node, "key");
    requireEqual(node.name == null
        ? node.kind.plain
        : node.kind.named, reader.getKind(), node, "kind");
    requireEqual(parent, reader.getParentKey(), node, "parent");
    requireEqual(left, reader.getLeftSiblingKey(), node, "left sibling");
    requireEqual(right, reader.getRightSiblingKey(), node, "right sibling");
    if (node.name != null) {
      requireEqual(node.name, Objects.requireNonNull(reader.getName()).getLocalName(), node, "name");
    }
    requireValue(reader, node);
    notes.add(node.key + " " + reader.getPathNodeKey() + " " + reader.getPreviousRevisionNumber() + " "
        + reader.getLastModifiedRevisionNumber());
    if (!node.kind.isContainer()) {
      return;
    }
    final List<Node> children = node.children;
    requireEqual((long) children.size(), reader.getChildCount(), node, "child count");
    requireEqual(node.descendants(), reader.getDescendantCount(), node, "descendant count");
    requireEqual(key(children, 0), reader.getFirstChildKey(), node, "first child");
    requireEqual(key(children, children.size() - 1), reader.getLastChildKey(), node, "last child");
    for (int i = 0; i < children.size(); i++) {
      compare(reader, children.get(i), node.key, key(children, i - 1), key(children, i + 1), notes);
    }
  }

  private static long key(final List<Node> nodes, final int index) {
    return index < 0 || index >= nodes.size()
        ? -1
        : nodes.get(index).key;
  }

  private static void requireEqual(final @Nullable Object expected, final @Nullable Object actual, final Node node,
      final String what) {
    // The class of a number counts: 1 and 1L are different answers.
    if (!Objects.equals(expected, actual)) {
      throw new AssertionError(node + ": " + what + " is " + brief(actual) + ", the model has " + brief(expected));
    }
  }

  private static String brief(final @Nullable Object value) {
    final String text = String.valueOf(value);
    return (value == null
        ? ""
        : value.getClass().getSimpleName() + " ") + (text.length() > 200
            ? text.substring(0, 200) + "... (" + text.length() + ")"
            : text);
  }

  private static void require(final boolean holds, final Node node, final String broken) {
    if (!holds) {
      throw new AssertionError(node + " " + broken);
    }
  }

  /** The keys of the fields with each name. */
  Map<String, LongSet> byName() {
    final Map<String, LongSet> keys = new TreeMap<>();
    for (final Node node : nodes()) {
      if (node.name != null) {
        keys.computeIfAbsent(node.name, name -> new LongOpenHashSet()).add(node.key);
      }
    }
    return keys;
  }

  /** The keys of the fields of a name with each value. */
  Map<Object, LongSet> byValue(final String name) {
    final Map<Object, LongSet> keys = new TreeMap<>();
    for (final Node node : nodes()) {
      if (name.equals(node.name)) {
        keys.computeIfAbsent(Objects.requireNonNull(node.value), value -> new LongOpenHashSet()).add(node.key);
      }
    }
    return keys;
  }

  /** The keys of the nodes of each path, a field and an array being a step of it. */
  Map<String, LongSet> byPath() {
    final Map<String, LongSet> keys = new TreeMap<>();
    addPaths(root, "", keys);
    return keys;
  }

  private static void addPaths(final Node node, final String parent, final Map<String, LongSet> keys) {
    String path = parent;
    if (node.name != null) {
      path += "/" + node.name;
      keys.computeIfAbsent(path, any -> new LongOpenHashSet()).add(node.key);
    }
    if (node.kind == Kind.ARRAY) {
      path += "/[]";
      keys.computeIfAbsent(path, any -> new LongOpenHashSet()).add(node.key);
    }
    for (final Node child : node.children) {
      addPaths(child, path, keys);
    }
  }
}
