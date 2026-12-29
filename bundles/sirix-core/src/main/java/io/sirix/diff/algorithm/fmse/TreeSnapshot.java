package io.sirix.diff.algorithm.fmse;

import io.sirix.node.NodeKind;
import io.sirix.api.NodeCursor;

import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * The structure of a subtree and hashes of its nodes, read once and kept in primitive arrays. A
 * node is named by its position in document order: its descendants are the positions up to
 * {@link #end}.
 */
public final class TreeSnapshot {

  /** Position of a node that does not exist. */
  static final int NONE = -1;

  private static final int INITIAL_CAPACITY = 64;

  private static final long CHILD_FACTOR = 0xD6E8FEB86659FD93L;

  private static final int MAX_WEIGHT = Integer.MAX_VALUE >> 1;

  private final NodeContent content;

  private long[] keys;

  private int[] parents;

  /** Position after the last descendant, for each node. */
  private int[] ends;

  /** Hash of kind and name, for each node. */
  private long[] labels;

  /** Hash of the value or the attributes, for each node. */
  private long[] owns;

  /** Hash of everything below the name: value, attributes and all descendants, for each node. */
  private long[] bodies;

  /** Nodes and letters in the subtree, for each node. */
  private int[] weights;

  /** Hash of the nearest id at or above a node, or zero; {@code null} as long as there is no id. */
  private long[] ids;

  private int size;

  private TreeSnapshot(final NodeContent content) {
    this.content = requireNonNull(content);
    keys = new long[INITIAL_CAPACITY];
    parents = new int[INITIAL_CAPACITY];
    ends = new int[INITIAL_CAPACITY];
    labels = new long[INITIAL_CAPACITY];
    owns = new long[INITIAL_CAPACITY];
    bodies = new long[INITIAL_CAPACITY];
    weights = new int[INITIAL_CAPACITY];
  }

  /**
   * Reads the subtree the cursor stands on. The cursor ends where it started.
   *
   * @param cursor the cursor, on the root of the subtree
   * @param content reads the content of single nodes from the same cursor
   * @return the snapshot
   */
  public static TreeSnapshot of(final NodeCursor cursor, final NodeContent content) {
    requireNonNull(cursor);
    final TreeSnapshot tree = new TreeSnapshot(content);
    int current = tree.add(cursor.getNodeKey(), NONE);
    while (true) {
      if (cursor.hasFirstChild()) {
        cursor.moveToFirstChild();
        current = tree.add(cursor.getNodeKey(), current);
        continue;
      }
      while (current != 0 && !cursor.hasRightSibling()) {
        tree.ends[current] = tree.size;
        cursor.moveToParent();
        current = tree.parents[current];
      }
      tree.ends[current] = tree.size;
      if (current == 0) {
        tree.combine();
        return tree;
      }
      cursor.moveToRightSibling();
      current = tree.add(cursor.getNodeKey(), tree.parents[current]);
    }
  }

  private int add(final long key, final int parent) {
    if (size == keys.length) {
      grow(2 * size);
    }
    content.read();
    keys[size] = key;
    parents[size] = parent;
    labels[size] = content.label();
    owns[size] = content.content();
    bodies[size] = owns[size];
    weights[size] = 1 + content.letters();
    final long id = content.id();
    if (id != 0 && ids == null) {
      ids = new long[keys.length];
    }
    if (ids != null) {
      ids[size] = id != 0 || parent < 0
          ? id
          : ids[parent];
    }
    return size++;
  }

  private void grow(final int capacity) {
    keys = Arrays.copyOf(keys, capacity);
    parents = Arrays.copyOf(parents, capacity);
    ends = Arrays.copyOf(ends, capacity);
    labels = Arrays.copyOf(labels, capacity);
    owns = Arrays.copyOf(owns, capacity);
    bodies = Arrays.copyOf(bodies, capacity);
    weights = Arrays.copyOf(weights, capacity);
    if (ids != null) {
      ids = Arrays.copyOf(ids, capacity);
    }
  }

  /** Adds the children to the hash and the weight of their parents, the last nodes first. */
  private void combine() {
    for (int node = size - 1; node > 0; node--) {
      final int parent = parents[node];
      bodies[parent] = bodies[parent] * CHILD_FACTOR ^ subtree(node);
      weights[parent] = Math.min(MAX_WEIGHT, weights[parent] + weights[node]);
    }
  }

  /** @return the number of nodes */
  public int size() {
    return size;
  }

  /**
   * @param node a position
   * @return the key of the node there
   */
  public long key(final int node) {
    return keys[node];
  }

  /**
   * @param node a position
   * @return the position of its parent, or a negative number for the root
   */
  public int parent(final int node) {
    return parents[node];
  }

  /**
   * The children of a node are {@code node + 1}, the end of that child, and so on, below the end of
   * the node.
   *
   * @param node a position
   * @return the position after its last descendant
   */
  public int end(final int node) {
    return ends[node];
  }

  /** Hash of kind and name. */
  long label(final int node) {
    return labels[node];
  }

  /** Hash of the name alone, or the one of no name. */
  long name(final int node) {
    return labels[node] >>> Byte.SIZE;
  }

  /** Whether a node is a JSON object. */
  boolean isObject(final int node) {
    final int kind = kind(node);
    return kind == NodeKind.OBJECT.getId() || kind == NodeKind.OBJECT_NAMED_OBJECT.getId();
  }

  /** Id of the kind of a node. */
  int kind(final int node) {
    return (int) labels[node] & 0xFF;
  }

  /** Hash of the value or the attributes of a node, without its name and its descendants. */
  long own(final int node) {
    return owns[node];
  }

  /** Hash of everything but kind and name. */
  long body(final int node) {
    return bodies[node];
  }

  /** Hash of the node with all its descendants. */
  long subtree(final int node) {
    return WordHashes.mix(labels[node] ^ bodies[node] * CHILD_FACTOR);
  }

  /** Nodes and letters in the subtree. */
  int weight(final int node) {
    return weights[node];
  }

  /** Hash of the nearest id at or above a node, or zero. */
  long id(final int node) {
    return ids == null
        ? 0
        : ids[node];
  }

  /** Whether the node has an id itself. */
  boolean hasOwnId(final int node) {
    return id(node) != 0 && (node == 0 || ids[node] != ids[parents[node]]);
  }

  /** Whether any node has an id. */
  boolean hasIds() {
    return ids != null;
  }

  NodeContent content() {
    return content;
  }
}
