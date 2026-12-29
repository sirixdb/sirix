package io.sirix.diff.algorithm.fmse;

import io.sirix.api.NodeCursor;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;

import java.util.Arrays;
import java.util.function.LongUnaryOperator;

import static java.util.Objects.requireNonNull;

/**
 * The shape of one subtree in document order: a node is its position in the traversal, the root is
 * 0. Three arrays hold it, so that neither the matching nor the edit script needs a map per
 * question.
 *
 * <p>
 * The snapshot covers structural nodes only. Attributes and namespaces belong to their element.
 */
public final class TreeSnapshot {

  private static final int INITIAL_CAPACITY = 64;

  /** Position of the parent of the root. */
  static final int NONE = -1;

  private long[] keys;

  private int[] parents;

  /** Position after the last descendant, for each node. */
  private int[] ends;

  private int size;

  private TreeSnapshot() {
    keys = new long[INITIAL_CAPACITY];
    parents = new int[INITIAL_CAPACITY];
    ends = new int[INITIAL_CAPACITY];
  }

  /**
   * Reads the subtree the cursor stands on. The cursor ends where it started.
   *
   * @param cursor the cursor, on the root of the subtree
   * @return the snapshot
   */
  public static TreeSnapshot of(final NodeCursor cursor) {
    requireNonNull(cursor);
    final TreeSnapshot tree = new TreeSnapshot();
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
        return tree;
      }
      cursor.moveToRightSibling();
      current = tree.add(cursor.getNodeKey(), tree.parents[current]);
    }
  }

  private int add(final long key, final int parent) {
    if (size == keys.length) {
      final int capacity = size + (size >> 1);
      keys = Arrays.copyOf(keys, capacity);
      parents = Arrays.copyOf(parents, capacity);
      ends = Arrays.copyOf(ends, capacity);
    }
    keys[size] = key;
    parents[size] = parent;
    return size++;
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

  /**
   * Translates a matching of node keys into positions. The roots of the two trees are always
   * partners.
   *
   * @param oldTree the stored tree
   * @param newTree the new tree
   * @param storedPartner key of the stored partner of a new node, or a negative number
   * @param newPartner key of the new partner of a stored node, or a negative number
   * @return for each new node the position of its stored partner, or a negative number
   */
  public static int[] partners(final TreeSnapshot oldTree, final TreeSnapshot newTree,
      final LongUnaryOperator storedPartner, final LongUnaryOperator newPartner) {
    final Long2IntOpenHashMap positions = new Long2IntOpenHashMap(oldTree.size);
    positions.defaultReturnValue(NONE);
    for (int node = 1; node < oldTree.size; node++) {
      positions.put(oldTree.keys[node], node);
    }
    final int[] partners = new int[newTree.size];
    for (int node = 1; node < newTree.size; node++) {
      final long stored = storedPartner.applyAsLong(newTree.keys[node]);
      partners[node] = stored >= 0 && newPartner.applyAsLong(stored) == newTree.keys[node]
          ? positions.get(stored)
          : NONE;
    }
    return partners;
  }
}
