package io.sirix.diff.algorithm.fmse;

import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.Arrays;
import java.util.BitSet;

import static java.util.Objects.requireNonNull;

/**
 * Turns the stored tree into the new one, for any matching of their nodes (JAPI-310). A matched
 * node keeps its key: it is updated in place and moved if its parent or its order changed. What the
 * new tree has alone is inserted, what the stored tree has alone is removed at the end.
 *
 * <p>
 * The script takes the new nodes in document order, so a parent stands at its final place before
 * its children are placed, and no node can be moved below itself. Among the children that stay with
 * their parent, a longest increasing subsequence stays where it is; every other child is placed
 * directly behind its left neighbour. No step searches a list of siblings.
 */
public abstract class EditScript {

  /** Key of a neighbour that does not exist. */
  protected static final long NO_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  /** Partner of a node that has none. */
  protected static final int UNMATCHED = TreeSnapshot.NONE;

  private final TreeSnapshot oldTree;

  private final TreeSnapshot newTree;

  private final int[] newOfOld;

  private final int[] oldOfNew;

  /** New nodes without a partner that have a matched descendant: inserted alone, not as a subtree. */
  private final BitSet frames;

  /** Keys of the frames, once they are inserted. */
  private final Int2LongOpenHashMap frameKeys = new Int2LongOpenHashMap();

  /** Scratch: the partners of the children that stay with their parent, in the new order. */
  private final IntArrayList staying = new IntArrayList();

  /** Scratch of the increasing subsequence. */
  private int[] tails = new int[16];

  /** Scratch of the increasing subsequence. */
  private int[] predecessors = new int[16];

  /**
   * @param oldTree the stored tree
   * @param newTree the new tree
   * @param oldOfNew for each new node the stored node it is matched with, or {@link #UNMATCHED}; each
   *        stored node at most once, and the two roots with each other
   */
  protected EditScript(final TreeSnapshot oldTree, final TreeSnapshot newTree, final int[] oldOfNew) {
    this.oldTree = requireNonNull(oldTree);
    this.newTree = requireNonNull(newTree);
    this.oldOfNew = requireNonNull(oldOfNew);
    if (oldOfNew[0] != 0) {
      throw new IllegalArgumentException("The roots of the two trees must be matched.");
    }
    newOfOld = new int[oldTree.size()];
    Arrays.fill(newOfOld, UNMATCHED);
    frames = new BitSet(newTree.size());
    for (int node = newTree.size() - 1; node >= 0; node--) {
      final int partner = oldOfNew[node];
      if (partner != UNMATCHED) {
        if (newOfOld[partner] != UNMATCHED) {
          throw new IllegalArgumentException("A stored node is matched twice.");
        }
        newOfOld[partner] = node;
      }
      if (node != 0 && (partner != UNMATCHED || frames.get(node)) && oldOfNew[newTree.parent(node)] == UNMATCHED) {
        frames.set(newTree.parent(node));
      }
    }
  }

  /** Applies the script to the stored tree. */
  public final void apply() {
    for (int node = 0; node < newTree.size();) {
      final int partner = oldOfNew[node];
      if (partner != UNMATCHED) {
        final long key = oldTree.key(partner);
        update(key, newTree.key(node));
        placeChildren(node, partner, key);
        node++;
      } else if (frames.get(node)) {
        placeChildren(node, partner, frameKeys.remove(node));
        node++;
      } else {
        // Inserted with all its descendants when its parent was visited.
        node = newTree.end(node);
      }
    }

    final LongArrayList surplus = new LongArrayList();
    for (int node = 1; node < oldTree.size(); node++) {
      // What a node without a partner has left goes with it: its matched descendants were moved to
      // their places, but one of these can again have a child without a partner.
      if (newOfOld[node] == UNMATCHED && newOfOld[oldTree.parent(node)] != UNMATCHED) {
        surplus.add(oldTree.key(node));
      }
    }
    remove(surplus);
  }

  private void placeChildren(final int node, final int partner, final long key) {
    final int end = newTree.end(node);
    staying.clear();
    boolean ordered = true;
    if (partner != UNMATCHED) {
      for (int child = node + 1; child < end; child = newTree.end(child)) {
        final int stored = oldOfNew[child];
        if (stored != UNMATCHED && oldTree.parent(stored) == partner) {
          ordered &= staying.isEmpty() || staying.getInt(staying.size() - 1) < stored;
          staying.add(stored);
        }
      }
    }
    // The partners of the children that are not moved, in order.
    final int[] fixed;
    final int fixedCount;
    if (ordered) {
      fixed = staying.elements();
      fixedCount = staying.size();
    } else {
      fixedCount = findIncreasingSubsequence();
      fixed = tails;
    }

    int nextFixed = 0;
    long left = NO_KEY;
    for (int child = node + 1; child < end; child = newTree.end(child)) {
      final int stored = oldOfNew[child];
      if (stored == UNMATCHED) {
        if (frames.get(child)) {
          left = insertNode(newTree.key(child), key, left);
          frameKeys.put(child, left);
        } else {
          left = insertSubtree(newTree.key(child), key, left);
        }
      } else if (nextFixed < fixedCount && fixed[nextFixed] == stored) {
        nextFixed++;
        left = oldTree.key(stored);
      } else {
        move(oldTree.key(stored), key, left);
        left = oldTree.key(stored);
      }
    }
  }

  /**
   * Puts a longest increasing subsequence of {@link #staying} into {@link #tails}, so that the fewest
   * children move.
   *
   * @return its length
   */
  private int findIncreasingSubsequence() {
    final int size = staying.size();
    tails = IntArrays.grow(tails, size, 0);
    predecessors = IntArrays.grow(predecessors, size, 0);
    int length = 0;
    for (int i = 0; i < size; i++) {
      final int value = staying.getInt(i);
      int low = 0;
      int high = length;
      while (low < high) {
        final int middle = (low + high) >>> 1;
        if (staying.getInt(tails[middle]) < value) {
          low = middle + 1;
        } else {
          high = middle;
        }
      }
      predecessors[i] = low == 0
          ? UNMATCHED
          : tails[low - 1];
      tails[low] = i;
      if (low == length) {
        length++;
      }
    }
    for (int i = length - 1, last = tails[length - 1]; i >= 0; i--, last = predecessors[last]) {
      tails[i] = staying.getInt(last);
    }
    return length;
  }

  /**
   * Gives a stored node the content of its partner, attributes and namespaces included.
   *
   * @param key the stored node
   * @param partner the new node
   */
  protected abstract void update(long key, long partner);

  /**
   * Inserts one new node without its children.
   *
   * @param node the new node
   * @param parent key of the stored parent
   * @param left key of the left neighbour, or {@link #NO_KEY} for the first child
   * @return the key of the inserted node
   */
  protected abstract long insertNode(long node, long parent, long left);

  /**
   * Inserts a new node with all its descendants.
   *
   * @param node the new node
   * @param parent key of the stored parent
   * @param left key of the left neighbour, or {@link #NO_KEY} for the first child
   * @return the key of the inserted node
   */
  protected abstract long insertSubtree(long node, long parent, long left);

  /**
   * Moves a stored node with its descendants. No other stored node may be changed or lost.
   *
   * @param key the stored node
   * @param parent key of the new parent
   * @param left key of the left neighbour, or {@link #NO_KEY} for the first child
   */
  protected abstract void move(long key, long parent, long left);

  /**
   * Removes the subtrees that the new tree does not have, and whatever the script inserted for its
   * own use.
   *
   * @param keys the roots of the subtrees
   */
  protected abstract void remove(LongArrayList keys);
}
