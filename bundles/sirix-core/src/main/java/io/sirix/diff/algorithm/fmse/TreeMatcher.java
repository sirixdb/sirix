package io.sirix.diff.algorithm.fmse;

import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;

import java.util.Arrays;
import java.util.BitSet;

import static java.util.Objects.requireNonNull;

/**
 * Decides which stored node a new node is (JAPI-309). The steps go from strong to weak evidence,
 * and no step takes back what a stronger one decided:
 *
 * <ol>
 * <li>the roots, elements with the same unique id attribute, and the outermost element, object or
 * array;</li>
 * <li>equal subtrees that occur once in each document, the largest ones first (the hashes of XyDiff
 * and the top-down phase of GumTree);</li>
 * <li>parents that share most of their matched content (the bottom-up phase of GumTree, the
 * criterion for inner nodes of Chawathe et al.);</li>
 * <li>children of matched parents: equal ones, then similar ones;</li>
 * <li>equal subtrees that repeat, beside a matched neighbour if there is one, and similar texts
 * anywhere;</li>
 * <li>children of matched parents again: a changed name, the only child of its name on both sides,
 * and last the position between two matched neighbours;</li>
 * <li>small equal subtrees that are left, anywhere.</li>
 * </ol>
 */
public final class TreeMatcher {

  /** Partner of a node that has none. */
  static final int UNMATCHED = TreeSnapshot.NONE;

  /**
   * Two nodes and ten letters, for example: less than that repeats by chance and is matched in its
   * context only.
   */
  private static final int SIGNIFICANT = 12;

  /** Common words that make two texts the same one, in any place. */
  private static final double SIMILAR = 0.5;

  /** Common words that make two children of the same parent the same one. */
  private static final double SIMILAR_SIBLING = 0.3;

  /** How far a parent is searched above a matched node. */
  private static final int MAX_CLIMB = 8;

  /** How many of the equal subtrees are looked at to find one in the same context. */
  private static final int MAX_REPEATED = 32;

  /** Marks a hash that occurs more than once. */
  private static final int REPEATED = -2;

  private final TreeSnapshot oldTree;

  private final TreeSnapshot newTree;

  private final int[] newOfOld;

  private final int[] oldOfNew;

  /** New nodes that were matched because of their content, which a better parent may take over. */
  private final BitSet byContent = new BitSet();

  /** For each of these: the weight of the content it shares with its partner. */
  private final int[] shared;

  private final SimilarPairs similarPairs;

  /** Scratch: all children of the two parents, and those without a partner. */
  private final IntArrayList oldChildren = new IntArrayList();

  private final IntArrayList newChildren = new IntArrayList();

  private final IntArrayList oldOpen = new IntArrayList();

  private final IntArrayList newOpen = new IntArrayList();

  /**
   * Scratch of {@link #pairInOrder}: first open child for a hash, and the next one with that hash.
   */
  private final Long2IntOpenHashMap heads = new Long2IntOpenHashMap();

  private int[] next = new int[16];

  private TreeMatcher(final TreeSnapshot oldTree, final TreeSnapshot newTree) {
    this.oldTree = requireNonNull(oldTree);
    this.newTree = requireNonNull(newTree);
    newOfOld = new int[oldTree.size()];
    oldOfNew = new int[newTree.size()];
    shared = new int[newTree.size()];
    Arrays.fill(newOfOld, UNMATCHED);
    Arrays.fill(oldOfNew, UNMATCHED);
    heads.defaultReturnValue(UNMATCHED);
    similarPairs = new SimilarPairs(oldTree, newTree, this::mayMatch, this::link);
  }

  /**
   * Matches two trees. Only nodes of the same kind are matched, the roots always.
   *
   * @param oldTree the stored tree
   * @param newTree the new tree
   * @return for each new node the position of its stored partner, or a negative number
   */
  public static int[] match(final TreeSnapshot oldTree, final TreeSnapshot newTree) {
    final TreeMatcher matcher = new TreeMatcher(oldTree, newTree);
    matcher.run();
    return matcher.oldOfNew;
  }

  private void run() {
    if (matchSubtrees(0, 0)) {
      return;
    }
    link(0, 0);
    if (oldTree.hasIds() && newTree.hasIds()) {
      matchIds();
    }
    matchDocumentRoots();
    matchUniqueSubtrees(SIGNIFICANT);
    matchParents();
    matchChildren(false);
    matchRepeatedSubtrees(SIGNIFICANT);
    matchSimilarTexts();
    matchParents();
    matchChildren(true);
    matchRepeatedSubtrees(0);
    matchParents();
    matchChildren(true);
  }

  /** The outermost element, object or array stays the same one, however much changed in it. */
  private void matchDocumentRoots() {
    if (newTree.kind(0) == NodeKind.XML_DOCUMENT.getId() || newTree.kind(0) == NodeKind.JSON_DOCUMENT.getId()) {
      collectChildren(oldTree, 0, oldChildren);
      collectChildren(newTree, 0, newChildren);
      matchOnlyOnes();
    }
  }

  private void link(final int oldNode, final int newNode) {
    newOfOld[oldNode] = newNode;
    oldOfNew[newNode] = oldNode;
  }

  private boolean mayMatch(final int oldNode, final int newNode) {
    return newOfOld[oldNode] < 0 && oldOfNew[newNode] < 0 && oldTree.label(oldNode) == newTree.label(newNode)
        && !haveOtherIds(oldNode, newNode);
  }

  /** An id decides for the element that has it and for what is below it. */
  private boolean haveOtherIds(final int oldNode, final int newNode) {
    final long oldId = oldTree.id(oldNode);
    final long newId = newTree.id(newNode);
    return oldId != newId && oldId != 0 && newId != 0;
  }

  /** Matches two subtrees with the same hash node by node, except for nodes that have a partner. */
  private boolean matchSubtrees(final int oldRoot, final int newRoot) {
    final int size = newTree.end(newRoot) - newRoot;
    if (oldTree.end(oldRoot) - oldRoot != size || oldTree.subtree(oldRoot) != newTree.subtree(newRoot)) {
      return false;
    }
    for (int i = 0; i < size; i++) {
      // Never true unless two different subtrees have the same hash.
      if (oldTree.label(oldRoot + i) != newTree.label(newRoot + i)) {
        return false;
      }
    }
    for (int i = 0; i < size; i++) {
      if (mayMatch(oldRoot + i, newRoot + i)) {
        link(oldRoot + i, newRoot + i);
      }
    }
    return true;
  }

  private void matchIds() {
    final Long2IntOpenHashMap oldIds = positionsOfIds(oldTree);
    final Long2IntOpenHashMap newIds = positionsOfIds(newTree);
    for (int node = 1; node < newTree.size(); node++) {
      if (newTree.hasOwnId(node) && newIds.get(newTree.id(node)) == node) {
        final int oldNode = oldIds.get(newTree.id(node));
        if (oldNode > 0) {
          link(oldNode, node);
        }
      }
    }
  }

  private static Long2IntOpenHashMap positionsOfIds(final TreeSnapshot tree) {
    final Long2IntOpenHashMap positions = new Long2IntOpenHashMap();
    positions.defaultReturnValue(UNMATCHED);
    for (int node = 1; node < tree.size(); node++) {
      if (tree.hasOwnId(node) && positions.put(tree.id(node), node) != UNMATCHED) {
        positions.put(tree.id(node), REPEATED);
      }
    }
    return positions;
  }

  private void matchUniqueSubtrees(final int weight) {
    final Long2IntOpenHashMap oldSubtrees = uniqueSubtrees(oldTree, newOfOld, weight);
    final Long2IntOpenHashMap newSubtrees = uniqueSubtrees(newTree, oldOfNew, weight);
    for (int node = 1; node < newTree.size();) {
      if (oldOfNew[node] < 0 && newTree.weight(node) >= weight) {
        final long hash = newTree.subtree(node);
        final int oldNode = oldSubtrees.get(hash);
        // In document order a subtree comes before the subtrees in it, so the largest one wins.
        if (oldNode > 0 && newSubtrees.get(hash) == node && mayMatch(oldNode, node) && matchSubtrees(oldNode, node)) {
          node = newTree.end(node);
          continue;
        }
      }
      node++;
    }
  }

  private static Long2IntOpenHashMap uniqueSubtrees(final TreeSnapshot tree, final int[] partners, final int weight) {
    final Long2IntOpenHashMap subtrees = new Long2IntOpenHashMap();
    subtrees.defaultReturnValue(UNMATCHED);
    for (int node = 1; node < tree.size(); node++) {
      if (partners[node] < 0 && tree.weight(node) >= weight && subtrees.put(tree.subtree(node), node) != UNMATCHED) {
        subtrees.put(tree.subtree(node), REPEATED);
      }
    }
    return subtrees;
  }

  /**
   * Matches equal subtrees that occur more than once: the one below the partner of the parent or
   * beside the partner of a neighbour, and else the first one that is left.
   */
  private void matchRepeatedSubtrees(final int weight) {
    final Long2IntOpenHashMap first = new Long2IntOpenHashMap();
    first.defaultReturnValue(UNMATCHED);
    final int[] following = new int[oldTree.size()];
    for (int node = oldTree.size() - 1; node > 0; node--) {
      if (newOfOld[node] < 0 && oldTree.weight(node) >= weight) {
        following[node] = first.put(oldTree.subtree(node), node);
      }
    }
    if (first.isEmpty()) {
      return;
    }
    for (int node = 1; node < newTree.size();) {
      if (oldOfNew[node] < 0 && newTree.weight(node) >= weight) {
        final long hash = newTree.subtree(node);
        int candidate = first.get(hash);
        while (candidate >= 0 && newOfOld[candidate] >= 0) {
          candidate = following[candidate];
        }
        if (candidate >= 0) {
          first.put(hash, candidate);
          final int oldNode = nearest(candidate, following, node);
          if (mayMatch(oldNode, node) && matchSubtrees(oldNode, node)) {
            node = newTree.end(node);
            continue;
          }
        }
      }
      node++;
    }
  }

  private int nearest(final int first, final int[] following, final int newNode) {
    final int parent = oldOfNew[newTree.parent(newNode)];
    final int nextNode = newTree.end(newNode);
    final int neighbour = nextNode < newTree.size()
        ? oldOfNew[nextNode]
        : UNMATCHED;
    int looked = 0;
    for (int node = first; node >= 0 && looked < MAX_REPEATED; node = following[node], looked++) {
      if (newOfOld[node] < 0 && (oldTree.parent(node) == parent || neighbour >= 0 && oldTree.end(node) == neighbour)) {
        return node;
      }
    }
    return first;
  }

  /** Matches texts that share most of their words, wherever they are. */
  private void matchSimilarTexts() {
    oldOpen.clear();
    newOpen.clear();
    collectTexts(oldTree, newOfOld, oldOpen);
    collectTexts(newTree, oldOfNew, newOpen);
    similarPairs.find(oldOpen, newOpen, SIMILAR);
  }

  private static void collectTexts(final TreeSnapshot tree, final int[] partners, final IntArrayList texts) {
    for (int node = 1; node < tree.size(); node++) {
      if (partners[node] < 0 && tree.end(node) == node + 1 && tree.weight(node) >= SIGNIFICANT) {
        texts.add(node);
      }
    }
  }

  /**
   * Matches parents by what they contain, from the leaves to the root. A new parent takes the stored
   * one that most of its matched content comes from, if that is at least half of the smaller of the
   * two. If two new parents share the content of one, the one with more of it takes it.
   */
  private void matchParents() {
    /* For each new node: the weight of its matched content. */
    final int[] matched = new int[newTree.size()];
    /* For each new node without a partner: the partner of its heaviest matched descendant. */
    final int[] anchors = new int[newTree.size()];
    /* For each stored node: the weight of its votes, while one new parent is looked at. */
    final int[] votes = new int[oldTree.size()];
    final IntArrayList candidates = new IntArrayList();
    for (int node = newTree.size() - 1; node > 0; node--) {
      final int end = newTree.end(node);
      final int partner = oldOfNew[node];
      if (end == node + 1) {
        anchors[node] = partner;
        matched[node] = partner >= 0
            ? newTree.weight(node)
            : 0;
        continue;
      }
      int heaviest = 0;
      int anchor = UNMATCHED;
      int content = 0;
      // What is left when the children are taken off: the node itself with its attributes.
      int own = newTree.weight(node);
      for (int child = node + 1; child < end; child = newTree.end(child)) {
        own -= newTree.weight(child);
      }
      for (int child = node + 1; child < end; child = newTree.end(child)) {
        content += matched[child];
        if (matched[child] > heaviest) {
          heaviest = matched[child];
          anchor = anchors[child];
        }
        if (partner < 0 && matched[child] > 0) {
          final int candidate = parentLike(anchors[child], node, own);
          if (candidate > 0) {
            if (votes[candidate] == 0) {
              candidates.add(candidate);
            }
            votes[candidate] += matched[child];
          }
        }
      }
      if (partner < 0) {
        takeBest(node, own, votes, candidates);
      }
      matched[node] = content + ownShare(oldOfNew[node], node, own);
      anchors[node] = oldOfNew[node] >= 0
          ? oldOfNew[node]
          : anchor;
    }
  }

  /** How much of a node itself, without its children, is in a stored node. */
  private int ownShare(final int oldNode, final int newNode, final int own) {
    if (oldNode < 0) {
      return 0;
    }
    return oldTree.own(oldNode) == newTree.own(newNode)
        ? own
        : 1;
  }

  private void takeBest(final int node, final int own, final int[] votes, final IntArrayList candidates) {
    int best = UNMATCHED;
    int most = 0;
    for (int i = 0; i < candidates.size(); i++) {
      final int candidate = candidates.getInt(i);
      final int vote = votes[candidate] + ownShare(candidate, node, own);
      votes[candidate] = 0;
      if (vote > most) {
        best = candidate;
        most = vote;
      }
    }
    candidates.clear();
    // A weaker candidate is no substitute: it would only be the smaller one.
    if (best < 0 || 2L * most < Math.min(oldTree.weight(best), newTree.weight(node))
        || newOfOld[best] >= 0 && !(byContent.get(newOfOld[best]) && most > shared[newOfOld[best]])) {
      return;
    }
    if (newOfOld[best] >= 0) {
      oldOfNew[newOfOld[best]] = UNMATCHED;
      byContent.clear(newOfOld[best]);
    }
    link(best, node);
    byContent.set(node);
    shared[node] = most;
  }

  /**
   * The ancestor of a stored node that could be the partner of a new node: the nearest one of that
   * name with the same attributes, or else the nearest one of that name. Attributes that weigh
   * little, or none at all, are the same in many elements and say nothing.
   *
   * @param weight the weight of the new node without its children
   */
  private int parentLike(final int oldNode, final int newNode, final int weight) {
    int nearest = UNMATCHED;
    int parent = oldTree.parent(oldNode);
    for (int i = 0; i < MAX_CLIMB && parent > 0; i++) {
      if (oldTree.label(parent) == newTree.label(newNode) && !haveOtherIds(parent, newNode)) {
        if (weight < SIGNIFICANT || oldTree.own(parent) == newTree.own(newNode)) {
          return parent;
        }
        if (nearest < 0) {
          nearest = parent;
        }
      }
      parent = oldTree.parent(parent);
    }
    return nearest;
  }

  /**
   * Matches the children of matched parents, from the root to the leaves, so that a pair found here
   * is looked into as well.
   *
   * @param weakEvidence whether to go on to the name and the position
   */
  private void matchChildren(final boolean weakEvidence) {
    for (int node = 0; node < newTree.size(); node++) {
      final int partner = oldOfNew[node];
      if (partner >= 0 && newTree.end(node) > node + 1 && oldTree.end(partner) > partner + 1) {
        matchChildren(partner, node, weakEvidence);
      }
    }
  }

  private void matchChildren(final int oldParent, final int newParent, final boolean weakEvidence) {
    collectChildren(newTree, newParent, newChildren);
    if (!collectOpen(newChildren, oldOfNew, newOpen)) {
      return;
    }
    collectChildren(oldTree, oldParent, oldChildren);
    if (!collectOpen(oldChildren, newOfOld, oldOpen)) {
      return;
    }
    matchEqualNeighbours();
    if (openChildrenLeft()) {
      pairInOrder(TreeSnapshot::subtree);
    }
    if (openChildrenLeft() && (oldOpen.size() > 1 || newOpen.size() > 1)) {
      similarPairs.find(oldOpen, newOpen, weakEvidence
          ? SIMILAR_SIBLING
          : SIMILAR);
    }
    if (weakEvidence && openChildrenLeft()) {
      matchRenamed();
      matchOnlyOnes();
      if (openChildrenLeft()) {
        matchPositions();
      }
    }
  }

  private static void collectChildren(final TreeSnapshot tree, final int parent, final IntArrayList children) {
    children.clear();
    for (int child = parent + 1; child < tree.end(parent); child = tree.end(child)) {
      children.add(child);
    }
  }

  private static boolean collectOpen(final IntArrayList children, final int[] partners, final IntArrayList open) {
    open.clear();
    for (int i = 0; i < children.size(); i++) {
      if (partners[children.getInt(i)] < 0) {
        open.add(children.getInt(i));
      }
    }
    return !open.isEmpty();
  }

  private boolean openChildrenLeft() {
    return collectOpen(oldChildren, newOfOld, oldOpen) && collectOpen(newChildren, oldOfNew, newOpen);
  }

  /**
   * Matches equal children beside a matched pair, so that repeated ones stay beside the same text.
   */
  private void matchEqualNeighbours() {
    for (int i = 1; i < newChildren.size(); i++) {
      matchBeside(i, i - 1, 1);
    }
    for (int i = newChildren.size() - 2; i >= 0; i--) {
      matchBeside(i, i + 1, -1);
    }
  }

  private void matchBeside(final int child, final int neighbour, final int direction) {
    final int node = newChildren.getInt(child);
    final int anchor = oldOfNew[newChildren.getInt(neighbour)];
    if (oldOfNew[node] >= 0 || anchor < 0) {
      return;
    }
    final int position = indexOf(oldChildren, anchor);
    if (position >= 0 && position + direction >= 0 && position + direction < oldChildren.size()) {
      final int oldNode = oldChildren.getInt(position + direction);
      if (mayMatch(oldNode, node)) {
        matchSubtrees(oldNode, node);
      }
    }
  }

  /** Position of a child in the list of all children, or a negative number. */
  private static int indexOf(final IntArrayList children, final int child) {
    return Arrays.binarySearch(children.elements(), 0, children.size(), child);
  }

  @FunctionalInterface
  private interface Hash {
    long of(TreeSnapshot tree, int node);
  }

  /** Matches the open children with the same hash other than zero, the first with the first. */
  private void pairInOrder(final Hash hash) {
    heads.clear();
    if (next.length < oldOpen.size()) {
      next = new int[oldOpen.size() + (oldOpen.size() >> 1)];
    }
    for (int i = oldOpen.size() - 1; i >= 0; i--) {
      next[i] = heads.put(hash.of(oldTree, oldOpen.getInt(i)), i);
    }
    for (int i = 0; i < newOpen.size(); i++) {
      final int node = newOpen.getInt(i);
      final long key = hash.of(newTree, node);
      final int head = heads.get(key);
      if (head >= 0 && key != 0) {
        final int oldNode = oldOpen.getInt(head);
        if (oldTree.kind(oldNode) == newTree.kind(node) && !haveOtherIds(oldNode, node)) {
          heads.put(key, next[head]);
          if (!matchSubtrees(oldNode, node)) {
            link(oldNode, node);
          }
        }
      }
    }
  }

  /** Matches children with the same content whose name changed. No content is no evidence. */
  private void matchRenamed() {
    pairInOrder((tree, node) -> tree.body(node) == 0
        ? 0
        : WordHashes.mix(tree.body(node)) ^ tree.kind(node));
  }

  /** Matches the only open child of a name with the only one on the other side. */
  private void matchOnlyOnes() {
    if (!openChildrenLeft()) {
      return;
    }
    heads.clear();
    for (int i = 0; i < oldOpen.size(); i++) {
      if (heads.put(oldTree.label(oldOpen.getInt(i)), oldOpen.getInt(i)) != UNMATCHED) {
        heads.put(oldTree.label(oldOpen.getInt(i)), REPEATED);
      }
    }
    for (int i = 0; i < newOpen.size(); i++) {
      final int node = newOpen.getInt(i);
      final int oldNode = heads.get(newTree.label(node));
      if (oldNode < 0) {
        continue;
      }
      if (mayMatch(oldNode, node)) {
        link(oldNode, node);
      } else if (newOfOld[oldNode] >= 0) {
        // A second new child of that name: neither of them is the only one.
        oldOfNew[newOfOld[oldNode]] = UNMATCHED;
        newOfOld[oldNode] = UNMATCHED;
        heads.put(newTree.label(node), REPEATED);
      }
    }
  }

  /** Matches children of the same name that stand between the same two matched children. */
  private void matchPositions() {
    for (int i = 0; i < newChildren.size();) {
      if (oldOfNew[newChildren.getInt(i)] >= 0) {
        i++;
        continue;
      }
      int end = i;
      while (end < newChildren.size() && oldOfNew[newChildren.getInt(end)] < 0) {
        end++;
      }
      final int oldFrom = startOfOldGap(i, end);
      if (oldFrom >= 0) {
        oldOpen.clear();
        for (int j = oldFrom; j < oldChildren.size() && newOfOld[oldChildren.getInt(j)] < 0; j++) {
          oldOpen.add(oldChildren.getInt(j));
        }
        newOpen.clear();
        newOpen.addElements(0, newChildren.elements(), i, end - i);
        pairInOrder(TreeSnapshot::label);
      }
      i = end;
    }
  }

  /**
   * Position of the first stored child in the gap that the new children from {@code from} up to
   * {@code to} fill, or a negative number if neither neighbour is a child of the stored parent.
   */
  private int startOfOldGap(final int from, final int to) {
    if (from == 0) {
      return 0;
    }
    final int left = indexOf(oldChildren, oldOfNew[newChildren.getInt(from - 1)]);
    if (left >= 0) {
      return left + 1;
    }
    if (to == newChildren.size()) {
      return UNMATCHED;
    }
    int start = indexOf(oldChildren, oldOfNew[newChildren.getInt(to)]);
    while (start > 0 && newOfOld[oldChildren.getInt(start - 1)] < 0) {
      start--;
    }
    return start;
  }
}
