package io.sirix.diff.algorithm.fmse;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;

import java.util.Arrays;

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
 * <li>children of matched parents: members of a JSON object by their names, whatever they were
 * matched with before, then equal ones beside a matched neighbour, then similar ones;</li>
 * <li>equal subtrees that repeat, below matched parents first, and similar texts anywhere;</li>
 * <li>children of matched parents again: less similar ones, a changed name, the only child of its
 * name on both sides, and last the position between two matched neighbours;</li>
 * <li>small equal subtrees that are left, anywhere;</li>
 * <li>parents that share most of their matched content (the bottom-up phase of GumTree, the
 * criterion for inner nodes of Chawathe et al.), and once more the children of matched
 * parents.</li>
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

  private final TreeSnapshot oldTree;

  private final TreeSnapshot newTree;

  private final int[] newOfOld;

  private final int[] oldOfNew;

  /**
   * For each new node that was matched because of what it contains: the weight of the content it
   * shares with its partner, which a parent with more of it may take over. No parent has more than
   * the others.
   */
  private final int[] shared;

  /** Scratch: for each new node the weight of its matched content. */
  private final int[] matched;

  /** Scratch: for each new node its partner, or else the one of its first matched descendant. */
  private final int[] anchors;

  /**
   * Scratch: for each stored node the weight of its votes while one new parent is looked at, or zero.
   */
  private final int[] votes;

  private final SimilarPairs similarPairs;

  /** Scratch: all children of the two parents, and those without a partner. */
  private final IntArrayList oldChildren = new IntArrayList();

  private final IntArrayList newChildren = new IntArrayList();

  private final IntArrayList oldOpen = new IntArrayList();

  private final IntArrayList newOpen = new IntArrayList();

  /**
   * Scratch: a position for a hash. Its entries are removed one by one: to clear it takes its
   * capacity.
   */
  private final Long2IntOpenHashMap heads = positions();

  /** Scratch: the only open new child for a name. */
  private final Long2IntOpenHashMap onlyNew = positions();

  /** Scratch: for each stored node the next one with the same hash. */
  private final int[] next;

  private TreeMatcher(final TreeSnapshot oldTree, final TreeSnapshot newTree) {
    this.oldTree = requireNonNull(oldTree);
    this.newTree = requireNonNull(newTree);
    newOfOld = new int[oldTree.size()];
    oldOfNew = new int[newTree.size()];
    shared = new int[newTree.size()];
    next = new int[oldTree.size()];
    matched = new int[newTree.size()];
    anchors = new int[newTree.size()];
    votes = new int[oldTree.size()];
    Arrays.fill(newOfOld, UNMATCHED);
    Arrays.fill(oldOfNew, UNMATCHED);
    similarPairs = new SimilarPairs(oldTree, newTree, this::mayMatch, this::link);
  }

  /**
   * Matches two trees. Only nodes of the same kind are matched, the roots always.
   *
   * @param oldTree the stored tree
   * @param newTree the new tree
   * @return for each new node the position of its stored partner, or {@link #UNMATCHED}
   */
  public static int[] match(final TreeSnapshot oldTree, final TreeSnapshot newTree) {
    final TreeMatcher matcher = new TreeMatcher(oldTree, newTree);
    matcher.run();
    return matcher.oldOfNew;
  }

  private void run() {
    matchSubtrees(0, 0);
    if (oldTree.subtree(0) == newTree.subtree(0)) {
      return;
    }
    if (oldTree.hasIds() && newTree.hasIds()) {
      matchIds();
    }
    matchDocumentRoots();
    matchUniqueSubtrees(SIGNIFICANT);
    matchChildren(false, false);
    matchRepeatedSubtrees(SIGNIFICANT);
    matchSimilarTexts();
    matchChildren(true, false);
    matchUniqueSubtrees(0);
    matchChildren(true, true);
    matchRepeatedSubtrees(0);
    matchParents();
    matchChildren(true, true);
  }

  /**
   * Matches the members of two matched JSON objects that have the same name and type, the first ones
   * of each name. A member belongs to its own object before anything else, so it leaves a partner
   * that it has in another place.
   */
  private void matchMembers(final int oldObject, final int newObject) {
    for (int member = oldObject + 1; member < oldTree.end(oldObject); member = oldTree.end(member)) {
      heads.putIfAbsent(oldTree.label(member), member);
    }
    for (int member = newObject + 1; member < newTree.end(newObject); member = newTree.end(member)) {
      final int oldMember = heads.remove(newTree.label(member));
      if (oldMember != UNMATCHED) {
        unlink(oldOfNew[member], newOfOld[oldMember]);
        link(oldMember, member);
      }
    }
    for (int member = oldObject + 1; member < oldTree.end(oldObject); member = oldTree.end(member)) {
      heads.remove(oldTree.label(member));
    }
  }

  private void unlink(final int oldNode, final int newNode) {
    if (oldNode != UNMATCHED) {
      newOfOld[oldNode] = UNMATCHED;
    }
    if (newNode != UNMATCHED) {
      oldOfNew[newNode] = UNMATCHED;
    }
  }

  /** The outermost element, object or array stays the same one, however much changed in it. */
  private void matchDocumentRoots() {
    collectChildren(oldTree, 0, oldChildren);
    collectChildren(newTree, 0, newChildren);
    collectOpen();
    matchOnlyOnes();
  }

  private void link(final int oldNode, final int newNode) {
    newOfOld[oldNode] = newNode;
    oldOfNew[newNode] = oldNode;
    shared[newNode] = Integer.MAX_VALUE;
  }

  private boolean mayMatch(final int oldNode, final int newNode) {
    return newOfOld[oldNode] == UNMATCHED && oldOfNew[newNode] == UNMATCHED
        && oldTree.label(oldNode) == newTree.label(newNode) && !haveOtherIds(oldNode, newNode);
  }

  /** An id decides for the element that has it and for what is below it. */
  private boolean haveOtherIds(final int oldNode, final int newNode) {
    final long oldId = oldTree.id(oldNode);
    final long newId = newTree.id(newNode);
    return oldId != newId && oldId != 0 && newId != 0;
  }

  /**
   * Matches two nodes, and if they contain the same also their descendants, one by one, except for
   * those that have a partner.
   */
  private void matchSubtrees(final int oldRoot, final int newRoot) {
    link(oldRoot, newRoot);
    final int size = newTree.end(newRoot) - newRoot;
    // The sizes differ only if two different subtrees have the same hash.
    if (oldTree.body(oldRoot) == newTree.body(newRoot) && oldTree.end(oldRoot) - oldRoot == size) {
      for (int i = 1; i < size; i++) {
        if (mayMatch(oldRoot + i, newRoot + i)) {
          link(oldRoot + i, newRoot + i);
        }
      }
    }
  }

  private void matchIds() {
    final Long2IntOpenHashMap oldIds = positionsOfIds(oldTree);
    final Long2IntOpenHashMap newIds = positionsOfIds(newTree);
    for (int node = 1; node != newTree.size(); node++) {
      if (newTree.hasOwnId(node) && newIds.get(newTree.id(node)) == node) {
        final int oldNode = oldIds.get(newTree.id(node));
        if (oldNode != UNMATCHED) {
          link(oldNode, node);
        }
      }
    }
  }

  /** An empty map from hashes to positions. */
  private static Long2IntOpenHashMap positions() {
    final Long2IntOpenHashMap positions = new Long2IntOpenHashMap();
    positions.defaultReturnValue(UNMATCHED);
    return positions;
  }

  private static Long2IntOpenHashMap positionsOfIds(final TreeSnapshot tree) {
    final Long2IntOpenHashMap positions = positions();
    for (int node = 1; node != tree.size(); node++) {
      if (tree.hasOwnId(node)) {
        putIfOnly(positions, tree.id(node), node);
      }
    }
    return positions;
  }

  /** Keeps the position of a hash that occurs once, and {@link #UNMATCHED} for one that repeats. */
  private static void putIfOnly(final Long2IntOpenHashMap positions, final long hash, final int node) {
    positions.mergeInt(hash, node, (first, second) -> UNMATCHED);
  }

  private void matchUniqueSubtrees(final int minimumWeight) {
    final Long2IntOpenHashMap oldSubtrees = uniqueSubtrees(oldTree, minimumWeight);
    final Long2IntOpenHashMap newSubtrees = uniqueSubtrees(newTree, minimumWeight);
    for (int node = 1; node < newTree.size();) {
      // In document order a subtree comes before the subtrees in it, so the largest one wins.
      final long hash = newTree.subtree(node);
      final int oldNode = oldSubtrees.get(hash);
      if (oldNode != UNMATCHED && newSubtrees.get(hash) == node && mayMatch(oldNode, node)) {
        matchSubtrees(oldNode, node);
        node = newTree.end(node);
      } else {
        node++;
      }
    }
  }

  private static Long2IntOpenHashMap uniqueSubtrees(final TreeSnapshot tree, final int minimumWeight) {
    final Long2IntOpenHashMap subtrees = positions();
    for (int node = 1; node < tree.size(); node++) {
      if (tree.weight(node) >= minimumWeight) {
        putIfOnly(subtrees, tree.subtree(node), node);
      }
    }
    return subtrees;
  }

  /**
   * Matches equal subtrees that occur more than once: first those below matched parents, and then the
   * first one with the first one that is left.
   */
  private void matchRepeatedSubtrees(final int weight) {
    matchRepeatedSubtrees(weight, true);
    matchRepeatedSubtrees(weight, false);
  }

  private void matchRepeatedSubtrees(final int weight, final boolean sameParent) {
    final Long2IntOpenHashMap first = positions();
    for (int node = oldTree.size() - 1; node != 0; node--) {
      if (newOfOld[node] == UNMATCHED && oldTree.weight(node) >= weight) {
        next[node] = first.put(inContext(oldTree, node, sameParent
            ? oldTree.parent(node)
            : 0), node);
      }
    }
    for (int node = 1; node < newTree.size();) {
      final long hash = inContext(newTree, node, sameParent
          ? oldOfNew[newTree.parent(node)]
          : 0);
      int oldNode = first.get(hash);
      while (oldNode != UNMATCHED && newOfOld[oldNode] != UNMATCHED) {
        // A taken one is passed once and not for each equal one that follows.
        oldNode = next[oldNode];
        first.put(hash, oldNode);
      }
      if (oldNode != UNMATCHED && mayMatch(oldNode, node)) {
        matchSubtrees(oldNode, node);
        node = newTree.end(node);
      } else {
        node++;
      }
    }
  }

  private static long inContext(final TreeSnapshot tree, final int node, final int oldParent) {
    return WordHashes.mix(tree.subtree(node) ^ oldParent);
  }

  /** Matches texts that share most of their words, wherever they are. */
  private void matchSimilarTexts() {
    similarPairs.find(openTexts(oldTree, newOfOld), openTexts(newTree, oldOfNew), SIMILAR);
  }

  private static IntArrayList openTexts(final TreeSnapshot tree, final int[] partners) {
    final IntArrayList texts = new IntArrayList();
    for (int node = 1; node < tree.size(); node++) {
      if (partners[node] == UNMATCHED && tree.end(node) == node + 1 && tree.weight(node) >= SIGNIFICANT) {
        texts.add(node);
      }
    }
    return texts;
  }

  /**
   * Matches parents by what they contain, from the leaves to the root. A new parent takes the stored
   * one that most of its matched content comes from, if that is at least half of the smaller of the
   * two. If two new parents share the content of one, the one with more of it takes it, and of two
   * with the same share the first one.
   */
  private void matchParents() {
    final IntArrayList candidates = new IntArrayList();
    for (int node = newTree.size() - 1; node != 0; node--) {
      final int end = newTree.end(node);
      final int partner = oldOfNew[node];
      if (end == node + 1) {
        anchors[node] = partner;
        matched[node] = partner == UNMATCHED
            ? 0
            : newTree.weight(node);
        continue;
      }
      int anchor = UNMATCHED;
      int content = 0;
      // What is left when the children are taken off: the node itself with its attributes.
      int own = newTree.weight(node);
      for (int child = node + 1; child < end; child = newTree.end(child)) {
        own -= newTree.weight(child);
      }
      for (int child = node + 1; child < end; child = newTree.end(child)) {
        content += matched[child];
        if (anchor == UNMATCHED) {
          anchor = anchors[child];
        }
        if (partner == UNMATCHED && anchors[child] != UNMATCHED) {
          final int candidate = parentLike(anchors[child], node, own);
          if (candidate != UNMATCHED) {
            if (votes[candidate] == 0) {
              candidates.add(candidate);
            }
            votes[candidate] += matched[child];
          }
        }
      }
      if (partner == UNMATCHED) {
        takeBest(node, own, candidates);
      }
      matched[node] = content + ownShare(oldOfNew[node], node, own);
      anchors[node] = oldOfNew[node] == UNMATCHED
          ? anchor
          : oldOfNew[node];
    }
  }

  /** How much of a node itself, without its children, is in a stored node. */
  private int ownShare(final int oldNode, final int newNode, final int own) {
    if (oldNode == UNMATCHED) {
      return 0;
    }
    return oldTree.own(oldNode) == newTree.own(newNode)
        ? own
        : 1;
  }

  private void takeBest(final int node, final int own, final IntArrayList candidates) {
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
    if (best == UNMATCHED || 2L * most < Math.min(oldTree.weight(best), newTree.weight(node))) {
      return;
    }
    final int rival = newOfOld[best];
    if (rival != UNMATCHED) {
      if (most < shared[rival]) {
        return;
      }
      oldOfNew[rival] = UNMATCHED;
    }
    link(best, node);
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
    for (int climb = MAX_CLIMB; climb != 0 && parent != 0; climb--) {
      if (oldTree.label(parent) == newTree.label(newNode) && !haveOtherIds(parent, newNode)) {
        if (weight < SIGNIFICANT || oldTree.own(parent) == newTree.own(newNode)) {
          return parent;
        }
        if (nearest == UNMATCHED) {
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
  private void matchChildren(final boolean weakEvidence, final boolean lastResort) {
    for (int node = 0; node < newTree.size(); node++) {
      if (oldOfNew[node] != UNMATCHED) {
        matchChildren(oldOfNew[node], node, weakEvidence, lastResort);
      }
    }
  }

  private void matchChildren(final int oldParent, final int newParent, final boolean weakEvidence,
      final boolean lastResort) {
    if (newTree.isObject(newParent)) {
      matchMembers(oldParent, newParent);
    }
    collectChildren(newTree, newParent, newChildren);
    collectOpen(newChildren, oldOfNew, newOpen);
    if (newOpen.isEmpty()) {
      return;
    }
    collectChildren(oldTree, oldParent, oldChildren);
    matchEqualNeighbours(oldParent, false);
    matchEqualNeighbours(oldParent, true);
    collectOpen();
    if (oldOpen.size() + newOpen.size() == 2) {
      // A pair that is left alone is decided by the name, without a look at the words, and before equal
      // subtrees in other places are looked for: what changed is in here.
      matchOnlyOnes();
    } else {
      similarPairs.find(oldOpen, newOpen, weakEvidence
          ? SIMILAR_SIBLING
          : SIMILAR);
    }
    if (weakEvidence) {
      collectOpen();
      matchRenamed();
      if (lastResort) {
        matchOnlyOnes();
        matchPositions(oldParent);
      }
    }
  }

  private static void collectChildren(final TreeSnapshot tree, final int parent, final IntArrayList children) {
    children.clear();
    for (int child = parent + 1; child < tree.end(parent); child = tree.end(child)) {
      children.add(child);
    }
  }

  private static void collectOpen(final IntArrayList children, final int[] partners, final IntArrayList open) {
    open.clear();
    for (int i = 0; i < children.size(); i++) {
      if (partners[children.getInt(i)] == UNMATCHED) {
        open.add(children.getInt(i));
      }
    }
  }

  private void collectOpen() {
    collectOpen(oldChildren, newOfOld, oldOpen);
    collectOpen(newChildren, oldOfNew, newOpen);
  }

  /**
   * Matches equal children beside a matched pair, so that repeated ones stay beside the same text.
   *
   * @param fromTheEnds whether the two beginnings count as such a pair, and the two ends
   */
  private void matchEqualNeighbours(final int oldParent, final boolean fromTheEnds) {
    for (int i = 0; i < newChildren.size(); i++) {
      matchBeside(oldParent, i, -1, fromTheEnds);
    }
    for (int i = newChildren.size() - 1; i >= 0; i--) {
      matchBeside(oldParent, i, 1, fromTheEnds);
    }
  }

  /**
   * Matches a child whose neighbour, on the left or on the right, is matched with a neighbour of its
   * equal.
   */
  private void matchBeside(final int oldParent, final int child, final int direction, final boolean fromTheEnds) {
    final int node = newChildren.getInt(child);
    if (oldOfNew[node] != UNMATCHED) {
      return;
    }
    final int beside = child + direction;
    final int position;
    if (beside < 0 || beside == newChildren.size()) {
      if (!fromTheEnds) {
        return;
      }
      position = beside == newChildren.size()
          ? oldChildren.size() - 1
          : 0;
    } else {
      final int neighbour = oldOfNew[newChildren.getInt(beside)];
      if (neighbour == UNMATCHED || oldTree.parent(neighbour) != oldParent) {
        return;
      }
      position = indexOf(oldChildren, neighbour) - direction;
    }
    if (position >= 0 && position < oldChildren.size()) {
      final int oldNode = oldChildren.getInt(position);
      if (oldTree.subtree(oldNode) == newTree.subtree(node) && mayMatch(oldNode, node)) {
        matchSubtrees(oldNode, node);
      }
    }
  }

  /** Position of a child in the list of all children. */
  private static int indexOf(final IntArrayList children, final int child) {
    return Arrays.binarySearch(children.elements(), 0, children.size(), child);
  }

  @FunctionalInterface
  private interface Hash {
    long of(TreeSnapshot tree, int node);
  }

  /** Matches the open children with the same hash other than zero, the first with the first. */
  private void pairInOrder(final Hash hash) {
    for (int i = oldOpen.size() - 1; i >= 0; i--) {
      final int oldNode = oldOpen.getInt(i);
      next[oldNode] = heads.put(hash.of(oldTree, oldNode), oldNode);
    }
    for (int i = 0; i < newOpen.size(); i++) {
      final int node = newOpen.getInt(i);
      final long key = hash.of(newTree, node);
      final int oldNode = heads.get(key);
      if (oldNode != UNMATCHED && key != 0 && oldTree.kind(oldNode) == newTree.kind(node)
          && !haveOtherIds(oldNode, node)) {
        heads.put(key, next[oldNode]);
        matchSubtrees(oldNode, node);
      }
    }
    for (int i = 0; i < oldOpen.size(); i++) {
      heads.remove(hash.of(oldTree, oldOpen.getInt(i)));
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
    collectOpen();
    for (int i = 0; i < oldOpen.size(); i++) {
      putIfOnly(heads, oldTree.label(oldOpen.getInt(i)), oldOpen.getInt(i));
    }
    for (int i = 0; i < newOpen.size(); i++) {
      putIfOnly(onlyNew, newTree.label(newOpen.getInt(i)), newOpen.getInt(i));
    }
    for (int i = 0; i < newOpen.size(); i++) {
      final int node = newOpen.getInt(i);
      final int oldNode = heads.get(newTree.label(node));
      if (oldNode != UNMATCHED && onlyNew.get(newTree.label(node)) == node && mayMatch(oldNode, node)) {
        link(oldNode, node);
      }
    }
    for (int i = 0; i < oldOpen.size(); i++) {
      heads.remove(oldTree.label(oldOpen.getInt(i)));
    }
    for (int i = 0; i < newOpen.size(); i++) {
      onlyNew.remove(newTree.label(newOpen.getInt(i)));
    }
  }

  /** Matches children of the same name that stand between the same two matched children. */
  private void matchPositions(final int oldParent) {
    for (int i = 0; i != newChildren.size();) {
      newOpen.clear();
      final int from = i;
      while (i < newChildren.size() && oldOfNew[newChildren.getInt(i)] == UNMATCHED) {
        newOpen.add(newChildren.getInt(i++));
      }
      if (newOpen.isEmpty()) {
        i++;
        continue;
      }
      final int oldFrom = startOfOldGap(oldParent, from, i);
      if (oldFrom != UNMATCHED) {
        oldOpen.clear();
        for (int j = oldFrom; j < oldChildren.size() && newOfOld[oldChildren.getInt(j)] == UNMATCHED; j++) {
          oldOpen.add(oldChildren.getInt(j));
        }
        pairInOrder(TreeSnapshot::label);
      }
    }
  }

  /**
   * Position of the first stored child in the gap that the new children from {@code from} up to
   * {@code to} fill, or {@link #UNMATCHED} if neither neighbour is a child of the stored parent.
   */
  private int startOfOldGap(final int oldParent, final int from, final int to) {
    if (from == 0) {
      return 0;
    }
    final int left = oldOfNew[newChildren.getInt(from - 1)];
    if (oldTree.parent(left) == oldParent) {
      return indexOf(oldChildren, left) + 1;
    }
    if (to == newChildren.size() || oldTree.parent(oldOfNew[newChildren.getInt(to)]) != oldParent) {
      return UNMATCHED;
    }
    int start = indexOf(oldChildren, oldOfNew[newChildren.getInt(to)]);
    while (start != 0 && newOfOld[oldChildren.getInt(start - 1)] == UNMATCHED) {
      start--;
    }
    return start;
  }
}
