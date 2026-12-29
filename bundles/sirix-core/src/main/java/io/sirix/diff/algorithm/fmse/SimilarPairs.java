package io.sirix.diff.algorithm.fmse;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * Finds the pairs of a set of stored and a set of new nodes whose words overlap most.
 *
 * <p>
 * An index of the words of the stored nodes proposes the candidates, so nodes that share no word
 * are never compared. A word that many nodes have proposes only a few of them: the work grows with
 * the number of words and not with the product of the two sets.
 */
final class SimilarPairs {

  /** A word in more nodes than this proposes no candidate, unless a node has only such words. */
  private static final int COMMON_WORD = 64;

  /** Candidates of one new node whose similarity is computed exactly. */
  private static final int CANDIDATES = 4;

  /** Scale of a similarity. */
  private static final int ONE = 1 << 20;

  /** Decides whether two nodes may be partners at all. */
  @FunctionalInterface
  interface Filter {

    /**
     * @param oldNode a stored node
     * @param newNode a new node
     * @return whether the two may be partners
     */
    boolean mayMatch(int oldNode, int newNode);
  }

  /** Takes the pairs, the most similar one first. */
  @FunctionalInterface
  interface Sink {

    /**
     * @param oldNode a stored node
     * @param newNode a new node
     */
    void match(int oldNode, int newNode);
  }

  private final TreeSnapshot oldTree;

  private final TreeSnapshot newTree;

  private final Filter filter;

  private final Sink sink;

  private final Bags oldBags = new Bags();

  private final Bags newBags = new Bags();

  /** Word in the upper half, index of the stored node in the lower half, sorted. */
  private long[] postings = new long[256];

  private int[] scores = new int[16];

  private final IntArrayList touched = new IntArrayList();

  private final LongArrayList pairs = new LongArrayList();

  private final int[] best = new int[CANDIDATES];

  /**
   * @param oldTree the stored tree
   * @param newTree the new tree
   * @param filter decides which nodes may be partners
   * @param sink takes the pairs
   */
  SimilarPairs(final TreeSnapshot oldTree, final TreeSnapshot newTree, final Filter filter, final Sink sink) {
    this.oldTree = requireNonNull(oldTree);
    this.newTree = requireNonNull(newTree);
    this.filter = requireNonNull(filter);
    this.sink = requireNonNull(sink);
  }

  /**
   * Pairs nodes by the words in their subtrees, each node at most once.
   *
   * @param oldNodes stored nodes, in document order
   * @param newNodes new nodes, in document order
   * @param threshold the least share of common words, between zero and one
   */
  void find(final IntArrayList oldNodes, final IntArrayList newNodes, final double threshold) {
    if (oldNodes.isEmpty() || newNodes.isEmpty()) {
      return;
    }
    oldBags.fill(oldTree, oldNodes);
    newBags.fill(newTree, newNodes);
    final int size = index(oldNodes.size());
    if (scores.length < oldNodes.size()) {
      scores = new int[oldNodes.size()];
    }
    pairs.clear();
    // Rounded down as every similarity is, so that a share of exactly the threshold is enough.
    final int least = (int) (threshold * ONE);
    for (int item = 0; item < newNodes.size(); item++) {
      propose(item, size);
      final int count = selectBest(oldNodes, newNodes.getInt(item));
      for (int i = 0; i < count; i++) {
        final int similarity = similarity(best[i], item);
        if (similarity >= least && best[i] < 1 << 21 && item < 1 << 21) {
          // The most similar pair first, then in document order.
          pairs.add((long) (ONE - similarity) << 42 | (long) item << 21 | best[i]);
        }
      }
      for (int i = 0; i < touched.size(); i++) {
        scores[touched.getInt(i)] = 0;
      }
      touched.clear();
    }
    pairs.sort(null);
    for (int i = 0; i < pairs.size(); i++) {
      final long pair = pairs.getLong(i);
      final int oldNode = oldNodes.getInt((int) pair & (1 << 21) - 1);
      final int newNode = newNodes.getInt((int) (pair >>> 21) & (1 << 21) - 1);
      if (filter.mayMatch(oldNode, newNode)) {
        sink.match(oldNode, newNode);
      }
    }
  }

  private int index(final int items) {
    final int size = oldBags.words.size();
    if (postings.length < size) {
      postings = new long[size + (size >> 1)];
    }
    for (int item = 0; item < items; item++) {
      for (int i = oldBags.start(item); i < oldBags.end(item); i++) {
        postings[i] = (long) oldBags.words.getInt(i) << 32 | item;
      }
    }
    Arrays.sort(postings, 0, size);
    return size;
  }

  private void propose(final int item, final int size) {
    int rarest = -1;
    int rarestCount = Integer.MAX_VALUE;
    boolean proposed = false;
    for (int i = newBags.start(item); i < newBags.end(item); i++) {
      final int word = newBags.words.getInt(i);
      final int from = lowerBound((long) word << 32, size);
      final int to = lowerBound((long) word << 32 | 0xFFFFFFFFL, size);
      if (to == from) {
        continue;
      }
      if (to - from <= COMMON_WORD) {
        proposed = true;
        score(from, to, WordHashes.weight(word));
      } else if (to - from < rarestCount) {
        rarest = from;
        rarestCount = to - from;
      }
    }
    if (!proposed && rarest >= 0) {
      score(rarest, rarest + COMMON_WORD, 1);
    }
  }

  private int lowerBound(final long value, final int size) {
    final int found = Arrays.binarySearch(postings, 0, size, value);
    return found >= 0
        ? found
        : -found - 1;
  }

  private void score(final int from, final int to, final int weight) {
    for (int i = from; i < to; i++) {
      final int oldItem = (int) postings[i];
      if (scores[oldItem] == 0) {
        touched.add(oldItem);
      }
      scores[oldItem] += weight;
    }
  }

  /** Puts the candidates with the highest scores into {@link #best}. */
  private int selectBest(final IntArrayList oldNodes, final int newNode) {
    int count = 0;
    for (int i = 0; i < touched.size(); i++) {
      final int oldItem = touched.getInt(i);
      if (count == CANDIDATES && scores[best[count - 1]] >= scores[oldItem]
          || !filter.mayMatch(oldNodes.getInt(oldItem), newNode)) {
        continue;
      }
      int position = count < CANDIDATES
          ? count++
          : count - 1;
      while (position > 0 && scores[best[position - 1]] < scores[oldItem]) {
        best[position] = best[position - 1];
        position--;
      }
      best[position] = oldItem;
    }
    return count;
  }

  /** The share of the words that both nodes have, repeated words counted once for each repetition. */
  private int similarity(final int oldItem, final int newItem) {
    long common = 0;
    long total = 0;
    int i = oldBags.start(oldItem);
    int j = newBags.start(newItem);
    final int oldEnd = oldBags.end(oldItem);
    final int newEnd = newBags.end(newItem);
    while (i < oldEnd || j < newEnd) {
      final int oldWord = i < oldEnd
          ? oldBags.words.getInt(i)
          : 0;
      final int newWord = j < newEnd
          ? newBags.words.getInt(j)
          : 0;
      if (i < oldEnd && j < newEnd && oldWord == newWord) {
        common += 2L * WordHashes.weight(oldWord);
        total += 2L * WordHashes.weight(oldWord);
        i++;
        j++;
      } else if (j == newEnd || i < oldEnd && oldWord < newWord) {
        total += WordHashes.weight(oldWord);
        i++;
      } else {
        total += WordHashes.weight(newWord);
        j++;
      }
    }
    return total == 0
        ? 0
        : (int) (common * ONE / total);
  }

  /** The sorted words of several nodes, one after the other. */
  private static final class Bags {

    /** Words of one node beyond this number do not change what it is similar to. */
    private static final int MAX_WORDS = 4096;

    private final IntArrayList words = new IntArrayList();

    private final IntArrayList starts = new IntArrayList();

    private void fill(final TreeSnapshot tree, final IntArrayList nodes) {
      words.clear();
      starts.clear();
      for (int i = 0; i < nodes.size(); i++) {
        final int start = words.size();
        starts.add(start);
        final int node = nodes.getInt(i);
        for (int descendant = node; descendant < tree.end(node) && words.size() - start < MAX_WORDS; descendant++) {
          tree.content().words(tree.key(descendant), words);
        }
        words.size(Math.min(words.size(), start + MAX_WORDS));
        Arrays.sort(words.elements(), start, words.size());
      }
      starts.add(words.size());
    }

    private int start(final int item) {
      return starts.getInt(item);
    }

    private int end(final int item) {
      return starts.getInt(item + 1);
    }
  }
}
