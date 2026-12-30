package io.sirix.diff.algorithm.fmse;

import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArrays;

import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * Finds the pairs of a set of stored and a set of new nodes whose words overlap most.
 *
 * <p>
 * An index of the words of the stored nodes proposes the candidates, so nodes that share no word
 * are never compared. Words shared by very many nodes are left out of candidate selection unless
 * a node has only such words, when its rarest word proposes at most 64 nodes. The work grows with
 * the number of words and not with the product of the two sets.
 */
final class SimilarPairs {

  /** A word in more nodes than this proposes no candidate, unless a node has only such words. */
  private static final int COMMON_WORD = 64;

  /** Candidates of one new node whose similarity is computed exactly. */
  private static final int CANDIDATES = 4;

  /**
   * Bags.MAX_WORDS words of weight at most 4 bound both weights together by 2^15, so distinct
   * shares differ by at least 2^-30. This scale preserves their order after rounding down.
   * The numerator stays below 2^46 and the packed pair score stays nonnegative below 2^63.
   */
  private static final int ONE = 1 << 30;

  static {
    final long maximumTotal = 2L * Bags.MAX_WORDS * Math.max(WordHashes.weight(0), WordHashes.weight(1));
    if (maximumTotal > ONE / maximumTotal) {
      throw new ExceptionInInitializerError("Similarity scale cannot distinguish all bounded word shares");
    }
  }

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

  private int[] occurrences = new int[256];

  private int[] scores = new int[16];

  private final IntArrayList touched = new IntArrayList();

  /**
   * Index of the new node in the upper half, index of the stored one in the lower half, ascending.
   */
  private final LongArrayList proposals = new LongArrayList();

  /** What the similarity lacks in the upper half, index of the candidate in the lower half. */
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
    scores = IntArrays.grow(scores, oldNodes.size(), 0);
    proposals.clear();
    pairs.clear();
    // Rounded down as every similarity is, so that a share of exactly the threshold is enough.
    final int least = (int) (threshold * ONE);
    for (int item = 0; item < newNodes.size(); item++) {
      propose(item, size);
      final int count = selectBest(oldNodes, item, newNodes.getInt(item));
      Arrays.sort(best, 0, count);
      for (int i = 0; i < count; i++) {
        final int similarity = similarity(best[i], item);
        if (similarity >= least) {
          // The most similar pair first, then in document order.
          pairs.add((long) (ONE - similarity) << 32 | pairs.size());
          proposals.add((long) item << 32 | best[i]);
        }
      }
      for (int i = 0; i < touched.size(); i++) {
        scores[touched.getInt(i)] = 0;
      }
      touched.clear();
    }
    pairs.sort(null);
    for (int i = 0; i < pairs.size(); i++) {
      final long candidate = proposals.getLong((int) pairs.getLong(i));
      final int oldNode = oldNodes.getInt((int) candidate);
      final int newNode = newNodes.getInt((int) (candidate >>> 32));
      if (filter.mayMatch(oldNode, newNode)) {
        sink.match(oldNode, newNode);
      }
    }
  }

  private int index(final int items) {
    final int size = oldBags.words.size();
    postings = LongArrays.grow(postings, size, 0);
    for (int item = 0; item < items; item++) {
      for (int i = oldBags.start(item); i < oldBags.end(item); i++) {
        postings[i] = (long) oldBags.words.getInt(i) << 32 | item;
      }
    }
    Arrays.sort(postings, 0, size);
    occurrences = IntArrays.grow(occurrences, size, 0);
    int distinct = 0;
    for (int i = 0; i < size;) {
      final long posting = postings[i];
      final int start = i++;
      while (i < size && postings[i] == posting) {
        i++;
      }
      postings[distinct] = posting;
      occurrences[distinct++] = i - start;
    }
    return distinct;
  }

  private void propose(final int item, final int size) {
    // The number of nodes with the word in the upper half, its first posting in the lower half.
    long rarest = Long.MAX_VALUE;
    boolean proposed = false;
    int rarestCount = 0;
    final int end = newBags.end(item);
    for (int i = newBags.start(item); i < end;) {
      final int word = newBags.words.getInt(i);
      final int start = i++;
      while (i < end && newBags.words.getInt(i) == word) {
        i++;
      }
      final int count = i - start;
      final int from = lowerBound((long) word << 32, size);
      final int to = lowerBound((long) word << 32 | 0xFFFFFFFFL, size);
      if (to == from) {
        continue;
      }
      if (to - from <= COMMON_WORD) {
        proposed = true;
        score(from, to, WordHashes.weight(word), count);
      } else {
        final long candidate = (long) (to - from) << 32 | from;
        if (candidate < rarest) {
          rarest = candidate;
          rarestCount = count;
        }
      }
    }
    if (!proposed && rarest != Long.MAX_VALUE) {
      score((int) rarest, (int) rarest + COMMON_WORD,
          WordHashes.weight((int) (postings[(int) rarest] >> 32)), rarestCount);
    }
  }

  private int lowerBound(final long value, final int size) {
    final int found = Arrays.binarySearch(postings, 0, size, value);
    return found >= 0
        ? found
        : -found - 1;
  }

  private void score(final int from, final int to, final int weight, final int count) {
    for (int i = from; i < to; i++) {
      final int oldItem = (int) postings[i];
      if (scores[oldItem] == 0) {
        touched.add(oldItem);
      }
      scores[oldItem] += weight * Math.min(occurrences[i], count);
    }
  }

  /** Puts the candidates with the highest scores into {@link #best}. */
  private int selectBest(final IntArrayList oldNodes, final int newItem, final int newNode) {
    int count = 0;
    final int newWeight = newBags.weight(newItem);
    for (int i = 0; i < touched.size(); i++) {
      final int oldItem = touched.getInt(i);
      if (count == CANDIDATES && !better(oldItem, best[count - 1], newWeight)
          || !filter.mayMatch(oldNodes.getInt(oldItem), newNode)) {
        continue;
      }
      int position = count < CANDIDATES
          ? count++
          : count - 1;
      while (position > 0 && better(oldItem, best[position - 1], newWeight)) {
        best[position] = best[position - 1];
        position--;
      }
      best[position] = oldItem;
    }
    return count;
  }

  private boolean better(final int first, final int second, final int newWeight) {
    final long firstScore = (long) scores[first] * (oldBags.weight(second) + newWeight);
    final long secondScore = (long) scores[second] * (oldBags.weight(first) + newWeight);
    return firstScore > secondScore || firstScore == secondScore && first < second;
  }

  /** The share of the words that both nodes have, repeated words counted once for each repetition. */
  private int similarity(final int oldItem, final int newItem) {
    long common = 0;
    int i = oldBags.start(oldItem);
    int j = newBags.start(newItem);
    final int oldEnd = oldBags.end(oldItem);
    final int newEnd = newBags.end(newItem);
    while (i < oldEnd && j < newEnd) {
      final int oldWord = oldBags.words.getInt(i);
      final int newWord = newBags.words.getInt(j);
      if (oldWord < newWord) {
        i++;
      } else if (oldWord > newWord) {
        j++;
      } else {
        common += WordHashes.weight(oldWord);
        i++;
        j++;
      }
    }
    // A candidate has a word in common, so there is one.
    return (int) (2 * common * ONE / (oldBags.weight(oldItem) + newBags.weight(newItem)));
  }

  /** The sorted words of several nodes, one after the other. */
  private static final class Bags {

    /** Words of one node beyond this number do not change what it is similar to. */
    private static final int MAX_WORDS = 4096;

    private final IntArrayList words = new IntArrayList();

    private final IntArrayList starts = new IntArrayList();

    private final IntArrayList weights = new IntArrayList();

    private void fill(final TreeSnapshot tree, final IntArrayList nodes) {
      words.clear();
      starts.clear();
      weights.clear();
      for (int i = 0; i < nodes.size(); i++) {
        final int start = words.size();
        starts.add(start);
        final int node = nodes.getInt(i);
        for (int descendant = node; descendant < tree.end(node) && words.size() - start < MAX_WORDS; descendant++) {
          tree.content().words(tree.key(descendant), words);
        }
        words.size(Math.min(words.size(), start + MAX_WORDS));
        Arrays.sort(words.elements(), start, words.size());
        int weight = 0;
        for (int word = start; word < words.size(); word++) {
          weight += WordHashes.weight(words.getInt(word));
        }
        weights.add(weight);
      }
      starts.add(words.size());
    }

    private int start(final int item) {
      return starts.getInt(item);
    }

    private int end(final int item) {
      return starts.getInt(item + 1);
    }

    private int weight(final int item) {
      return weights.getInt(item);
    }
  }
}
