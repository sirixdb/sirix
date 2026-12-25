package io.sirix.index.vector.hnsw;

import io.sirix.index.vector.ops.DistanceFunction;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Core HNSW (Hierarchical Navigable Small World) graph implementation.
 *
 * <p>
 * Implements the algorithm described in "Efficient and robust approximate nearest neighbor search
 * using Hierarchical Navigable Small World graphs" (Malkov &amp; Yashunin, 2018).
 *
 * <p>
 * This implementation focuses on:
 * <ul>
 * <li>Zero-allocation hot paths — reuses heap objects via clear+refill pattern</li>
 * <li>Primitive arrays instead of boxed collections</li>
 * <li>Roaring64Bitmap for memory-efficient visited sets</li>
 * <li>SIMD-accelerated distance computation via {@link DistanceFunction}</li>
 * </ul>
 *
 * <p>
 * A deleted vector is no part of the graph. Deleting takes it out of every layer and repairs what
 * hung on it, so neither a search nor an insert ever has to pass a deleted vector to reach others,
 * and neither gets slower with the number of vectors deleted before.
 *
 * <p>
 * What keeps every vector within reach is one rule per layer: <em>every vector but the oldest of
 * the layer has a mutual link with an older one</em>, older meaning a smaller node key and mutual
 * that each of the two lists the other. Those links form a tree, so from the entry point, whichever
 * it is, there is a way to every vector. A link of the tree is only given up when the younger end
 * has another one.
 *
 * <p>
 * Not thread-safe. Callers must synchronize externally for concurrent insert/search.
 */
public final class HnswGraph {

  private static final long[] NO_LINKS = new long[0];

  private final VectorStore store;
  private final HnswParams params;
  private final DistanceFunction distanceFunction;

  // Reusable heap objects — cleared before each operation
  private final PrimitiveLongFloatMinHeap candidateHeap;
  private final PrimitiveLongFloatMaxHeap resultHeap;
  private final Roaring64Bitmap visited;

  /**
   * Vectors to link to, nearest first. Only changes of the graph need them, so a search does not
   * allocate them.
   */
  private long[] candidateKeys = NO_LINKS;
  private float[] candidateDistances;
  private float[][] candidateVectors;

  /**
   * Creates an HNSW graph with the given store and parameters.
   *
   * @param store the vector storage backend
   * @param params HNSW parameters
   */
  public HnswGraph(final VectorStore store, final HnswParams params) {
    if (store == null) {
      throw new IllegalArgumentException("store must not be null");
    }
    if (params == null) {
      throw new IllegalArgumentException("params must not be null");
    }
    this.store = store;
    this.params = params;
    this.distanceFunction = params.distanceType().getDistanceFunction(params.dimension());

    // Pre-allocate reusable structures with generous initial capacity
    final int heapCapacity = Math.max(params.efConstruction(), params.efSearch()) * 2;
    this.candidateHeap = new PrimitiveLongFloatMinHeap(heapCapacity);
    this.resultHeap = new PrimitiveLongFloatMaxHeap(heapCapacity);
    this.visited = new Roaring64Bitmap();
  }

  /**
   * Inserts a node into the HNSW graph. The node must already exist in the VectorStore (created via
   * {@link VectorStore#createNode}).
   *
   * @param nodeKey the key of the node to insert (must already exist in VectorStore)
   */
  public void insert(final long nodeKey) {
    final float[] vector = store.getVector(nodeKey);
    final int nodeMaxLayer = store.getMaxLayer(nodeKey);

    // First node in graph
    if (store.getEntryPointKey() == -1) {
      store.updateEntryPoint(nodeKey, nodeMaxLayer);
      return;
    }

    long epKey = store.getEntryPointKey();
    int currentMaxLevel = store.getMaxLevel();

    // Defensive check: if the entry point is missing or was deleted past this graph, treat this node
    // as the new entry point.
    final float[] epVector = store.getVector(epKey);
    if (epVector == null || store.isDeleted(epKey)) {
      store.updateEntryPoint(nodeKey, nodeMaxLayer);
      return;
    }

    // Phase 1: Greedy descent from top level to (randomLevel + 1)
    float epDist = distanceFunction.distance(vector, epVector);

    for (int level = currentMaxLevel; level > nodeMaxLayer; level--) {
      boolean changed = true;
      while (changed) {
        changed = false;
        final long[] neighbors = store.getNeighbors(epKey, level);
        final int neighborCount = store.getNeighborCount(epKey, level);
        for (int i = 0; i < neighborCount; i++) {
          final long neighborKey = neighbors[i];
          final float dist = distanceFunction.distance(vector, store.getVector(neighborKey));
          if (dist < epDist && !store.isDeleted(neighborKey)) {
            epDist = dist;
            epKey = neighborKey;
            changed = true;
          }
        }
      }
    }

    // Phase 2: Insert at each layer from min(randomLevel, maxLevel) down to 0
    final int insertTopLayer = Math.min(nodeMaxLayer, currentMaxLevel);

    for (int level = insertTopLayer; level >= 0; level--) {
      // Search for nearest neighbors at this layer
      searchLayer(epKey, vector, params.efConstruction(), level);

      final int found = drainResults();
      // The nearest one is where the search of the next layer starts.
      epKey = candidateKeys[0];
      preferDiverse(found, params.maxNeighbors(level));
      link(nodeKey, vector, level, Math.min(found, params.maxNeighbors(level)));
    }

    // Update entry point if new node has a higher layer
    if (nodeMaxLayer > currentMaxLevel) {
      store.updateEntryPoint(nodeKey, nodeMaxLayer);
    }
  }

  /**
   * Finds the k nearest neighbors to the query vector using the default efSearch parameter.
   *
   * @param query the query vector
   * @param k the number of nearest neighbors to return
   * @return array of node keys sorted by distance ascending (nearest first), length &lt;= k
   */
  public long[] searchKnn(final float[] query, final int k) {
    return searchKnn(query, k, params.efSearch());
  }

  /**
   * Finds the k nearest neighbors to the query vector with a caller-provided efSearch override.
   *
   * @param query the query vector
   * @param k the number of nearest neighbors to return
   * @param efSearchOverride the efSearch value to use (overrides the default from params)
   * @return array of node keys sorted by distance ascending (nearest first), length &lt;= k
   */
  public long[] searchKnn(final float[] query, final int k, final int efSearchOverride) {
    if (query == null || query.length < params.dimension()) {
      throw new IllegalArgumentException("Query vector must have at least " + params.dimension() + " dimensions");
    }
    for (int i = 0; i < query.length; i++) {
      if (Float.isNaN(query[i]) || Float.isInfinite(query[i])) {
        throw new IllegalArgumentException("Query vector contains NaN or Infinity at index " + i);
      }
    }
    if (k <= 0) {
      throw new IllegalArgumentException("k must be positive: " + k);
    }
    if (efSearchOverride <= 0) {
      throw new IllegalArgumentException("efSearchOverride must be positive: " + efSearchOverride);
    }

    final long epKey = store.getEntryPointKey();
    if (epKey == -1) {
      return new long[0]; // Empty graph
    }

    long currentEp = epKey;
    int currentMaxLevel = store.getMaxLevel();

    // Phase 1: Greedy descent from top level to layer 1
    float epDist = distanceFunction.distance(query, store.getVector(currentEp));

    for (int level = currentMaxLevel; level >= 1; level--) {
      boolean changed = true;
      while (changed) {
        changed = false;
        final long[] neighbors = store.getNeighbors(currentEp, level);
        final int neighborCount = store.getNeighborCount(currentEp, level);
        for (int i = 0; i < neighborCount; i++) {
          final long neighborKey = neighbors[i];
          final float dist = distanceFunction.distance(query, store.getVector(neighborKey));
          if (dist < epDist && !store.isDeleted(neighborKey)) {
            epDist = dist;
            currentEp = neighborKey;
            changed = true;
          }
        }
      }
    }

    // Phase 2: Search layer 0 with efSearch override
    final int ef = Math.max(efSearchOverride, k);
    searchLayer(currentEp, query, ef, 0);

    // Drop the farthest until k are left.
    while (resultHeap.size() > k) {
      resultHeap.poll();
    }
    return resultHeap.toSortedKeysAscending();
  }

  /**
   * Generates a random layer level for a new node using the exponential distribution.
   *
   * @return the random layer level (0-based)
   */
  public int generateRandomLevel() {
    final double uniform = ThreadLocalRandom.current().nextDouble();
    return (int) Math.floor(-Math.log(uniform) * params.mL());
  }

  /**
   * Searches a single layer of the HNSW graph, populating the internal resultHeap.
   *
   * <p>
   * After this method returns, {@link #resultHeap} contains up to ef nearest neighbors found at the
   * specified layer (as a max-heap ordered by distance descending). Deleted vectors are neither found
   * nor followed.
   *
   * @param entryPointKey the entry point to start searching from
   * @param query the query vector
   * @param ef the search width (number of candidates to track)
   * @param layer the layer to search
   */
  private void searchLayer(final long entryPointKey, final float[] query, final int ef, final int layer) {
    visited.clear();
    candidateHeap.clear();
    resultHeap.clear();

    final float epDist = distanceFunction.distance(query, store.getVector(entryPointKey));

    visited.add(entryPointKey);
    candidateHeap.insert(entryPointKey, epDist);
    // Only a store changed past this graph has a deleted entry point.
    if (!store.isDeleted(entryPointKey)) {
      resultHeap.insert(entryPointKey, epDist);
    }

    while (!candidateHeap.isEmpty()) {
      final float candidateDist = candidateHeap.peekDistance();
      final long candidateKey = candidateHeap.poll();

      // Stop if the closest candidate is farther than the farthest result.
      if (!resultHeap.isEmpty() && candidateDist > resultHeap.peekDistance()) {
        break;
      }

      // Explore neighbors
      final long[] neighbors = store.getNeighbors(candidateKey, layer);
      final int neighborCount = store.getNeighborCount(candidateKey, layer);

      for (int i = 0; i < neighborCount; i++) {
        final long neighborKey = neighbors[i];

        if (visited.contains(neighborKey)) {
          continue;
        }
        visited.add(neighborKey);

        final float dist = distanceFunction.distance(query, store.getVector(neighborKey));

        // A link to a deleted vector leads nowhere: what hung on it was linked elsewhere.
        if ((resultHeap.size() < ef || dist < resultHeap.peekDistance()) && !store.isDeleted(neighborKey)) {
          candidateHeap.insert(neighborKey, dist);
          resultHeap.insert(neighborKey, dist);
          if (resultHeap.size() > ef) {
            resultHeap.poll();
          }
        }
      }
    }
  }

  /**
   * Deletes a vector. Takes it out of every layer, links those it was linked with to each other, and
   * replaces it as entry point. Deleting a deleted vector changes nothing.
   *
   * @param nodeKey the key of the node to delete
   */
  public void delete(final long nodeKey) {
    if (store.isDeleted(nodeKey)) {
      return;
    }
    final boolean isEntryPoint = nodeKey == store.getEntryPointKey();
    long successorKey = -1;
    int successorLevel = -1;

    for (int level = store.getMaxLayer(nodeKey); level >= 0; level--) {
      final long[] ring = unlink(nodeKey, level);
      // Who shares a layer with others is linked with one of them, so this is the highest one in use.
      if (successorKey == -1 && ring.length > 0) {
        successorKey = ring[0];
        successorLevel = level;
      }
    }
    if (isEntryPoint) {
      store.updateEntryPoint(successorKey, successorLevel);
    }
    store.markDeleted(nodeKey);
  }

  /**
   * Takes a vector out of one layer and repairs the layer around it.
   *
   * @return the vectors it was linked to, oldest first
   */
  private long[] unlink(final long nodeKey, final int level) {
    final long[] ring = liveNeighbors(nodeKey, level);
    Arrays.sort(ring);
    store.setNeighbors(nodeKey, level, NO_LINKS, 0);
    for (final long key : ring) {
      removeLink(key, level, nodeKey);
    }

    loadLiveCandidates(ring, ring.length, store.getVector(nodeKey));
    final long[] nearestFirst = Arrays.copyOf(candidateKeys, ring.length);

    // Oldest first: all older ones are connected again when the next one looks for a place.
    for (int i = 1; i < ring.length; i++) {
      final long key = ring[i];
      if (key > nodeKey && !hasOlderLink(key, level, -1)) {
        attach(key, level, olderOnes(nearestFirst, key));
      }
    }
    linkStandIns(nearestFirst, level);
    return ring;
  }

  private static LongArrayList olderOnes(final long[] keys, final long than) {
    final LongArrayList older = new LongArrayList(keys.length);
    for (final long key : keys) {
      if (key < than) {
        older.add(key);
      }
    }
    return older;
  }

  /**
   * Gives each of the vectors that were linked to a deleted one another of them in its place, the one
   * nearest to the deleted vector that has room for a link back. What the deleted vector connected,
   * such as two clusters, stays connected that way; the nearest to each other would only close ranks
   * within their cluster.
   *
   * @param standIns the vectors that were linked to the deleted one, nearest to it first
   */
  private void linkStandIns(final long[] standIns, final int level) {
    final int max = params.maxNeighbors(level);
    // The farthest first: they have the fewest other ways, and the room of the nearest is limited.
    for (int i = standIns.length - 1; i >= 0; i--) {
      final long key = standIns[i];
      if (store.getNeighborCount(key, level) < max) {
        final long standIn = standInFor(key, level, standIns);
        if (standIn != -1) {
          append(key, level, standIn);
          if (store.getNeighborCount(standIn, level) < max && !hasLink(standIn, level, key)) {
            append(standIn, level, key);
          }
        }
      }
    }
  }

  private long standInFor(final long key, final int level, final long[] standIns) {
    final int max = params.maxNeighbors(level);
    long full = -1;
    for (final long standIn : standIns) {
      if (standIn != key && !hasLink(key, level, standIn)) {
        if (store.getNeighborCount(standIn, level) < max || hasLink(standIn, level, key)) {
          return standIn;
        }
        if (full == -1) {
          full = standIn;
        }
      }
    }
    return full;
  }

  private long[] liveNeighbors(final long key, final int level) {
    final long[] links = store.getNeighbors(key, level);
    final int count = store.getNeighborCount(key, level);
    final long[] live = new long[count];
    int liveCount = 0;
    for (int i = 0; i < count; i++) {
      if (!store.isDeleted(links[i])) {
        live[liveCount++] = links[i];
      }
    }
    return Arrays.copyOf(live, liveCount);
  }

  /**
   * Links a new vector with the first count candidates, all of them older, and makes sure that one of
   * them links back.
   */
  private void link(final long nodeKey, final float[] vector, final int level, final int count) {
    final long[] links = Arrays.copyOf(candidateKeys, count);
    store.setNeighbors(nodeKey, level, links, count);
    boolean attached = false;
    for (final long neighborKey : links) {
      attached |= addLink(neighborKey, nodeKey, vector, level, false);
    }
    if (!attached) {
      attach(nodeKey, level, new LongArrayList(links));
    }
  }

  /**
   * Gives a vector a mutual link with an older one.
   *
   * <p>
   * If every older one is full of links that a younger vector needs, the youngest of them passes one
   * of those on: it takes the vector in place of a still younger one, which then looks for a place
   * itself. The youngest vector of a layer always finds one, because no list is shorter than two and
   * its older ones need fewer links than their lists hold.
   *
   * @param orphan the vector without a mutual link to an older one
   * @param hosts older ones to try first, in this order
   */
  private void attach(final long orphan, final int level, final LongArrayList hosts) {
    long key = orphan;
    while (!attachToAny(key, level, hosts)) {
      long host = -1;
      for (int i = 0; i < hosts.size(); i++) {
        host = Math.max(host, hosts.getLong(i));
      }
      final int count = store.getNeighborCount(host, level);
      final long[] links = Arrays.copyOf(store.getNeighbors(host, level), count);
      int passedOn = 0;
      while (links[passedOn] <= key) {
        passedOn++;
      }
      final long next = links[passedOn];
      links[passedOn] = key;
      store.setNeighbors(host, level, links, count);
      linkBack(key, host, level);

      key = next;
      hosts.clear();
      hosts.add(host);
    }
  }

  /**
   * Walks through the older ones, starting with the given hosts, to the first that takes the vector.
   * Adds those it came by to the hosts.
   */
  private boolean attachToAny(final long key, final int level, final LongArrayList hosts) {
    final float[] vector = store.getVector(key);
    final LongOpenHashSet seen = new LongOpenHashSet(hosts);
    for (int i = 0; i < hosts.size(); i++) {
      final long host = hosts.getLong(i);
      if (addLink(host, key, vector, level, true)) {
        linkBack(key, host, level);
        return true;
      }
      final long[] links = store.getNeighbors(host, level);
      final int count = store.getNeighborCount(host, level);
      for (int j = 0; j < count; j++) {
        if (links[j] < key && !store.isDeleted(links[j]) && seen.add(links[j])) {
          hosts.add(links[j]);
        }
      }
    }
    return false;
  }

  /** Lets a vector that has no mutual link to an older one list the host that has just taken it. */
  private void linkBack(final long key, final long host, final int level) {
    addLink(key, host, store.getVector(host), level, true);
  }

  /**
   * Adds a link. A full list gives up the least useful one: a deleted vector, else what the choice of
   * diverse neighbors ranks last and nobody needs to be reached.
   *
   * @param force whether the new link has to stay if any other one can go
   * @return false if the list is full and the new link was the one to give up
   */
  private boolean addLink(final long owner, final long key, final float[] keyVector, final int level,
      final boolean force) {
    if (hasLink(owner, level, key)) {
      return true;
    }
    final int max = params.maxNeighbors(level);
    final int count = store.getNeighborCount(owner, level);
    if (count < max) {
      append(owner, level, key);
      return true;
    }

    final float[] ownerVector = store.getVector(owner);
    int live = loadLiveCandidates(store.getNeighbors(owner, level), count, ownerVector);
    if (live == max) {
      insertCandidate(live, key, keyVector, distanceFunction.distance(ownerVector, keyVector));
      preferDiverse(live + 1, max);
      int last = live;
      while (last >= 0 && (candidateKeys[last] == key
          ? force
          : !isDroppable(owner, candidateKeys[last], level))) {
        last--;
      }
      if (last < 0 || candidateKeys[last] == key) {
        return false;
      }
      System.arraycopy(candidateKeys, last + 1, candidateKeys, last, live - last);
    } else {
      candidateKeys[live++] = key;
    }
    store.setNeighbors(owner, level, Arrays.copyOf(candidateKeys, live), live);
    return true;
  }

  /** Whether both ends of a link stay within reach without it. */
  private boolean isDroppable(final long owner, final long key, final int level) {
    return !hasLink(key, level, owner) || hasOlderLink(Math.max(owner, key), level, Math.min(owner, key));
  }

  /** Whether a vector has a mutual link with an older one other than the given one. */
  private boolean hasOlderLink(final long key, final int level, final long except) {
    final long[] links = store.getNeighbors(key, level);
    final int count = store.getNeighborCount(key, level);
    for (int i = 0; i < count; i++) {
      final long older = links[i];
      if (older < key && older != except && hasLink(older, level, key)) {
        return true;
      }
    }
    return false;
  }

  private boolean hasLink(final long owner, final int level, final long key) {
    final long[] links = store.getNeighbors(owner, level);
    final int count = store.getNeighborCount(owner, level);
    for (int i = 0; i < count; i++) {
      if (links[i] == key) {
        return true;
      }
    }
    return false;
  }

  private void append(final long owner, final int level, final long key) {
    final int count = store.getNeighborCount(owner, level);
    final long[] links = count == 0
        ? new long[1]
        : Arrays.copyOf(store.getNeighbors(owner, level), count + 1);
    links[count] = key;
    store.setNeighbors(owner, level, links, count + 1);
  }

  private void removeLink(final long owner, final int level, final long key) {
    final long[] links = store.getNeighbors(owner, level);
    final int count = store.getNeighborCount(owner, level);
    final long[] left = new long[count];
    int leftCount = 0;
    for (int i = 0; i < count; i++) {
      if (links[i] != key) {
        left[leftCount++] = links[i];
      }
    }
    if (leftCount < count) {
      store.setNeighbors(owner, level, Arrays.copyOf(left, leftCount), leftCount);
    }
  }

  /** Makes those of the keys that are not deleted the candidates, nearest to the vector first. */
  private int loadLiveCandidates(final long[] keys, final int count, final float[] vector) {
    ensureCapacity(count + 1);
    int live = 0;
    for (int i = 0; i < count; i++) {
      final long key = keys[i];
      if (!store.isDeleted(key)) {
        final float[] keyVector = store.getVector(key);
        insertCandidate(live++, key, keyVector, distanceFunction.distance(vector, keyVector));
      }
    }
    return live;
  }

  private void insertCandidate(final int count, final long key, final float[] vector, final float distance) {
    int i = count;
    for (; i > 0 && candidateDistances[i - 1] > distance; i--) {
      candidateKeys[i] = candidateKeys[i - 1];
      candidateDistances[i] = candidateDistances[i - 1];
      candidateVectors[i] = candidateVectors[i - 1];
    }
    setCandidate(i, key, vector, distance);
  }

  /** Makes the results of {@link #searchLayer} the candidates, nearest first. */
  private int drainResults() {
    final int count = resultHeap.size();
    ensureCapacity(count);
    for (int i = count - 1; i >= 0; i--) {
      final float distance = resultHeap.peekDistance();
      final long key = resultHeap.poll();
      setCandidate(i, key, store.getVector(key), distance);
    }
    return count;
  }

  private void ensureCapacity(final int count) {
    if (candidateKeys.length < count) {
      // Never more than the results of an insert or a full list and one more, so this happens once.
      final int capacity = Math.max(count, Math.max(params.efConstruction(), params.mMax0() + 1));
      candidateKeys = new long[capacity];
      candidateDistances = new float[capacity];
      candidateVectors = new float[capacity][];
    }
  }

  /**
   * Moves up to max of the candidates to the front, in their order, that are nearer to the owner than
   * to each of those before them, as in algorithm 4 of the paper. The others follow, nearest first.
   */
  private void preferDiverse(final int count, final int max) {
    int selected = 0;
    for (int i = 0; i < count && selected < max; i++) {
      final long key = candidateKeys[i];
      final float distance = candidateDistances[i];
      final float[] vector = candidateVectors[i];
      boolean diverse = true;
      for (int j = 0; j < selected && diverse; j++) {
        diverse = distanceFunction.distance(vector, candidateVectors[j]) > distance;
      }
      if (diverse) {
        System.arraycopy(candidateKeys, selected, candidateKeys, selected + 1, i - selected);
        System.arraycopy(candidateDistances, selected, candidateDistances, selected + 1, i - selected);
        System.arraycopy(candidateVectors, selected, candidateVectors, selected + 1, i - selected);
        setCandidate(selected++, key, vector, distance);
      }
    }
  }

  private void setCandidate(final int index, final long key, final float[] vector, final float distance) {
    candidateKeys[index] = key;
    candidateVectors[index] = vector;
    candidateDistances[index] = distance;
  }
}
