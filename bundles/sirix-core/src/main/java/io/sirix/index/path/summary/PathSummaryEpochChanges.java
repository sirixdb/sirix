package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * What one epoch of a write transaction took out of its path summary: the path nodes it removed and
 * the name every renamed path node had before its first rename. A path node's parent never changes
 * and its key is never given to another path node, so these two, read together with the summary as
 * the epoch left it, tell which path a path node had when the epoch began. That answers the paths
 * of the revision the epoch began on without reading that revision's summary
 * ({@link PathSummaryReader#pathAtEpochStart}).
 *
 * <p>
 * It holds references to objects that exist anyway and describes one epoch: the epoch's
 * {@link PathSummaryWriter} fills it, and after a commit hands it on emptied, so that an epoch
 * which follows one that removed path nodes records its own without allocating. Nothing is
 * allocated before an epoch removes or renames a path node. An epoch whose path records were
 * written without its writer has nothing to tell and says so ({@link #isComplete()}).
 */
public final class PathSummaryEpochChanges {

  /** The path nodes this epoch removed, by key, as they were when they were removed. */
  private @Nullable Long2ObjectOpenHashMap<PathNode> removed;

  /** The name each path node renamed in this epoch had before its first rename, by key. */
  private @Nullable Long2ObjectOpenHashMap<QNm> formerNames;

  /**
   * The paths already put together from the two maps above, by key, so that the deletions of one
   * update diff that share a path node build its former path once. The paths are asked for when the
   * epoch has made its last change, at its commit, so none of them is overtaken by a later removal or
   * rename.
   */
  private @Nullable Long2ObjectOpenHashMap<Path<QNm>> formerPaths;

  private boolean complete = true;

  /**
   * How many entries' worth of storage a map keeps from one epoch to the next; an epoch that removed
   * more does not leave its table behind for the rest of the transaction.
   */
  private static final int RETAINED_ENTRIES = 4096;

  PathSummaryEpochChanges() {}

  /**
   * Empties this for the epoch that follows the one it described, keeping the maps' storage.
   *
   * @return this, describing an epoch that has removed and renamed nothing yet
   */
  PathSummaryEpochChanges emptied() {
    emptied(removed);
    emptied(formerNames);
    emptied(formerPaths);
    complete = true;
    return this;
  }

  private static void emptied(final @Nullable Long2ObjectOpenHashMap<?> map) {
    if (map != null && !map.isEmpty()) {
      map.clear();
      map.trim(RETAINED_ENTRIES);
    }
  }

  /**
   * Records a path node this epoch removes from the summary.
   *
   * @param pathNode the removed path node, with the name it has at its removal resolved
   */
  void removed(final PathNode pathNode) {
    Long2ObjectOpenHashMap<PathNode> nodes = removed;
    if (nodes == null) {
      nodes = new Long2ObjectOpenHashMap<>();
      removed = nodes;
    }
    nodes.put(requireNonNull(pathNode).getNodeKey(), pathNode);
  }

  /**
   * Records the name a path node had before this epoch renamed it. Only the first rename of a path
   * node counts: the name wanted is the one from the epoch's beginning.
   *
   * @param pathNodeKey the renamed path node
   * @param formerName the name it had until now
   */
  void renamed(final long pathNodeKey, final QNm formerName) {
    Long2ObjectOpenHashMap<QNm> names = formerNames;
    if (names == null) {
      names = new Long2ObjectOpenHashMap<>();
      formerNames = names;
    }
    names.putIfAbsent(pathNodeKey, requireNonNull(formerName));
  }

  /** Declares that this epoch's path records were also written without its writer. */
  void markIncomplete() {
    complete = false;
  }

  /**
   * Whether every path node this epoch removed or renamed is recorded here.
   *
   * @return {@code false} once path records were written without the epoch's writer
   */
  public boolean isComplete() {
    return complete;
  }

  boolean hasRenames() {
    final Long2ObjectOpenHashMap<QNm> names = formerNames;
    return names != null && !names.isEmpty();
  }

  @Nullable
  PathNode removedNode(final long pathNodeKey) {
    final Long2ObjectOpenHashMap<PathNode> nodes = removed;
    return nodes == null
        ? null
        : nodes.get(pathNodeKey);
  }

  @Nullable
  QNm formerName(final long pathNodeKey) {
    final Long2ObjectOpenHashMap<QNm> names = formerNames;
    return names == null
        ? null
        : names.get(pathNodeKey);
  }

  @Nullable
  Path<QNm> formerPath(final long pathNodeKey) {
    final Long2ObjectOpenHashMap<Path<QNm>> paths = formerPaths;
    return paths == null
        ? null
        : paths.get(pathNodeKey);
  }

  void rememberFormerPath(final long pathNodeKey, final Path<QNm> path) {
    Long2ObjectOpenHashMap<Path<QNm>> paths = formerPaths;
    if (paths == null) {
      paths = new Long2ObjectOpenHashMap<>();
      formerPaths = paths;
    }
    paths.put(pathNodeKey, path);
  }
}
