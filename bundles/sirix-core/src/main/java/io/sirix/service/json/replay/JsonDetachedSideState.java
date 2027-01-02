package io.sirix.service.json.replay;

import io.brackit.query.atomic.QNm;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathStats;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.JsonDocumentRootNode;
import it.unimi.dsi.fastutil.ints.Int2ObjectRBTreeMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The side state of a revision that comes from outside the store (FMT-703). The classes of the path
 * summary are read when it is created, the history entries when they are installed.
 */
public final class JsonDetachedSideState implements JsonReplaySideState {

  private final JsonRevisionStream revision;

  /** The changed classes by key; {@code null} for a removed one. */
  private final Long2ObjectOpenHashMap<@Nullable JsonReplayPathRecord> paths = new Long2ObjectOpenHashMap<>();

  private final boolean withPathSummary;

  /**
   * Reads the path changes of the revision.
   *
   * @param revision the revision, before its first change was read
   * @param target the importing writer, before its first change
   */
  public JsonDetachedSideState(final JsonRevisionStream revision, final StorageEngineWriter target) {
    this.revision = requireNonNull(revision);
    withPathSummary = target.getResourceSession().getResourceConfig().withPathSummary;
    while (revision.nextPath()) {
      paths.put(revision.key(), revision.path());
    }
    if (!withPathSummary && !paths.isEmpty()) {
      throw new IllegalStateException("The resource keeps no path summary, but the revision changes one");
    }
  }

  @Override
  public JsonReplayPaths.Changes importPaths(final StorageEngineWriter target) {
    final var changed = new Long2ObjectOpenHashMap<@Nullable StructNode>(paths.size());
    final var replaced = new ArrayList<StructNode>(paths.size());
    if (withPathSummary) {
      for (final var entry : paths.long2ObjectEntrySet()) {
        final long key = entry.getLongKey();
        final JsonReplayPathRecord path = entry.getValue();
        final PathNode old = existingPath(target, key);
        final StructNode before = pathRecord(target, key);
        if (before != null) {
          replaced.add(before);
        }
        if (path == null) {
          if (old == null) {
            throw new IllegalStateException("Removed path " + key + " does not exist");
          }
          target.removeRecord(key, IndexType.PATH_SUMMARY, 0);
          changed.put(key, null);
          continue;
        }
        if (key > revision.maxPathKey()) {
          throw new IllegalStateException("Path " + key + " exceeds the highest allocated path key");
        }
        final StructNode imported = key == 0
            ? new JsonDocumentRootNode(0, path.firstChild(), path.lastChild(), path.childCount(),
                path.descendantCount(), target.getResourceSession().getResourceConfig().nodeHashFunction)
            : pathNode(path, old);
        target.persistRecord(imported, IndexType.PATH_SUMMARY, 0);
        changed.put(key, imported);
      }
      target.getPathSummaryPage(target.getActualRevisionRootPage()).setMaxNodeKey(0, revision.maxPathKey());
      requireTree(target, changed, replaced);
    }
    // A changed class can have another name or place, or only other counts. Each one is taken for the
    // former: the indexes look their paths up once more for the revision, and no class is read twice.
    final LongSet classes = new LongOpenHashSet(paths.keySet());
    classes.remove(0);
    return new JsonReplayPaths.Changes(changed, classes);
  }

  /**
   * The classes have to form one tree, because everything that reads them follows their links to the
   * end. A class that fell out of the tree was linked by a record that changed or was removed.
   */
  private static void requireTree(final StorageEngineWriter target, final Long2ObjectMap<@Nullable StructNode> changed,
      final List<StructNode> replaced) {
    if (changed.isEmpty()) {
      return;
    }
    final var visited = new LongOpenHashSet();
    final var open = new LongArrayList();
    long key = 0;
    long parent = -1;
    long left = -1;
    while (true) {
      final StructNode node = pathRecord(target, key);
      if (node == null || node.getParentKey() != parent || node.getLeftSiblingKey() != left || !visited.add(key)) {
        throw new IllegalStateException("Path " + key + " is no child of path " + parent + " behind path " + left);
      }
      long next = node.getFirstChildKey();
      if (next != -1) {
        open.add(key);
        parent = key;
        left = -1;
        key = next;
        continue;
      }
      next = node.getRightSiblingKey();
      left = key;
      while (next == -1 && !open.isEmpty()) {
        left = open.removeLong(open.size() - 1);
        next = requireNonNull(pathRecord(target, left)).getRightSiblingKey();
      }
      if (next == -1) {
        break;
      }
      parent = open.isEmpty()
          ? -1
          : open.getLong(open.size() - 1);
      key = next;
    }
    for (final var entry : changed.long2ObjectEntrySet()) {
      if ((entry.getValue() != null) != visited.contains(entry.getLongKey())) {
        throw new IllegalStateException("Path " + entry.getLongKey() + " is not part of the tree");
      }
    }
    for (final StructNode before : replaced) {
      requirePart(before.getFirstChildKey(), changed, visited);
      requirePart(before.getRightSiblingKey(), changed, visited);
    }
  }

  private static void requirePart(final long key, final Long2ObjectMap<@Nullable StructNode> changed,
      final LongSet visited) {
    if (key != -1 && !changed.containsKey(key) && !visited.contains(key)) {
      throw new IllegalStateException("Path " + key + " is not part of the tree any more");
    }
  }

  private static @Nullable StructNode pathRecord(final StorageEngineWriter target, final long key) {
    final DataRecord record = target.getRecord(key, IndexType.PATH_SUMMARY, 0);
    return record instanceof final StructNode node
        ? node
        : null;
  }

  private static @Nullable PathNode existingPath(final StorageEngineWriter target, final long key) {
    final DataRecord record = target.getRecord(key, IndexType.PATH_SUMMARY, 0);
    return record instanceof final PathNode path
        ? path
        : null;
  }

  private static PathNode pathNode(final JsonReplayPathRecord path, final @Nullable PathNode old) {
    final var node = new PathNode(new QNm(requireNonNull(path.name())), path.kind(), path.references(), path.level(),
        path.key(), path.parent(), path.previousRevision(), path.lastModifiedRevision(), (SirixDeweyID) null,
        path.firstChild(), path.lastChild(), path.right(), path.left(), path.childCount(), path.descendantCount(), -1,
        -1, path.nameKey(), 0L);
    if (path.nameRepeated()) {
      node.setNameRepeated();
    }
    if (old != null && old.getStats() != null) {
      // The statistics describe the values below the class, which its own record does not change. The
      // record of the revision before keeps its own copy.
      try (var buffer = Bytes.elasticHeapByteBuffer()) {
        old.getStats().writeTo(buffer);
        node.setStats(PathStats.readFrom(new ByteArrayBytesIn(buffer.toByteArray())));
      }
    }
    return node;
  }

  @Override
  public void importHistory(final StorageEngineWriter target) {
    while (revision.nextHistory()) {
      importHistoryEntry(target, revision);
    }
  }

  /**
   * Install the history entry the revision moved to.
   *
   * @param target the importing writer
   * @param revision the revision the entry belongs to
   */
  public static void importHistoryEntry(final StorageEngineWriter target, final JsonRevisionStream revision) {
    final long key = revision.key();
    if (!target.getResourceSession().getResourceConfig().storeNodeHistory()) {
      throw new IllegalStateException("The resource keeps no node history, but the revision changes one");
    }
    final int kept = revision.keptRevisions();
    final var stored = (RevisionReferencesNode) target.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
    final int[] before = stored == null
        ? new int[0]
        : stored.getRevisions();
    if (kept < 0) {
      if (stored == null) {
        throw new IllegalStateException("Removed history of node " + key + " does not exist");
      }
      target.removeRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
      return;
    }
    if (kept > before.length) {
      throw new IllegalStateException("The history of node " + key + " has fewer than " + kept + " revisions");
    }
    final int[] added = revision.addedRevisions();
    final int[] revisions = new int[kept + added.length];
    System.arraycopy(before, 0, revisions, 0, kept);
    System.arraycopy(added, 0, revisions, kept, added.length);
    // VER-207: a revision is listed once, however often its commit wrote the node.
    for (int index = Math.max(1, kept); index < revisions.length; index++) {
      if (revisions[index] <= revisions[index - 1]) {
        throw new IllegalStateException("The history of node " + key + " does not ascend");
      }
    }
    target.persistRecord(new RevisionReferencesNode(key, revisions), IndexType.RECORD_TO_REVISIONS, 0);
    final var root = target.getActualRevisionRootPage();
    root.setMaxNodeKeyInRecordToRevisionsIndex(Math.max(key, root.getMaxNodeKeyInRecordToRevisionsIndex()));
  }

  @Override
  public Int2ObjectSortedMap<String> keptNames(final Int2ObjectSortedMap<String> before) {
    return keptNames(revision, before);
  }

  /** Read the changes of the kept names, the last ones of a revision, and apply them. */
  public static Int2ObjectSortedMap<String> keptNames(final JsonRevisionStream revision,
      final Int2ObjectSortedMap<String> before) {
    final var kept = new Int2ObjectRBTreeMap<>(before);
    while (revision.nextKeptName()) {
      final int key = Math.toIntExact(revision.key());
      final String name = revision.keptName();
      if (name != null) {
        kept.put(key, name);
      } else if (kept.remove(key) == null) {
        throw new IllegalStateException("The name key " + key + " was not kept");
      }
    }
    return kept;
  }

  @Override
  public boolean derivesStatistics() {
    return true;
  }
}
