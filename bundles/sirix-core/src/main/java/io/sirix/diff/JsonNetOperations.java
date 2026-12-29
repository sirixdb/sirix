package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.Long2BooleanOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

import java.util.Objects;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * The net effect of the operations one commit recorded (JAPI-306).
 *
 * <p>
 * The recorded operations log what a transaction did. They name every node whose place, name or
 * value may have changed, but a node may be named inside another removed or inserted node, a move
 * may have been undone, and a replacement may have been moved away from the place of the node it
 * replaced. This class compares the named nodes in the two revisions and keeps the operations that
 * lead from the first to the second.
 *
 * <p>
 * A node's place is described by its nearest left sibling that no operation names. Those siblings
 * keep their order, so only named siblings are ever walked and the cost does not depend on the
 * length of a child list.
 */
final class JsonNetOperations {

  private static final long NO_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  private static final int ABSENT = -1;

  private final Side before;
  private final Side after;

  /** Writes the entry of an operation the log does not hold in the needed form. */
  private final Function<DiffTuple, JsonArray> writer;

  JsonNetOperations(final JsonNodeReadOnlyTrx oldRevision, final JsonNodeReadOnlyTrx newRevision,
      final Function<DiffTuple, JsonArray> writer) {
    before = new Side(requireNonNull(oldRevision));
    after = new Side(requireNonNull(newRevision));
    this.writer = requireNonNull(writer);
  }

  /** One of the two revisions with the nodes the operations take away from it or bring into it. */
  private static final class Side {
    private final JsonNodeReadOnlyTrx revision;

    /** The index of the operation that names a node. */
    private final Long2IntOpenHashMap changed = new Long2IntOpenHashMap();

    /** Named nodes that turned out to have kept their place. */
    private final LongOpenHashSet kept = new LongOpenHashSet();

    private final Long2LongOpenHashMap anchors = new Long2LongOpenHashMap();
    private final Long2IntOpenHashMap ranks = new Long2IntOpenHashMap();
    private final Long2BooleanOpenHashMap covered = new Long2BooleanOpenHashMap();
    private final LongArrayList path = new LongArrayList();

    private Side(final JsonNodeReadOnlyTrx revision) {
      this.revision = revision;
    }

    private void moveTo(final long key) {
      if (!revision.moveTo(key)) {
        throw new IllegalStateException(
            "Recorded operations name node " + key + ", which revision " + revision.getRevisionNumber() + " lacks");
      }
    }

    private boolean isChanged(final long key) {
      return changed.containsKey(key) && !kept.contains(key);
    }

    /**
     * Finds the nearest left sibling no operation names, or none, and how many named siblings lie in
     * between. Every named sibling is walked once.
     */
    private void locate(final long key) {
      if (anchors.containsKey(key)) {
        return;
      }
      path.clear();
      long current = key;
      long anchor = NO_KEY;
      int rank = 0;
      while (true) {
        path.add(current);
        moveTo(current);
        final long left = revision.getLeftSiblingKey();
        if (!changed.containsKey(left)) {
          anchor = left;
          break;
        }
        if (anchors.containsKey(left)) {
          anchor = anchors.get(left);
          rank = ranks.get(left) + 1;
          break;
        }
        current = left;
      }
      for (int index = path.size() - 1; index >= 0; index--) {
        anchors.put(path.getLong(index), anchor);
        ranks.put(path.getLong(index), rank++);
      }
    }

    /** Whether a proper ancestor of {@code key} is taken away or brought in with its subtree. */
    private boolean isInsideChanged(final long key) {
      if (changed.isEmpty()) {
        return false;
      }
      moveTo(key);
      path.clear();
      boolean result = false;
      for (long parent = revision.getParentKey(); parent != NO_KEY; parent = revision.getParentKey()) {
        if (isChanged(parent)) {
          result = true;
          break;
        }
        if (covered.containsKey(parent)) {
          result = covered.get(parent);
          break;
        }
        path.add(parent);
        moveTo(parent);
      }
      for (int index = 0; index < path.size(); index++) {
        covered.put(path.getLong(index), result);
      }
      return result;
    }
  }

  /**
   * Derives the net effect.
   *
   * @param recorded the validated operations of one commit; the array is not changed, its updates may
   *        lose a value that does not differ
   * @return {@code recorded} itself when every operation stands as recorded
   * @throws IllegalStateException if an operation names a node its revision does not hold
   */
  JsonArray of(final JsonArray recorded) {
    final int size = recorded.size();
    final long[] oldKeys = new long[size];
    final long[] newKeys = new long[size];
    final boolean[] split = new boolean[size];
    index(recorded, oldKeys, newKeys);
    keepUnmoved(recorded, oldKeys, newKeys, split);

    final JsonArray net = new JsonArray(size);
    boolean asRecorded = true;
    for (int index = 0; index < size; index++) {
      final JsonObject operation = recorded.get(index).getAsJsonObject();
      final long oldKey = oldKeys[index];
      final long newKey = newKeys[index];
      if (operation.has("update")) {
        if (before.isChanged(oldKey) || before.isInsideChanged(oldKey)
            || !changes(operation.getAsJsonObject("update"), oldKey)) {
          asRecorded = false;
        } else {
          net.add(operation);
        }
        continue;
      }
      if (oldKey != NO_KEY && before.kept.contains(oldKey)) {
        // The delete of a node that kept its place. It may still have a new name or value, unless a
        // node around it was taken away and brings it along.
        if (!before.isInsideChanged(oldKey)) {
          moveBothTo(oldKey);
          if (!hasSameValue() || !Objects.equals(before.revision.getName(), after.revision.getName())) {
            net.addAll(writer.apply(new DiffTuple(DiffType.UPDATED, oldKey, oldKey, null)));
          }
        }
        asRecorded = false;
        continue;
      }
      if (newKey != NO_KEY && after.kept.contains(newKey)) {
        asRecorded = false;
        continue;
      }
      final boolean deletes =
          oldKey != NO_KEY && before.changed.get(oldKey) == index && !before.isInsideChanged(oldKey);
      final boolean inserts = newKey != NO_KEY && after.changed.get(newKey) == index && !after.isInsideChanged(newKey);
      final boolean stands = !split[index] && deletes == (oldKey != NO_KEY) && inserts == (newKey != NO_KEY);
      if (stands) {
        net.add(operation);
        continue;
      }
      asRecorded = false;
      if (deletes) {
        net.addAll(writer.apply(new DiffTuple(DiffType.DELETED, 0, oldKey, null)));
      }
      if (inserts) {
        net.addAll(writer.apply(new DiffTuple(DiffType.INSERTED, newKey, 0, null)));
      }
    }
    return asRecorded
        ? recorded
        : net;
  }

  /**
   * Whether the net effect takes a node of both revisions away from its old place, itself or with a
   * node around it. Only valid after {@link #of}.
   */
  boolean moves(final long key) {
    return before.isChanged(key) || before.isInsideChanged(key);
  }

  /** Notes which node each operation names on either side; a replacement wins over a plain delete. */
  private void index(final JsonArray recorded, final long[] oldKeys, final long[] newKeys) {
    for (int index = 0; index < recorded.size(); index++) {
      final JsonObject operation = recorded.get(index).getAsJsonObject();
      oldKeys[index] = NO_KEY;
      newKeys[index] = NO_KEY;
      if (operation.has("replace")) {
        final JsonObject replace = operation.getAsJsonObject("replace");
        oldKeys[index] = replace.get("oldNodeKey").getAsLong();
        newKeys[index] = replace.get("newNodeKey").getAsLong();
        before.changed.put(oldKeys[index], index);
        after.changed.put(newKeys[index], index);
      } else if (operation.has("delete")) {
        oldKeys[index] = operation.getAsJsonObject("delete").get("nodeKey").getAsLong();
        before.changed.putIfAbsent(oldKeys[index], index);
      } else if (operation.has("insert")) {
        newKeys[index] = operation.getAsJsonObject("insert").get("nodeKey").getAsLong();
        after.changed.putIfAbsent(newKeys[index], index);
      } else {
        oldKeys[index] = operation.getAsJsonObject("update").get("nodeKey").getAsLong();
      }
    }
  }

  /**
   * Finds the moved nodes that stand where they stood and the replacements that do not stand in the
   * place of the node they replaced.
   */
  private void keepUnmoved(final JsonArray recorded, final long[] oldKeys, final long[] newKeys,
      final boolean[] split) {
    IntArrayList candidates = null;
    for (int index = 0; index < oldKeys.length; index++) {
      final boolean replaces = oldKeys[index] != NO_KEY && newKeys[index] != NO_KEY;
      final boolean moves =
          !replaces && newKeys[index] == NO_KEY && !recorded.get(index).getAsJsonObject().has("update")
              && before.changed.get(oldKeys[index]) == index && after.changed.containsKey(oldKeys[index]);
      if (!replaces && !moves) {
        continue;
      }
      final long oldKey = oldKeys[index];
      final long newKey = replaces
          ? newKeys[index]
          : oldKey;
      split[index] = replaces;
      before.moveTo(oldKey);
      after.moveTo(newKey);
      if (before.revision.getParentKey() != after.revision.getParentKey()) {
        continue;
      }
      before.locate(oldKey);
      after.locate(newKey);
      if (before.anchors.get(oldKey) == after.anchors.get(newKey)) {
        if (candidates == null) {
          candidates = new IntArrayList();
        }
        candidates.add(index);
      }
    }
    if (candidates != null) {
      keepLongestRuns(candidates.toIntArray(), oldKeys, newKeys, split);
    }
  }

  /** Nodes with one parent and one anchor form a group; of each, the longest ordered run stays. */
  private void keepLongestRuns(final int[] candidates, final long[] oldKeys, final long[] newKeys,
      final boolean[] split) {
    final int count = candidates.length;
    final long[] groups = new long[count];
    final int[] oldRanks = new int[count];
    final int[] newRanks = new int[count];
    final int[] order = new int[count];
    for (int position = 0; position < count; position++) {
      final long oldKey = oldKeys[candidates[position]];
      final long anchor = before.anchors.get(oldKey);
      if (anchor == NO_KEY) {
        before.moveTo(oldKey);
        // Not positive, so that the group of a first child is that of no anchor.
        groups[position] = -before.revision.getParentKey();
      } else {
        groups[position] = anchor;
      }
      oldRanks[position] = before.ranks.get(oldKey);
      newRanks[position] = after.ranks.get(newKeyOf(candidates[position], oldKeys, newKeys));
      order[position] = position;
    }
    IntArrays.quickSort(order, (left, right) -> groups[left] != groups[right]
        ? Long.compare(groups[left], groups[right])
        : Integer.compare(newRanks[left], newRanks[right]));

    final int[] previous = new int[count];
    final int[] tails = new int[count];
    int start = 0;
    while (start < count) {
      int length = 0;
      int end = start;
      for (; end < count && groups[order[end]] == groups[order[start]]; end++) {
        final int rank = oldRanks[order[end]];
        int low = 0;
        int high = length;
        while (low < high) {
          final int middle = (low + high) >>> 1;
          if (oldRanks[tails[middle]] < rank) {
            low = middle + 1;
          } else {
            high = middle;
          }
        }
        previous[order[end]] = low == 0
            ? ABSENT
            : tails[low - 1];
        tails[low] = order[end];
        if (low == length) {
          length++;
        }
      }
      for (int position = tails[length - 1]; position != ABSENT; position = previous[position]) {
        final int index = candidates[position];
        if (split[index]) {
          split[index] = false;
        } else {
          before.kept.add(oldKeys[index]);
          after.kept.add(oldKeys[index]);
        }
      }
      start = end;
    }
  }

  private static long newKeyOf(final int index, final long[] oldKeys, final long[] newKeys) {
    return newKeys[index] == NO_KEY
        ? oldKeys[index]
        : newKeys[index];
  }

  /**
   * Says whether an update changes a name or a value. An earlier build recorded a number that only
   * got another notation (JAPI-307); such a value is removed from the update. Both revisions are
   * positioned on the node, so an update naming a node a revision lacks is refused.
   */
  private boolean changes(final JsonObject update, final long key) {
    moveBothTo(key);
    if (update.has("type") && hasSameValue()) {
      update.remove("type");
      update.remove("value");
    }
    return update.has("name") || update.has("type");
  }

  private void moveBothTo(final long key) {
    before.moveTo(key);
    after.moveTo(key);
  }

  private boolean hasSameValue() {
    return JsonDiffSerializer.sameValue(before.revision, after.revision);
  }
}
