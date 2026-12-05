package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.ArrayList;
import java.util.Arrays;

/**
 * Endpoint oracle for REST-302 to REST-307. One compact preorder table owns the changed paths and
 * their immediate child records. An unchanged comparison discards its temporary descendants. All
 * child matching storage is reused by depth; no tree-node objects or boxed keys are built.
 */
final class DiffReadTree {
  static final byte UNCHANGED = DiffReadChildren.RETAINED;
  static final byte INSERTED = DiffReadChildren.INSERTED;
  static final byte DELETED = DiffReadChildren.DELETED;
  static final byte REPLACED_OLD = DiffReadChildren.REPLACED_OLD;
  static final byte REPLACED_NEW = DiffReadChildren.REPLACED_NEW;
  static final byte UPDATED = 5;
  static final int KEY = 0, REPLACEMENT = 1, CHANGE = 2, END = 3, KIND = 4, CHILD_COUNT = 5, OLD_CHILD_COUNT = 6,
      SIZE = 7, OLD_SIZE = 8, DESCS = 9, MODS = 10, INSERTS = 11, UPDATES = 12, DELETES = 13, REPLACEMENTS = 14,
      AGGREGATED_CHILDREN = 15, INHERITED = 16, OLD_DESCENDANTS = 17, GHOST = 18, RETAINED = 19, RUN_LENGTH = 20,
      RUN_LAST = 21, STRIDE = 22;

  private static final NodeKind[] KINDS = NodeKind.values();

  private final JsonNodeReadOnlyTrx oldReader;
  private final JsonNodeReadOnlyTrx newReader;
  private final DiffReadWork work;
  private final DiffReadCandidates candidates;
  private final long maxLevel;
  private final int runMin;
  long rootRunLength;
  long rootRunFirst;
  long rootRunLast;
  private final ArrayList<DiffReadChildren> frames = new ArrayList<>();
  private final DiffReadValues values = new DiffReadValues();
  final boolean withCounts;
  private final boolean withChildCounts;
  private long[] rows = new long[STRIDE * 32];
  private int used;
  private boolean childRange;
  private long firstKey;
  private long lastKey;
  private boolean firstOld;
  private boolean lastOld;

  DiffReadTree(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader, final DiffReadWork work,
      final DiffReadCandidates candidates, final long maxLevel, final int runMin) {
    this.oldReader = oldReader;
    this.newReader = newReader;
    this.work = work;
    this.candidates = candidates;
    this.maxLevel = maxLevel;
    this.runMin = runMin;
    // At this format baseline a resource stores descendant counts exactly when
    // hashing is enabled. CONF-110 will decouple these settings.
    withCounts = newReader.getResourceSession().getResourceConfig().hashType != HashType.NONE;
    withChildCounts = newReader.getResourceSession().getResourceConfig().storeChildCount();
  }

  void build(final long nodeId, final boolean oldSide, final long firstChild, final boolean firstOld,
      final long lastChild, final boolean lastOld) {
    childRange = firstChild >= 0;
    firstKey = firstChild;
    lastKey = lastChild;
    this.firstOld = firstOld;
    this.lastOld = lastOld;
    final JsonNodeReadOnlyTrx side = oldSide
        ? oldReader
        : newReader;
    if (nodeId == 0) {
      final DiffReadChildren children = frame(0);
      if (candidates != null && !candidates.changesChildren(0)) {
        children.same(newReader, 0, work);
      } else {
        children.match(oldReader, newReader, 0, work, candidates == null
            ? DiffReadWork.Purpose.CLASSIFICATION
            : DiffReadWork.Purpose.SIBLING_ORDER);
      }
      if (children.size() == 0) {
        buildNode(0, UNCHANGED, -1, false, true, 0);
        return;
      }
      int index = children.size() - 1;
      // The document has at most one root value on each side. Prefer the new
      // value; if it is absent, the old root is the ghost.
      while (index > 0 && ghost(children.type(index))) {
        index--;
      }
      final long key = children.key(index);
      final byte type = children.type(index);
      final long pair = children.replacement(index);
      buildNode(key, type, pair, false, true, 0);
      return;
    }

    work.position(nodeId, side);
    if (!side.moveTo(nodeId)) {
      throw new MissingScopeException(nodeId);
    }
    final LongArrayList path = new LongArrayList();
    while (side.getNodeKey() != 0) {
      path.add(side.getNodeKey());
      work.position(side.getParentKey(), side);
      if (!side.moveToParent()) {
        throw new IllegalStateException("Missing ancestor in committed revision");
      }
    }

    long parent = 0;
    final DiffReadChildren children = frame(0);
    for (int i = path.size() - 1; i >= 0; i--) {
      final long key = path.getLong(i);
      if (candidates != null && !candidates.changesChildren(parent)) {
        // No operation changes this retained parent's membership or order.
        // A scoped read need not enumerate all its unrelated siblings.
        if (i == 0) {
          buildNode(key, UNCHANGED, -1, false, true, 0);
          return;
        }
        parent = key;
        continue;
      }
      children.match(oldReader, newReader, parent, work, DiffReadWork.Purpose.SIBLING_ORDER);
      int index = -1;
      for (int j = 0; j < children.size(); j++) {
        final byte type = children.type(j);
        if (children.key(j) == key && (type == UNCHANGED || ghost(type) == oldSide)) {
          index = j;
          break;
        }
      }
      if (index == -1) {
        throw new IllegalStateException("Scope absent from parent comparison");
      }
      final byte type = children.type(index);
      if (i == 0) {
        buildNode(key, type, children.replacement(index), false, true, 0);
        return;
      }
      if (type != UNCHANGED) {
        buildNode(nodeId, oldSide
            ? DELETED
            : INSERTED, -1, true, true, 0);
        return;
      }
      parent = key;
    }
    throw new IllegalStateException("Empty non-document scope path");
  }

  private int buildNode(final long key, byte type, final long replacement, final boolean inherited, final boolean root,
      final int depth) {
    final int row = add();
    set(row, KEY, key);
    set(row, REPLACEMENT, replacement);
    set(row, INHERITED, inherited
        ? 1
        : 0);
    final boolean retained = type == UNCHANGED;
    final boolean ghost = ghost(type);
    set(row, GHOST, ghost
        ? 1
        : 0);
    set(row, RETAINED, retained
        ? 1
        : 0);
    final JsonNodeReadOnlyTrx reader = ghost
        ? oldReader
        : newReader;
    position(reader, key);
    final NodeKind kind = reader.getKind();
    set(row, KIND, kind.ordinal());
    final long childCount = childCount(reader, kind);
    set(row, CHILD_COUNT, childCount);
    set(row, AGGREGATED_CHILDREN, childCount == 0
        ? 0
        : 1);
    if (withCounts) {
      final long size = container(kind)
          ? reader.getDescendantCount() + 1
          : 1;
      set(row, ghost
          ? OLD_SIZE
          : SIZE, size);
      set(row, DESCS, size - 1);
      if (!retained) {
        set(row, MODS, size - 1);
      }
    }
    long previousChildren = 0;
    if (retained) {
      position(oldReader, key);
      previousChildren = childCount(oldReader, kind);
      set(row, OLD_CHILD_COUNT, previousChildren);
      set(row, AGGREGATED_CHILDREN, childCount == 0 && previousChildren == 0
          ? 0
          : 1);
      if (withCounts) {
        set(row, OLD_SIZE, container(kind)
            ? oldReader.getDescendantCount() + 1
            : 1);
      }
      if ((candidates == null || candidates.touches(key)) && changed(kind)) {
        type = UPDATED;
      }
    }
    set(row, CHANGE, type);

    // The only possible child-change evidence in the computed source is the
    // endpoint comparison. ROLLING equality is intentionally not a shortcut.
    // Recorded sources can supply the complete affected ancestor set instead.
    final boolean mayHaveChanges = candidates == null || candidates.affectsDescendants(key);
    final boolean needRootChildren = root && (maxLevel > 1 || childRange);
    if (needRootChildren && !childRange && retained && !mayHaveChanges && childCount > runMin) {
      // The entire unchanged child list is one run. Stored counts and its
      // endpoint links give the record without enumerating the list.
      rootRunLength = childCount;
      rootRunFirst = newReader.getFirstChildKey();
      rootRunLast = newReader.getLastChildKey();
      // getLastChildKey currently moves to the last child and back.
      work.position(rootRunLast, newReader);
      work.position(key, newReader);
    } else if (retained && candidates != null && !candidates.changesChildren(key) && withChildCounts
        && !(root && childRange) && childCount > runMin && (needRootChildren || mayHaveChanges)) {
      buildStableChildren(row, key, childCount, depth);
      if (!root && changes(row) == 0) {
        used = row + 1;
      }
    } else if ((childCount != 0 || previousChildren != 0) && (needRootChildren || retained && mayHaveChanges)) {
      final DiffReadChildren children = frame(depth);
      if (retained) {
        if (candidates != null && !candidates.changesChildren(key)) {
          children.same(newReader, key, work);
        } else {
          children.match(oldReader, newReader, key, work, candidates == null
              ? DiffReadWork.Purpose.CLASSIFICATION
              : DiffReadWork.Purpose.SIBLING_ORDER);
        }
        if (!withChildCounts) {
          set(row, CHILD_COUNT, children.newCount());
          set(row, OLD_CHILD_COUNT, children.oldCount());
        }
      } else {
        children.inherited(reader, key, ghost
            ? DELETED
            : INSERTED, work);
        if (!withChildCounts) {
          set(row, CHILD_COUNT, children.newCount());
        }
      }
      int first = 0;
      int last = children.size() - 1;
      if (root && childRange) {
        first = -1;
        last = -1;
        for (int i = 0; i < children.size(); i++) {
          final boolean childOld = ghost(children.type(i));
          if (children.key(i) == firstKey && childOld == firstOld) {
            first = i;
          }
          if (children.key(i) == lastKey && childOld == lastOld) {
            last = i;
          }
        }
        if (first < 0 || last < first || children.type(first) == REPLACED_NEW || children.type(last) == REPLACED_OLD) {
          throw new IllegalArgumentException("Invalid startNodeKey/startNodeSide or lastChildKey/lastChildSide range");
        }
      }
      set(row, AGGREGATED_CHILDREN, last - first + 1);
      for (int i = first; i <= last; i++) {
        final int child =
            buildNode(children.key(i), children.type(i), children.replacement(i), !retained, false, depth + 1);
        accumulate(row, child, retained);
      }
      if (root && childRange) {
        set(row, CHANGE, UNCHANGED);
        if (withCounts) {
          long newSize = 1;
          long oldSize = 1;
          long descs = 0;
          long mods = 0;
          for (int child = row + 1; child < used; child = end(child)) {
            newSize += get(child, SIZE);
            oldSize += get(child, OLD_SIZE);
            descs += get(child, DESCS) + 1;
            mods += get(child, MODS) + (change(child) == UNCHANGED
                ? 0
                : 1);
          }
          set(row, SIZE, newSize);
          set(row, OLD_SIZE, oldSize);
          set(row, DESCS, descs);
          set(row, MODS, mods);
        }
      }
      if (!root && changes(row) == 0) {
        // A wholly unchanged subtree need not retain its child rows.
        used = row + 1;
      }
    } else if (root && childRange) {
      throw new IllegalArgumentException("Invalid startNodeKey/startNodeSide or lastChildKey/lastChildSide range");
    }
    if (retained && withCounts && !(root && childRange)) {
      set(row, DESCS, get(row, SIZE) - 1 + get(row, OLD_DESCENDANTS));
    }
    set(row, END, used);
    return row;
  }

  /**
   * Once all affected direct children of a retained parent with identical ordered membership have
   * been classified, the rest is one unchanged suffix. Its exact length is the remaining stored child
   * count; its exact weight is the parent descendant total minus the already classified prefix. No
   * uniform-subtree or node-key arithmetic assumption is involved.
   */
  private void buildStableChildren(final int row, final long parent, final long childCount, final int depth) {
    position(newReader, parent);
    long next = newReader.getFirstChildKey();
    long remaining = childCount;
    long remainingSize = withCounts
        ? get(row, SIZE) - 1
        : 0;
    int affecting = candidates.affectedChildren(parent);
    set(row, AGGREGATED_CHILDREN, childCount);
    while (remaining != 0) {
      work.check();
      if (affecting == 0 && remaining > runMin) {
        position(newReader, parent);
        final long last = newReader.getLastChildKey();
        work.position(last, newReader);
        work.position(parent, newReader);
        final int run = add();
        set(run, KEY, next);
        set(run, RUN_LAST, last);
        set(run, RUN_LENGTH, remaining);
        set(run, RETAINED, 1);
        if (withCounts) {
          set(run, SIZE, remainingSize);
          set(run, OLD_SIZE, remainingSize);
          set(run, DESCS, remainingSize - 1);
        }
        set(run, END, used);
        return;
      }
      position(newReader, next);
      final long right = newReader.getRightSiblingKey();
      final int child = buildNode(next, UNCHANGED, -1, false, false, depth + 1);
      accumulate(row, child, true);
      if (withCounts) {
        remainingSize -= get(child, SIZE);
      }
      if (candidates.touches(next)) {
        affecting--;
      }
      next = right;
      remaining--;
    }
  }

  // A negative count is a nonempty container whose immediate count was
  // omitted. Defer recovery until a record actually needs that metadata;
  // matching already recovers it for any child list compared.
  private long childCount(final JsonNodeReadOnlyTrx reader, final NodeKind kind) {
    if (!container(kind) || !reader.hasFirstChild()) {
      return 0;
    }
    return withChildCounts
        ? reader.getChildCount()
        : -1;
  }

  private void accumulate(final int row, final int child, final boolean retained) {
    for (int column = INSERTS; column <= REPLACEMENTS; column++) {
      add(row, column, get(child, column));
    }
    final byte type = change(child);
    if (get(child, INHERITED) == 0) {
      switch (type) {
        case INSERTED -> add(row, INSERTS, 1);
        case UPDATED -> add(row, UPDATES, 1);
        case DELETED -> add(row, DELETES, 1);
        case REPLACED_NEW -> add(row, REPLACEMENTS, 1);
        default -> {
        }
      }
    }
    if (withCounts && retained) {
      if (ghost(type)) {
        add(row, OLD_DESCENDANTS, get(child, OLD_SIZE));
        add(row, MODS, get(child, OLD_SIZE));
      } else if (type == INSERTED || type == REPLACED_NEW) {
        add(row, MODS, get(child, SIZE));
      } else {
        add(row, OLD_DESCENDANTS, get(child, OLD_DESCENDANTS));
        add(row, MODS, get(child, MODS) + (type == UPDATED
            ? 1
            : 0));
      }
    }
  }

  private boolean changed(final NodeKind kind) {
    return values.changed(kind, oldReader, newReader);
  }

  private void position(final JsonNodeReadOnlyTrx reader, final long key) {
    work.position(key, reader);
    if (!reader.moveTo(key)) {
      throw new IllegalStateException("Missing endpoint node " + key);
    }
  }

  private DiffReadChildren frame(final int depth) {
    while (frames.size() <= depth) {
      frames.add(new DiffReadChildren());
    }
    return frames.get(depth);
  }

  int end(final int row) {
    return (int) get(row, END);
  }

  long changes(final int row) {
    return get(row, INSERTS) + get(row, UPDATES) + get(row, DELETES) + get(row, REPLACEMENTS);
  }

  byte change(final int row) {
    return (byte) get(row, CHANGE);
  }

  NodeKind kind(final int row) {
    return KINDS[(int) get(row, KIND)];
  }

  static boolean ghost(final byte type) {
    return type == DELETED || type == REPLACED_OLD;
  }

  static boolean container(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT || kind.isFusedStructural();
  }

  private int add() {
    final int row = used++;
    final int required = Math.multiplyExact(used, STRIDE);
    if (required > rows.length) {
      rows = Arrays.copyOf(rows, Math.max(required, rows.length + (rows.length >>> 1)));
    }
    Arrays.fill(rows, row * STRIDE, row * STRIDE + STRIDE, 0);
    return row;
  }

  long get(final int row, final int column) {
    return rows[row * STRIDE + column];
  }

  private void set(final int row, final int column, final long value) {
    rows[row * STRIDE + column] = value;
  }

  private void add(final int row, final int column, final long value) {
    rows[row * STRIDE + column] += value;
  }

  static final class MissingScopeException extends IllegalArgumentException {
    MissingScopeException(final long key) {
      super("nodeId " + key + " not found in requested revision");
    }
  }
}
