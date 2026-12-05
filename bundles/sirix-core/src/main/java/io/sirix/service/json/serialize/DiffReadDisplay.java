package io.sirix.service.json.serialize;

import java.util.Arrays;

import static io.sirix.service.json.serialize.DiffReadTree.AGGREGATED_CHILDREN;
import static io.sirix.service.json.serialize.DiffReadTree.DELETED;
import static io.sirix.service.json.serialize.DiffReadTree.DELETES;
import static io.sirix.service.json.serialize.DiffReadTree.INSERTED;
import static io.sirix.service.json.serialize.DiffReadTree.INSERTS;
import static io.sirix.service.json.serialize.DiffReadTree.INHERITED;
import static io.sirix.service.json.serialize.DiffReadTree.KEY;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACED_NEW;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACED_OLD;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACEMENTS;
import static io.sirix.service.json.serialize.DiffReadTree.UNCHANGED;
import static io.sirix.service.json.serialize.DiffReadTree.UPDATED;
import static io.sirix.service.json.serialize.DiffReadTree.UPDATES;

/** REST-306: choose the depth/group budget before emitting anything. */
final class DiffReadDisplay {
  static final int NODE = 0, RUN = 1, GROUP = 2;
  static final int SOURCE = 0, TYPE = 1, END = 2, COLLAPSED = 3, FIRST = 4, LAST = 5, LENGTH = 6, SIZE = 7,
      OLD_SIZE = 8, DESCS = 9, MODS = 10, COUNT_INSERTED = 11, COUNT_UPDATED = 12, COUNT_DELETED = 13,
      COUNT_REPLACED = 14, FIRST_OLD = 15, LAST_OLD = 16, STRIDE = 17;

  private final DiffReadTree tree;
  private final int runMin;
  private final DiffReadWork work;
  private long[] rows = new long[STRIDE * 32];
  private int used;
  private long[] ownPerDepth = new long[16];
  private long[] groupedPerDepth = new long[16];
  private int lastDepth;
  private int selectedDepth;
  private boolean rangeGroups;
  private int groupCount;
  private long units;
  boolean grouped;

  DiffReadDisplay(final DiffReadTree tree, final long maxLevel, final int budget, final int runMin,
      final DiffReadWork work) {
    this.tree = tree;
    this.runMin = runMin;
    this.work = work;
    final long cap = maxLevel - 1;
    count(0, 0, cap);
    selectDepth(budget);
    node(0, 0);
  }

  private void count(final int row, final int depth, final long cap) {
    if ((row & 1023) == 0) {
      work.check();
    }
    if (depth >= ownPerDepth.length) {
      final int capacity = Math.max(depth + 1, ownPerDepth.length << 1);
      ownPerDepth = Arrays.copyOf(ownPerDepth, capacity);
      groupedPerDepth = Arrays.copyOf(groupedPerDepth, capacity);
    }
    lastDepth = Math.max(lastDepth, depth);
    if (ownChange(row)) {
      ownPerDepth[depth]++;
    } else if (tree.changes(row) > 0) {
      groupedPerDepth[depth]++;
    }
    if (depth < cap) {
      for (int child = row + 1; child < tree.end(row); child = tree.end(child)) {
        count(child, depth + 1, cap);
      }
    }
  }

  private boolean ownChange(final int row) {
    return tree.change(row) != UNCHANGED && tree.get(row, INHERITED) == 0;
  }

  private void selectDepth(final int budget) {
    long own = 0;
    selectedDepth = 0;
    for (int depth = 0; depth <= lastDepth; depth++) {
      own += ownPerDepth[depth];
      if (own + groupedPerDepth[depth] <= budget) {
        selectedDepth = depth;
      }
    }
    if (selectedDepth == 0 && lastDepth > 0) {
      rangeGroups = true;
      for (int child = 1; child < tree.end(0); child = tree.end(child)) {
        if (unit(child)) {
          units++;
        }
      }
      groupCount = (int) Math.min((budget - (ownChange(0)
          ? 1
          : 0)) / 2L, units);
      selectedDepth = 1;
    }
  }

  /** One replacement's two adjacent sides occupy one unit. */
  private boolean unit(final int row) {
    return tree.change(row) != REPLACED_NEW && (ownChange(row) || tree.changes(row) > 0);
  }

  private int node(final int source, final int depth) {
    if ((source & 1023) == 0) {
      work.check();
    }
    final int row = add();
    set(row, SOURCE, source);
    final boolean wholeRun = source == 0 && tree.rootRunLength > 0;
    final boolean collapsed = !wholeRun && tree.get(source, AGGREGATED_CHILDREN) > 0
        && (depth >= selectedDepth || tree.end(source) == source + 1);
    set(row, COLLAPSED, collapsed
        ? 1
        : 0);
    if (collapsed && tree.changes(source) > 0) {
      grouped = true;
    }
    set(row, COUNT_INSERTED, tree.get(source, INSERTS));
    set(row, COUNT_UPDATED, tree.get(source, UPDATES));
    set(row, COUNT_DELETED, tree.get(source, DELETES));
    set(row, COUNT_REPLACED, tree.get(source, REPLACEMENTS));
    if (!collapsed) {
      if (wholeRun) {
        wholeRootRun();
      } else if (source == 0 && rangeGroups) {
        emitChunks(depth + 1);
      } else {
        emitChildren(source + 1, tree.end(source), depth + 1);
      }
    }
    if (tree.withCounts) {
      set(row, SIZE, tree.get(source, DiffReadTree.SIZE));
      set(row, OLD_SIZE, tree.get(source, DiffReadTree.OLD_SIZE));
      set(row, DESCS, tree.get(source, DiffReadTree.DESCS));
      set(row, MODS, tree.get(source, DiffReadTree.MODS));
    } else {
      lowerBounds(row);
    }
    set(row, END, used);
    return row;
  }

  private void wholeRootRun() {
    final int row = add();
    final long size = tree.withCounts
        ? tree.get(0, DiffReadTree.SIZE) - 1
        : tree.rootRunLength;
    set(row, TYPE, RUN);
    set(row, COLLAPSED, 1);
    set(row, FIRST, tree.rootRunFirst);
    set(row, LAST, tree.rootRunLast);
    set(row, LENGTH, tree.rootRunLength);
    set(row, SIZE, size);
    set(row, DESCS, size);
    set(row, END, used);
  }

  private void emitChunks(final int depth) {
    int scan = 1;
    int emit = 1;
    long seen = 0;
    final int end = tree.end(0);
    for (int i = 0; i < groupCount; i++) {
      if ((i & 1023) == 0) {
        work.check();
      }
      final long until = (i + 1L) * units / groupCount;
      int first = -1;
      int last = -1;
      long members = 0;
      while (scan < end && seen < until) {
        if (unit(scan)) {
          if (first < 0) {
            first = scan;
          }
          last = scan;
          seen++;
          members++;
          if (tree.change(scan) == REPLACED_OLD) {
            scan = tree.end(scan);
            last = scan;
          }
        }
        scan = tree.end(scan);
      }
      emitChildren(emit, first, depth);
      final int after = tree.end(last);
      if (members == 1) {
        emitChildren(first, after, depth);
      } else {
        synthetic(GROUP, first, after);
      }
      emit = after;
    }
    emitChildren(emit, end, depth);
  }

  private void emitChildren(int source, final int end, final int depth) {
    while (source < end) {
      if (!unchanged(source)) {
        node(source, depth);
        source = tree.end(source);
        continue;
      }
      final int first = source;
      long length = 0;
      do {
        length += Math.max(1, tree.get(source, DiffReadTree.RUN_LENGTH));
        source = tree.end(source);
      } while (source < end && unchanged(source));
      if (length > runMin) {
        synthetic(RUN, first, source);
      } else {
        for (int child = first; child < source; child = tree.end(child)) {
          node(child, depth);
        }
      }
    }
  }

  private boolean unchanged(final int row) {
    // Ancestors that have entries below them are eligible for runs only if
    // unchanged AND they have no entries below.
    return tree.change(row) == UNCHANGED && tree.changes(row) == 0;
  }

  private void synthetic(final int type, final int first, final int end) {
    final int row = add();
    set(row, TYPE, type);
    set(row, COLLAPSED, 1);
    set(row, FIRST, tree.get(first, KEY));
    set(row, FIRST_OLD, tree.get(first, DiffReadTree.GHOST));
    for (int child = first; child < end; child = tree.end(child)) {
      if ((child & 1023) == 0) {
        work.check();
      }
      final long compressedLength = tree.get(child, DiffReadTree.RUN_LENGTH);
      final long length = Math.max(1, compressedLength);
      set(row, LAST, compressedLength == 0
          ? tree.get(child, KEY)
          : tree.get(child, DiffReadTree.RUN_LAST));
      set(row, LAST_OLD, tree.get(child, DiffReadTree.GHOST));
      increment(row, LENGTH, length);
      final byte change = tree.change(child);
      final boolean ghost = DiffReadTree.ghost(change);
      increment(row, COUNT_INSERTED, tree.get(child, INSERTS) + (change == INSERTED
          ? 1
          : 0));
      increment(row, COUNT_UPDATED, tree.get(child, UPDATES) + (change == UPDATED
          ? 1
          : 0));
      increment(row, COUNT_DELETED, tree.get(child, DELETES) + (change == DELETED
          ? 1
          : 0));
      increment(row, COUNT_REPLACED, tree.get(child, REPLACEMENTS) + (change == REPLACED_NEW
          ? 1
          : 0));
      if (tree.withCounts) {
        final long size = tree.get(child, ghost
            ? DiffReadTree.OLD_SIZE
            : DiffReadTree.SIZE);
        increment(row, SIZE, size);
        increment(row, DESCS, 1 + tree.get(child, DiffReadTree.DESCS));
        increment(row, MODS, tree.get(child, DiffReadTree.MODS) + (change == UNCHANGED
            ? 0
            : 1));
      } else {
        increment(row, SIZE, length);
        increment(row, DESCS, length);
        if (change != UNCHANGED) {
          increment(row, MODS, 1);
        }
      }
    }
    if (type == GROUP) {
      grouped = true;
    }
    set(row, END, used);
  }

  private void lowerBounds(final int row) {
    final int source = (int) get(row, SOURCE);
    final byte change = tree.change(source);
    final boolean ghost = DiffReadTree.ghost(change);
    set(row, SIZE, ghost
        ? 0
        : 1);
    set(row, OLD_SIZE, ghost || change == UNCHANGED || change == UPDATED
        ? 1
        : 0);
    for (int child = row + 1; child < used; child = end(child)) {
      final int type = type(child);
      if (type == GROUP) {
        continue;
      }
      if (type == RUN) {
        final long length = get(child, LENGTH);
        increment(row, SIZE, length);
        increment(row, OLD_SIZE, length);
        increment(row, DESCS, length);
      } else {
        increment(row, SIZE, get(child, SIZE));
        increment(row, OLD_SIZE, get(child, OLD_SIZE));
        increment(row, DESCS, 1 + get(child, DESCS));
        final byte childChange = tree.change((int) get(child, SOURCE));
        increment(row, MODS, get(child, MODS) + (childChange == UNCHANGED
            ? 0
            : 1));
      }
    }
  }

  int end(final int row) {
    return (int) get(row, END);
  }

  int type(final int row) {
    return (int) get(row, TYPE);
  }

  long changes(final int row) {
    return get(row, COUNT_INSERTED) + get(row, COUNT_UPDATED) + get(row, COUNT_DELETED) + get(row, COUNT_REPLACED);
  }

  long get(final int row, final int col) {
    return rows[row * STRIDE + col];
  }

  private void set(final int row, final int col, final long value) {
    rows[row * STRIDE + col] = value;
  }

  private void increment(final int row, final int col, final long value) {
    rows[row * STRIDE + col] += value;
  }

  private int add() {
    final int row = used++;
    final int required = Math.multiplyExact(used, STRIDE);
    if (required > rows.length) {
      rows = Arrays.copyOf(rows, Math.max(required, rows.length + (rows.length >>> 1)));
    }
    return row;
  }
}
