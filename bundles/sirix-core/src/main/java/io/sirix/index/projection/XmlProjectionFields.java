/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.Path.Axis;
import io.brackit.query.util.path.Path.Step;
import io.sirix.index.IndexDef;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Which path classes hold which field of an XML record (TXN-916, item 2).
 *
 * <p>
 * A record path such as {@code //r} can select an element inside another record. The field
 * {@code //r/n} is then a field of the inner record alone, although its path class lies below both.
 * So the classes are kept per record class: a class belongs to the field of a record when the rest
 * of the field path, after the record path, leads from that record to it.
 */
public final class XmlProjectionFields {

  /** The field classes of one record class, as two parallel arrays. */
  record Classes(long[] keys, int[] columns) {
    private static final Classes NONE = new Classes(new long[0], new int[0]);
  }

  private final Path<QNm> recordPath;
  private final List<Path<QNm>> fieldPaths;
  private final List<List<Step<QNm>>> remainders;
  private Long2ObjectOpenHashMap<Classes> classesByRecord = new Long2ObjectOpenHashMap<>();

  XmlProjectionFields(final Path<QNm> recordPath, final List<Path<QNm>> fieldPaths) {
    this.recordPath = recordPath;
    this.fieldPaths = fieldPaths;
    final List<Step<QNm>> root = steps(recordPath);
    remainders = new ArrayList<>(fieldPaths.size());
    for (final Path<QNm> fieldPath : fieldPaths) {
      final List<Step<QNm>> steps = steps(fieldPath);
      if (!beginsWith(steps, root)) {
        throw new IllegalArgumentException(
            "Projection field path '" + fieldPath + "' does not begin with the record path '" + recordPath + "'");
      }
      remainders.add(steps.subList(root.size(), steps.size()));
    }
  }

  /** Whether two paths have the same axes, namespace URIs and local names. Prefixes do not count. */
  public static boolean samePath(final Path<QNm> first, final Path<QNm> second) {
    final List<Step<QNm>> steps = first.steps();
    final List<Step<QNm>> others = second.steps();
    return steps.size() == others.size() && sameSteps(steps, others, steps.size());
  }

  /**
   * The name of a column for a path from the record to its field. Equal names mean equal axes,
   * namespace URIs and local names: a URI is written with its length, so that no two paths share a
   * name.
   */
  public static String column(final Path<QNm> belowRecord) {
    return column(belowRecord.steps(), 0);
  }

  /** The name of the column that holds a field of the definition. */
  static String column(final IndexDef definition, final int field) {
    return column(steps(definition.getProjectionFields().get(field)), steps(definition.getProjectionRootPath()).size());
  }

  private static String column(final List<Step<QNm>> steps, final int from) {
    final StringBuilder name = new StringBuilder();
    for (int index = from; index < steps.size(); index++) {
      final Axis axis = steps.get(index).getAxis();
      if (index > from) {
        name.append('/');
      }
      if (axis == Axis.DESC || axis == Axis.DESC_ATTRIBUTE) {
        name.append('/');
      }
      if (axis == Axis.CHILD_ATTRIBUTE || axis == Axis.DESC_ATTRIBUTE) {
        name.append('@');
      }
      final QNm step = steps.get(index).getValue();
      if (step == null) {
        name.append('*');
        continue;
      }
      final String uri = step.getNamespaceURI();
      if (uri != null && !uri.isEmpty()) {
        name.append('{').append(uri.length()).append(':').append(uri).append('}');
      }
      name.append(step.getLocalName());
    }
    return name.toString();
  }

  private static boolean beginsWith(final List<Step<QNm>> steps, final List<Step<QNm>> root) {
    if (steps.size() <= root.size()) {
      return false;
    }
    return sameSteps(steps, root, root.size());
  }

  private static boolean sameSteps(final List<Step<QNm>> first, final List<Step<QNm>> second, final int count) {
    for (int index = 0; index < count; index++) {
      if (first.get(index).getAxis() != second.get(index).getAxis()
          || !Objects.equals(first.get(index).getValue(), second.get(index).getValue())) {
        return false;
      }
    }
    return true;
  }

  private static List<Step<QNm>> steps(final Path<QNm> path) {
    return path.steps().stream().filter(step -> step.getAxis() != Axis.SELF).toList();
  }

  /** Read the path classes again after the path summary has changed. */
  void resolve(final PathSummaryReader paths) {
    final LongSet records = paths.getPCRsForPath(recordPath);
    final Long2ObjectOpenHashMap<LongArrayList> keys = new Long2ObjectOpenHashMap<>(records.size());
    final Long2ObjectOpenHashMap<IntArrayList> columns = new Long2ObjectOpenHashMap<>(records.size());
    for (int column = 0; column < fieldPaths.size(); column++) {
      for (final LongIterator fields = paths.getPCRsForPath(fieldPaths.get(column)).iterator(); fields.hasNext();) {
        final long field = fields.nextLong();
        final List<PathNode> below = new ArrayList<>();
        PathNode node = paths.getPathNodeForPathNodeKey(field);
        while (node != null) {
          below.addFirst(node);
          final long parent = node.getParentKey();
          if (records.contains(parent) && leadsTo(remainders.get(column), 0, below, 0)) {
            keys.computeIfAbsent(parent, _ -> new LongArrayList()).add(field);
            columns.computeIfAbsent(parent, _ -> new IntArrayList()).add(column);
          }
          node = parent > 0
              ? paths.getPathNodeForPathNodeKey(parent)
              : null;
        }
      }
    }
    final Long2ObjectOpenHashMap<Classes> resolved = new Long2ObjectOpenHashMap<>(records.size());
    for (final LongIterator each = records.iterator(); each.hasNext();) {
      final long record = each.nextLong();
      final LongArrayList recordKeys = keys.get(record);
      resolved.put(record, recordKeys == null
          ? Classes.NONE
          : new Classes(recordKeys.toLongArray(), columns.get(record).toIntArray()));
    }
    classesByRecord = resolved;
  }

  /** Whether the steps from {@code step} on select the last of the path nodes from {@code at} on. */
  private static boolean leadsTo(final List<Step<QNm>> steps, final int step, final List<PathNode> nodes,
      final int at) {
    if (step == steps.size()) {
      return at == nodes.size();
    }
    final Step<QNm> current = steps.get(step);
    final Axis axis = current.getAxis();
    final boolean deep = axis == Axis.DESC || axis == Axis.DESC_ATTRIBUTE;
    final boolean attribute = axis == Axis.CHILD_ATTRIBUTE || axis == Axis.DESC_ATTRIBUTE;
    for (int index = at; index < nodes.size(); index++) {
      final PathNode node = nodes.get(index);
      if (attribute == (node.getPathKind() == NodeKind.ATTRIBUTE)
          && (current.getValue() == null || current.getValue().equals(node.getName()))
          && leadsTo(steps, step + 1, nodes, index + 1)) {
        return true;
      }
      if (!deep) {
        return false;
      }
    }
    return false;
  }

  boolean isRecord(final long pathNodeKey) {
    return classesByRecord.containsKey(pathNodeKey);
  }

  /** The field classes below a record class; empty when the record has none of the fields. */
  Classes of(final long recordPathNodeKey) {
    return classesByRecord.getOrDefault(recordPathNodeKey, Classes.NONE);
  }
}
