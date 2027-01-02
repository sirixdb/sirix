/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.Path.Axis;
import io.brackit.query.util.path.Path.Step;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The rows and cells of TXN-916 computed from a document alone: a plain walk over its elements that
 * knows neither path classes nor the extraction code.
 */
public final class XmlProjectionOracle {

  private static final Pattern NUMBER = Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?");
  private static final Pattern SPACE_AT_THE_ENDS = Pattern.compile("^[ \\t\\r\\n]+|[ \\t\\r\\n]+$");
  private static final Pattern PLAIN_INTEGER = Pattern.compile("-?[1-9]\\d*|0");
  private static final Pattern PLAIN_DOUBLE = Pattern.compile("-?(0|[1-9]\\d*)(\\.\\d*[1-9])?");
  private static final double MAX_EXACT_LONG = 0x1p53;

  /**
   * What the rule says about one field of one record.
   *
   * @param present the record has at least one such node
   * @param text the text of the only node when it holds text alone, else {@code null}
   */
  record Cell(boolean present, @Nullable String text) {
  }

  record Row(long recordKey, List<Cell> cells) {
  }

  private XmlProjectionOracle() {}

  static List<Row> rows(final XmlNodeReadOnlyTrx trx, final IndexDef definition) {
    final List<Row> rows = new ArrayList<>();
    final List<Step<QNm>> root = steps(definition.getProjectionRootPath());
    final List<List<Step<QNm>>> fields = new ArrayList<>();
    for (final Path<QNm> field : definition.getProjectionFields()) {
      final List<Step<QNm>> all = steps(field);
      assertEquals(root, all.subList(0, root.size()), "a field lies below the record path");
      fields.add(all.subList(root.size(), all.size()));
    }
    trx.moveToDocumentRoot();
    collect(trx, root, fields, new ArrayList<>(), rows);
    return rows;
  }

  private static List<Step<QNm>> steps(final Path<QNm> path) {
    return path.steps().stream().filter(step -> step.getAxis() != Axis.SELF).toList();
  }

  private static void collect(final XmlNodeReadOnlyTrx trx, final List<Step<QNm>> root,
      final List<List<Step<QNm>>> fields, final List<QNm> names, final List<Row> rows) {
    final long parent = trx.getNodeKey();
    if (!trx.moveToFirstChild()) {
      return;
    }
    do {
      if (trx.getKind() == NodeKind.ELEMENT) {
        final long element = trx.getNodeKey();
        names.add(trx.getName());
        if (matches(root, root.size(), names, names.size())) {
          final List<Cell> cells = new ArrayList<>();
          for (final List<Step<QNm>> field : fields) {
            final List<String> found = new ArrayList<>();
            select(trx, element, field, 0, found);
            cells.add(new Cell(!found.isEmpty(), found.size() == 1
                ? found.get(0)
                : null));
            trx.moveTo(element);
          }
          rows.add(new Row(element, cells));
        }
        collect(trx, root, fields, names, rows);
        names.remove(names.size() - 1);
        trx.moveTo(element);
      }
    } while (trx.moveToRightSibling());
    trx.moveTo(parent);
  }

  /**
   * Whether the first {@code stepCount} steps select an element with the first {@code depth} names.
   */
  private static boolean matches(final List<Step<QNm>> steps, final int stepCount, final List<QNm> names,
      final int depth) {
    if (stepCount == 0) {
      return depth == 0;
    }
    if (depth == 0) {
      return false;
    }
    final Step<QNm> step = steps.get(stepCount - 1);
    if (step.getValue() != null && !step.getValue().equals(names.get(depth - 1))) {
      return false;
    }
    if (step.getAxis() == Axis.CHILD) {
      return matches(steps, stepCount - 1, names, depth - 1);
    }
    for (int above = depth - 1; above >= 0; above--) {
      if (matches(steps, stepCount - 1, names, above)) {
        return true;
      }
    }
    return false;
  }

  private static void select(final XmlNodeReadOnlyTrx trx, final long element, final List<Step<QNm>> steps,
      final int at, final List<String> found) {
    final Step<QNm> step = steps.get(at);
    final Axis axis = step.getAxis();
    final boolean deep = axis == Axis.DESC || axis == Axis.DESC_ATTRIBUTE;
    if (axis == Axis.CHILD_ATTRIBUTE || axis == Axis.DESC_ATTRIBUTE) {
      for (int index = 0; index < trx.getAttributeCount(); index++) {
        assertTrue(trx.moveToAttribute(index));
        if (step.getValue() == null || step.getValue().equals(trx.getName())) {
          found.add(trx.getValue());
        }
        trx.moveTo(element);
      }
    }
    if (trx.moveToFirstChild()) {
      do {
        if (trx.getKind() == NodeKind.ELEMENT) {
          final long child = trx.getNodeKey();
          if (axis == Axis.CHILD || axis == Axis.DESC) {
            if (step.getValue() == null || step.getValue().equals(trx.getName())) {
              if (at == steps.size() - 1) {
                found.add(textOnly(trx, child));
              } else {
                select(trx, child, steps, at + 1, found);
                trx.moveTo(child);
              }
            }
          }
          if (deep) {
            select(trx, child, steps, at, found);
            trx.moveTo(child);
          }
        }
      } while (trx.moveToRightSibling());
      trx.moveTo(element);
    }
  }

  /** The text of an element without element children; comments and instructions do not count. */
  private static @Nullable String textOnly(final XmlNodeReadOnlyTrx trx, final long element) {
    final StringBuilder text = new StringBuilder();
    boolean plain = true;
    if (trx.moveToFirstChild()) {
      do {
        if (trx.getKind() == NodeKind.ELEMENT) {
          plain = false;
        } else if (trx.getKind() == NodeKind.TEXT) {
          text.append(trx.getValue());
        }
      } while (trx.moveToRightSibling());
      trx.moveTo(element);
    }
    return plain
        ? text.toString()
        : null;
  }

  /** The number a cell of a numeric column must hold, or {@code null} when it must not hold one. */
  static @Nullable Double number(final Type type, final String text) {
    final String trimmed = SPACE_AT_THE_ENDS.matcher(text).replaceAll("");
    if (!NUMBER.matcher(trimmed).matches()) {
      return null;
    }
    final double value = Double.parseDouble(trimmed);
    if (!Double.isFinite(value) || value == 0 && 1 / value < 0) {
      return null;
    }
    if (type == Type.LON && (value != Math.rint(value) || Math.abs(value) > MAX_EXACT_LONG)) {
      return null;
    }
    return value;
  }

  /** Whether the text can be rebuilt from the number that a cell of the column holds (FMT-312). */
  static boolean plain(final Type type, final String text) {
    if (type == Type.LON) {
      return PLAIN_INTEGER.matcher(text).matches();
    }
    return PLAIN_DOUBLE.matcher(text).matches() && !text.equals("-0")
        && text.replaceAll("[-.]", "").replaceFirst("^0+", "").length() <= 15;
  }

  public static void assertIndex(final XmlResourceSession session, final int revision, final IndexDef definition,
      final String history) {
    ProjectionIndexCatalog.clearCache();
    final List<Row> expected;
    try (final XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      expected = rows(trx, definition);
    }
    final var handle = ProjectionIndexCatalog.load(session, revision, definition);
    assertNotNull(handle, () -> "index usable: " + history);
    try (final XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      assertPayloads(expected, definition,
          handle.rowGroupPayloads(ProjectionIndexCatalog.rowGroupMaterializer(session, revision, definition.getID(),
              handle.rowGroupCount())),
          (column, id) -> GlobalValueDictionary.value(handle.valueDictionaryHeaderKey(column), id,
              trx.getStorageEngineReader()),
          history);
    }
  }

  /** The text that an entry of the dictionary of a column stands for, for all row groups together. */
  interface SharedTexts {
    String text(int column, int id);
  }

  static void assertPayloads(final List<Row> expected, final IndexDef definition, final List<byte[]> payloads,
      final SharedTexts shared, final String history) {
    final List<Long> actualKeys = new ArrayList<>();
    int at = 0;
    for (final byte[] payload : payloads) {
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(payload);
      final int columns = definition.getProjectionFields().size();
      final boolean[] mustDecline = new boolean[columns];
      for (int row = 0; row < page.getRowCount(); row++, at++) {
        actualKeys.add(page.recordKeys()[row]);
        if (at >= expected.size() || expected.get(at).recordKey() != page.recordKeys()[row]) {
          continue;
        }
        for (int column = 0; column < columns; column++) {
          final Cell cell = expected.get(at).cells().get(column);
          final String where = "record " + page.recordKeys()[row] + " column " + column + ": " + history;
          assertEquals(cell.present(), (page.presenceColumnBits(column)[row >>> 6] & 1L << row) != 0,
              "presence of " + where);
          if (!cell.present()) {
            continue;
          }
          final Type type = definition.getProjectionFieldTypes().get(column);
          if (cell.text() == null) {
            mustDecline[column] = true;
          } else if (type == Type.LON || type == Type.DBL) {
            final Double number = number(type, cell.text());
            if (number == null) {
              mustDecline[column] = true;
            } else if (!page.columnUnrepresentable(column)) {
              final long stored = page.numericColumn(column)[row];
              assertEquals(number, type == Type.LON
                  ? (double) stored
                  : ProjectionDoubleEncoding.decode(stored), "number of " + where);
              assertTrue(plain(type, cell.text()) || page.columnNumericNonIntegral(column),
                  "a text that is not the plain form is marked: " + where);
            }
          } else if (type == Type.DATI) {
            final long instant =
                ProjectionTemporalCodec.parse(ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP, cell.text());
            if (instant == ProjectionTemporalCodec.NOT_CANONICAL) {
              mustDecline[column] = true;
            } else if (!page.columnUnrepresentable(column)) {
              assertEquals(instant, page.numericColumn(column)[row], "instant of " + where);
            }
          } else if (type == Type.STR && !page.columnUnrepresentable(column)) {
            assertEquals(cell.text(), page.columnKind(column) == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL
                ? shared.text(column, (int) page.numericColumn(column)[row])
                : new String(page.stringDictionary(column)[page.stringDictIdColumn(column)[row]],
                    StandardCharsets.UTF_8),
                "text of " + where);
          }
        }
      }
      for (int column = 0; column < columns; column++) {
        assertTrue(!mustDecline[column] || page.columnUnrepresentable(column),
            "column " + column + " holds a value it cannot represent: " + history);
      }
    }
    assertEquals(expected.stream().map(Row::recordKey).toList(), actualKeys, "rows in document order: " + history);
  }
}
