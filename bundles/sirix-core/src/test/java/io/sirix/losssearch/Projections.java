/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionDoubleEncoding;
import io.sirix.index.projection.ProjectionIndexFences;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.SortedViewKeys;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Index;
import io.sirix.losssearch.Model.Rec;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * What the rows of a projection index and its sorted view have to be, worked out from the records of a
 * revision, and the comparison with what the index holds.
 *
 * <p>
 * The content of an {@link Index} lists the types of the columns, and behind a {@code |} the columns of
 * the sorted view: {@code LON,STR,SET|1,0}.
 */
final class Projections {

  /** A field that is there with a value its column cannot hold. */
  private static final Object UNHELD = new Object() {
    @Override
    public String toString() {
      return "not held";
    }
  };
  /** A text in a dictionary of a segment, which is not resolved here. */
  private static final Object ELSEWHERE = new Object();
  /** A time that names its zone, which a view does not order. */
  private record Zoned(long seconds) {
  }

  /** A number whose text is not its plain form, which the column has to say. */
  private record Loose(Object number) {
  }

  /** TXN-916, clause 4, and FMT-312. */
  private static final Pattern XML_NUMBER = Pattern.compile("[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?");
  private static final Pattern PLAIN_NUMBER = Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]*[1-9])?");
  private static final Pattern XML_SPACE = Pattern.compile("^[ \t\n\r]+|[ \t\n\r]+$");
  private static final BigDecimal LARGEST_LONG = BigDecimal.valueOf(1L << 53);

  /** The longest key of a sorted view. */
  private static final int LONGEST_KEY = 4_096;

  long stale;
  long served;
  /** Projections whose row groups are not simply numbered from one. */
  long split;
  long cells;
  long sortedViews;
  long sortedRows;
  /** Indexes that should have a sorted view and have none, which makes readers decline it. */
  long withoutView;
  long segmentCells;

  void check(final StorageEngineReader reader, final Index index, final Rec[] records, final boolean json,
      final String what) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, index.id()));
    if (metadata == null || metadata.isStale()) {
      stale++;
      return;
    }
    served++;
    final String[] parts = index.content().split("\\|");
    final String[] types = parts[0].split(",");
    final List<String> paths = index.paths();
    final Map<Long, Object[]> rows = json
        ? jsonRows(records, types, paths)
        : xmlRows(records, types, paths);
    final Set<Long> found = new LinkedHashSet<>();
    // A group that was split or emptied leaves its number behind, so the numbers in use are asked for.
    final int[] groups = ProjectionIndexFences.readPhysicalOrder(reader, index.id(), metadata.rowGroupCount());
    if (groups.length > 1 && !IntStream.range(0, groups.length).allMatch(at -> groups[at] == at + 1)) {
      split++;
    }
    for (final int group : groups) {
      final byte[] stored = ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, index.id(), group);
      if (stored == null) {
        throw new Wrong(what + ": row group " + group + " of " + metadata.rowGroupCount() + " cannot be read");
      }
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(stored);
      final int[] elements = new int[types.length];
      for (int row = 0; row < page.getRowCount(); row++) {
        final long key = page.recordKeys()[row];
        final Object[] expected = rows.get(key);
        if (expected == null) {
          throw new Wrong(what + ": a row for " + Checker.described(records, key) + ", which is no record");
        }
        for (int column = 0; column < types.length; column++) {
          final String at = what + ": " + paths.get(column + 1) + " in row " + key;
          cell(reader, metadata, page, json, column, row, elements, expected[column], at);
        }
        if (!found.add(key)) {
          throw new Wrong(what + ": two rows for " + key);
        }
      }
    }
    if (found.size() != rows.size()) {
      final Set<Long> missing = new TreeSet<>(rows.keySet());
      missing.removeAll(found);
      if (Scenario.AVOID && Arrays.stream(records)
                                  .filter(rec -> missing.contains(rec.key()))
                                  .allMatch(rec -> rec.kind() == Model.ARRAY)) {
        return;
      }
      throw new Wrong(what + ": " + found.size() + " rows for " + rows.size() + " records, missing "
          + Model.brief(missing));
    }
    if (!List.copyOf(found).equals(List.copyOf(rows.keySet()))) {
      throw new Wrong(what + ": the rows are not in the order of the records: " + Model.brief(found));
    }
    if (parts.length > 1) {
      sorted(reader, index, rows, Arrays.stream(parts[1].split(",")).mapToInt(Integer::parseInt).toArray(), what);
    }
  }

  private void cell(final StorageEngineReader reader, final ProjectionIndexMetadata metadata,
      final ProjectionIndexRowGroupPage page, final boolean json, final int column, final int row, final int[] elements,
      final Object expected, final String what) {
    cells++;
    final boolean present = (page.presenceColumnBits(column)[row >>> 6] & 1L << (row & 63)) != 0;
    final Object cell = value(reader, metadata, page, column, row, elements);
    Checker.same(expected != null, present, what + ", presence");
    if (!present) {
      return;
    }
    if (expected == UNHELD) {
      // The column has to say so, and then no reader uses the cell.
      if (!page.columnUnrepresentable(column) && (!json || !page.columnNumericNonIntegral(column))) {
        throw new Wrong(what + ": the column does not say that it cannot hold this value, it has " + Model.brief(cell));
      }
      return;
    }
    if (expected instanceof Loose loose) {
      if (!page.columnNumericNonIntegral(column)) {
        throw new Wrong(what + ": the column does not say that a text is not the plain one of " + cell);
      }
      Checker.same(loose.number, cell, what);
      return;
    }
    if (cell == ELSEWHERE) {
      segmentCells++;
      return;
    }
    Checker.same(expected instanceof Zoned zoned
        ? zoned.seconds
        : expected, cell, what);
  }

  private static Object value(final StorageEngineReader reader, final ProjectionIndexMetadata metadata,
      final ProjectionIndexRowGroupPage page, final int column, final int row, final int[] elements) {
    return switch (page.columnKind(column)) {
      case ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN ->
        (page.booleanColumnBits(column)[row >>> 6] & 1L << (row & 63)) != 0;
      case ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT -> new String(
          page.stringDictionary(column)[page.stringDictIdColumn(column)[row]], StandardCharsets.UTF_8);
      case ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL -> {
        final boolean present = (page.presenceColumnBits(column)[row >>> 6] & 1L << (row & 63)) != 0;
        yield present
            ? GlobalValueDictionary.value(metadata.valueDictionaryHeaderKey(column),
                (int) page.numericColumn(column)[row], reader)
            : null;
      }
      case ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT -> ELSEWHERE;
      case ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET -> {
        final List<String> set = new ArrayList<>();
        for (int i = page.stringSetCountColumn(column)[row]; i > 0; i--) {
          set.add(new String(page.stringDictionary(column)[page.stringSetIdColumn(column)[elements[column]++]],
              StandardCharsets.UTF_8));
        }
        yield set;
      }
      case ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE ->
        ProjectionDoubleEncoding.decode(page.numericColumn(column)[row]);
      default -> page.numericColumn(column)[row];
    };
  }

  // ----------------------------------------------------------------------------- what it has to be

  /** The items of the root array; an item that is no object has no fields. */
  private static Map<Long, Object[]> jsonRows(final Rec[] records, final String[] types, final List<String> paths) {
    final Map<Long, Object[]> rows = new LinkedHashMap<>();
    if (records.length == 0 || records[0].kind() != Model.ARRAY) {
      return rows;
    }
    final Map<String, Integer> columns = new HashMap<>();
    for (int i = 0; i < types.length; i++) {
      columns.put(paths.get(i + 1).split("/")[2], i);
    }
    final Map<Long, List<Object>> sets = new HashMap<>();
    final Map<Long, Runnable> spoilt = new HashMap<>();
    for (int i = 1; i < records.length; i++) {
      final Rec rec = records[i];
      if (rec.parent() == records[0].key()) {
        rows.put(rec.key(), new Object[types.length]);
        continue;
      }
      final List<Object> set = sets.get(rec.parent());
      if (set != null) {
        if (rec.kind() == Model.STRING) {
          set.add(rec.value());
        } else {
          spoilt.get(rec.parent()).run();
        }
        continue;
      }
      final Object[] row = rec.name() == null
          ? null
          : rows.get(rec.parent());
      final Integer column = row == null
          ? null
          : columns.get(rec.name());
      if (column == null) {
        continue;
      }
      if (types[column].equals("SET") && rec.kind() == Model.ARRAY) {
        final List<Object> strings = new ArrayList<>();
        row[column] = strings;
        sets.put(rec.key(), strings);
        spoilt.put(rec.key(), () -> row[column] = UNHELD);
      } else {
        row[column] = json(types[column], rec);
      }
    }
    return rows;
  }

  private static Object json(final String type, final Rec rec) {
    return switch (type) {
      case "LON" -> rec.value() instanceof Integer || rec.value() instanceof Long
          ? ((Number) rec.value()).longValue()
          : UNHELD;
      case "DBL", "DEC" -> rec.value() instanceof Number number
          ? real(number)
          : UNHELD;
      case "STR" -> rec.kind() == Model.STRING
          ? rec.value()
          : UNHELD;
      case "BOOL" -> rec.kind() == Model.BOOLEAN
          ? rec.value()
          : UNHELD;
      case "DATI", "DATE" -> rec.kind() == Model.STRING
          ? time((String) rec.value())
          : UNHELD;
      case "SET" -> null; // the path of the column names the elements of an array, and there is none
      default -> throw new IllegalStateException(type);
    };
  }

  private static Object real(final Number number) {
    final double value = number.doubleValue();
    return number instanceof Double || number instanceof Float
        || new BigDecimal(value).compareTo(new BigDecimal(number.toString())) == 0
            ? (Object) value
            : UNHELD;
  }

  private static Object time(final String text) {
    if (text.length() == 10) {
      return LocalDate.parse(text).toEpochDay();
    }
    final long seconds = LocalDateTime.parse(text.substring(0, 19)).toEpochSecond(ZoneOffset.UTC);
    return text.length() == 19
        ? (Object) seconds
        : new Zoned(seconds);
  }

  /** The elements of one name below the root element; a field is an attribute or an element without elements (TXN-916). */
  private static Map<Long, Object[]> xmlRows(final Rec[] records, final String[] types, final List<String> paths) {
    final Map<Long, Object[]> rows = new LinkedHashMap<>();
    final String[] root = paths.getFirst().split("/");
    if (records.length == 0 || !named(records[0], Model.ELEMENT, root[1])) {
      return rows;
    }
    final Map<Long, List<Rec>> children = new HashMap<>();
    for (final Rec rec : records) {
      children.computeIfAbsent(rec.parent(), _ -> new ArrayList<>()).add(rec);
    }
    for (final Rec rec : children.getOrDefault(records[0].key(), List.of())) {
      if (!named(rec, Model.ELEMENT, root[2])) {
        continue;
      }
      final Object[] row = new Object[types.length];
      for (int column = 0; column < types.length; column++) {
        final String field = paths.get(column + 1).split("/")[3];
        for (final Rec child : children.getOrDefault(rec.key(), List.of())) {
          if (!(field.startsWith("@")
              ? named(child, Model.ATTRIBUTE, field.substring(1))
              : named(child, Model.ELEMENT, field))) {
            continue;
          }
          if (row[column] != null) {
            row[column] = UNHELD;
          } else if (child.kind() == Model.ATTRIBUTE) {
            row[column] = xml(types[column], (String) child.value());
          } else {
            final List<Rec> inside = children.getOrDefault(child.key(), List.of())
                                             .stream()
                                             .filter(one -> one.kind() == Model.ELEMENT || one.kind() == Model.TEXT)
                                             .toList();
            row[column] = inside.stream().anyMatch(one -> one.kind() == Model.ELEMENT)
                ? UNHELD
                : xml(types[column], inside.stream().map(one -> (String) one.value()).collect(Collectors.joining()));
          }
        }
      }
      rows.put(rec.key(), row);
    }
    return rows;
  }

  private static boolean named(final Rec rec, final int kind, final String name) {
    return rec.kind() == kind && ("{}:" + name).equals(rec.name());
  }

  private static Object xml(final String type, final String text) {
    return switch (type) {
      case "STR" -> text;
      case "BOOL" -> text.equals("true")
          ? (Object) true
          : text.equals("false")
              ? false
              : UNHELD;
      case "LON", "DBL", "DEC" -> xmlNumber(type.equals("LON"), text);
      default -> throw new IllegalStateException(type);
    };
  }

  private static Object xmlNumber(final boolean whole, final String text) {
    final String number = XML_SPACE.matcher(text).replaceAll("");
    if (!XML_NUMBER.matcher(number).matches()) {
      return UNHELD;
    }
    final double real = Double.parseDouble(number);
    if (!Double.isFinite(real) || Double.doubleToRawLongBits(real) == Double.doubleToRawLongBits(-0.0)) {
      return UNHELD;
    }
    final BigDecimal exact = new BigDecimal(number);
    if (whole && (exact.stripTrailingZeros().scale() > 0 || exact.abs().compareTo(LARGEST_LONG) > 0)) {
      return UNHELD;
    }
    final Object value = whole
        ? (Object) exact.longValueExact()
        : (Object) real;
    return PLAIN_NUMBER.matcher(text).matches() && !text.equals("-0")
        && (whole || exact.signum() == 0 || exact.stripTrailingZeros().precision() <= 15)
            ? value
            : new Loose(value);
  }

  // ------------------------------------------------------------------------------- the sorted view

  private void sorted(final StorageEngineReader reader, final Index index, final Map<Long, Object[]> rows,
      final int[] keyColumns, final String what) {
    final List<byte[]> found = SortedViewKeys.read(reader, index.id());
    if (found == null) {
      withoutView++;
      return;
    }
    sortedViews++;
    final List<byte[]> expected = new ArrayList<>(rows.size());
    long unordered = 0;
    for (final Map.Entry<Long, Object[]> row : rows.entrySet()) {
      final byte[] key = key(row.getKey(), row.getValue(), keyColumns);
      if (key[0] == (byte) 0xFF) {
        unordered++;
      }
      expected.add(key);
    }
    expected.sort(Arrays::compareUnsigned);
    Checker.same(expected.size(), found.size(), what + ": rows in the sorted view");
    for (int i = 0; i < expected.size(); i++) {
      if (!Arrays.equals(expected.get(i), found.get(i))) {
        final long expectedRow = record(expected.get(i));
        final long foundRow = record(found.get(i));
        throw new Wrong(what + ": the sorted view has " + readable(found.get(i)) + " of row " + foundRow + ' '
            + Arrays.toString(rows.get(foundRow)) + " at " + i + ", expected " + readable(expected.get(i)) + " of row "
            + expectedRow + ' ' + Arrays.toString(rows.get(expectedRow)));
      }
    }
    Checker.same(unordered, SortedViewKeys.unencodableRows(reader, index.id()), what + ": rows without an order");
    sortedRows += expected.size();
  }

  private static long record(final byte[] key) {
    return ByteBuffer.wrap(key).getLong(key.length - Long.BYTES) ^ Long.MIN_VALUE;
  }

  private static String readable(final byte[] key) {
    return Model.brief(new String(key, 0, key.length - Long.BYTES, StandardCharsets.ISO_8859_1).replaceAll(
        "[\\x00-\\x1f]", "."));
  }

  private static byte[] key(final long record, final Object[] row, final int[] keyColumns) {
    final ByteArrayOutputStream key = new ByteArrayOutputStream();
    final byte[] last = number(record);
    for (final int column : keyColumns) {
      final Object value = row[column];
      // A number whose text the column does not give back has no order either: the document decides.
      if (value == UNHELD || value instanceof Zoned || value instanceof Loose) {
        return unordered(last);
      }
      if (value == null) {
        key.write(0);
        continue;
      }
      key.write(1);
      switch (value) {
        case Boolean bool -> key.write(bool
            ? 1
            : 0);
        case Long number -> key.writeBytes(number(number));
        default -> {
          for (final byte one : ((String) value).getBytes(StandardCharsets.UTF_8)) {
            key.write(one);
            if (one == 0) {
              key.write(0xFF);
            }
          }
          key.write(0);
          key.write(0);
        }
      }
    }
    key.writeBytes(last);
    return key.size() > LONGEST_KEY
        ? unordered(last)
        : key.toByteArray();
  }

  private static byte[] unordered(final byte[] record) {
    return ByteBuffer.allocate(1 + Long.BYTES).put((byte) 0xFF).put(record).array();
  }

  private static byte[] number(final long value) {
    return ByteBuffer.allocate(Long.BYTES).putLong(value ^ Long.MIN_VALUE).array();
  }
}
