/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.pax.BooleanRegion;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.ObjectKeyNameKeyRegion;
import io.sirix.page.pax.RecordOrdinalRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.pax.StringRegion;
import io.sirix.settings.Constants;
import io.sirix.utils.FSSTCompressor;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The second copy of the values: a page of records also holds them as columns, one for each field.
 * Every column has to say the same as the records of its page, which the checker compares with the
 * model.
 */
public final class Columns {

  /** A named field of a page. */
  private record Field(int slot, long parent, int name, long path, NodeKind kind, Object value) {
  }

  /** The number of columns compared, one for each kind of column of a page. */
  long stored;
  long built;
  long values;
  /** The columns of texts in pages with a symbol table, and the compressed texts read from them. */
  long withSymbols;
  long compressed;

  /** Compares all columns of the document pages of a revision. */
  void check(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final long last = reader.getMaxNodeKey() >> Constants.NDP_NODE_COUNT_EXPONENT;
      for (long key = 0; key <= last; key++) {
        final List<Field> fields = fields(reader, key);
        final var found = reader.getStorageEngineReader()
                                .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, key, 0, revision));
        if (found == null || !(found.page() instanceof KeyValueLeafPage page) || !page.acquireGuard()) {
          continue;
        }
        try {
          page(page, fields);
        } catch (final RuntimeException e) {
          throw new IllegalStateException("revision " + revision + ", the columns of page " + key, e);
        } finally {
          page.releaseGuard();
        }
      }
    }
  }

  private static List<Field> fields(final JsonNodeReadOnlyTrx reader, final long page) {
    final List<Field> fields = new ArrayList<>();
    final long first = page << Constants.NDP_NODE_COUNT_EXPONENT;
    for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
      if (!reader.moveTo(first + slot)) {
        continue;
      }
      final NodeKind kind = reader.getKind();
      final Object value = switch (kind) {
        case OBJECT_NAMED_NUMBER -> reader.getNumberValue();
        case OBJECT_NAMED_STRING -> reader.getValue();
        case OBJECT_NAMED_BOOLEAN -> reader.getBooleanValue();
        case OBJECT_NAMED_NULL, OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> "";
        default -> null;
      };
      if (value != null) {
        fields.add(new Field(slot, reader.getParentKey(), reader.getNameKey(), reader.getPathNodeKey(), kind, value));
      }
    }
    return fields;
  }

  private void page(final KeyValueLeafPage page, final List<Field> fields) {
    final RegionTable before = page.getRegionTable();
    for (byte kind = 0; before != null && kind < RegionTable.KIND_COUNT; kind++) {
      if (before.payload(kind) != null) {
        stored++;
      }
    }
    final NumberRegion.Header numbers = page.getNumberRegionHeader();
    if (numbers != null) {
      final MemorySegment payload = page.getNumberRegionPayload();
      tags("numbers", fields.stream().filter(field -> isLong(field.value)).toList(),
          numbers.tagKind == NumberRegion.TAG_KIND_PATH_NODE, numbers.dictSize, numbers.dict, numbers.tagStart,
          numbers.tagCount, index -> NumberRegion.decodeValueAt(payload, numbers, index),
          field -> ((Number) field.value).longValue());
      for (int tag = 0; tag < numbers.dictSize; tag++) {
        for (int i = 0; i < numbers.tagCount[tag]; i++) {
          final long value = NumberRegion.decodeValueInTag(payload, numbers, tag, i);
          if (value < numbers.tagMin[tag] || value > numbers.tagMax[tag]) {
            throw new IllegalStateException("number " + value + " outside of " + numbers.tagMin[tag] + " to "
                + numbers.tagMax[tag]);
          }
        }
      }
    }
    final StringRegion.Header strings = page.getStringRegionHeader();
    if (strings != null) {
      if (page.getFsstSymbolTableId() != KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID) {
        withSymbols++;
      }
      strings(page.getStringRegionPayload(), strings, fields, page.parsedFsstSymbols());
    }
    final MemorySegment booleans = page.getBooleanRegionPayload();
    if (booleans != null) {
      final BooleanRegion.Header header = new BooleanRegion.Header().parseInto(booleans);
      tags("booleans", fields.stream().filter(field -> field.kind == NodeKind.OBJECT_NAMED_BOOLEAN).toList(),
          header.tagKind == BooleanRegion.TAG_KIND_PATH_NODE, header.dictSize, header.dict, header.tagStart,
          header.tagCount, index -> BooleanRegion.decodeAt(booleans, header, index), Field::value);
    }
    page.ensureColumnRegions();
    final RegionTable table = page.getRegionTable();
    if (table != null) {
      final MemorySegment doubles = table.payload(RegionTable.KIND_DOUBLE);
      if (doubles != null) {
        doubles(doubles, fields);
      }
      names(table, fields);
    }
  }

  private static boolean isLong(final Object value) {
    return value instanceof Integer || value instanceof Long && (Long) value != Long.MIN_VALUE;
  }

  private interface Decoded {
    Object at(int index);
  }

  private interface Expected {
    Object of(Field field);
  }

  private void tags(final String what, final List<Field> fields, final boolean byPath, final int tags,
      final int[] tag, final int[] start, final int[] count, final Decoded decoded, final Expected expected) {
    built++;
    final Map<Long, List<Field>> groups = groups(fields, byPath);
    for (int t = 0; t < tags; t++) {
      final List<Field> group = groups.remove((long) tag[t]);
      if (group == null || group.size() != count[t]) {
        throw new IllegalStateException(what + " of field " + tag[t] + ": " + count[t] + " in the column, "
            + (group == null
                ? 0
                : group.size())
            + " in the records");
      }
      for (int i = 0; i < count[t]; i++) {
        final Object found = decoded.at(start[t] + i);
        if (!found.equals(expected.of(group.get(i)))) {
          throw new IllegalStateException(what + " of field " + tag[t] + " at " + i + ": " + found + " in the column, "
              + expected.of(group.get(i)) + " in the record of slot " + group.get(i).slot);
        }
        values++;
      }
    }
    if (!groups.isEmpty()) {
      throw new IllegalStateException(what + " of the fields " + groups.keySet() + " are not in the column");
    }
  }

  private static Map<Long, List<Field>> groups(final List<Field> fields, final boolean byPath) {
    final Map<Long, List<Field>> groups = new HashMap<>();
    for (final Field field : fields) {
      groups.computeIfAbsent(byPath
          ? field.path
          : (long) field.name, _ -> new ArrayList<>()).add(field);
    }
    return groups;
  }

  private void strings(final MemorySegment payload, final StringRegion.Header header, final List<Field> fields,
      final byte[][] symbols) {
    built++;
    final boolean byPath = header.tagKind == StringRegion.TAG_KIND_PATH_NODE;
    final Map<Long, List<Field>> groups =
        groups(fields.stream().filter(field -> field.kind == NodeKind.OBJECT_NAMED_STRING).toList(), byPath);
    for (int tag = 0; tag < header.parentDictSize; tag++) {
      final List<Field> group = groups.remove((long) header.parentDict[tag]);
      if (group == null || !byPath && group.size() != header.tagCount[tag]) {
        continue; // the strings of an array
      }
      if (group.size() != header.tagCount[tag]) {
        throw new IllegalStateException("strings of field " + header.parentDict[tag] + ": " + header.tagCount[tag]
            + " in the column, " + group.size() + " in the records");
      }
      final Map<Integer, String> entries = new HashMap<>();
      final Map<String, Integer> ids = new HashMap<>();
      for (int i = 0; i < group.size(); i++) {
        final int entry = StringRegion.decodeDictIdAt(payload, header, header.tagStart[tag] + i);
        final String expected = (String) group.get(i).value;
        final String other = entries.putIfAbsent(entry, expected);
        final Integer id = ids.putIfAbsent(expected, entry);
        final String found = other == null
            ? text(payload, header, tag, entry, symbols)
            : other;
        if (other != null && !other.equals(expected) || id != null && id != entry
            || found != null && !found.equals(expected)) {
          throw new IllegalStateException("string " + i + " of field " + header.parentDict[tag] + ", entry " + entry
              + ": " + brief(found) + " in the column, " + brief(expected) + " in the record of slot "
              + group.get(i).slot);
        }
        values++;
      }
    }
    groups.keySet().removeIf(tag -> suppressed(header, tag));
    if (!groups.isEmpty()) {
      throw new IllegalStateException("strings of the fields " + groups.keySet() + " are not in the column");
    }
  }

  private static String brief(final String text) {
    return text == null || text.length() <= 80
        ? text
        : text.substring(0, 80) + "... " + text.length() + " characters";
  }

  private static boolean suppressed(final StringRegion.Header header, final long tag) {
    return StringRegion.isTagSuppressed(header, (int) tag);
  }

  /** An entry of the dictionary of a page, or null when its bytes are kept elsewhere. */
  private String text(final MemorySegment payload, final StringRegion.Header header, final int tag, final int entry,
      final byte[][] symbols) {
    if (header.tagTemporal != null && header.tagTemporal[tag]) {
      final byte[] bytes = new byte[StringRegion.temporalValueLength(header, tag)];
      StringRegion.temporalValueAt(payload, header, tag, entry, bytes, 0);
      return new String(bytes, StandardCharsets.UTF_8);
    }
    if (!StringRegion.tagStoresInlineBytes(header, tag)) {
      return null;
    }
    final byte[] bytes = new byte[StringRegion.decodeStringLength(payload, header, tag, entry)];
    MemorySegment.copy(payload, ValueLayout.JAVA_BYTE, StringRegion.decodeStringOffset(payload, header, tag, entry),
        bytes, 0, bytes.length);
    if (StringRegion.isEntryCompressed(payload, header, tag, entry)) {
      compressed++;
      return new String(FSSTCompressor.decode(bytes, symbols), StandardCharsets.UTF_8);
    }
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private void doubles(final MemorySegment payload, final List<Field> fields) {
    built++;
    final DoubleRegion.Header header = new DoubleRegion.Header().parseInto(payload);
    final List<Field> numbers = fields.stream().filter(field -> field.kind == NodeKind.OBJECT_NAMED_NUMBER).toList();
    final Map<Long, List<Field>> names = groups(numbers, false);
    final Map<Long, List<Field>> tags = groups(numbers, header.tagKind == NumberRegion.TAG_KIND_PATH_NODE);
    for (int tag = 0; tag < header.dictSize; tag++) {
      final List<Field> group = Objects.requireNonNull(tags.get((long) header.dict[tag]), "field of a double");
      final List<Field> all = names.get((long) group.getFirst().name);
      int floating = 0;
      for (final Field field : group) {
        floating += field.value instanceof Double || field.value instanceof Float
            ? 1
            : 0;
      }
      if (header.tagCount[tag] < floating) {
        throw new IllegalStateException("doubles of field " + header.dict[tag] + ": " + header.tagCount[tag]
            + " in the column, at least " + floating + " in the records");
      }
      for (int i = 0; i < header.tagCount[tag]; i++) {
        final double found = DoubleRegion.decodeValueAt(payload, header, tag, i);
        final Field field = all.get(DoubleRegion.fieldOrdinalAt(payload, header, tag, i));
        final boolean right = field.value instanceof BigDecimal decimal
            ? decimal.compareTo(new BigDecimal(Double.toString(found))) == 0
            : Double.compare(((Number) field.value).doubleValue(), found) == 0;
        if (!right || isLong(field.value) || !group.contains(field)) {
          throw new IllegalStateException("double " + i + " of field " + header.dict[tag] + ": " + found
              + " in the column, " + field.value + " in the record of slot " + field.slot);
        }
        values++;
      }
    }
  }

  private void names(final RegionTable table, final List<Field> fields) {
    final MemorySegment names = table.payload(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
    if (names == null) {
      return;
    }
    built++;
    if (ObjectKeyNameKeyRegion.count(names) != fields.size()) {
      throw new IllegalStateException(
          "names: " + ObjectKeyNameKeyRegion.count(names) + " in the column, " + fields.size() + " in the records");
    }
    for (int i = 0; i < fields.size(); i++) {
      if (ObjectKeyNameKeyRegion.slotAt(names, i) != fields.get(i).slot
          || ObjectKeyNameKeyRegion.nameKeyAt(names, i) != fields.get(i).name) {
        throw new IllegalStateException("name " + i + " is not the one of slot " + fields.get(i).slot);
      }
      values++;
    }
    final MemorySegment ordinals = table.payload(RegionTable.KIND_RECORD_ORDINAL);
    if (ordinals == null) {
      return;
    }
    built++;
    final RecordOrdinalRegion.Header header = new RecordOrdinalRegion.Header().parseInto(ordinals);
    final Map<Integer, Long> parents = new HashMap<>();
    final Map<Long, Integer> records = new HashMap<>();
    for (int i = header.skipCount; i < fields.size(); i++) {
      final int ordinal = RecordOrdinalRegion.ordinalAt(ordinals, header, i);
      final long parent = fields.get(i).parent;
      if (parents.getOrDefault(ordinal, parent) != parent || records.getOrDefault(parent, ordinal) != ordinal) {
        throw new IllegalStateException("record " + ordinal + " of slot " + fields.get(i).slot);
      }
      parents.put(ordinal, parent);
      records.put(parent, ordinal);
    }
  }
}
