/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Random JSON values as plain Java objects ({@code Map}, {@code List}, {@code String},
 * {@code Integer}, {@code Double}, {@code Boolean} or null), and random changes that are applied to
 * the value and to its stored document alike.
 */
final class StoredJson {

  static final List<String> NAMES = List.of("a", "b", "c", "d", "e f");

  private StoredJson() {}

  /** An array of records, mostly, or an object. Few names, so that they repeat along a path. */
  static Arbitrary<Object> documents() {
    final Arbitrary<Object> scalars = Arbitraries.of(1, 2, 3, 1, 2, 0, -3, 1.5, 2.0, "1", "x", "xy", "", true, false)
                                                 .map(Object.class::cast)
                                                 .injectNull(0.06);
    final Arbitrary<Object> values = Arbitraries.recursive(() -> scalars, StoredJson::containers, 0, 4);
    final Arbitrary<Object> records = values.list().ofMinSize(1).ofMaxSize(7).map(ArrayList::new);
    return Arbitraries.oneOf(records, records, records, objects(values));
  }

  private static Arbitrary<Object> containers(final Arbitrary<Object> values) {
    return Arbitraries.oneOf(objects(values), objects(values), objects(values),
        values.list().ofMaxSize(3).map(ArrayList::new));
  }

  private static Arbitrary<Object> objects(final Arbitrary<Object> values) {
    return Arbitraries.maps(Arbitraries.of(NAMES), values).ofMaxSize(4).map(LinkedHashMap::new);
  }

  /**
   * An array of records that mostly share one chain of members and arrays, with values of mostly one
   * type at its end: the documents that people index.
   */
  static Arbitrary<Object> alikeRecords() {
    return Arbitraries.randomValue(random -> {
      final int depth = 1 + random.nextInt(5);
      final List<String> chain = new ArrayList<>();
      for (int i = 0; i < depth; i++) {
        // An empty text stands for an array.
        chain.add(random.nextInt(4) == 0
            ? ""
            : NAMES.get(random.nextInt(NAMES.size())));
      }
      chain.add(NAMES.get(random.nextInt(3)));
      final boolean isText = random.nextInt(3) == 0;
      final int oddities = random.nextInt(3) == 0
          ? 15
          : 0;
      final List<Object> records = new ArrayList<>();
      final int size = 2 + random.nextInt(8);
      for (int i = 0; i < size; i++) {
        records.add(record(chain, 0, isText, oddities, random));
      }
      return records;
    });
  }

  private static @Nullable Object record(final List<String> chain, final int at, final boolean isText,
      final int oddities, final Random random) {
    if (random.nextInt(100) < oddities) {
      return switch (random.nextInt(4)) {
        case 0 -> null;
        case 1 -> true;
        case 2 -> "1";
        default -> 1;
      };
    }
    if (at == chain.size()) {
      return isText
          ? List.of("x", "xy", "1", "").get(random.nextInt(4))
          : 1 + random.nextInt(4);
    }
    final String name = chain.get(at);
    if (name.isEmpty()) {
      final List<Object> elements = new ArrayList<>();
      final int size = 1 + random.nextInt(3);
      for (int i = 0; i < size; i++) {
        elements.add(record(chain, at + 1, isText, oddities, random));
      }
      return elements;
    }
    final Map<String, Object> members = new LinkedHashMap<>();
    if (random.nextInt(3) == 0) {
      members.put(NAMES.get(random.nextInt(NAMES.size())), random.nextInt(3));
    }
    members.remove(name);
    if (random.nextInt(8) != 0) {
      members.put(name, record(chain, at + 1, isText, oddities, random));
    }
    return members;
  }

  /** The text of a value as the serializer of the engine writes it. */
  static String print(final @Nullable Object value) {
    if (value instanceof Map<?, ?> object) {
      final List<String> members = new ArrayList<>();
      object.forEach((name, member) -> members.add("\"" + name + "\":" + print(member)));
      return "{" + String.join(",", members) + "}";
    }
    if (value instanceof List<?> array) {
      final List<String> elements = new ArrayList<>();
      array.forEach(element -> elements.add(print(element)));
      return "[" + String.join(",", elements) + "]";
    }
    return value instanceof String
        ? "\"" + value + "\""
        : String.valueOf(value);
  }

  /**
   * Changes one member or element somewhere below the root, in {@code document} and at the same place
   * of the stored one.
   */
  @SuppressWarnings("unchecked")
  static void change(final Object document, final JsonNodeTrx writer, final Random random) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    Object container = document;
    while (true) {
      final int size = sizeOf(container);
      if (size == 0) {
        insertFirst(container, writer, random);
        return;
      }
      final int at = random.nextInt(size);
      final Object child = childOf(container, at);
      final long containerKey = writer.getNodeKey();
      writer.moveToFirstChild();
      for (int i = 0; i < at; i++) {
        writer.moveToRightSibling();
      }
      if (sizeOf(child) >= 0 && random.nextInt(4) != 0) {
        container = child;
        continue;
      }
      switch (random.nextInt(4)) {
        case 0 -> {
          writer.remove();
          if (container instanceof Map<?, ?> object) {
            object.remove(nameOf(object, at));
          } else {
            ((List<Object>) container).remove(at);
          }
        }
        case 1 -> {
          if (child instanceof Integer) {
            final int number = random.nextInt(4);
            writer.setNumberValue(number);
            replace(container, at, number);
          } else if (child instanceof String) {
            final String text = random.nextBoolean()
                ? "x"
                : "1";
            writer.setStringValue(text);
            replace(container, at, text);
          }
        }
        case 2 -> {
          if (container instanceof Map<?, ?> object) {
            final String name = freeName(object);
            if (name != null) {
              writer.setObjectKeyName(name);
              rename((Map<String, Object>) object, at, name);
            }
          }
        }
        default -> {
          writer.moveTo(containerKey);
          insertFirst(container, writer, random);
        }
      }
      return;
    }
  }

  /** A record in front of the older ones: its node keys do not follow the order of the document. */
  @SuppressWarnings("unchecked")
  private static void insertFirst(final Object container, final JsonNodeTrx writer, final Random random) {
    final Object value = new LinkedHashMap<>(Map.of(NAMES.get(random.nextInt(3)), random.nextInt(3)));
    if (container instanceof Map<?, ?> object) {
      final String name = freeName(object);
      if (name == null) {
        return;
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"" + name + "\":" + print(value) + "}"),
          JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.NO, JsonNodeTrx.SkipRootToken.YES);
      final Map<String, Object> members = new LinkedHashMap<>((Map<String, Object>) object);
      object.clear();
      ((Map<String, Object>) object).put(name, value);
      ((Map<String, Object>) object).putAll(members);
    } else {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(print(value)), JsonNodeTrx.Commit.NO);
      ((List<Object>) container).addFirst(value);
    }
  }

  private static int sizeOf(final @Nullable Object value) {
    return switch (value) {
      case Map<?, ?> object -> object.size();
      case List<?> array -> array.size();
      case null, default -> -1;
    };
  }

  private static @Nullable Object childOf(final Object container, final int at) {
    return container instanceof Map<?, ?> object
        ? object.get(nameOf(object, at))
        : ((List<?>) container).get(at);
  }

  private static Object nameOf(final Map<?, ?> object, final int at) {
    return new ArrayList<>(object.keySet()).get(at);
  }

  @SuppressWarnings("unchecked")
  private static void replace(final Object container, final int at, final Object value) {
    if (container instanceof Map<?, ?> object) {
      ((Map<String, Object>) object).put((String) nameOf(object, at), value);
    } else {
      ((List<Object>) container).set(at, value);
    }
  }

  private static @Nullable String freeName(final Map<?, ?> object) {
    for (final String name : NAMES) {
      if (!object.containsKey(name)) {
        return name;
      }
    }
    return null;
  }

  private static void rename(final Map<String, Object> object, final int at, final String name) {
    final Map<String, Object> members = new LinkedHashMap<>(object);
    final Object old = nameOf(object, at);
    object.clear();
    members.forEach((key, value) -> object.put(key.equals(old)
        ? name
        : key, value));
  }
}
