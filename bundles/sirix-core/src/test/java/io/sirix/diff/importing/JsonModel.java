package io.sirix.diff.importing;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * A JSON document as plain objects, with random documents and random edits: the oracle of the
 * import tests. Its text is in the form the serializer writes.
 */
final class JsonModel {

  private static final String[] NAMES = {"id", "nr", "title", "text", "items"};

  private static final String[] SCALARS =
      {"1", "2", "3", "10", "1.5", "true", "false", "null", "\"law\"", "\"the court\"", "\"\"", "\"\u00e9\\\"\""};

  private static final String[] WORDS = {"law", "court", "shall", "the", "of", "duty", "person", "act", "may", "fee"};

  /** A list, a map or the text of a scalar. */
  private final Object root;

  private JsonModel(final Object root) {
    this.root = root;
  }

  static JsonModel random(final Random random, final int size) {
    final Object root = random.nextBoolean()
        ? new ArrayList<>()
        : new LinkedHashMap<>();
    for (int i = 0; i < size; i++) {
      insert(random, pick(random, root), value(random));
    }
    return new JsonModel(root);
  }

  /** This document after some random edits; the document itself is unchanged. */
  JsonModel edited(final Random random, final int edits) {
    Object copy = copy(root);
    for (int i = 0; i < edits; i++) {
      final Object container = pick(random, copy);
      switch (random.nextInt(8)) {
        case 0 -> insert(random, container, value(random));
        case 1 -> remove(random, container);
        case 2 -> {
          final @Nullable Object moved = remove(random, container);
          if (moved != null) {
            insert(random, pick(random, copy), moved);
          }
        }
        case 3 -> shuffle(random, container);
        case 4 -> {
          final @Nullable Object value = remove(random, container);
          if (value != null) {
            insert(random, container, copy(value));
            insert(random, container, value);
          }
        }
        case 5 -> replace(random, container);
        case 6 -> rename(random, container);
        default -> {
          if (random.nextInt(4) == 0) {
            // A part of the document becomes the document, or a new array around it does.
            final @Nullable Object part = remove(random, copy);
            if (part instanceof List || part instanceof Map) {
              copy = part;
            } else {
              copy = new ArrayList<>(List.of(copy));
            }
          } else {
            insert(random, container, value(random));
          }
        }
      }
    }
    return new JsonModel(copy);
  }

  private static Object value(final Random random) {
    return switch (random.nextInt(6)) {
      case 0 -> new ArrayList<>();
      case 1 -> new LinkedHashMap<>();
      case 2 -> {
        final StringBuilder words = new StringBuilder("\"law");
        while (random.nextInt(5) > 0) {
          words.append(' ').append(WORDS[random.nextInt(WORDS.length)]);
        }
        yield words.append('"').toString();
      }
      default -> SCALARS[random.nextInt(SCALARS.length)];
    };
  }

  /** A container of the document, or the document itself if it is a scalar. */
  private static Object pick(final Random random, final Object root) {
    final List<Object> containers = new ArrayList<>();
    containers.add(root);
    for (int i = 0; i < containers.size(); i++) {
      children(containers.get(i)).stream()
                                 .filter(child -> child instanceof List || child instanceof Map)
                                 .forEach(containers::add);
    }
    return containers.get(random.nextInt(containers.size()));
  }

  @SuppressWarnings("unchecked")
  private static List<Object> children(final Object value) {
    if (value instanceof final List<?> list) {
      return (List<Object>) list;
    }
    return value instanceof final Map<?, ?> map
        ? new ArrayList<>(map.values())
        : List.of();
  }

  @SuppressWarnings("unchecked")
  private static void insert(final Random random, final Object container, final Object value) {
    if (container instanceof final List<?> list) {
      ((List<Object>) list).add(random.nextInt(list.size() + 1), value);
    } else if (container instanceof final Map<?, ?> map) {
      ((Map<String, Object>) map).put(NAMES[random.nextInt(NAMES.length)], value);
    }
  }

  private static @Nullable Object remove(final Random random, final Object container) {
    if (container instanceof final List<?> list && !list.isEmpty()) {
      return list.remove(random.nextInt(list.size()));
    }
    if (container instanceof final Map<?, ?> map && !map.isEmpty()) {
      return map.remove(new ArrayList<>(map.keySet()).get(random.nextInt(map.size())));
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private static void shuffle(final Random random, final Object container) {
    if (container instanceof final List<?> list) {
      Collections.shuffle(list, random);
    } else if (container instanceof final Map<?, ?> map) {
      final List<Map.Entry<String, Object>> entries = new ArrayList<>();
      ((Map<String, Object>) map).forEach((name, value) -> entries.add(Map.entry(name, value)));
      Collections.shuffle(entries, random);
      map.clear();
      entries.forEach(entry -> ((Map<String, Object>) map).put(entry.getKey(), entry.getValue()));
    }
  }

  @SuppressWarnings("unchecked")
  private static void replace(final Random random, final Object container) {
    if (container instanceof final List<?> list && !list.isEmpty()) {
      ((List<Object>) list).set(random.nextInt(list.size()), value(random));
    } else if (container instanceof final Map<?, ?> map) {
      ((Map<String, Object>) map).replaceAll((name, value) -> random.nextInt(3) == 0
          ? value(random)
          : value);
    }
  }

  /** Swaps the names of two members, so that each takes a name that is still in use. */
  @SuppressWarnings("unchecked")
  private static void rename(final Random random, final Object container) {
    if (container instanceof final Map<?, ?> map && map.size() > 1) {
      final List<String> names = new ArrayList<>(((Map<String, Object>) map).keySet());
      final List<Object> values = new ArrayList<>(map.values());
      Collections.swap(names, random.nextInt(names.size()), random.nextInt(names.size()));
      map.clear();
      for (int i = 0; i < names.size(); i++) {
        ((Map<String, Object>) map).put(names.get(i), values.get(i));
      }
    }
  }

  private static Object copy(final Object value) {
    if (value instanceof final List<?> list) {
      final List<Object> copy = new ArrayList<>();
      list.forEach(child -> copy.add(copy(child)));
      return copy;
    }
    if (value instanceof final Map<?, ?> map) {
      final Map<Object, Object> copy = new LinkedHashMap<>();
      map.forEach((name, child) -> copy.put(name, copy(child)));
      return copy;
    }
    return value;
  }

  /** The document as JSON text. */
  @Override
  public String toString() {
    final StringBuilder out = new StringBuilder();
    write(root, out);
    return out.toString();
  }

  private static void write(final Object value, final StringBuilder out) {
    String separator = "";
    if (value instanceof final List<?> list) {
      out.append('[');
      for (final Object child : list) {
        out.append(separator);
        write(child, out);
        separator = ",";
      }
      out.append(']');
    } else if (value instanceof final Map<?, ?> map) {
      out.append('{');
      for (final Map.Entry<?, ?> member : map.entrySet()) {
        out.append(separator).append('"').append(member.getKey()).append("\":");
        write(member.getValue(), out);
        separator = ",";
      }
      out.append('}');
    } else {
      out.append(value);
    }
  }
}
