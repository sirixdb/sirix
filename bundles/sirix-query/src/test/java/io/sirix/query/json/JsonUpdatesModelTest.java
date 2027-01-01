/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.brackit.query.ErrorCode;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Random updating queries against a model (QRY-950). A query has one to five updates of the newest
 * or of an older revision, and what it inserts can be a part of the document. The model makes the
 * new document from the old one in one pass, so it has no order in which updates could disturb each
 * other.
 */
@Verifies("QRY-950")
final class JsonUpdatesModelTest {

  private static final int QUERIES = Integer.getInteger("sirix.updates.queries", 250);

  private static final String[] KEYS = {"a", "b", "c", "d", "e"};

  /** A larger document is not updated again, because a document can be inserted into itself. */
  private static final int MAX_NODES = 120;

  @TempDir
  Path directory;

  private enum Kind {
    DELETE, REPLACE, RENAME, INSERT, APPEND
  }

  /**
   * One update.
   *
   * @param target the object or array
   * @param selector the key or the position; {@code null} for the object or the end of the array
   * @param content what is inserted, already taken from the document
   * @param text the update as a query
   */
  private record Update(Kind kind, Object target, @Nullable Object selector, @Nullable Object content, String text) {
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4})
  @DisplayName("each update of a query is applied once, and a refused query changes nothing")
  void updatesMakeTheDocumentOfTheModel(final long seed) {
    final Random random = new Random(seed);
    final List<Object> revisions = new ArrayList<>();
    int refusals = 0;
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      revisions.add(container(random, 3));
      run(chain, context, "jn:store('d','r','" + print(revisions.getFirst()) + "')");
      for (int i = 0; i < QUERIES; i++) {
        int base = random.nextInt(3) == 0
            ? random.nextInt(revisions.size())
            : revisions.size() - 1;
        while (size(revisions.get(base)) > MAX_NODES) {
          base--;
        }
        final Object document = revisions.get(base);
        final List<Update> updates = new ArrayList<>();
        for (int count = 1 + random.nextInt(5); count > 0; count--) {
          updates.add(update(document, random));
        }
        final String query = "let $d := jn:doc('d','r'," + (base + 1) + ") return ("
            + updates.stream().map(Update::text).collect(Collectors.joining(", ")) + ")";
        final Set<QNm> errors = errors(updates);
        QNm error = null;
        try (var updating = SirixQueryContext.createWithJsonStore(store)) {
          new Query(chain, query).evaluate(updating);
        } catch (final QueryException e) {
          error = e.getCode();
        }
        final String message = "seed " + seed + ", " + query + " over " + print(document);
        if (errors.isEmpty()) {
          assertEquals(null, error, message);
          if (!updates.stream().allMatch(JsonUpdatesModelTest::insertsNothing)) {
            revisions.add(changed(document, updates));
          }
        } else {
          refusals++;
          assertTrue(errors.contains(error), () -> message + ": " + errors);
        }
        assertEquals(String.valueOf(revisions.size()), run(chain, context, "sdb:revision(jn:doc('d','r'))"), message);
        assertEquals(print(revisions.getLast()), run(chain, context, "jn:doc('d','r')"), message);
        assertEquals(print(document), run(chain, context, "jn:doc('d','r'," + (base + 1) + ")"), message);
      }
    }
    assertTrue(refusals > QUERIES / 10 && revisions.size() > QUERIES / 4, "refused: " + refusals);
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter out = new StringWriter();
    try (var serializer = new StringSerializer(new PrintWriter(out))) {
      serializer.serialize(new Query(chain, query).evaluate(context));
    }
    return out.toString();
  }

  // ==== the model

  private static Object changed(final Object node, final List<Update> updates) {
    if (node instanceof Map<?, ?> object) {
      final Map<Object, Object> result = new LinkedHashMap<>();
      object.forEach((key, value) -> {
        if (find(updates, Kind.DELETE, node, key) == null) {
          final Update renaming = find(updates, Kind.RENAME, node, key);
          final Update replacement = find(updates, Kind.REPLACE, node, key);
          result.put(renaming == null
              ? key
              : renaming.content(),
              replacement == null
                  ? changed(value, updates)
                  : copy(replacement.content()));
        }
      });
      for (final Update update : updates) {
        if (update.kind() == Kind.INSERT && update.target() == node) {
          result.putAll((Map<?, ?>) copy(update.content()));
        }
      }
      return result;
    }
    if (node instanceof List<?> array) {
      final List<Object> result = new ArrayList<>();
      for (int i = 0; i < array.size(); i++) {
        for (final Update update : updates) {
          if (update.kind() == Kind.INSERT && update.target() == node && Integer.valueOf(i).equals(update.selector())) {
            result.add(copy(update.content()));
          }
        }
        if (find(updates, Kind.DELETE, node, i) == null) {
          final Update replacement = find(updates, Kind.REPLACE, node, i);
          result.add(replacement == null
              ? changed(array.get(i), updates)
              : copy(replacement.content()));
        }
      }
      for (final Update update : updates) {
        if (update.kind() == Kind.APPEND && update.target() == node) {
          result.add(copy(update.content()));
        }
      }
      return result;
    }
    return node;
  }

  private static Object copy(final Object node) {
    return changed(node, List.of());
  }

  private static @Nullable Update find(final List<Update> updates, final Kind kind, final Object target,
      final Object selector) {
    for (final Update update : updates) {
      if (update.kind() == kind && update.target() == target && selector.equals(update.selector())) {
        return update;
      }
    }
    return null;
  }

  /**
   * The errors of which the query has to raise one: the first of an update alone, else those of their
   * sum.
   */
  private static Set<QNm> errors(final List<Update> updates) {
    for (final Update update : updates) {
      final QNm error = error(update);
      if (error != null) {
        return Set.of(error);
      }
    }
    for (final Update update : updates) {
      if (update.kind() == Kind.REPLACE && count(updates, update) > 1) {
        return Set.of(ErrorCode.JSON_UPDATE_DUPLICATE_REPLACE);
      }
    }
    for (final Update update : updates) {
      if (update.kind() == Kind.RENAME && count(updates, update) > 1) {
        return Set.of(ErrorCode.JSON_UPDATE_DUPLICATE_RENAME);
      }
    }
    final Set<QNm> errors = new HashSet<>();
    for (final Update update : updates) {
      if (update.target() instanceof Map<?, ?> object) {
        final List<Object> inserted = new ArrayList<>();
        final List<Object> names = new ArrayList<>();
        for (final Object key : object.keySet()) {
          if (find(updates, Kind.DELETE, object, key) == null) {
            final Update renaming = find(updates, Kind.RENAME, object, key);
            names.add(renaming == null
                ? key
                : renaming.content());
          }
        }
        for (final Update insertion : updates) {
          if (insertion.kind() == Kind.INSERT && insertion.target() == object) {
            inserted.addAll(((Map<?, ?>) insertion.content()).keySet());
          }
        }
        if (Set.copyOf(inserted).size() < inserted.size()) {
          errors.add(ErrorCode.JSON_UPDATE_DUPLICATE_INSERT);
        }
        names.addAll(Set.copyOf(inserted));
        if (Set.copyOf(names).size() < names.size()) {
          errors.add(ErrorCode.JSON_UPDATE_DUPLICATE_KEY);
        }
      }
    }
    return errors;
  }

  private static long count(final List<Update> updates, final Update one) {
    return updates.stream()
                  .filter(other -> other.kind() == one.kind() && other.target() == one.target()
                      && one.selector().equals(other.selector()))
                  .count();
  }

  private static @Nullable QNm error(final Update update) {
    if (update.target() instanceof Map<?, ?> object) {
      if (update.kind() == Kind.APPEND) {
        return ErrorCode.JSON_UPDATE_TARGET_NOT_AN_OBJECT_OR_ARRAY;
      }
      if (update.kind() == Kind.INSERT) {
        return update.content() instanceof Map<?, ?>
            ? null
            : ErrorCode.JSON_UPDATE_CONTENT_NOT_AN_OBJECT;
      }
      return object.containsKey(update.selector())
          ? null
          : ErrorCode.JSON_UPDATE_SELECTOR_NOT_RESOLVED;
    }
    if (update.target() instanceof List<?> array) {
      return update.selector() instanceof Integer position && position >= array.size()
          ? ErrorCode.JSON_UPDATE_SELECTOR_NOT_RESOLVED
          : null;
    }
    return ErrorCode.JSON_UPDATE_TARGET_NOT_AN_OBJECT_OR_ARRAY;
  }

  // ==== the generator

  private static Update update(final Object document, final Random random) {
    final StringBuilder path = new StringBuilder("$d");
    final Object target = select(document, random, path, random.nextInt(25) == 0);
    final String to = path.toString();
    if (target instanceof List<?> array) {
      final int position = random.nextInt(array.size() + (random.nextInt(8) == 0
          ? 2
          : 0)
          + (array.isEmpty()
              ? 1
              : 0));
      return switch (random.nextInt(4)) {
        case 0 -> new Update(Kind.DELETE, target, position, null, "delete json " + to + "[" + position + "]");
        case 1 -> {
          final Content content = content(document, random);
          yield new Update(Kind.REPLACE, target, position, content.value(),
              "replace json value of " + to + "[" + position + "] with " + content.text());
        }
        case 2 -> {
          final Content content = content(document, random);
          final int before = Math.min(position, Math.max(array.size() - 1, 0));
          yield array.isEmpty()
              ? new Update(Kind.APPEND, target, null, content.value(), "append json " + content.text() + " into " + to)
              : new Update(Kind.INSERT, target, before, content.value(),
                  "insert json " + content.text() + " into " + to + " at position " + before);
        }
        default -> {
          final Content content = content(document, random);
          yield new Update(Kind.APPEND, target, null, content.value(), "append json " + content.text() + " into " + to);
        }
      };
    }
    final String key = target instanceof Map<?, ?> object && !object.isEmpty() && random.nextInt(12) != 0
        ? (String) List.copyOf(object.keySet()).get(random.nextInt(object.size()))
        : KEYS[random.nextInt(KEYS.length)];
    return switch (random.nextInt(target instanceof Map<?, ?>
        ? 4
        : 1)) {
      case 0 -> {
        final Content content = random.nextInt(8) == 0
            ? content(document, random)
            : new Content(new LinkedHashMap<>(Map.of(name(random), random.nextInt(100))), null);
        yield new Update(Kind.INSERT, target, null, content.value(), "insert json " + content.text() + " into " + to);
      }
      case 1 -> new Update(Kind.DELETE, target, key, null, "delete json " + to + "." + key);
      case 2 -> {
        final String name = name(random);
        yield new Update(Kind.RENAME, target, key, name, "rename json " + to + "." + key + " as \"" + name + "\"");
      }
      default -> {
        final Content content = content(document, random);
        yield new Update(Kind.REPLACE, target, key, content.value(),
            "replace json value of " + to + "." + key + " with " + content.text());
      }
    };
  }

  /** An object is inserted into an object member by member. */
  private static boolean insertsNothing(final Update update) {
    return update.kind() == Kind.INSERT && update.target() instanceof Map<?, ?>
        && update.content() instanceof Map<?, ?> members && members.isEmpty();
  }

  private static String name(final Random random) {
    return random.nextInt(6) == 0
        ? KEYS[random.nextInt(KEYS.length)]
        : "n" + random.nextInt(40);
  }

  private record Content(Object value, @Nullable String path) {
    String text() {
      return path == null
          ? print(value)
          : path;
    }
  }

  /** New content or, as often, a part of the document. */
  private static Content content(final Object document, final Random random) {
    if (random.nextBoolean()) {
      final StringBuilder path = new StringBuilder("$d");
      final Object value = select(document, random, path, random.nextBoolean());
      return new Content(value, path.toString());
    }
    return new Content(value(random, 2), null);
  }

  /** A random node of the document; unless {@code any}, an object or array. */
  private static Object select(final Object document, final Random random, final StringBuilder path,
      final boolean any) {
    Object node = document;
    while (random.nextInt(4) != 0) {
      final Object selector;
      final Object child;
      if (node instanceof Map<?, ?> object && !object.isEmpty()) {
        selector = List.copyOf(object.keySet()).get(random.nextInt(object.size()));
        child = object.get(selector);
      } else if (node instanceof List<?> array && !array.isEmpty()) {
        selector = random.nextInt(array.size());
        child = array.get((Integer) selector);
      } else {
        break;
      }
      if (!any && !(child instanceof Map<?, ?>) && !(child instanceof List<?>)) {
        continue;
      }
      path.append(selector instanceof Integer
          ? "[" + selector + "]"
          : "." + selector);
      node = child;
    }
    return node;
  }

  private static Object value(final Random random, final int depth) {
    return switch (random.nextInt(depth == 0
        ? 3
        : 6)) {
      case 0 -> random.nextInt(100);
      case 1 -> "s" + random.nextInt(10);
      case 2 -> random.nextBoolean();
      default -> container(random, depth);
    };
  }

  private static Object container(final Random random, final int depth) {
    final int size = random.nextInt(4);
    if (random.nextBoolean()) {
      final List<Object> array = new ArrayList<>();
      for (int i = 0; i < size; i++) {
        array.add(value(random, depth - 1));
      }
      return array;
    }
    final Map<String, Object> object = new LinkedHashMap<>();
    for (int i = 0; i < size; i++) {
      object.put(KEYS[random.nextInt(KEYS.length)], value(random, depth - 1));
    }
    return object;
  }

  private static int size(final Object node) {
    int size = 1;
    final Iterable<?> children = node instanceof Map<?, ?> object
        ? object.values()
        : node instanceof List<?> array
            ? array
            : List.of();
    for (final Object child : children) {
      size += size(child);
    }
    return size;
  }

  private static String print(final Object node) {
    if (node instanceof Map<?, ?> object) {
      return object.entrySet()
                   .stream()
                   .map(field -> "\"" + field.getKey() + "\":" + print(field.getValue()))
                   .collect(Collectors.joining(",", "{", "}"));
    }
    if (node instanceof List<?> array) {
      return array.stream().map(JsonUpdatesModelTest::print).collect(Collectors.joining(",", "[", "]"));
    }
    return node instanceof String
        ? "\"" + node + "\""
        : String.valueOf(node);
  }
}
