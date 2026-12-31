/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The paths of all items of random documents, in every revision and asked for in any order, against
 * a tree that knows its members and positions (QRY-930, QRY-931).
 */
final class StoredItemPathPropertyTest {

  private static final String DATABASE = "paths";

  private static final List<String> NAMES = List.of("a", "b", "", "x y", "12", "[]");

  private static final int UPDATES = 4;

  /** A value; its key is the one the store gives it, in the order of the text. */
  private static final class Value {
    private final boolean array;
    private final boolean object;
    private final List<String> names = new ArrayList<>();
    private final List<Value> children = new ArrayList<>();
    private long key;

    private Value(final boolean array, final boolean object) {
      this.array = array;
      this.object = object;
    }

    private static Value random(final Random random, final int depth) {
      final int kind = random.nextInt(depth == 0
          ? 1
          : 4);
      final Value value = new Value(kind == 1 || kind == 2, kind == 3);
      if (value.object) {
        for (final String name : NAMES) {
          if (random.nextInt(3) == 0) {
            value.names.add(name);
            value.children.add(random(random, depth - 1));
          }
        }
      } else if (value.array) {
        for (int i = random.nextInt(5); i > 0; i--) {
          value.children.add(random(random, depth - 1));
        }
      }
      return value;
    }

    private long number(final long first) {
      key = first;
      long next = first + 1;
      for (final Value child : children) {
        next = child.number(next);
      }
      return next;
    }

    private String text() {
      final List<String> parts = new ArrayList<>();
      for (int i = 0; i < children.size(); i++) {
        parts.add((object
            ? "\"" + names.get(i) + "\":"
            : "") + children.get(i).text());
      }
      return object
          ? "{" + String.join(",", parts) + "}"
          : array
              ? "[" + String.join(",", parts) + "]"
              : "1";
    }

    private void collect(final String path, final List<Value> values, final List<String> paths) {
      values.add(this);
      final String own = path + (array
          ? "/[]"
          : "");
      // An empty name is written as two quotes in front of another step only (CONF-116).
      final String shown = path.endsWith("/") && array
          ? path + ".\"\"/[]"
          : own;
      paths.add(shown.isEmpty()
          ? "null"
          : "\"" + shown.replace("\"", "\\\"") + "\"");
      final String above = path.endsWith("/")
          ? path + ".\"\""
          : path;
      for (int i = 0; i < children.size(); i++) {
        children.get(i)
                .collect(above + "/" + (object
                    ? names.get(i)
                    : "[" + i + "]"), values, paths);
      }
    }
  }

  @Provide
  Arbitrary<Long> seeds() {
    return Arbitraries.longs();
  }

  @Property(tries = 24, shrinking = ShrinkingMode.BOUNDED)
  @Verifies("QRY-931")
  void everyItemKnowsItsPlace(@ForAll("seeds") final long seed) throws Exception {
    for (final VersioningType versioning : VersioningType.values()) {
      final Path directory = Files.createTempDirectory("item-paths");
      final QryFixture fixture = new QryFixture(directory, DATABASE, versioning, null, true);
      try {
        check(fixture, new Random(seed));
      } finally {
        fixture.drop();
        delete(directory);
      }
    }
  }

  private static void check(final QryFixture fixture, final Random random) throws Exception {
    final Value root = new Value(true, false);
    for (int i = 1 + random.nextInt(4); i > 0; i--) {
      root.children.add(Value.random(random, 3));
    }
    long nextKey = root.number(1);
    fixture.store("d.jn", root.text());

    final List<String> questions = new ArrayList<>();
    final List<String> answers = new ArrayList<>();
    ask(root, 1, questions, answers);
    for (int revision = 2; revision < 2 + UPDATES; revision++) {
      final List<Value> values = new ArrayList<>();
      root.collect("", values, new ArrayList<>());
      values.removeIf(value -> !value.array);
      final Value target = values.get(random.nextInt(values.size()));
      final String array = "sdb:select-item(jn:doc('" + DATABASE + "','d.jn'), " + target.key + ")";
      if (!target.children.isEmpty() && random.nextInt(3) == 0) {
        final int position = random.nextInt(target.children.size());
        target.children.remove(position);
        QryRows.update(fixture, "delete json " + array + "[" + position + "]");
      } else {
        final int position = random.nextInt(target.children.size() + 1);
        final Value value = Value.random(random, 2);
        nextKey = value.number(nextKey);
        target.children.add(position, value);
        QryRows.update(fixture, "insert json " + value.text() + " into " + array + " at position " + position);
      }
      ask(root, revision, questions, answers);
    }

    final List<Integer> order = new ArrayList<>();
    for (int i = 0; i < questions.size(); i++) {
      order.add(i);
    }
    final int way = random.nextInt(3);
    if (way == 0) {
      Collections.shuffle(order, random);
    } else if (way == 1) {
      Collections.reverse(order);
    }
    final List<String> asked = new ArrayList<>();
    final List<String> expected = new ArrayList<>();
    for (final int question : order) {
      asked.add(questions.get(question));
      expected.add(answers.get(question));
    }
    // The items are bound first, so that each path is asked with the cursor on another item.
    Collections.sort(expected);
    assertEquals(expected,
        QryRows.interpreter(fixture,
            "for $i in (" + String.join(",", asked) + ") return [sdb:revision($i),sdb:nodekey($i),sdb:path($i)]"),
        root.text());
  }

  private static void ask(final Value root, final int revision, final List<String> questions,
      final List<String> answers) {
    final List<Value> values = new ArrayList<>();
    final List<String> paths = new ArrayList<>();
    root.collect("", values, paths);
    for (int i = 0; i < values.size(); i++) {
      final Value value = values.get(i);
      answers.add("[" + revision + "," + value.key + "," + paths.get(i) + "]");
      questions.add("sdb:select-item(jn:doc('" + DATABASE + "','d.jn'," + revision + "), " + value.key + ")");
    }
  }

  private static void delete(final Path directory) throws IOException {
    try (Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(file);
      }
    }
  }
}
