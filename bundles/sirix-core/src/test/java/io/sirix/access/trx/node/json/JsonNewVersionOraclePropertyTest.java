package io.sirix.access.trx.node.json;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.JsonDiffReplay;
import io.sirix.diff.JsonDiffReplay.Node;
import io.sirix.diff.JsonDiffReplay.Tree;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.replay.JsonReplayGraphValidator;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Example;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * New versions made from the version before by random edits: elements shift, fields change their
 * type or their name, subtrees move, repeat and become the document. The model is a plain JSON
 * tree; it knows no node keys and no matching.
 *
 * <p>
 * {@code JsonNewVersionPropertyTest} states the same requirements for documents that are
 * independent of each other. This one adds what only related documents reach, the resource options,
 * the indexes and an answer that is applied to the revision before.
 */
class JsonNewVersionOraclePropertyTest {

  private static final String RESOURCE = "resource";

  private static final List<String> NAMES =
      List.of("a", "b", "c", "Aa", "price1", "price2", "", "x y", "é", "a:b", "insert");

  private static final List<String> VALUES =
      List.of("1", "1.0", "1e2", "0", "-0.0", "-7", "12345678901234567890", "0.5", "\"\"", "\"x\"", "\"paid\"",
          "\"paid late\"", "\"é \\\"q\\\" \\\\ \\n\"", "true", "false", "null", "[]", "{}", "[[]]", "[{}]",
          "[[],[[1]],{}]", "{\"a\":1,\"b\":\"x\",\"c\":true}", "{\"Aa\":7}", "{\"Aa\":\"x\",\"b\":{}}", "[1,1,\"x\"]",
          "[{\"a\":1,\"b\":2},{\"a\":1,\"b\":3}]", "{\"a\":{\"a\":{\"a\":[{\"a\":[[null]]}]}}}");

  private enum Op {
    INSERT, REMOVE, REPLACE, MOVE, COPY, SWAP, RENAME, WRAP, WRAP_DOCUMENT, SUBTREE_AS_DOCUMENT
  }

  record Step(Op op, int target, int anchor, int value, String name) {
  }

  record Options(VersioningType versioning, HashType hash, boolean pathSummary, boolean deweyIds, boolean storeDiffs,
      int revisionsToRestore) {
  }

  // ------------------------------------------------------------------ generators

  @Provide
  Arbitrary<List<String>> versions() {
    final Arbitrary<Integer> number = Arbitraries.integers().between(0, 40);
    final Arbitrary<Step> step = Combinators.combine(
        Arbitraries.of(Op.INSERT, Op.INSERT, Op.INSERT, Op.REMOVE, Op.REPLACE, Op.REPLACE, Op.MOVE, Op.MOVE, Op.COPY,
            Op.SWAP, Op.RENAME, Op.WRAP, Op.WRAP_DOCUMENT, Op.SUBTREE_AS_DOCUMENT),
        number, number, number, Arbitraries.of(NAMES)).as(Step::new);
    final Arbitrary<List<Step>> steps = step.list().ofMaxSize(5);
    return Combinators.combine(Arbitraries.of(VALUES), step.list().ofMaxSize(12),
        steps.list().ofMinSize(1).ofMaxSize(7)).as((start, first, later) -> {
          final List<String> versions = new ArrayList<>();
          JsonElement document = apply(JsonParser.parseString(start), first);
          versions.add(document.toString());
          for (final List<Step> edits : later) {
            document = apply(document, edits);
            versions.add(document.toString());
          }
          return versions;
        });
  }

  @Provide
  Arbitrary<Options> options() {
    final Arbitrary<Boolean> either = Arbitraries.of(true, false);
    return Combinators.combine(Arbitraries.of(VersioningType.class), Arbitraries.of(HashType.class), either, either,
        either, Arbitraries.integers().between(2, 4)).as(Options::new);
  }

  private static JsonElement apply(final JsonElement document, final List<Step> steps) {
    JsonElement result = document.deepCopy();
    for (final Step step : steps) {
      result = apply(result, step);
    }
    return result;
  }

  private static JsonElement apply(final JsonElement document, final Step step) {
    final JsonElement value = JsonParser.parseString(VALUES.get(step.value() % VALUES.size()));
    final List<JsonElement> containers = new ArrayList<>();
    collect(document, containers);
    if (containers.isEmpty()) {
      return value;
    }
    final JsonElement target = containers.get(step.target() % containers.size());
    final List<Map.Entry<String, JsonElement>> children = children(target);
    final int child = children.isEmpty()
        ? -1
        : step.anchor() % children.size();
    switch (step.op()) {
      case INSERT -> insert(target, step.anchor(), step.name(), value);
      case REMOVE -> {
        if (child >= 0) {
          children.remove(child);
          setChildren(target, children);
        }
      }
      case REPLACE -> {
        if (child >= 0) {
          children.get(child).setValue(value);
          setChildren(target, children);
        }
      }
      case MOVE, COPY -> {
        if (child >= 0) {
          final Map.Entry<String, JsonElement> source = children.get(child);
          if (step.op() == Op.MOVE) {
            children.remove(child);
            setChildren(target, children);
          }
          final List<JsonElement> places = new ArrayList<>();
          collect(document, places);
          final String name = source.getKey() == null
              ? step.name()
              : source.getKey();
          insert(places.get(step.value() % places.size()), step.anchor(), name, source.getValue().deepCopy());
        }
      }
      case SWAP -> {
        if (child >= 0) {
          Collections.swap(children, child, step.value() % children.size());
          setChildren(target, children);
        }
      }
      case RENAME -> {
        if (child >= 0 && target instanceof JsonObject object && !object.has(step.name())) {
          children.set(child, new SimpleEntry<>(step.name(), children.get(child).getValue()));
          setChildren(target, children);
        }
      }
      case WRAP -> {
        if (child >= 0) {
          children.get(child).setValue(wrap(children.get(child).getValue(), step));
          setChildren(target, children);
        }
      }
      case WRAP_DOCUMENT -> {
        return wrap(document, step);
      }
      case SUBTREE_AS_DOCUMENT -> {
        return target;
      }
    }
    return document;
  }

  private static JsonElement wrap(final JsonElement value, final Step step) {
    if (step.value() % 2 == 0) {
      final JsonArray array = new JsonArray();
      array.add(value);
      return array;
    }
    final JsonObject object = new JsonObject();
    object.add(step.name(), value);
    return object;
  }

  private static void insert(final JsonElement target, final int position, final String name, final JsonElement value) {
    if (target instanceof JsonObject object && object.has(name)) {
      return;
    }
    final List<Map.Entry<String, JsonElement>> children = children(target);
    children.add(position % (children.size() + 1), new SimpleEntry<>(name, value));
    setChildren(target, children);
  }

  /** The objects and arrays of a document, in document order. */
  private static void collect(final JsonElement element, final List<JsonElement> containers) {
    if (element.isJsonObject() || element.isJsonArray()) {
      containers.add(element);
      children(element).forEach(child -> collect(child.getValue(), containers));
    }
  }

  private static List<Map.Entry<String, JsonElement>> children(final JsonElement container) {
    final List<Map.Entry<String, JsonElement>> children = new ArrayList<>();
    if (container instanceof JsonObject object) {
      object.entrySet().forEach(member -> children.add(new SimpleEntry<>(member.getKey(), member.getValue())));
    } else {
      container.getAsJsonArray().forEach(element -> children.add(new SimpleEntry<>(null, element)));
    }
    return children;
  }

  private static void setChildren(final JsonElement container, final List<Map.Entry<String, JsonElement>> children) {
    if (container instanceof JsonObject object) {
      List.copyOf(object.keySet()).forEach(object::remove);
      children.forEach(member -> object.add(member.getKey(), member.getValue()));
    } else {
      final JsonArray array = container.getAsJsonArray();
      while (!array.isEmpty()) {
        array.remove(array.size() - 1);
      }
      children.forEach(element -> array.add(element.getValue()));
    }
  }

  // ------------------------------------------------------------------ properties

  @Property(tries = 120)
  @Verifies("JAPI-118")
  @Verifies("JAPI-308")
  void everyVersionIsTheDocumentAndTheAnswerLeadsToIt(@ForAll("versions") final List<String> versions,
      @ForAll("options") final Options options) throws IOException {
    withDatabase(database -> {
      database.createResource(resource(RESOURCE, options));
      try (final var session = database.beginResourceSession(RESOURCE)) {
        store(session, versions, 0);
      }
    }, database -> {
      try (final var session = database.beginResourceSession(RESOURCE)) {
        checkContents(database, session, versions, 0);
      }
    });
  }

  @Example
  @Verifies("JAPI-118")
  void repeatedArrayValuesKeepDeweyOrder() throws IOException {
    everyVersionIsTheDocumentAndTheAnswerLeadsToIt(List.of("[[1]]", "[1,1,\"\",1]", "[\"\",1,1,\"\",1,\"\"]"),
        new Options(VersioningType.INCREMENTAL, HashType.ROLLING, true, true, false, 2));
  }

  /** The versions without a member that has an empty name, which no NAME index can hold today. */
  @Provide
  Arbitrary<List<String>> indexableVersions() {
    return versions().map(versions -> versions.stream().map(json -> json.replace("\"\":", "\"empty\":")).toList());
  }

  /**
   * The first revision holds no document. It declares the indexes, which each new version maintains.
   */
  @Property(tries = 80)
  @Verifies("JAPI-118")
  void everyIndexHoldsWhatAScanOfItsRevisionFinds(@ForAll("indexableVersions") final List<String> versions,
      @ForAll final VersioningType versioning, @ForAll final HashType hash) throws IOException {
    withDatabase(database -> {
      database.createResource(resource(RESOURCE, new Options(versioning, hash, true, false, true, 3)));
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx()) {
          JsonIdentityIndexOracle.declareNodeIndexes(writer);
          writer.commit();
        }
        store(session, versions, 1);
      }
    }, database -> {
      try (final var session = database.beginResourceSession(RESOURCE)) {
        for (int revision = 2; revision <= versions.size() + 1; revision++) {
          try (final var scanned = session.beginNodeReadOnlyTrx(revision);
              final var indexed = session.beginNodeReadOnlyTrx(revision)) {
            JsonIdentityIndexOracle.assertNodeIndexes(scanned, indexed);
          }
        }
        checkContents(database, session, versions, 1);
      }
    });
  }

  /** The root value of the first version moves into an array, where a later version removes it. */
  @Example
  @Verifies("JAPI-313")
  void aRootValueThatMovesAndGoesLeavesNoIndexEntry() throws IOException {
    everyIndexHoldsWhatAScanOfItsRevisionFinds(
        List.of("1", "[1,1e2]", "{\"insert\":[1,1e2]}", "[1,1,1,1e2]", "[1,1,1,1e2]", "{\"x y\":\"\"}"),
        VersioningType.SLIDING_SNAPSHOT, HashType.ROLLING);
    everyIndexHoldsWhatAScanOfItsRevisionFinds(
        List.of("\"paid\"", "1e2", "1e2", "[1e2]", "{\"insert\":[1e2]}", "[1e2,1,1]", "[1e2,1,1]", "{\"x y\":\"\"}"),
        VersioningType.SLIDING_SNAPSHOT, HashType.ROLLING);
  }

  private interface Work {
    void on(Database<JsonResourceSession> database) throws IOException;
  }

  /** Runs {@code first}, then {@code second} on a database that was closed and left every cache. */
  private static void withDatabase(final Work first, final Work second) throws IOException {
    final Path directory = Files.createTempDirectory("new-version-oracle");
    final Path path = directory.resolve("database");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        first.on(database);
      }
      Databases.clearGlobalCaches();
      try (final var database = Databases.openJsonDatabase(path)) {
        second.on(database);
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static ResourceConfiguration resource(final String name, final Options options) {
    return ResourceConfiguration.newBuilder(name)
                                .versioningApproach(options.versioning())
                                .maxNumberOfRevisionsToRestore(options.revisionsToRestore())
                                .hashType(options.hash())
                                .buildPathSummary(options.pathSummary())
                                .useDeweyIDs(options.deweyIds())
                                .storeDiffs(options.storeDiffs())
                                .build();
  }

  /** @param earlier the number of revisions before the first version */
  private static void store(final JsonResourceSession session, final List<String> versions, final int earlier) {
    Tree before = null;
    for (int i = 0; i < versions.size(); i++) {
      final int revision = earlier + i + 1;
      final String answer = JsonNewVersion.store(session, versions.get(i));
      assertEquals(revision, session.getMostRecentRevisionNumber());
      final Tree after = JsonDiffReplay.read(session, revision);
      if (before != null) {
        assertEquals(new BasicJsonDiff("database").generateDiff(session, revision - 1, revision), answer);
        JsonDiffReplay.assertYields(before, after, JsonDiffReplay.operations(answer), true);
        assertFieldsKept(before.document(), after.document(), after);
      }
      before = after;
    }
  }

  /** JAPI-308, rules 1 and 2, for each object and for the document. */
  private static void assertFieldsKept(final Node old, final Node now, final Tree after) {
    if ("document".equals(old.type())) {
      final Node oldRoot = old.children().getFirst();
      final Node newRoot = now.children().getFirst();
      if (oldRoot.type().equals(newRoot.type()) && List.of("object", "array").contains(oldRoot.type())) {
        assertEquals(oldRoot.key(), newRoot.key(), "the root is kept");
      }
    }
    for (final Node child : old.children()) {
      if ("object".equals(old.type()) && now != null) {
        for (final Node member : now.children()) {
          if (member.name().equals(child.name()) && member.type().equals(child.type())) {
            assertEquals(child.key(), member.key(), () -> "member '" + child.name() + "' of " + old + " -> " + now);
          }
        }
      }
      final Node kept = after.node(child.key());
      assertFieldsKept(child, kept != null && kept.type().equals(child.type())
          ? kept
          : null, after);
    }
  }

  private static void checkContents(final Database<JsonResourceSession> database, final JsonResourceSession session,
      final List<String> versions, final int earlier) {
    for (int i = 0; i < versions.size(); i++) {
      final int revision = earlier + i + 1;
      final String text = text(session, revision);
      assertEquals(canonical(versions.get(i)), canonical(text), "revision " + revision);
      assertEquals(textOfAFreshInsert(database, "fresh-" + i, versions.get(i)), text, "revision " + revision);
      try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
        JsonReplayGraphValidator.validate(reader);
      }
    }
  }

  /** What the database serves when the same text is simply inserted, spelling of numbers included. */
  private static String textOfAFreshInsert(final Database<JsonResourceSession> database, final String name,
      final String document) {
    database.createResource(ResourceConfiguration.newBuilder(name).build());
    try (final var session = database.beginResourceSession(name)) {
      try (final var writer = session.beginNodeTrx()) {
        new JsonShredder.Builder(writer, JsonShredder.createStringReader(document),
            InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
      }
      return text(session, 1);
    }
  }

  private static String text(final JsonResourceSession session, final int revision) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(session, text, revision).build().call();
    return text.toString();
  }

  /** The document with one spelling for each number and string; the order of members is kept. */
  private static String canonical(final String json) {
    final StringBuilder out = new StringBuilder();
    write(JsonParser.parseString(json), out);
    return out.toString();
  }

  private static void write(final JsonElement element, final StringBuilder out) {
    if (element.isJsonObject() || element.isJsonArray()) {
      out.append(element.isJsonObject()
          ? "{"
          : "[");
      for (final Map.Entry<String, JsonElement> child : children(element)) {
        out.append(child.getKey()).append('=');
        write(child.getValue(), out);
        out.append(';');
      }
      out.append('}');
    } else if (element.isJsonPrimitive() && element.getAsJsonPrimitive().isNumber()) {
      final BigDecimal number = new BigDecimal(element.getAsString());
      out.append(number.signum() == 0
          ? "0"
          : number.stripTrailingZeros().toPlainString());
    } else {
      out.append(element);
    }
  }

  // ------------------------------------------------------------------ one changed field in an array

  /** Orders with the same names. Values repeat, so that orders resemble each other. */
  @Provide
  Arbitrary<List<List<Integer>>> orders() {
    return Arbitraries.integers()
                      .between(2, 6)
                      .flatMap(fields -> Arbitraries.integers()
                                                    .between(0, 3)
                                                    .list()
                                                    .ofSize(fields)
                                                    .list()
                                                    .ofMinSize(1)
                                                    .ofMaxSize(6));
  }

  @Property(tries = 80)
  @Verifies("JAPI-308")
  void oneChangedFieldOfAnOrderIsOneUpdate(@ForAll("orders") final List<List<Integer>> orders, @ForAll final int which,
      @ForAll final int field) throws IOException {
    final int order = Math.floorMod(which, orders.size());
    final int changed = Math.floorMod(field, orders.getFirst().size());
    final List<List<Integer>> next = new ArrayList<>();
    orders.forEach(values -> next.add(new ArrayList<>(values)));
    next.get(order).set(changed, 9);
    withDatabase(database -> {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        JsonNewVersion.store(session, orders(orders));
        final Tree before = JsonDiffReplay.read(session, 1);
        final String answer = JsonNewVersion.store(session, orders(next));
        final Node old = before.document().children().getFirst().children().get(order).children().get(changed);
        final JsonArray operations = JsonDiffReplay.operations(answer);
        assertEquals(1, operations.size(), answer);
        assertTrue(operations.get(0).getAsJsonObject().has("update"), answer);
        assertEquals(old.key(),
            operations.get(0).getAsJsonObject().getAsJsonObject("update").get("nodeKey").getAsLong());
      }
    }, _ -> {
    });
  }

  private static String orders(final List<List<Integer>> orders) {
    final JsonArray array = new JsonArray();
    for (final List<Integer> values : orders) {
      final JsonObject object = new JsonObject();
      for (int i = 0; i < values.size(); i++) {
        object.addProperty("field" + (char) ('a' + i) + "x".repeat(i * 3), values.get(i));
      }
      array.add(object);
    }
    return array.toString();
  }
}
