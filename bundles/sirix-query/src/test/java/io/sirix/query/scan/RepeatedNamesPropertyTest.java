/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.translator.Translator;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.JsonPathText;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.translator.SirixPipelineStrategy;
import io.sirix.query.compiler.translator.SirixTranslator;
import io.sirix.query.function.sdb.explain.QueryPlan;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.statistics.Statistics;
import net.jqwik.api.statistics.StatisticsCollector;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-940: of the members of one name only the first one counts, whatever answers.
 *
 * <p>
 * The documents hold repeated names at every depth, and later revisions insert members in front of,
 * between and behind the old ones, remove members and go back to older revisions. The oracle is a
 * plain list of members that knows nothing of the engine.
 */
@Verifies("QRY-940")
final class RepeatedNamesPropertyTest {

  private static final List<String> NAMES = List.of("a", "b", "c");
  private static final int QUERIES = 12;

  /** What answers a path. */
  enum Route {
    PATH, PATH_OF_ONE_PATH, NAME, CAS
  }

  private record Member(String name, Object value) {
  }

  /** The members of an object in the order of the document. */
  private record Members(List<Member> list) {
  }

  /** One step: the member of a name, or where the name is null, one element or all of them. */
  private record Step(@Nullable String name, @Nullable Integer position) {
    @Override
    public String toString() {
      return name != null
          ? "." + name
          : position == null
              ? "[]"
              : "[" + position + "]";
    }
  }

  @Property(tries = 200, shrinking = ShrinkingMode.BOUNDED)
  @Label("a repeated name gives its first member, by the scan and by every index, in every revision")
  void onlyTheFirstMemberCounts(@ForAll final long seed, @ForAll final Route route,
      @ForAll final VersioningType versioning, @ForAll final boolean deweyIDs) throws IOException {
    final StatisticsCollector answers = Statistics.label("the answers");
    final Random random = new Random(seed);
    final var directory = Files.createTempDirectory("sirix-repeated-names-");
    final var databasePath = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try {
      final List<Object> revisions;
      final List<Step> indexed = new ArrayList<>();
      try (var database = Databases.openJsonDatabase(databasePath)) {
        revisions = store(database, random, route, indexed, versioning, deweyIDs);
      }
      try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        final CompileChain plain = new ScanningChain();
        for (int revision = 1; revision <= revisions.size(); revision++) {
          final Object content = revisions.get(revision - 1);
          answers.collect("a revision");
          assertEquals(print(content), run(plain, context, "[jn:doc('d','r'," + revision + ")]"),
              "revision " + revision + " of " + revisions.stream().map(RepeatedNamesPropertyTest::print).toList());
          for (int i = 0; i < QUERIES; i++) {
            final List<Step> path = random.nextInt(3) == 0
                ? indexed
                : randomPath(content, random);
            final String text = "jn:doc('d','r'," + revision + ")" + steps(path);
            final List<Object> expected = answer(content, path);
            final String message = text + " with " + route + " over " + print(content);
            check(plain, context, text, expected, true, "the scan: " + message);
            final boolean isServed = QueryPlan.explain(text, store, context.getNodeStore()).indexType() != null;
            final boolean isHidden = expected.size() != answerWithEveryMember(content, path).size();
            if (isServed && hidesWhatTheLookupCannotSee(content, path)) {
              answers.collect("a gap of QRY-940");
              continue;
            }
            answers.collect((isServed
                ? route.name()
                : "scan")
                + (isHidden
                    ? " with a hidden member"
                    : ""));
            check(chain, context, text, expected, deweyIDs || revision == 1, message);
          }
        }
      }
    } finally {
      Databases.removeDatabase(databasePath);
    }
    answers.coverage(all -> {
      all.check("PATH with a hidden member").count(count -> count > 40);
      all.check("PATH_OF_ONE_PATH with a hidden member").count(count -> count > 2);
      all.check("NAME with a hidden member").count(count -> count > 30);
      all.check("PATH").count(count -> count > 50);
      all.check("NAME").count(count -> count > 50);
    });
  }

  /** The items themselves, their number, whether there are any, and their sum if they are numbers. */
  private static void check(final CompileChain chain, final SirixQueryContext context, final String path,
      final List<Object> expected, final boolean isOrdered, final String message) {
    assertEquals(String.valueOf(expected.size()), run(chain, context, "count(" + path + ")"), "count of " + message);
    assertEquals(String.valueOf(!expected.isEmpty()), run(chain, context, "exists(" + path + ")"),
        "exists of " + message);
    if (!expected.isEmpty() && expected.stream().allMatch(Integer.class::isInstance)) {
      assertEquals(String.valueOf(expected.stream().mapToInt(Integer.class::cast).sum()),
          run(chain, context, "sum(" + path + ")"), "sum of " + message);
    }
    final List<String> items = new ArrayList<>(expected.stream().map(RepeatedNamesPropertyTest::print).toList());
    final List<String> actual = new ArrayList<>(QryRows.unsortedTexts(new Query(chain, path).execute(context)));
    if (items.size() == 1 && expected.getFirst() instanceof List<?> elements && !actual.equals(items)) {
      // One item is its own sequence, and an array gives its elements to an iteration.
      items.clear();
      elements.forEach(element -> items.add(print(element)));
    }
    if (!isOrdered) {
      items.sort(null);
      actual.sort(null);
    }
    assertEquals(items, actual, message);
  }

  private static String run(final CompileChain chain, final SirixQueryContext context, final String query) {
    try {
      return String.join(" ", QryRows.unsortedTexts(new Query(chain, query).execute(context)));
    } catch (final QueryException e) {
      return "error " + e.getCode();
    }
  }

  /** Sirix's expressions behind the optimizer of the library, which knows no index. */
  private static final class ScanningChain extends CompileChain {
    @Override
    protected Translator getTranslator(final Map<QNm, Str> options) {
      return new SirixTranslator(options, new SirixPipelineStrategy());
    }
  }

  // ---------------------------------------------------------------------------- the oracle

  private static List<Object> answer(final Object document, final List<Step> path) {
    return answer(document, path, 1);
  }

  /** What a lookup gives that does not look for an earlier member of the same name. */
  private static List<Object> answerWithEveryMember(final Object document, final List<Step> path) {
    return answer(document, path, Integer.MAX_VALUE);
  }

  private static List<Object> answer(final Object document, final List<Step> path, final int membersOfOneName) {
    List<Object> items = List.of(document);
    for (final Step step : path) {
      final List<Object> next = new ArrayList<>();
      for (final Object item : items) {
        if (step.name() != null && item instanceof Members object) {
          object.list()
                .stream()
                .filter(member -> member.name().equals(step.name()))
                .limit(membersOfOneName)
                .forEach(member -> next.add(member.value()));
        } else if (step.name() == null && item instanceof List<?> array) {
          final Integer position = step.position();
          if (position == null) {
            next.addAll(array);
          } else if (position < array.size()) {
            next.add(array.get(position));
          }
        }
      }
      items = next;
    }
    return items;
  }

  /**
   * The gaps of QRY-940. A lookup by path or name sees the members of the last name. It does not see
   * that a name in front of it is repeated, nor that a member which is no array hides an array whose
   * elements the path selects.
   */
  private static boolean hidesWhatTheLookupCannotSee(final Object document, final List<Step> path) {
    int end = path.size();
    final boolean isOfElements = path.getLast().name() == null;
    while (end > 0 && path.get(end - 1).name() == null) {
      end--;
    }
    for (int step = 0; step < end; step++) {
      final String name = path.get(step).name();
      if (name == null) {
        continue;
      }
      for (final Object item : classOf(document, path.subList(0, step))) {
        if (!(item instanceof Members object)) {
          continue;
        }
        final List<Member> members = object.list().stream().filter(member -> member.name().equals(name)).toList();
        if (members.size() > 1 && (step < end - 1
            || (isOfElements && (end < path.size() - 1 || !(members.getFirst().value() instanceof List<?>))))) {
          return true;
        }
      }
    }
    return false;
  }

  /** Every node with the names and arrays of the path, whatever its position and its namesakes. */
  private static List<Object> classOf(final Object document, final List<Step> path) {
    return answerWithEveryMember(document, path.stream().map(step -> new Step(step.name(), null)).toList());
  }

  private static String steps(final List<Step> path) {
    return path.stream().map(Step::toString).collect(Collectors.joining());
  }

  private static String print(final Object value) {
    if (value instanceof Members object) {
      return object.list()
                   .stream()
                   .map(member -> "\"" + member.name() + "\":" + print(member.value()))
                   .collect(Collectors.joining(",", "{", "}"));
    }
    if (value instanceof List<?> array) {
      return array.stream().map(RepeatedNamesPropertyTest::print).collect(Collectors.joining(",", "[", "]"));
    }
    return String.valueOf(value);
  }

  // ------------------------------------------------------------- documents, changes and paths

  private static Object randomValue(final int depth, final Random random) {
    final int kind = depth == 0
        ? 0
        : random.nextInt(5);
    if (kind < 2) {
      return random.nextInt(10);
    }
    if (kind == 2) {
      return randomArray(depth - 1, random);
    }
    final Members object = new Members(new ArrayList<>());
    final int size = random.nextInt(5);
    for (int i = 0; i < size; i++) {
      object.list().add(new Member(NAMES.get(random.nextInt(NAMES.size())), randomValue(depth - 1, random)));
    }
    return object;
  }

  private static List<Object> randomArray(final int depth, final Random random) {
    final List<Object> array = new ArrayList<>();
    final int size = random.nextInt(4);
    for (int i = 0; i < size; i++) {
      array.add(randomValue(depth, random));
    }
    return array;
  }

  private static Object copy(final Object value) {
    if (value instanceof Members object) {
      return new Members(object.list()
                               .stream()
                               .map(member -> new Member(member.name(), copy(member.value())))
                               .collect(Collectors.toCollection(ArrayList::new)));
    }
    return value instanceof List<?> array
        ? array.stream().map(RepeatedNamesPropertyTest::copy).collect(Collectors.toCollection(ArrayList::new))
        : value;
  }

  /** The steps to a random node; now and then all elements in place of one. */
  private static List<Step> randomPath(final Object document, final Random random) {
    final List<Step> path = new ArrayList<>();
    Object node = document;
    while (true) {
      if (node instanceof Members object && !object.list().isEmpty()) {
        final Member member = object.list().get(random.nextInt(object.list().size()));
        path.add(new Step(member.name(), null));
        node = member.value();
      } else if (node instanceof List<?> array && !array.isEmpty()) {
        final int at = random.nextInt(array.size());
        path.add(new Step(null, random.nextInt(4) == 0
            ? at
            : null));
        node = array.get(at);
      } else {
        break;
      }
      if (random.nextInt(4) == 0) {
        break;
      }
    }
    if (path.isEmpty() || random.nextInt(12) == 0) {
      path.add(new Step(NAMES.get(random.nextInt(NAMES.size())), null));
    }
    return path;
  }

  /** Stores a document with its index, changes it, and returns the content of every revision. */
  private static List<Object> store(final Database<JsonResourceSession> database, final Random random,
      final Route route, final List<Step> indexed, final VersioningType versioning, final boolean deweyIDs) {
    final List<Object> revisions = new ArrayList<>();
    database.createResource(
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).useDeweyIDs(deweyIDs).build());
    try (var session = database.beginResourceSession("r"); var writer = session.beginNodeTrx()) {
      final List<Object> records = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        records.add(randomValue(3, random));
      }
      Object document = random.nextInt(4) == 0
          ? new Members(new ArrayList<>(List.of(new Member("a", records.get(0)), new Member("b", records.get(1)),
              new Member("a", records.get(2)))))
          : records;
      indexed.addAll(randomPath(document, random));
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(print(document)), JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(route, indexed), writer);
      writer.commit();
      revisions.add(copy(document));
      final int changes = random.nextInt(4);
      for (int i = 0; i < changes; i++) {
        if (random.nextInt(4) == 0) {
          final int revision = 1 + random.nextInt(revisions.size());
          writer.revertTo(revision);
          document = copy(revisions.get(revision - 1));
        }
        change(document, writer, random);
        change(document, writer, random);
        writer.commit();
        revisions.add(copy(document));
      }
    }
    return revisions;
  }

  private static Set<IndexDef> definitions(final Route route, final List<Step> indexed) {
    return switch (route) {
      case PATH -> Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON));
      case PATH_OF_ONE_PATH -> Set
                                  .of(IndexDefs.createPathIdxDef(
                                      Set.of(JsonPathText.parse(indexed.stream()
                                                                       .map(step -> step.name() == null
                                                                           ? "/[]"
                                                                           : "/" + step.name())
                                                                       .collect(Collectors.joining()))),
                                      0, IndexDef.DbType.JSON));
      case NAME -> Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON));
      case CAS -> new HashSet<>(Set.of(IndexDefs.createCASIdxDef(false, Type.INR, Set.of(), 0, IndexDef.DbType.JSON)));
    };
  }

  /** Inserts or removes one member or element, in the model and at the same place of the store. */
  @SuppressWarnings("unchecked")
  private static void change(final Object document, final JsonNodeTrx writer, final Random random) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    Object container = document;
    while (true) {
      final boolean isObject = container instanceof Members;
      final List<Object> children = isObject
          ? (List<Object>) (List<?>) ((Members) container).list()
          : (List<Object>) container;
      final int at = children.isEmpty()
          ? -1
          : random.nextInt(children.size());
      if (at >= 0) {
        final Object child = children.get(at) instanceof Member member
            ? member.value()
            : children.get(at);
        if (!(child instanceof Integer) && random.nextInt(4) != 0) {
          moveToChild(writer, at);
          container = child;
          continue;
        }
      }
      if (at >= 0 && random.nextInt(3) == 0) {
        moveToChild(writer, at);
        writer.remove();
        children.remove(at);
        return;
      }
      final Object value = isObject
          ? randomValue(random.nextInt(2), random)
          : new Members(new ArrayList<>(List.of(new Member(NAMES.get(random.nextInt(NAMES.size())), 1))));
      final Object child = isObject
          ? new Member(NAMES.get(random.nextInt(NAMES.size())), value)
          : value;
      final String text = child instanceof Member member
          ? "{\"" + member.name() + "\":" + print(value) + "}"
          : print(value);
      final var skipRoot = isObject
          ? JsonNodeTrx.SkipRootToken.YES
          : JsonNodeTrx.SkipRootToken.NO;
      final var reader = JsonShredder.createStringReader(text);
      if (at >= 0 && value instanceof Integer && random.nextInt(4) != 0) {
        moveToChild(writer, at);
        writer.insertSubtreeAsRightSibling(reader, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.NO, skipRoot);
        children.add(at + 1, child);
      } else {
        writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.NO, skipRoot);
        children.addFirst(child);
      }
      return;
    }
  }

  private static void moveToChild(final JsonNodeTrx writer, final int at) {
    writer.moveToFirstChild();
    for (int i = 0; i < at; i++) {
      writer.moveToRightSibling();
    }
  }
}
