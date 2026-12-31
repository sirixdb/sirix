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
import io.brackit.query.util.path.Path;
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
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.statistics.Statistics;
import net.jqwik.api.statistics.StatisticsCollector;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-940 on random documents: with an index of any kind, a path and a filter give what they give
 * without one, in every revision. The queries follow paths that the document has, so that most of
 * them find something. Where the scan ends with an error, a plain model of the document says which
 * items belong to the answer.
 */
@Verifies("QRY-940")
final class IndexAnswersPropertyTest {

  private static final int QUERIES = 14;

  private static final List<String> OPERATORS =
      List.of("eq", "lt", "le", "gt", "ge", "=", "<", "<=", ">", ">=", "ne", "!=");

  private static final List<String> LOWER_BOUNDS = List.of("gt", "ge", ">", ">=");

  private static final List<String> UPPER_BOUNDS = List.of("lt", "le", "<", "<=");

  /** The indexes of a document. */
  enum Indexes {
    CAS, CAS_OF_EVERY_PATH, PATH, PATH_OF_ONE_PATH, NAME, EVERY_KIND
  }

  /**
   * One step: a member name, or a position where the name is null; {@code []} is no position at all.
   */
  private record Step(@Nullable String name, @Nullable Integer position) {
    @Override
    public String toString() {
      return name == null
          ? "[" + (position == null
              ? ""
              : position) + "]"
          : name.contains(" ")
              ? ".\"" + name + "\""
              : "." + name;
    }
  }

  @Provide
  Arbitrary<Object> documents() {
    return Arbitraries.oneOf(StoredJson.documents(), StoredJson.alikeRecords());
  }

  @Provide
  Arbitrary<Object> alikeRecords() {
    return StoredJson.alikeRecords();
  }

  @Property(tries = 150, shrinking = ShrinkingMode.BOUNDED)
  @Label("with an index, paths and filters answer as without it, in every revision")
  void anIndexAnswersLikeTheScan(@ForAll("documents") final Object document, @ForAll final long seed,
      @ForAll final Indexes indexes, @ForAll final VersioningType versioning, @ForAll final boolean deweyIDs)
      throws Exception {
    compareWithScan(document, new Random(seed), indexes, versioning, deweyIDs, false);
  }

  @Property(tries = 150, shrinking = ShrinkingMode.BOUNDED)
  @Label("a filter over records of one shape selects the same items with a CAS index, in every revision")
  void aCASIndexSelectsWhatTheScanSelects(@ForAll("alikeRecords") final Object document, @ForAll final long seed,
      @ForAll final VersioningType versioning, @ForAll final boolean deweyIDs) throws Exception {
    compareWithScan(document, new Random(seed), Indexes.CAS, versioning, deweyIDs, true);
  }

  private static void compareWithScan(final Object document, final Random random, final Indexes indexes,
      final VersioningType versioning, final boolean deweyIDs, final boolean isFilter) throws IOException {
    final StatisticsCollector served = Statistics.label("the index that serves");
    final var directory = Files.createTempDirectory("sirix-index-answers-");
    final var databasePath = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try {
      final List<Object> revisions;
      try (var database = Databases.openJsonDatabase(databasePath)) {
        revisions = store(database, document, random, indexes, versioning, deweyIDs);
      }
      try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        final CompileChain plain = new ScanningChain();
        for (int revision = 1; revision <= revisions.size(); revision++) {
          final Object content = revisions.get(revision - 1);
          for (int i = 0; i < QUERIES; i++) {
            final RandomQuery query = new RandomQuery(content, random, isFilter);
            final String text = query.text("jn:doc('d','r'," + revision + ")");
            final List<String> expected = rows(plain, context, text);
            final List<String> actual = rows(indexed, context, text);
            served.collect(String.valueOf(QueryPlan.explain(text, store, context.getNodeStore()).indexType()));
            compare(query, expected, actual, deweyIDs || revision == 1,
                text + " with " + indexes + " over " + StoredJson.print(content));
          }
        }
      }
    } finally {
      Databases.removeDatabase(databasePath);
    }
    served.coverage(queries -> {
      queries.check("CAS")
             .count(count -> count > (isFilter
                 ? 1_000
                 : 100));
      queries.check("PATH").count(count -> isFilter || count > 200);
      queries.check("NAME").count(count -> isFilter || count > 100);
    });
  }

  /** Sirix's expressions behind the optimizer of the library, which knows no index. */
  private static final class ScanningChain extends CompileChain {
    @Override
    protected Translator getTranslator(final Map<QNm, Str> options) {
      return new SirixTranslator(options, new SirixPipelineStrategy());
    }
  }

  private static void compare(final RandomQuery query, final List<String> expected, final List<String> actual,
      final boolean isOrdered, final String message) {
    if (expected.getFirst().startsWith(QryRows.ERROR)) {
      // If two items cause an error, either may be reported.
      if (!actual.getFirst().startsWith(QryRows.ERROR)) {
        // The index may answer without the item that causes the error, never with it.
        assertEquals(sorted(query.modelAnswer()), sorted(actual.subList(1, actual.size())), message);
      }
    } else if (isOrdered) {
      assertEquals(expected, actual, message);
    } else {
      assertEquals(sorted(expected), sorted(actual), message);
    }
  }

  private static List<String> sorted(final List<String> rows) {
    return rows.stream().sorted().toList();
  }

  /** The rows of the answer behind the word {@code rows}, or one row for an error. */
  private static List<String> rows(final CompileChain chain, final SirixQueryContext context, final String query) {
    try {
      // An array gives its elements to an iteration, so every item is wrapped.
      final List<String> rows =
          QryRows.unsortedTexts(new Query(chain, "for $x in (" + query + ") return [$x]").execute(context));
      rows.addFirst("rows");
      return rows;
    } catch (final QueryException e) {
      return List.of(QryRows.ERROR + e.getCode());
    }
  }

  /** Stores the document with its indexes and changes it; returns the content of every revision. */
  private static List<Object> store(final Database<JsonResourceSession> database, final Object document,
      final Random random, final Indexes indexes, final VersioningType versioning, final boolean deweyIDs) {
    final List<Object> revisions = new ArrayList<>();
    database.createResource(
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).useDeweyIDs(deweyIDs).build());
    try (var session = database.beginResourceSession("r"); var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(StoredJson.print(document)),
          JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber())
             .createIndexes(definitions(indexes, document, random), writer);
      writer.commit();
      revisions.add(copy(document));
      final int changes = random.nextInt(4);
      for (int i = 0; i < changes; i++) {
        StoredJson.change(document, writer, random);
        StoredJson.change(document, writer, random);
        writer.commit();
        revisions.add(copy(document));
      }
    }
    return revisions;
  }

  private static Set<IndexDef> definitions(final Indexes indexes, final Object document, final Random random) {
    final Set<IndexDef> definitions = new LinkedHashSet<>();
    if (indexes == Indexes.CAS || indexes == Indexes.EVERY_KIND) {
      // One index for each path: a value of another type then spoils only the index of its own path.
      final Set<Path<QNm>> paths = new LinkedHashSet<>();
      for (int i = 0; i < 12; i++) {
        paths.addAll(onePath(document, random));
      }
      int id = 0;
      for (final Path<QNm> path : paths) {
        definitions.add(IndexDefs.createCASIdxDef(false, random.nextBoolean()
            ? Type.INR
            : Type.DBL, Set.of(path), id++, IndexDef.DbType.JSON));
      }
      definitions.add(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), id, IndexDef.DbType.JSON));
    }
    if (indexes == Indexes.CAS_OF_EVERY_PATH) {
      int id = 0;
      for (final Type type : List.of(Type.INR, Type.STR, Type.DEC, Type.DBL, Type.BOOL)) {
        definitions.add(IndexDefs.createCASIdxDef(false, type, Set.of(), id++, IndexDef.DbType.JSON));
      }
    }
    if (indexes == Indexes.PATH || indexes == Indexes.PATH_OF_ONE_PATH || indexes == Indexes.EVERY_KIND) {
      definitions.add(IndexDefs.createPathIdxDef(indexes == Indexes.PATH_OF_ONE_PATH
          ? onePath(document, random)
          : Set.of(), 0, IndexDef.DbType.JSON));
    }
    if (indexes == Indexes.NAME || indexes == Indexes.EVERY_KIND) {
      definitions.add(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON));
    }
    return definitions;
  }

  /** The path class of a random node; none, which stands for all, if the document is empty. */
  private static Set<Path<QNm>> onePath(final Object document, final Random random) {
    final StringBuilder text = new StringBuilder();
    for (final Step step : randomPath(document, random)) {
      text.append(step.name() == null
          ? "/[]"
          : "/" + step.name());
    }
    return text.isEmpty()
        ? Set.of()
        : Set.of(JsonPathText.parse(text.toString()));
  }

  private static @Nullable Object copy(final @Nullable Object value) {
    if (value instanceof Map<?, ?> object) {
      final Map<Object, Object> members = new LinkedHashMap<>();
      object.forEach((name, member) -> members.put(name, copy(member)));
      return members;
    }
    if (value instanceof List<?> array) {
      final List<Object> elements = new ArrayList<>();
      array.forEach(element -> elements.add(copy(element)));
      return elements;
    }
    return value;
  }

  /** The steps to a random node of the document. */
  private static List<Step> randomPath(final Object document, final Random random) {
    final List<Step> path = new ArrayList<>();
    Object node = document;
    while (true) {
      if (node instanceof Map<?, ?> object && !object.isEmpty()) {
        final String name = (String) new ArrayList<>(object.keySet()).get(random.nextInt(object.size()));
        path.add(new Step(name, null));
        node = object.get(name);
      } else if (node instanceof List<?> array && !array.isEmpty()) {
        final int at = random.nextInt(array.size());
        path.add(new Step(null, at));
        node = array.get(at);
      } else {
        return path;
      }
    }
  }

  /**
   * A path along the document, cut into the steps to the items, those of their test and those behind
   * it.
   */
  private static final class RandomQuery {
    private final Object document;
    private final List<Step> items;
    private final List<Step> field;
    private final List<Step> rest;
    private final boolean hasTest;
    private final String operator;
    private final Object literal;
    private final @Nullable String secondOperator;
    private final @Nullable Object secondLiteral;
    private final boolean isBound;

    RandomQuery(final Object document, final Random random, final boolean isFilter) {
      this.document = document;
      List<Step> path = randomPath(document, random);
      for (int i = 0; isFilter && names(path) < 2 && i < 20; i++) {
        path = randomPath(document, random);
      }
      final Object leaf = valueAt(document, path);
      for (int i = 0; i < path.size(); i++) {
        path.set(i, isFilter && random.nextInt(5) != 0
            ? new Step(path.get(i).name(), null)
            : vary(path.get(i), random));
      }
      hasTest = (isFilter || random.nextInt(3) != 0) && path.size() > 1;
      final int names = 1 + random.nextInt(4);
      int cut = path.size();
      if (hasTest) {
        // An index serves a filter only if a name leads to its items.
        final int first = isFilter && names(path) > 1
            ? firstName(path) + 1
            : 1;
        for (int found = 0; cut > first && found < names; cut--) {
          if (path.get(cut - 1).name() != null) {
            found++;
          }
        }
      }
      items = List.copyOf(path.subList(0, cut));
      field = List.copyOf(path.subList(cut, path.size()));
      rest = random.nextInt(4) == 0
          ? List.of(new Step(StoredJson.NAMES.get(random.nextInt(3)), null))
          : List.of();
      final boolean isRange = random.nextInt(3) == 0;
      operator = isRange && random.nextInt(4) != 0
          ? LOWER_BOUNDS.get(random.nextInt(LOWER_BOUNDS.size()))
          : OPERATORS.get(random.nextInt(OPERATORS.size()));
      literal = literalNear(leaf, random);
      secondOperator = !isRange
          ? null
          : random.nextInt(4) != 0
              ? UPPER_BOUNDS.get(random.nextInt(UPPER_BOUNDS.size()))
              : OPERATORS.get(random.nextInt(OPERATORS.size()));
      secondLiteral = isRange
          ? literalNear(leaf, random)
          : null;
      isBound = random.nextInt(4) == 0;
    }

    private static int names(final List<Step> path) {
      return (int) path.stream().filter(step -> step.name() != null).count();
    }

    private static int firstName(final List<Step> path) {
      int step = 0;
      while (path.get(step).name() == null) {
        step++;
      }
      return step;
    }

    private static Step vary(final Step step, final Random random) {
      if (step.name() != null) {
        return random.nextInt(12) == 0
            ? new Step(StoredJson.NAMES.get(random.nextInt(3)), null)
            : step;
      }
      return switch (random.nextInt(7)) {
        case 0 -> new Step(null, random.nextInt(3));
        case 1 -> step;
        case 2 -> new Step(null, -1 - random.nextInt(2));
        default -> new Step(null, null);
      };
    }

    private static Object literalNear(final @Nullable Object leaf, final Random random) {
      if (leaf instanceof String text && random.nextInt(6) != 0) {
        return random.nextInt(3) == 0
            ? text + "x"
            : text;
      }
      if (leaf instanceof Integer number && random.nextInt(4) != 0) {
        return number + random.nextInt(3) - 1;
      }
      return switch (random.nextInt(5)) {
        case 4 -> random.nextBoolean();
        case 0 -> 1.5;
        case 1 -> "x";
        default -> random.nextInt(4);
      };
    }

    String text(final String source) {
      String text = source;
      if (isBound) {
        text = "(let $d := " + source + " return $d";
      }
      text += print(items);
      if (hasTest) {
        text += "[?$$" + print(field) + " " + operator + " " + literal(literal);
        if (secondOperator != null) {
          text += " and $$" + print(field) + " " + secondOperator + " " + literal(secondLiteral);
        }
        text += "]";
      }
      text += print(rest);
      return isBound
          ? text + ")"
          : text;
    }

    private static String print(final List<Step> steps) {
      final StringBuilder text = new StringBuilder();
      steps.forEach(text::append);
      return text.toString();
    }

    private static String literal(final Object value) {
      return value instanceof String
          ? "'" + value + "'"
          : value.toString();
    }

    /**
     * The items that meet the test, and the steps behind it; an item whose test is an error does not.
     */
    List<String> modelAnswer() {
      final List<Object> selected = new ArrayList<>();
      for (final Object item : select(document, items, 0)) {
        if (!hasTest || meets(select(item, field, 0), operator, literal)
            && (secondOperator == null || meets(select(item, field, 0), secondOperator, secondLiteral))) {
          selected.add(item);
        }
      }
      final List<String> texts = new ArrayList<>();
      for (final Object item : selected) {
        for (final Object value : select(item, rest, 0)) {
          texts.add("[" + StoredJson.print(value) + "]");
        }
      }
      return texts;
    }

    private static @Nullable Object valueAt(final Object document, final List<Step> path) {
      return select(document, path, 0).getFirst();
    }

    private static List<Object> select(final @Nullable Object value, final List<Step> steps, final int at) {
      final List<Object> found = new ArrayList<>();
      if (at == steps.size()) {
        found.add(value);
        return found;
      }
      final Step step = steps.get(at);
      if (step.name() != null) {
        if (value instanceof Map<?, ?> object && object.containsKey(step.name())) {
          found.addAll(select(object.get(step.name()), steps, at + 1));
        }
      } else if (value instanceof List<?> array) {
        if (step.position() == null) {
          array.forEach(element -> found.addAll(select(element, steps, at + 1)));
        } else {
          final int index = step.position() < 0
              ? array.size() + step.position()
              : step.position();
          if (index >= 0 && index < array.size()) {
            found.addAll(select(array.get(index), steps, at + 1));
          }
        }
      }
      return found;
    }

    private static boolean meets(final List<Object> values, final String operator, final @Nullable Object literal) {
      final boolean isGeneral = !Character.isLetter(operator.charAt(0));
      if (!isGeneral && values.size() != 1) {
        return false;
      }
      boolean meets = false;
      for (final Object value : values) {
        final int order;
        if (value instanceof Number left && literal instanceof Number right) {
          order = Double.compare(left.doubleValue(), right.doubleValue());
        } else if (value instanceof String left && literal instanceof String right) {
          order = left.compareTo(right);
        } else if (value instanceof Boolean left && literal instanceof Boolean right) {
          order = left.compareTo(right);
        } else if (value == null) {
          // JSON null is lower than every other value.
          order = -1;
        } else {
          continue;
        }
        meets |= switch (operator) {
          case "eq", "=" -> order == 0;
          case "lt", "<" -> order < 0;
          case "le", "<=" -> order <= 0;
          case "gt", ">" -> order > 0;
          case "ge", ">=" -> order >= 0;
          default -> order != 0;
        };
      }
      return meets;
    }
  }
}
