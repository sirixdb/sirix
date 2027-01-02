package io.sirix.index.path.summary;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.statistics.Statistics;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.LongPredicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-915 under random histories, for every versioning type and every import route: a walk over all
 * objects of a revision finds a name twice only in path classes with the flag.
 *
 * <p>
 * The names are so few that most objects meet them. A step names its records by a position in
 * document order and takes the first one from there on that fits; a step that none fits is left
 * out. The check runs in the transaction after each step, and at the end on every revision through
 * a store that was opened again. A reader on the first revision stays open through the whole
 * history.
 */
class RepeatedNameFlagPropertyTest {

  /** The last two have the same hash, and the class of the empty one keeps no key of its name. */
  private static final List<String> NAMES = List.of("a", "", "Aa", "BB");

  private static final String RESOURCE = "resource";

  /**
   * Values in front of the objects' later members, so that an object has members on several pages.
   */
  private static final int ELEMENTS_OF_A_PAGE = 1_100;

  private enum Op {
    INSERT, RENAME, MOVE, COPY, REPLACE, REMOVE, IMPORT, PAD, COMMIT, ROLLBACK, REVERT, TRUNCATE
  }

  private enum Route {
    CURSOR, BULK, PARALLEL
  }

  /** How the pages of the document are stored; a transaction finds the members in what it read. */
  private enum Form {
    SLOTS, ROWS, BOTH;

    ForcedForms force() {
      return ForcedForms.on((pageKey, revision) -> this == ROWS || this == BOTH && (pageKey + revision & 1) == 0);
    }
  }

  record Step(Op op, int target, int anchor, int place, int value) {
  }

  @Property(tries = 250)
  void aNameThatAWalkFindsTwiceHasTheFlag(@ForAll("documents") final String document, @ForAll final Route route,
      @ForAll final VersioningType versioning, @ForAll final Form form, @ForAll("steps") final List<Step> steps)
      throws IOException {
    run(document, route, versioning, form, steps, false);
  }

  @Property(tries = 150)
  void withoutARepetitionNoClassHasTheFlag(@ForAll("plainDocuments") final String document, @ForAll final Route route,
      @ForAll final VersioningType versioning, @ForAll final Form form, @ForAll("steps") final List<Step> steps)
      throws IOException {
    run(document, route, versioning, form, steps, true);
  }

  private static void run(final String document, final Route route, final VersioningType versioning, final Form form,
      final List<Step> steps, final boolean distinct) throws IOException {
    final Path directory = Files.createTempDirectory("repeated-name-property");
    final Path path = directory.resolve("database");
    try (final ForcedForms _ = form.force()) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .buildPathSummary(true)
                                                     .hashType(HashType.NONE)
                                                     .storeNodeHistory(false)
                                                     .versioningApproach(versioning)
                                                     .build());
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          change(session, document, route, steps, distinct);
        }
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
            check(session, revision, distinct, "revision " + revision + " of " + steps + " on " + document);
          }
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.deleteIfExists(directory);
    }
  }

  private static void change(final JsonResourceSession session, final String document, final Route route,
      final List<Step> steps, final boolean distinct) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      switch (route) {
        case CURSOR ->
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        case BULK -> BulkJsonTreeAssembler.assemble(writer, new StringReader(document));
        case PARALLEL -> ParallelBulkJsonImporter.assemble(writer, new StringReader(document));
      }
      check(writer, writer.getPathSummary(), distinct, "after the import of " + document);
      if (steps.isEmpty() || steps.getFirst().value() % 3 != 0) {
        writer.commit(); // otherwise the steps change what the same transaction imported
      }
      try (final JsonNodeReadOnlyTrx older = writer.getRevisionNumber() == 1
          ? null
          : session.beginNodeReadOnlyTrx(1)) {
        for (int i = 0; i < steps.size(); i++) {
          final Step step = steps.get(i);
          final boolean applied = apply(session, writer, step, distinct);
          Statistics.label("steps").collect(step.op(), applied);
          check(writer, writer.getPathSummary(), distinct,
              "after step " + i + " of " + steps + " on " + document + " by " + route);
        }
        if (older != null) {
          check(session, 1, distinct, "the first revision after " + steps + " on " + document);
        }
      }
      writer.commit();
    }
  }

  private static void check(final JsonResourceSession session, final int revision, final boolean distinct,
      final String context) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
        final PathSummaryReader summary = session.openPathSummary(revision)) {
      check(reader, summary, distinct, context);
    }
  }

  private static void check(final JsonNodeReadOnlyTrx trx, final PathSummaryReader summary, final boolean distinct,
      final String context) {
    RepeatedNameOracle.assertFlagged(trx, summary, context);
    if (distinct) {
      assertEquals(Set.of(), RepeatedNameOracle.repeatedPaths(trx), "the test itself repeated a name " + context);
      assertEquals(Set.of(), RepeatedNameOracle.flaggedPaths(summary), context);
    }
  }

  // ------------------------------------------------------------------ steps

  private static boolean apply(final JsonResourceSession session, final JsonNodeTrx writer, final Step step,
      final boolean distinct) {
    return switch (step.op()) {
      case INSERT -> insert(writer, step, distinct);
      case RENAME -> rename(writer, step, distinct);
      case MOVE -> move(writer, step, distinct);
      case COPY -> copy(session, writer, step, distinct);
      case REPLACE -> {
        final long member = first(writer, step.target(), key -> isMember(writer));
        if (member < 0) {
          yield false;
        }
        writer.moveTo(member);
        writer.replaceObjectRecordValue(value(step.value()));
        yield true;
      }
      case REMOVE -> {
        final long member = first(writer, step.target(), key -> isMember(writer));
        if (member < 0) {
          yield false;
        }
        writer.moveTo(member);
        writer.remove();
        yield true;
      }
      case IMPORT -> {
        final long array = first(writer, step.target(), key -> isArray(writer));
        if (array < 0) {
          yield false;
        }
        writer.moveTo(array);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(distinct || step.value() % 2 == 0
            ? "{\"a\":1,\"b\":{\"a\":2},\"c\":[{\"a\":1}]}"
            : "{\"a\":1,\"b\":{\"c\":2,\"c\":[]},\"a\":3}"), JsonNodeTrx.Commit.NO);
        yield true;
      }
      case PAD -> {
        // One page more: what comes next lies behind it. "distinct" promises members within one page.
        if (distinct || step.value() % 3 != 0) {
          yield false;
        }
        final long array = first(writer, step.target(), key -> isArray(writer));
        if (array < 0) {
          yield false;
        }
        writer.moveTo(array);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + "1,".repeat(ELEMENTS_OF_A_PAGE) + "1]"),
            JsonNodeTrx.Commit.NO);
        yield true;
      }
      case COMMIT -> {
        writer.commit();
        yield true;
      }
      case ROLLBACK -> {
        if (session.getMostRecentRevisionNumber() == 0) {
          yield false;
        }
        writer.rollback();
        yield true;
      }
      case REVERT -> {
        if (session.getMostRecentRevisionNumber() == 0) {
          yield false;
        }
        writer.revertTo(1 + step.target() % session.getMostRecentRevisionNumber());
        yield true;
      }
      case TRUNCATE -> {
        if (session.getMostRecentRevisionNumber() == 0) {
          yield false;
        }
        writer.rollback();
        writer.truncateTo(1 + step.target() % session.getMostRecentRevisionNumber());
        writer.rollback();
        yield true;
      }
    };
  }

  private static boolean insert(final JsonNodeTrx writer, final Step step, final boolean distinct) {
    final String name = name(step.value());
    final ObjectRecordValue<?> value = value(step.value());
    final long anchor = anchor(writer, step, name, distinct);
    if (anchor < 0) {
      return false;
    }
    writer.moveTo(anchor);
    switch (step.place() % 4) {
      case 0 -> writer.insertObjectRecordAsFirstChild(name, value);
      case 1 -> writer.insertObjectRecordAsLastChild(name, value);
      case 2 -> writer.insertObjectRecordAsLeftSibling(name, value);
      default -> writer.insertObjectRecordAsRightSibling(name, value);
    }
    return true;
  }

  private static boolean rename(final JsonNodeTrx writer, final Step step, final boolean distinct) {
    final String name = name(step.value());
    final long member = first(writer, step.target(), key -> isMember(writer) && !name.equals(nameOf(writer))
        && !(distinct && hasMember(writer, writer.getParentKey(), name)));
    if (member < 0) {
      return false;
    }
    writer.moveTo(member);
    writer.setObjectKeyName(name);
    return true;
  }

  private static boolean move(final JsonNodeTrx writer, final Step step, final boolean distinct) {
    // A member, or an element of an array with everything below it.
    final long moved = first(writer, step.target(), key -> isMember(writer) || inArray(writer));
    if (moved < 0) {
      return false;
    }
    writer.moveTo(moved);
    final boolean member = isMember(writer);
    final Set<Long> below = subtree(writer, moved);
    final int place = step.place() % 3;
    final long anchor;
    if (member) {
      final String name = nameOf(writer);
      final long parent = writer.getParentKey();
      anchor = first(writer, step.anchor(), key -> {
        if (below.contains(key) || !(place == 0
            ? isObject(writer)
            : isMember(writer))) {
          return false;
        }
        final long object = place == 0
            ? key
            : writer.getParentKey();
        return object == parent || !distinct || !hasMember(writer, object, name);
      });
    } else {
      anchor = first(writer, step.anchor(), key -> !below.contains(key) && (place == 0
          ? isArray(writer)
          : inArray(writer)));
    }
    if (anchor < 0) {
      return false;
    }
    writer.moveTo(anchor);
    switch (place) {
      case 0 -> writer.moveSubtreeToFirstChild(moved);
      case 1 -> writer.moveSubtreeToLeftSibling(moved);
      default -> writer.moveSubtreeToRightSibling(moved);
    }
    return true;
  }

  private static boolean copy(final JsonResourceSession session, final JsonNodeTrx writer, final Step step,
      final boolean distinct) {
    if (session.getMostRecentRevisionNumber() == 0) {
      return false;
    }
    try (final JsonNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
      final long member = first(source, step.target(), key -> isMember(source));
      if (member < 0) {
        return false;
      }
      source.moveTo(member);
      final Step siblingsOrFirst = new Step(step.op(), step.target(), step.anchor(), step.place() % 3 == 1
          ? 2
          : step.place() % 3 == 2
              ? 3
              : 0,
          step.value());
      final long anchor = anchor(writer, siblingsOrFirst, nameOf(source), distinct);
      if (anchor < 0) {
        return false;
      }
      writer.moveTo(anchor);
      switch (siblingsOrFirst.place()) {
        case 0 -> writer.copySubtreeAsFirstChild(source);
        case 2 -> writer.copySubtreeAsLeftSibling(source);
        default -> writer.copySubtreeAsRightSibling(source);
      }
      return true;
    }
  }

  /** An object for places 0 and 1, a member for the places beside one. */
  private static long anchor(final JsonNodeTrx writer, final Step step, final String name, final boolean distinct) {
    final boolean child = step.place() % 4 < 2;
    return first(writer, step.anchor(), key -> {
      if (!(child
          ? isObject(writer)
          : isMember(writer))) {
        return false;
      }
      return !distinct || !hasMember(writer, child
          ? key
          : writer.getParentKey(), name);
    });
  }

  private static long first(final JsonNodeReadOnlyTrx trx, final int position, final LongPredicate fits) {
    trx.moveToDocumentRoot();
    final LongArrayList keys = new LongArrayList();
    for (final var axis = new DescendantAxis(trx); axis.hasNext();) {
      final long key = axis.nextLong();
      if (trx.getKind() != NodeKind.NUMBER_VALUE) {
        keys.add(key); // never the padding
      }
    }
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong((position + i) % keys.size());
      assertTrue(trx.moveTo(key));
      if (fits.test(key)) {
        return key;
      }
    }
    return -1;
  }

  private static Set<Long> subtree(final JsonNodeTrx writer, final long root) {
    final List<Long> keys = new ArrayList<>(List.of(root));
    writer.moveTo(root);
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      keys.add(axis.nextLong());
    }
    writer.moveTo(root);
    return Set.copyOf(keys);
  }

  private static boolean hasMember(final JsonNodeTrx writer, final long object, final String name) {
    assertTrue(writer.moveTo(object));
    if (writer.moveToFirstChild()) {
      do {
        if (name.equals(nameOf(writer))) {
          return true;
        }
      } while (writer.moveToRightSibling());
    }
    return false;
  }

  private static String nameOf(final JsonNodeReadOnlyTrx trx) {
    return trx.getName().getLocalName();
  }

  private static boolean isMember(final JsonNodeReadOnlyTrx trx) {
    return trx.getKind().playsObjectKeyRole();
  }

  private static boolean isObject(final JsonNodeReadOnlyTrx trx) {
    return trx.getKind() == NodeKind.OBJECT || trx.getKind() == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean isArray(final JsonNodeReadOnlyTrx trx) {
    return trx.getKind() == NodeKind.ARRAY || trx.getKind() == NodeKind.OBJECT_NAMED_ARRAY;
  }

  private static boolean inArray(final JsonNodeReadOnlyTrx trx) {
    return trx.getParentKind() == NodeKind.ARRAY || trx.getParentKind() == NodeKind.OBJECT_NAMED_ARRAY;
  }

  // ------------------------------------------------------------------ generators

  private static String name(final int value) {
    return NAMES.get(value % 4);
  }

  private static ObjectRecordValue<?> value(final int value) {
    return switch (value / 4 % 4) {
      case 0 -> new NumberValue(value);
      case 1 -> new StringValue("s");
      case 2 -> new ObjectValue();
      default -> new ArrayValue();
    };
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 30);
    final Arbitrary<Op> op = Arbitraries.frequency(Tuple.of(9, Op.INSERT), Tuple.of(4, Op.RENAME), Tuple.of(4, Op.MOVE),
        Tuple.of(2, Op.COPY), Tuple.of(2, Op.REPLACE), Tuple.of(3, Op.REMOVE), Tuple.of(1, Op.IMPORT),
        Tuple.of(1, Op.PAD), Tuple.of(4, Op.COMMIT), Tuple.of(1, Op.ROLLBACK), Tuple.of(1, Op.REVERT),
        Tuple.of(1, Op.TRUNCATE));
    return Combinators.combine(op, position, position, Arbitraries.integers().between(0, 11),
        Arbitraries.integers().between(0, 15)).as(Step::new).list().ofMaxSize(20);
  }

  @Provide
  Arbitrary<String> documents() {
    return object(2, false).list().ofMinSize(1).ofMaxSize(4).map(objects -> "[" + String.join(",", objects) + "]");
  }

  @Provide
  Arbitrary<String> plainDocuments() {
    return object(2, true).list().ofMinSize(1).ofMaxSize(4).map(objects -> "[" + String.join(",", objects) + "]");
  }

  private static Arbitrary<String> object(final int depth, final boolean distinct) {
    final Arbitrary<String> leaf = Arbitraries.of("1", "\"s\"", "null", "{}", "[]");
    final Arbitrary<String> value = depth == 0
        ? leaf
        : Arbitraries.oneOf(leaf, Arbitraries.lazy(() -> object(depth - 1, distinct)),
            Arbitraries.lazy(() -> object(depth - 1, distinct)).map(element -> "[" + element + "]"));
    final Arbitrary<List<String>> names = distinct
        ? Arbitraries.of(NAMES).list().uniqueElements().ofMaxSize(4)
        : Arbitraries.of("a", "", "Aa", "BB", "\\u0061").list().ofMaxSize(4);
    return Combinators.combine(names, value.list().ofSize(4)).as((keys, values) -> {
      final List<String> members = new ArrayList<>();
      for (int i = 0; i < keys.size(); i++) {
        members.add("\"" + keys.get(i) + "\":" + values.get(i));
      }
      return "{" + String.join(",", members) + "}";
    });
  }
}
