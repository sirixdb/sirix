/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * An empty member name is a name like any other (CONF-116). Every answer is held against the answer
 * for the same document with an ordinary name in its place, so no expectation is written down
 * twice.
 */
@Verifies("CONF-116")
final class EmptyMemberNameTest {

  private static final String DATABASE = "names";

  /** The ordinary name; no text of the documents contains it. */
  private static final String STAND_IN = "zz";

  /**
   * In queries, {@code N} is the name, {@code /P} a last path step and {@code /I} one with more
   * behind it.
   */
  private static final String DOCUMENT = """
      [{"N":1,"c":10},{"N":2,"c":20,"x":7},{"c":30,"a":{"N":"t"}},{"N":{"x":5,"N":6},"c":40},
       {"N":[{"x":8},{"N":3}],"c":50},{"N":null,"c":60},{"N":"t","c":70},{"b":{"c":2,"x":9},"c":80}]""";

  private static final List<String> INDEXES = List.of("jn:create-name-index($d, ())", "jn:create-name-index($d, N)",
      "jn:create-path-index($d, ())", "jn:create-path-index($d, '/[]/P')", "jn:create-path-index($d, '//P')",
      "jn:create-path-index($d, ('/[]/I/x', '/[]/a/P', '/[]/I/P'))", "jn:create-cas-index($d, 'xs:integer')",
      "jn:create-cas-index($d, 'xs:integer', '/[]/P')", "jn:create-cas-index($d, 'xs:string', '//P')",
      "jn:create-cas-index($d, 'xs:integer', '/[]/I/[]/x')",
      "jn:create-projection-index($d, '/[]', ('/[]/P', '/[]/c'), ('long', 'long'))",
      "jn:create-projection-index($d, '/[]', ('/[]/I/x', '/[]/c', '/[]/P'), ('long', 'long', 'long'))",
      "jn:create-projection-index($d, '/[]', ('/[]/a/P', '/[]/c'), ('string', 'long'))");

  private static final List<String> QUERIES = List.of("D", "D[0].N", "D[3].N.N", "D[3].N.x", "D[4].N[1].N",
      "for $r in D[] return $r.N", "for $r in D[] return $r.a.N", "for $r in D[] return $r.N.x", "D[].N[].x",
      "for $r in D[] where $r.c lt 30 and $r.N eq 2 return $r.x", "for $r in D[] where $r.c lt 25 return $r.N",
      "sum(for $r in D[] where $r.c lt 25 return $r.N)", "count(for $r in D[] where $r.N.x eq 5 return $r)",
      "for $r in D[] where $r.a.N eq 't' return $r.c", "count(for $r in D[] where $r.a.N eq 't' return $r)",
      "for $r in D[] where $r.c lt 25 let $k := $r.N group by $k return {'k': $k, 'n': count($r)}",
      "for $r in D[] let $k := $r.N.x group by $k return {'k': $k, 'n': count($r)}", "sum(for $r in D[] return $r.x)",
      "sum(for $r in D[] where $r.x ge 1 return $r.c)", "max(for $r in D[] return $r.x)",
      "count(for $r in D[] where $r.x ge 1 return $r)", "sum(for $r in D[] where $r.x ge 1 return $r.N)",
      "for $r in D[] let $k := $r.x group by $k return {'k': $k, 'n': count($r), 's': sum($r.c)}",
      "sum(for $r in D[] where $r.N.x ge 1 return $r.c)", "count(distinct-values(for $r in D[] return $r.x))",
      "for $r in D[] where $r.c lt 25 order by $r.N descending return {N: $r.N}", "bit:fields(D[3].N)",
      "for $r in D[] where $r.c eq 40 return sdb:path($r.N)");

  private static final List<String> SCANS =
      List.of("let $d := D return jn:scan-name-index($d, jn:find-name-index($d, N), N)",
          "let $d := D return jn:scan-path-index($d, jn:find-path-index($d, '/[]/P'), '/[]/P')",
          "let $d := D return jn:scan-path-index($d, jn:find-path-index($d, '//P'), '//P')",
          "let $d := D return jn:scan-path-index($d, jn:find-path-index($d, '/[]/I/x'), '/[]/I/x')",
          "let $d := D return jn:scan-cas-index($d, jn:find-cas-index($d, 'xs:integer', '/[]/P'), 2, '==', '/[]/P')");

  private static final List<String> UPDATES =
      List.of("insert json {N:9,'c':5} into D at position 0", "replace json value of D[1].N with 7",
          "rename json D[2].x as N", "delete json D[3].a.N", "insert json {N:{N:4}} into D[3].a");

  @TempDir
  Path directory;

  static Stream<Arguments> indexesAndVersionings() {
    final List<Arguments> cases = new ArrayList<>();
    for (int index = 0; index < INDEXES.size(); index++) {
      cases.add(Arguments.of(INDEXES.get(index), VersioningType.values()[index % VersioningType.values().length]));
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("indexesAndVersionings")
  @DisplayName("with an index of any kind, a document answers as one with an ordinary name")
  void anIndexKnowsTheEmptyName(final String index, final VersioningType versioning) throws Exception {
    assertEquals(answers(STAND_IN, List.of(index), versioning), answers("", List.of(index), versioning));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("without an index and with all of them, a document answers as one with an ordinary name")
  void aQueryKnowsTheEmptyName(final VersioningType versioning) throws Exception {
    assertEquals(answers(STAND_IN, List.of(), versioning), answers("", List.of(), versioning));
    assertEquals(answers(STAND_IN, INDEXES, versioning), answers("", INDEXES, versioning));
  }

  @Test
  @DisplayName("a projection column of the empty name answers, and a descendant column is not taken for it")
  void aProjectionServesTheEmptyName() throws Exception {
    final QryFixture fixture = new QryFixture(directory.resolve("served"), DATABASE, VersioningType.FULL, null, true);
    try {
      fixture.store("d.jn", "[{\"\":1,\"c\":10},{\"\":2,\"c\":20},{\"\":4,\"c\":20}]");
      QryRows.update(fixture, named("let $d := D let $i := jn:create-projection-index($d, '/[]', ('/[]/P', '/[]/c'), "
          + "('long', 'long')) return sdb:commit($d)", ""));
      final long before = ProjectionIndexCatalog.servedCount();
      assertEquals(List.of("6"), QryRows.wired(fixture, named("sum(for $r in D[] where $r.c ge 20 return $r.N)", "")));
      assertTrue(ProjectionIndexCatalog.servedCount() > before, "the projection answers");
    } finally {
      fixture.drop();
    }
  }

  @ParameterizedTest
  @CsvSource({"/[]/[], true", "/[]/[]/[], true", "/[]/c//[], true", "/[]/I/[], false", "/[]/P, false", "/c, false"})
  @DisplayName("a field of a projection ends in a member, by whatever name, or in the elements of one")
  void aProjectedFieldIsAMember(final String field, final boolean refusedAsNoMember) throws Exception {
    final QryFixture fixture = new QryFixture(directory.resolve("fields"), DATABASE, VersioningType.FULL, null, true);
    try {
      fixture.store("d.jn", "[{\"\":[1,2],\"c\":10}]");
      String refusal = "";
      try {
        QryRows.update(fixture, named("let $d := D let $i := jn:create-projection-index($d, '/[]', ('" + field
            + "', '/[]/b'), ('string', 'long')) return sdb:commit($d)", ""));
      } catch (final QueryException e) {
        refusal = String.valueOf(e.getMessage());
      }
      assertEquals(refusedAsNoMember, refusal.contains("must end in an object-key step"), refusal);
    } finally {
      fixture.drop();
    }
  }

  @Test
  @DisplayName("a projection is sorted by the column of the empty name, and by a declared one only")
  void aProjectionIsSortedByTheEmptyName() throws Exception {
    final Path place = directory.resolve("sorted");
    final QryFixture fixture = new QryFixture(place, DATABASE, VersioningType.FULL, null, true);
    try {
      fixture.store("d.jn", "[{\"\":2,\"c\":10},{\"\":1,\"c\":20}]");
      final String create = "let $d := D let $i := jn:create-projection-index($d, '/[]', ('/[]/c', '/[]/P'), "
          + "('long', 'long'), '%s') return sdb:commit($d)";
      assertThrows(QueryException.class, () -> QryRows.update(fixture, named(create.formatted("/[]/x"), "")));
      QryRows.update(fixture, named(create.formatted("/[]/P"), ""));
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(place.resolve(DATABASE));
          JsonResourceSession session = database.beginResourceSession("d.jn")) {
        final IndexDef projection = session.getRtxIndexController(session.getMostRecentRevisionNumber())
                                           .getIndexes()
                                           .getIndexDef(0, IndexType.PROJECTION);
        assertEquals(new ProjectionSortedSpec(List.of(1)), projection.getProjectionSortedSpec());
      }
    } finally {
      fixture.drop();
    }
  }

  @Test
  @DisplayName("a projection of every x is not taken for one of the x below the empty name")
  void aDescendantIsNotAnEmptyName() throws Exception {
    final QryFixture fixture = new QryFixture(directory.resolve("below"), DATABASE, VersioningType.FULL, null, true);
    try {
      fixture.store("d.jn", "[{\"b\":{\"x\":1},\"c\":10},{\"\":{\"x\":2},\"c\":20},{\"b\":{\"x\":4},\"c\":20}]");
      final String sum = named("sum(for $r in D[] where $r.c ge 10 return $r.N.x)", "");
      QryRows.update(fixture, named("let $d := D let $i := jn:create-projection-index($d, '/[]', ('/[]//x', '/[]/c'), "
          + "('long', 'long')) return sdb:commit($d)", ""));
      assertEquals(List.of("2"), QryRows.interpreter(fixture, sum));
      assertEquals(List.of("2"), QryRows.wired(fixture, sum));
    } finally {
      fixture.drop();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "__array__"})
  @DisplayName("a member below one with an empty name, or that of an array layer, is no member of the record")
  void aNameIsNotALayer(final String name) throws Exception {
    final QryFixture fixture = new QryFixture(directory.resolve("layer"), DATABASE, VersioningType.FULL, null, true);
    try {
      fixture.store("d.jn", "[{\"c\":1,\"" + name + "\":{\"x\":100}},{\"c\":2}]");
      for (final String query : List.of("sum(for $r in D[] return $r.x)", "sum(for $r in D[] return $r.N.x)",
          "count(for $r in D[] where $r.x ge 100 return $r)", "count(for $r in D[] where $r.N.x ge 100 return $r)",
          "for $r in D[] let $k := $r.x group by $k return {'k': $k, 'n': count($r)}")) {
        assertEquals(QryRows.interpreter(fixture, named(query, name)), QryRows.wired(fixture, named(query, name)),
            query);
      }
      assertEquals(List.of("0"), QryRows.wired(fixture, named("sum(for $r in D[] return $r.x)", name)));
    } finally {
      fixture.drop();
    }
  }

  /**
   * The answers before and after the updates; the ordinary name is written as the empty one in them.
   */
  private List<String> answers(final String name, final List<String> indexes, final VersioningType versioning)
      throws Exception {
    final List<String> answers = new ArrayList<>();
    final Path place = directory.resolve((name.isEmpty()
        ? "empty"
        : name) + indexes.size());
    final QryFixture fixture = new QryFixture(place, DATABASE, versioning, null, true);
    try {
      fixture.store("d.jn", DOCUMENT.replace("\"N\"", '"' + name + '"'));
      for (final String index : indexes) {
        QryRows.update(fixture, named("let $d := D let $i := " + index + " return sdb:commit($d)", name));
      }
      ask(fixture, name, indexes, answers);
      for (final String update : UPDATES) {
        answers.add(update + " = " + rows(() -> {
          QryRows.update(fixture, named(update, name));
          return List.of();
        }));
      }
      ask(fixture, name, indexes, answers);
    } finally {
      fixture.drop();
    }
    return answers;
  }

  private static void ask(final QryFixture fixture, final String name, final List<String> indexes,
      final List<String> answers) throws Exception {
    for (final String query : QUERIES) {
      answers.add(query + " = " + unnamed(rows(() -> QryRows.interpreter(fixture, named(query, name))), name));
      answers.add("wired " + query + " = " + unnamed(rows(() -> QryRows.wired(fixture, named(query, name))), name));
    }
    for (final String scan : SCANS) {
      if (indexes.size() == INDEXES.size()) {
        final List<String> found = unnamed(QryRows.interpreter(fixture, named(scan, name)), name);
        assertTrue(!found.isEmpty() && !found.getFirst().startsWith(QryRows.ERROR), scan + " = " + found);
        answers.add(scan + " = " + found);
      }
    }
  }

  /**
   * The rows, or what went wrong: an answer has to be the same one for both names, an error as well.
   */
  private static List<String> rows(final Callable<List<String>> answer) throws Exception {
    try {
      return answer.call();
    } catch (final QueryException e) {
      return List.of(QryRows.ERROR + e.getCode());
    } catch (final RuntimeException e) {
      return List.of(QryRows.ERROR + e.getClass());
    }
  }

  private static String named(final String query, final String name) {
    return query.replaceAll("\\bN\\b", "'" + name + "'")
                .replaceAll("/P\\b", "/" + name)
                .replaceAll("/I\\b", name.isEmpty()
                    ? "/.\"\""
                    : "/" + name)
                .replaceAll("\\bD\\b", "jn:doc('" + DATABASE + "','d.jn')");
  }

  private static List<String> unnamed(final List<String> rows, final String name) {
    if (name.isEmpty()) {
      return rows;
    }
    final List<String> unnamed = new ArrayList<>(rows.size());
    for (final String row : rows) {
      unnamed.add(row.replace(name, ""));
    }
    Collections.sort(unnamed);
    return unnamed;
  }
}
