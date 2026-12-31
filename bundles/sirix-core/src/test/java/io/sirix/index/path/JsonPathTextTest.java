package io.sirix.index.path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.Path.Step;
import io.brackit.query.util.path.PathException;
import io.brackit.query.util.path.PathParser;
import io.sirix.spec.Verifies;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The text of a JSON path with empty member names (CONF-116). */
@Verifies("CONF-116")
final class JsonPathTextTest {

  private enum Kind {
    CHILD, DESCENDANT, ARRAY, DESCENDANT_ARRAY, WILDCARD, SELF, PARENT
  }

  private record PathStep(Kind kind, String name) {
  }

  /** The steps of the path, written down independently of its text. */
  private static List<String> steps(final Path<QNm> path) {
    final List<String> steps = new ArrayList<>();
    for (final Step<QNm> step : path.steps()) {
      final QNm name = step.getValue();
      steps.add(step.getAxis().getText() + (name == null
          ? ""
          : "<" + name.getLocalName() + ">"));
    }
    return steps;
  }

  private static Path<QNm> path(final List<PathStep> steps) {
    final Path<QNm> path = new Path<>();
    for (final PathStep step : steps) {
      switch (step.kind) {
        case CHILD -> path.childObjectField(new QNm(step.name));
        case DESCENDANT -> path.descendantObjectField(new QNm(step.name));
        case ARRAY -> path.childArray();
        case DESCENDANT_ARRAY -> path.descendantArray();
        case WILDCARD -> path.childObjectField();
        case SELF -> path.self();
        case PARENT -> path.parent();
      }
    }
    return path;
  }

  @Provide
  Arbitrary<List<PathStep>> paths() {
    // Names the text of a path could say before: none that is empty, starts with '.', '*' or "[]", or
    // ends with a backslash.
    final Arbitrary<String> names =
        Arbitraries.of("", "", "", "a", "b.c", "\"\"", "\"", "a/b", "/", "//", " ", "x[]", "ä", "a\\b");
    return Combinators.combine(
        Arbitraries.of(Kind.CHILD, Kind.DESCENDANT, Kind.ARRAY, Kind.DESCENDANT_ARRAY, Kind.WILDCARD), names)
                      .as(PathStep::new)
                      .list()
                      .ofMaxSize(7);
  }

  /**
   * Paths with the steps {@code .} and {@code ..} too, whose text the parser of the query processor
   * does not read back.
   */
  @Provide
  Arbitrary<List<PathStep>> pathsWithDots() {
    return Combinators.combine(Arbitraries.of(Kind.values()), Arbitraries.of("a", "b.c", "a/b", "ä"))
                      .as(PathStep::new)
                      .list()
                      .ofMaxSize(7);
  }

  @Property(tries = 1000)
  void aPathWithDotsKeepsItsText(@ForAll("pathsWithDots") final List<PathStep> steps) {
    final Path<QNm> path = path(steps);
    assertEquals(path.toString(), JsonPathText.print(path));
  }

  @Property(tries = 3000)
  void theTextOfAPathReadsBackAsThePath(@ForAll("paths") final List<PathStep> steps) {
    final Path<QNm> path = path(steps);
    final String text = JsonPathText.print(path);
    assertEquals(steps(path), steps(JsonPathText.parse(text)), text);
  }

  @Property(tries = 1000)
  void aPathWithoutAnEmptyNameKeepsItsText(@ForAll("paths") final List<PathStep> steps) {
    final List<PathStep> named = steps.stream().filter(step -> !step.name.isEmpty()).toList();
    final Path<QNm> path = path(named);
    assertEquals(path.toString(), JsonPathText.print(path));
    assertEquals(steps(Path.parse(path.toString(), PathParser.Type.JSON)), steps(JsonPathText.parse(path.toString())));
  }

  @Property(tries = 1000)
  void anIndexDefinitionReadsBackWithItsPath(@ForAll("paths") final List<PathStep> steps) {
    final Path<QNm> path = path(steps);
    final IndexDef stored = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path), 0, IndexDef.DbType.JSON);
    final IndexDef read = new IndexDef(IndexDef.DbType.JSON);
    read.init(stored.materialize());
    assertEquals(steps(path), steps(read.getPaths().iterator().next()));
    assertEquals(true, stored.hasSameDefinition(read));
  }

  @ParameterizedTest
  @CsvSource(delimiter = ' ', quoteCharacter = '`',
      value = {"/ /<>", "// //<>", "/a/ /<a>/<>", "/a// /<a>//<>", "/.\"\" /<>", "/.\"\"/a /<>/<a>",
          "/.\"\"//a /<>//<a>", "//.\"\"/a //<>/<a>", "/.\"\"/ /<>/<>", "/[]/ /[]/<>", "/.\"\"/[] /<>/[]",
          "/a//[] /<a>//[]", "/\"\" /<\"\">", "/a\\// /<a/>/<>", "/a\\///b /<a/>//<b>"})
  void anEmptyNameHasAForm(final String text, final String steps) {
    final StringBuilder read = new StringBuilder();
    steps(JsonPathText.parse(text)).forEach(read::append);
    assertEquals(steps, read.toString());
    // At the end of a path the name may be written or left out; it is printed in the shorter way.
    final String printed = "/.\"\"".equals(text)
        ? "/"
        : text;
    assertEquals(printed, JsonPathText.print(JsonPathText.parse(text)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"///", "///x", "/a///b", "//a///", "/.\"\"x", "/.\"\"[]"})
  void aTextWithMoreThanOneMeaningIsRefused(final String text) {
    assertThrows(PathException.class, () -> JsonPathText.parse(text));
  }

  @Test
  void twoDefinitionsThatDifferInAnEmptyNameAreNotTheSame() {
    final IndexDef below = IndexDefs.createPathIdxDef(
        Set.of(new Path<QNm>().childObjectField(new QNm("")).childObjectField(new QNm("b"))), 0, IndexDef.DbType.JSON);
    final IndexDef anywhere = IndexDefs.createPathIdxDef(Set.of(new Path<QNm>().descendantObjectField(new QNm("b"))), 0,
        IndexDef.DbType.JSON);
    assertEquals(false, below.hasSameDefinition(anywhere));
  }

  @ParameterizedTest
  @CsvSource(delimiter = ' ', quoteCharacter = '`',
      value = {"a a", "a/b a/b", "`` ``", "a/ a/", "/ .\"\"/", "/a .\"\"/a", "a//b a/.\"\"/b", "// .\"\"/.\"\"/"})
  void theNamesOfAChainHaveTheirTextInAPath(final String joined, final String text) {
    assertEquals(text, JsonPathText.chain(joined));
  }
}
