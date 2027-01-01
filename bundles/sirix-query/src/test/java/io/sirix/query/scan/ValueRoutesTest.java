package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Queries whose values are equal, or nearly, to others of another type; each has one answer. */
@Verifies("QRY-944")
final class ValueRoutesTest {

  @TempDir
  Path directory;

  @AfterEach
  void removeExecutor() {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
  }

  @ParameterizedTest
  @DisplayName("the distinct values are those of the records that a condition selects")
  @CsvSource(delimiter = '|', textBlock = """
      count(distinct-values(for $r in SRC where $r.i lt 2 return $r.s))                | 1
      count(distinct-values(for $r in SRC where $r.i lt 2 and $r.i gt 0 return $r.s))  | 1
      count(distinct-values(for $r in SRC where $r.i gt 9 return $r.i))                | 0
      count(distinct-values(for $r in SRC return $r.s))                                | 3
      """)
  void distinctValuesOfSelectedRecords(final String query, final String expected) {
    store("[{'i':0,'s':'a'},{'i':1,'s':'a'},{'i':2,'s':'b'},{'i':3,'s':'c'}]");
    assertAnswer(expected, query);
  }

  @ParameterizedTest
  @DisplayName("-0.0 is equal to 0 in a condition, stored or written")
  @CsvSource(delimiter = '|', textBlock = """
      count(for $r in SRC where $r.n eq 0 return $r)                   | 3
      count(for $r in SRC where $r.n ne 0 return $r)                   | 1
      count(for $r in SRC where $r.n lt 0 return $r)                   | 0
      count(for $r in SRC where $r.n ge 0 return $r)                   | 4
      count(for $r in SRC where $r.n ge 0.0 return $r)                 | 4
      count(for $r in SRC where $r.n eq -0.0e0 return $r)              | 3
      count(for $r in SRC where $r.n gt -0.0e0 return $r)              | 1
      count(for $r in SRC where $r.n le -0.0e0 and $r.i ge 0 return $r)| 3
      count(for $r in SRC where $r.i ne -0.0e0 return $r)              | 3
      count(for $r in SRC where $r.i le -0.0e0 return $r)              | 1
      """)
  void negativeZero(final String query, final String expected) {
    store("[{'i':0,'n':0},{'i':1,'n':7,'z':true},{'i':2,'n':0e0},{'i':3,'n':1}]");
    assertAnswer(expected, query);
  }

  @ParameterizedTest
  @DisplayName("the extreme of integers, decimals and doubles is the value that wins")
  @CsvSource(delimiter = '|', textBlock = """
      5000000, 1e0                     | 5000000                     | 1
      1e0, 5000000.5, 0.25             | 5000000.5                   | 0.25
      1, 2, 7e6                        | 7.0E6                       | 1
      -7e6, 1, 2.5                     | 2.5                         | -7.0E6
      9007199254740993, 1.5e0          | 9007199254740993            | 1.5
      5000000, 5e6, 1, 1e0             | 5000000                     | 1
      5e6, 5000000, 5000000.0          | 5.0E6                       | 5.0E6
      1e0, 7000001, 7000001.5, 7000000 | 7000001.5                   | 1
      -1e0, -7000001, -7000001.5       | -1                          | -7000001.5
      """)
  void extremes(final String numbers, final String maximum, final String minimum) {
    store("[{'n':" + numbers.replace(", ", "},{'n':") + "}]");
    assertAnswer(maximum, "max(for $r in SRC return $r.n)");
    assertAnswer(minimum, "min(for $r in SRC return $r.n)");
    assertAnswer(maximum, "max(for $r in SRC where $r.n gt -1e9 return $r.n)");
  }

  @ParameterizedTest
  @DisplayName("integers are compared with a double as doubles, also where several are equal to one")
  @CsvSource(delimiter = '|', textBlock = """
      $r.n le 9007199254740992e0                                  | 4
      $r.n gt 9007199254740992e0                                  | 1
      $r.n eq 9007199254740992e0                                  | 2
      $r.n lt 9007199254740992e0                                  | 2
      $r.n eq -9007199254740992e0                                 | 1
      $r.n eq 9007199254740992e0 or $r.n eq 1                     | 3
      $r.n le 9007199254740992e0 and $r.i ge 0                    | 4
      $r.n le 9007199254740991e0                                  | 2
      """)
  void largeDoubles(final String condition, final String expected) {
    store("[{'i':0,'n':9007199254740993},{'i':1,'n':9007199254740992},{'i':2,'n':1},"
        + "{'i':3,'n':-9007199254740993},{'i':4,'n':9007199254740996}]");
    assertAnswer(expected, "count(for $r in SRC where " + condition + " return $r)");
  }

  private void store(final String document) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      new Query(chain, "jn:store('d','r','" + document.replace('\'', '"') + "')").evaluate(context);
      // The text of a document has no -0.0.
      new Query(chain,
          "for $r in jn:doc('d','r')[] where $r.z eq true() return replace json value of $r.n with -0.0e0").evaluate(
              context);
    }
  }

  private void assertAnswer(final String expected, final String query) {
    final String text = query.replace("SRC", "jn:doc('d','r')[]");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      assertEquals(expected,
          String.join(" ", QryRows.unsortedTexts(new Query(new CompileChain(), text).evaluate(context))),
          "the interpreter");
      assertEquals(expected, String.join(" ", QryRows.unsortedTexts(new Query(chain, text).evaluate(context))),
          "the route");
    }
  }
}
