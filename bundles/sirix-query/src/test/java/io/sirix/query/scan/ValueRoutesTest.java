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
