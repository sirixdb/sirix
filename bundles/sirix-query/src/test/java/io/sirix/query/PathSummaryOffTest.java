package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.JsonTestHelper;
import io.sirix.query.json.BasicJsonDBStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Path statistics default to on and cannot exist without a path summary, so turning the summary off
 * must turn the DEFAULTED statistics off with it rather than make every resource creation throw.
 * Asking for both explicitly is still an error — that caller wants something impossible.
 */
public final class PathSummaryOffTest {

  @BeforeEach
  public void setUp() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  public void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  public void aStoreWithoutAPathSummaryStillCreatesResources() throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder()
                                                        .location(JsonTestHelper.PATHS.PATH1.getFile().getParent())
                                                        .buildPathSummary(false)
                                                        .build();
         final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
         final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('json-path1','a.jn','[{\"age\":10},{\"age\":20}]')").evaluate(ctx);
      try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
           final PrintWriter pw = new PrintWriter(out)) {
        new Query(chain, "sum(for $r in jn:doc('json-path1','a.jn')[] return $r.age)").serialize(ctx, pw);
        pw.flush();
        assertEquals("30", out.toString());
      }
    }
  }

  /** QRY-940: the optimizer may ask the path summary whether a name exists, and there may be none. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "$d.a[1].b                                 | [2]",
      "$d.a[1].b[0]                              | 2",
      "$d.a[].b                                  | [2]",
      "$d.a[1].unknown                           | ``",
      "$d.unknown                                | ``",
      "count(for $i in $d.a[] where $i.c eq 3 return $i) | 1"})
  public void aPathThroughAnArrayGivesTheSameWithAndWithoutAPathSummary(final String path, final String expected) {
    for (final boolean summary : new boolean[] {true, false}) {
      JsonTestHelper.deleteEverything();
      try (final BasicJsonDBStore store = store(summary);
           final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
           final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        new Query(chain, "jn:store('json-path1','a.jn','{\"a\":[1,{\"b\":[2],\"c\":3}]}')").evaluate(ctx);
        assertEquals(expected, answer(chain, ctx, "let $d := jn:doc('json-path1','a.jn') return " + path),
            "path summary " + summary);
      }
    }
  }

  /** QRY-940: only a name index can exist without a path summary, and alone it knows no paths. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "$d.a[1].b                                 | [2]",
      "$d.a[1].b[0]                              | 2",
      "$d.a[].b                                  | [2]",
      "$d.a[].b[]                                | 2",
      "$d.b                                      | 4",
      "count(for $i in $d.a[] where $i.b[0] eq 2 return $i) | 1"})
  public void aNameIndexGivesTheSameWithAndWithoutAPathSummary(final String path, final String expected) {
    for (final boolean summary : new boolean[] {true, false}) {
      JsonTestHelper.deleteEverything();
      try (final BasicJsonDBStore store = store(summary);
           final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
           final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        new Query(chain, "jn:store('json-path1','a.jn','{\"a\":[1,{\"b\":[2],\"c\":3}],\"b\":4}')").evaluate(ctx);
        answer(chain, ctx, "let $d := jn:doc('json-path1','a.jn') return {\"index\": jn:create-name-index($d, 'b'), "
            + "\"revision\": sdb:commit($d)}");
        assertEquals(expected, answer(chain, ctx, "let $d := jn:doc('json-path1','a.jn') return " + path),
            "path summary " + summary);
      }
    }
  }

  @Test
  public void anUpdateBelowAnArrayIsDoneWithoutAPathSummary() {
    try (final BasicJsonDBStore store = store(false);
         final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
         final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('json-path1','a.jn','[{\"b\":[2]},{\"c\":1}]')").evaluate(ctx);
      final String document = "let $d := jn:doc('json-path1','a.jn') return ";
      answer(chain, ctx, document + "append json 3 into $d[0].b");
      answer(chain, ctx, document + "replace json value of $d[1].c with \"x\"");
      assertEquals("[{\"b\":[2,3]},{\"c\":\"x\"}]", answer(chain, ctx, document + "$d"));
    }
  }

  private static BasicJsonDBStore store(final boolean summary) {
    return BasicJsonDBStore.newBuilder()
                           .location(JsonTestHelper.PATHS.PATH1.getFile().getParent())
                           .buildPathSummary(summary)
                           .build();
  }

  private static String answer(final SirixCompileChain chain, final SirixQueryContext ctx, final String query) {
    final StringWriter text = new StringWriter();
    try (final PrintWriter out = new PrintWriter(text)) {
      new Query(chain, query).serialize(ctx, out);
    }
    return text.toString();
  }

  @Test
  public void askingForBothExplicitlyIsStillRejected() {
    assertThrows(IllegalStateException.class,
                 () -> BasicJsonDBStore.newBuilder()
                                       .location(JsonTestHelper.PATHS.PATH1.getFile().getParent())
                                       .buildPathSummary(false)
                                       .buildPathStatistics(true)
                                       .build()
                                       .create("json-path1", "a.jn", "[{\"age\":1}]"));
  }
}
