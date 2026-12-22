package io.sirix.query;

import io.sirix.access.Databases;
import io.sirix.metrics.TransactionMetrics;
import io.sirix.query.scan.SirixVectorizedExecutor;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * QRY-802 and issue 1430: after a failed query the interactive shell is back at its prompt at once,
 * holds none of the read transactions that query opened, and runs the next query.
 *
 * <p>
 * What the shell holds is read while it waits at a prompt, from the engine's own gauge of open read
 * transactions. The gauge is process-wide, so the class is isolated and compares two prompts of one
 * session.
 */
@Isolated
final class FailedQueryReaderReleaseTest {
  /**
   * Issue 1430 reported prompts missing for 40 to 90 seconds; a failing query takes milliseconds. The
   * bound leaves room for class loading on a loaded runner and nothing for a wait on a store.
   */
  private static final Duration PROMPT_BOUND = Duration.ofSeconds(5);

  /** The shell's own store. Only a database addressed by name takes the vectorized route. */
  private static final Path STORE = Path.of(System.getProperty("user.home"), "sirix-data");

  private final String suffix = UUID.randomUUID().toString();

  @AfterEach
  void removeDatabases() {
    Databases.removeDatabase(STORE.resolve(database("json")));
    Databases.removeDatabase(STORE.resolve(database("xml")));
  }

  /**
   * The shell waiting for input: how long the query before took, what was open and printed, and how
   * many sorted scans the vectorized executor had served.
   */
  private record Prompt(Duration sincePreviousQuery, long openReaders, long servedScans, String output, String errors) {
  }

  private static Stream<Arguments> failures() {
    return Stream.of(
        // The two reported cases.
        Arguments.of("ClassCastException", "sdb:nodekey(1)", "cannot be cast"),
        Arguments.of("missing resource", "jn:doc('$json','missing')", "Resource could not be opened"),
        // Failures after the query opened documents.
        Arguments.of("cast after a document", "(jn:doc('$json','r').a, sdb:nodekey(1))", "cannot be cast"),
        Arguments.of("missing resource after a document", "(jn:doc('$json','r').a, jn:doc('$json','missing'))",
            "Resource could not be opened"),
        Arguments.of("dynamic error", "for $i in (1,0) return jn:doc('$json','r').a idiv $i", "err:FOAR0001"),
        Arguments.of("several resources", "(jn:doc('$json','r').a, jn:doc('$json','rows')[0].n, 1 idiv 0)",
            "err:FOAR0001"),
        Arguments.of("syntax error", "for $x in", "err:XPST0003"),
        Arguments.of("XML document", "(xn:doc('$xml','r'), 1 idiv 0)", "err:FOAR0001"),
        Arguments.of("missing XML resource", "(xn:doc('$xml','r'), xn:doc('$xml','missing'))",
            "Resource could not be opened"),
        // Readers opened by other threads on the query's behalf.
        Arguments.of("item history", "(count(sdb:item-history(jn:doc('$json','r'))), 1 idiv 0)", "err:FOAR0001"),
        Arguments.of("temporal look-ahead", "for $v in jn:all-times(jn:doc('$json','r')) return 1 idiv (2 - $v.a)",
            "err:FOAR0001"),
        // Update application.
        Arguments.of("failed apply",
            "let $d := jn:doc('$json','r') return (insert json {'z':1} into $d, insert json 9 into $d.arr at position 99)",
            "Error: "));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("failures")
  void theNextPromptIsImmediateAndHoldsNoReaderOfTheFailedQuery(final String name, final String failing,
      final String error) throws Exception {
    final List<String> queries = new ArrayList<>(fixture());
    // A reader an earlier, successful query left open is not the failed query's to close.
    queries.add("jn:doc('$json','r').a");
    final int before = queries.size();
    queries.add(failing);
    queries.add(failing);
    queries.add("1+1");
    queries.add("jn:doc('$json','r')");

    final List<Prompt> prompts = session(queries);

    assertTrue(prompts.get(before).openReaders() > prompts.get(before - 1).openReaders(),
        "The control query is expected to leave a reader open");
    for (int failed = before + 1; failed <= before + 2; failed++) {
      final Prompt prompt = prompts.get(failed);
      assertTrue(prompt.errors().contains(error), prompt.errors());
      assertEquals(1, prompt.errors().lines().filter(line -> line.startsWith("Error:")).count(), prompt.errors());
      assertEquals(prompts.get(before).openReaders(), prompt.openReaders(), "Read transactions left by " + name);
      assertTrue(prompt.sincePreviousQuery().compareTo(PROMPT_BOUND) < 0,
          "The prompt took " + prompt.sincePreviousQuery());
    }
    assertResult("2", prompts.get(before + 3));
    assertResult("{\"a\":3,\"arr\":[1,2]}", prompts.get(before + 4));
  }

  /** Each query opens and keeps cross-query state, fails, and must leave that state usable. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("crossQueryState")
  void stateHeldAcrossQueriesSurvivesTheFailureOfTheQueryThatFilledIt(final String name, final String query,
      final String result) throws Exception {
    final List<String> queries = new ArrayList<>(fixture());
    final int failed = queries.size() + 1;
    queries.add("(" + query + ", 1 idiv 0)");
    queries.add(query);
    queries.add(query);

    final List<Prompt> prompts = session(queries);

    assertTrue(prompts.get(failed).errors().contains("err:FOAR0001"), prompts.get(failed).errors());
    assertResult(result, prompts.get(failed + 1));
    assertResult(result, prompts.get(failed + 2));
  }

  private static Stream<Arguments> crossQueryState() {
    return Stream.of(Arguments.of("cached XML document of a revision", "xn:doc('$xml','r',1)", "<a><b/></a>"),
        Arguments.of("cached XML document of an instant", "xn:open('$xml','r',xs:dateTime('2999-01-01T00:00:00'))",
            "<a><b/></a>"));
  }

  /**
   * The vectorized executor reads lazy records through one cursor per thread. Without it later
   * queries would answer correctly but lose the vectorized route, so the oracle is that they keep it.
   */
  @Test
  void theVectorizedRouteSurvivesTheFailureOfTheQueryThatOpenedItsCursor() throws Exception {
    final String scan =
        "subsequence(for $r in jn:doc('$json','rows')[] where $r.n gt 90 order by $r.n descending return $r, 1, 2)";
    final List<String> queries = new ArrayList<>(fixture());
    final int failed = queries.size() + 1;
    queries.add("(" + scan + ", 1 idiv 0)");
    queries.add(scan);
    queries.add(scan);

    final List<Prompt> prompts = session(queries);

    assertTrue(prompts.get(failed).errors().contains("err:FOAR0001"), prompts.get(failed).errors());
    for (int query = failed; query <= failed + 2; query++) {
      assertEquals(1, prompts.get(query).servedScans() - prompts.get(query - 1).servedScans(), "Query " + query);
    }
    assertResult("{\"n\":100} {\"n\":99}", prompts.get(failed + 1));
    assertResult("{\"n\":100} {\"n\":99}", prompts.get(failed + 2));
  }

  @Test
  void repeatedFailuresDoNotAccumulateReaders() throws Exception {
    final List<String> queries = new ArrayList<>(fixture());
    final int before = queries.size();
    for (int i = 0; i < 25; i++) {
      queries.add("for $i in (1,0) return jn:doc('$json','r').a idiv $i");
    }
    final List<Prompt> prompts = session(queries);
    assertEquals(prompts.get(before).openReaders(), prompts.getLast().openReaders());
  }

  private static void assertResult(final String expected, final Prompt prompt) {
    assertEquals("", prompt.errors());
    assertTrue(prompt.output().contains("Query result" + System.lineSeparator() + expected + System.lineSeparator()),
        prompt.output());
  }

  /**
   * Resource {@code r} at revision 3 with {@code a} equal to its revision, 100 indexed rows, an XML
   * document.
   */
  private static List<String> fixture() {
    return List.of("jn:store('$json','r','{\"a\":1,\"arr\":[1,2]}')",
        "replace json value of jn:doc('$json','r').a with 2", "replace json value of jn:doc('$json','r').a with 3",
        "jn:store('$json','rows','[' || string-join(for $i in 1 to 100 return '{\"n\":' || $i || '}', ',') || ']')",
        "let $rows := jn:doc('$json','rows') let $index := jn:create-projection-index($rows,'/[]',('/[]/n'),('long')) "
            + "return {'revision': sdb:commit($rows)}",
        "xn:store('$xml','r',<a><b/></a>)");
  }

  /**
   * Runs {@code queries} in one interactive session. Prompt {@code i} is the shell waiting after
   * {@code i} queries.
   */
  private List<Prompt> session(final List<String> queries) throws Exception {
    final List<Prompt> prompts = new ArrayList<>(queries.size() + 1);
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    final ByteArrayOutputStream errors = new ByteArrayOutputStream();
    final long[] submitted = {System.nanoTime()};
    final boolean[] entered = {false};
    final LineReader reader = mock(LineReader.class);
    when(reader.readLine(anyString())).thenAnswer(invocation -> {
      if (entered[0]) {
        // The empty line that ends the query's input: the query runs next.
        entered[0] = false;
        output.reset();
        errors.reset();
        submitted[0] = System.nanoTime();
        return "";
      }
      prompts.add(new Prompt(Duration.ofNanos(System.nanoTime() - submitted[0]), TransactionMetrics.activeReadOnlyTrx(),
          SirixVectorizedExecutor.sortedScanServedCount(), output.toString(StandardCharsets.UTF_8),
          errors.toString(StandardCharsets.UTF_8)));
      if (prompts.size() > queries.size()) {
        throw new EndOfFileException();
      }
      entered[0] = true;
      return queries.get(prompts.size() - 1).replace("$json", database("json")).replace("$xml", database("xml"));
    });
    final TerminalBuilder terminals = mock(TerminalBuilder.class, RETURNS_SELF);
    when(terminals.build()).thenReturn(mock(Terminal.class));
    final LineReaderBuilder readers = mock(LineReaderBuilder.class, RETURNS_SELF);
    when(readers.build()).thenReturn(reader);
    final PrintStream standardOutput = System.out;
    final PrintStream standardError = System.err;
    final InputStream standardInput = System.in;
    try (final MockedStatic<TerminalBuilder> terminalFactory = mockStatic(TerminalBuilder.class);
        final MockedStatic<LineReaderBuilder> readerFactory = mockStatic(LineReaderBuilder.class)) {
      terminalFactory.when(TerminalBuilder::builder).thenReturn(terminals);
      readerFactory.when(LineReaderBuilder::builder).thenReturn(readers);
      System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8));
      System.setErr(new PrintStream(errors, true, StandardCharsets.UTF_8));
      System.setIn(new ByteArrayInputStream(new byte[0]));
      assertEquals(0, Main.run(new String[] {"-iq"}, null));
    } finally {
      System.setOut(standardOutput);
      System.setErr(standardError);
      System.setIn(standardInput);
    }
    assertEquals(queries.size() + 1, prompts.size(), "Every query must return to the prompt");
    for (int i = 1; i <= fixture().size(); i++) {
      assertEquals("", prompts.get(i).errors(), "Fixture query " + i);
    }
    return prompts;
  }

  private String database(final String name) {
    return "failed-query-" + name + "-" + suffix;
  }
}
