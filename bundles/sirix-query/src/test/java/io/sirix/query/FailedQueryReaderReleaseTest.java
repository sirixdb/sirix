package io.sirix.query;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.concurrent.ConcurrentAxis;
import io.sirix.axis.concurrent.ConcurrentAxisHelper;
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
import org.jspecify.annotations.Nullable;
import org.mockito.MockedStatic;
import org.slf4j.LoggerFactory;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;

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

  /**
   * Matches of {@code name} per path-summary level in the {@code names} resource. Well above the 200
   * entries a concurrent axis queues, so its producer is still blocked when the query fails.
   */
  private static final int NAMES_PER_LEVEL = 300;

  /** The descendant step over {@code names}: one match at level three, one at level four. */
  private static final String NAMES = "jn:doc('$json','names')=>>name";

  private static final String COUNT_OF_NAMES = "count(" + NAMES + ")";

  private final String suffix = UUID.randomUUID().toString();

  @AfterEach
  void removeDatabases() {
    Databases.removeDatabase(STORE.resolve(database("json")));
    Databases.removeDatabase(STORE.resolve(database("xml")));
  }

  /**
   * The shell waiting for input: how long the query before took, what was open, running and printed,
   * and how many sorted scans the vectorized executor had served.
   */
  private record Prompt(Duration sincePreviousQuery, long openReaders, int concurrentProducers, long servedScans,
      String output, String errors) {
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
        // A diff opens a reader for each of its two revisions.
        Arguments.of("diff", "(jn:diff('$json','r',1,3), 1 idiv 0)", "err:FOAR0001"),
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

  /**
   * A descendant step whose name matches at two path-summary levels is compiled into a
   * {@code ConcurrentUnionAxis} of {@code ConcurrentAxis} producers, each filling a 200-entry queue
   * on its own thread through its own read transaction. A query that abandons the step on one of its
   * first items leaves those producers blocked on a full queue, and the release must not close a
   * reader one of them is still reading through. The failing pipeline closes its iterators as it
   * unwinds, so a producer is either still running at the prompt, and counted there, or it ended
   * before it. A producer that ended was cancelled: whatever it logged on its way out has an
   * interruption as its root cause. A reader closed under a running producer would end it with the
   * {@link IllegalStateException} or {@link NullPointerException} of a torn-down transaction instead,
   * whether or not its queue had filled by then.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("concurrentDescendantFailures")
  void noConcurrentDescendantProducerOutlivesTheFailedQueryThatStartedIt(final String name, final String failing,
      final String error) throws Exception {
    final List<String> queries = new ArrayList<>(fixture());
    queries.add(namesFixture());
    queries.add(COUNT_OF_NAMES);
    final int before = queries.size();
    queries.add(failing);
    queries.add(failing);
    queries.add(COUNT_OF_NAMES);

    final Logger producerLogger = (Logger) LoggerFactory.getLogger(ConcurrentAxisHelper.class);
    final ListAppender<ILoggingEvent> producerEvents = new ListAppender<>();
    producerEvents.start();
    producerLogger.addAppender(producerEvents);
    final List<Prompt> prompts;
    try {
      prompts = session(queries);
    } finally {
      producerLogger.detachAppender(producerEvents);
      producerEvents.stop();
    }

    assertResult(String.valueOf(2 * NAMES_PER_LEVEL), prompts.get(before));
    for (int failed = before + 1; failed <= before + 2; failed++) {
      final Prompt prompt = prompts.get(failed);
      assertTrue(prompt.errors().contains(error), prompt.errors());
      assertEquals(1, prompt.errors().lines().filter(line -> line.startsWith("Error:")).count(), prompt.errors());
      assertEquals(0, prompt.concurrentProducers(), "Producer threads left by " + name);
      assertEquals(prompts.get(before).openReaders(), prompt.openReaders(), "Read transactions left by " + name);
      assertTrue(prompt.sincePreviousQuery().compareTo(PROMPT_BOUND) < 0,
          "The prompt took " + prompt.sincePreviousQuery());
    }
    assertResult(String.valueOf(2 * NAMES_PER_LEVEL), prompts.get(before + 3));
    for (final ILoggingEvent event : producerEvents.list) {
      assertEquals(InterruptedException.class.getName(), rootCauseOf(event),
          "Producer of " + name + " ended by " + event.getFormattedMessage());
    }
  }

  /** The class of the deepest cause the event carries, or {@code null} when it carries none. */
  private static @Nullable String rootCauseOf(final ILoggingEvent event) {
    IThrowableProxy throwable = event.getThrowableProxy();
    if (throwable == null) {
      return null;
    }
    while (throwable.getCause() != null) {
      throwable = throwable.getCause();
    }
    return throwable.getClassName();
  }

  /**
   * The producer count is the oracle of the test above, so it must be able to see a producer. One
   * started here cannot have left {@link ConcurrentAxisHelper#run()}: its axis has far more results
   * than the one taken here plus the 200 its queue holds, so it is blocked on the queue.
   */
  @Test
  void aProducerIsSeenWhileItRuns() throws Exception {
    final List<String> queries = new ArrayList<>(fixture());
    queries.add(namesFixture());
    session(queries);

    assertEquals(0, runningConcurrentProducers());
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(STORE.resolve(database("json")));
        final JsonResourceSession resource = database.beginResourceSession("names");
        final JsonNodeReadOnlyTrx cursor = resource.beginNodeReadOnlyTrx();
        final JsonNodeReadOnlyTrx producerReader = resource.beginNodeReadOnlyTrx();
        final ConcurrentAxis<JsonNodeReadOnlyTrx> axis =
            new ConcurrentAxis<>(cursor, new DescendantAxis(producerReader))) {
      assertTrue(axis.hasNext());
      axis.nextLong();
      assertEquals(1, runningConcurrentProducers());
    }
    assertEquals(0, runningConcurrentProducers());
  }

  /** Live threads inside the producer body of a concurrent axis. */
  private static int runningConcurrentProducers() {
    int running = 0;
    for (final var stack : Thread.getAllStackTraces().values()) {
      for (final StackTraceElement frame : stack) {
        if (ConcurrentAxisHelper.class.getName().equals(frame.getClassName()) && "run".equals(frame.getMethodName())) {
          running++;
          break;
        }
      }
    }
    return running;
  }

  private static Stream<Arguments> concurrentDescendantFailures() {
    return Stream.of(Arguments.of("for over the step", "for $x in " + NAMES + " return $x idiv 0", "err:FOAR0001"),
        Arguments.of("aggregate over the step", "sum(for $x in " + NAMES + " return $x idiv 0)", "err:FOAR0001"),
        Arguments.of("quantifier over the step", "some $x in " + NAMES + " satisfies $x idiv 0 = 1", "err:FOAR0001"),
        Arguments.of("comparison with the step", NAMES + " = (1 idiv 0)", "err:FOAR0001"),
        Arguments.of("step bound and then abandoned", "let $s := " + NAMES + " return (jn:first($s), 1 idiv 0)",
            "err:XPTY0004"));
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
   * Resource {@code names} with {@code name} under {@code o/p/[]} and under {@code q/[]}: two
   * path-summary levels, {@link #NAMES_PER_LEVEL} matches each.
   */
  private static String namesFixture() {
    final String records = "string-join(for $i in 1 to " + NAMES_PER_LEVEL + " return '{\"name\":' || $i || '}', ',')";
    return "jn:store('$json','names','{\"o\":{\"p\":[' || " + records + " || ']},\"q\":[' || " + records + " || ']}')";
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
          runningConcurrentProducers(), SirixVectorizedExecutor.sortedScanServedCount(),
          output.toString(StandardCharsets.UTF_8), errors.toString(StandardCharsets.UTF_8)));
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
