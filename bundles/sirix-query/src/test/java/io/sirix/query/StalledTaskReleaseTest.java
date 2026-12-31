package io.sirix.query;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.module.StaticContext;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.sequence.LazySequence;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.metrics.TransactionMetrics;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.stream.json.TemporalSirixJsonItemStream;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * QRY-806 and issue 1636: a failed query whose look-ahead read never answers gives the prompt back,
 * the shell names that read, and the read still finds every reader open.
 *
 * <p>
 * The stall is the only thing that is not real. The query runs in the interactive shell and reads
 * its revisions through the look-ahead axis behind {@code jn:all-times}; the session that axis asks
 * holds one read back until the test lets it go.
 */
@Isolated
final class StalledTaskReleaseTest {
  /** Far above the two seconds the shell waits, and still an end to a shell that waits for ever. */
  private static final Duration HANG = Duration.ofSeconds(60);

  /** A wait that must end long before the test gives up. */
  private static final long SOON_SECONDS = 30;

  private static final int STALLED_REVISION = 6;

  private static final Path STORE = Path.of(System.getProperty("user.home"), "sirix-data");

  private static final QNm STALLING_TIMES = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "stalled-times");

  /** Fails on the second revision, when the look-ahead has reached the stalled one. */
  private static final String FAILING = "for $v at $i in sdb:stalled-times(jn:doc('$json','r')) return 1 idiv (2 - $i)";

  private static Stall stall;

  private final String database = "stalled-task-" + UUID.randomUUID();

  /** Holds the read of {@link #STALLED_REVISION} back, and what became of that read. */
  private static final class Stall {
    /** One permit for each query whose look-ahead has reached the stalled revision. */
    private final Semaphore reached = new Semaphore(0);
    private final CountDownLatch proceed = new CountDownLatch(1);
    private final CompletableFuture<Boolean> usable = new CompletableFuture<>();
    private volatile JsonNodeReadOnlyTrx firstReader;

    JsonNodeReadOnlyTrx open(final JsonResourceSession session, final int revision) {
      if (revision != STALLED_REVISION) {
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
        if (revision == 1) {
          firstReader = reader;
        }
        return reader;
      }
      reached.release();
      try {
        assertTrue(proceed.await(2 * HANG.toSeconds(), TimeUnit.SECONDS));
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
        usable.complete(!firstReader.isClosed() && firstReader.moveToDocumentRoot() && firstReader.moveToFirstChild()
            && reader.moveToFirstChild());
        return reader;
      } catch (final InterruptedException | RuntimeException failure) {
        usable.completeExceptionally(failure);
        throw new IllegalStateException(failure);
      }
    }
  }

  /** {@code jn:all-times} over a session that answers the stalled revision late. */
  private static final class StallingAllTimes extends AbstractFunction {
    StallingAllTimes() {
      super(STALLING_TIMES, new Signature(new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrMany),
          new SequenceType(AnyItemType.ANY, Cardinality.One)), true);
    }

    @Override
    public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
      final JsonDBItem item = (JsonDBItem) args[0];
      final JsonNodeReadOnlyTrx reader = item.getTrx();
      reader.moveTo(item.getNodeKey());
      final Stall held = stall;
      final JsonResourceSession real = reader.getResourceSession();
      final JsonResourceSession stalling = (JsonResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {JsonResourceSession.class}, (proxy, method, arguments) -> {
            if (method.getName().equals("beginNodeReadOnlyTrx") && arguments != null
                && arguments[0] instanceof Integer revision) {
              return held.open(real, revision);
            }
            try {
              return method.invoke(real, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
          });
      return new LazySequence() {
        @Override
        public Iter iterate() {
          final Stream<? extends Item> stream =
              new TemporalSirixJsonItemStream(new PrefetchedAllTimeAxis<>(stalling, reader), item);
          return new BaseIter() {
            private int answered;

            @Override
            public Item next() {
              final Item next = stream.next();
              if (++answered == 2) {
                awaitStall(held.reached);
              }
              return next;
            }

            @Override
            public void close() {
              stream.close();
            }
          };
        }
      };
    }
  }

  @BeforeEach
  void stallTheRead() {
    stall = new Stall();
    Functions.predefine(new StallingAllTimes());
  }

  @AfterEach
  void removeDatabase() {
    stall.proceed.countDown();
    Databases.removeDatabase(STORE.resolve(database));
  }

  @Test
  @Verifies("QRY-806")
  void thePromptReturnsAndNamesTheReadThatStillRuns() {
    final List<String> queries = fixture();
    final int before = queries.size();
    queries.add(FAILING);
    queries.add("1+1");
    // A later query that fails has its own release: it neither waits for the stalled read nor names it.
    queries.add("(jn:doc('$json','r').a, 1 idiv 0)");
    queries.add("jn:doc('$json','r')");
    final long[] openAfterTheStallEnds = new long[1];
    final boolean[] stillStalled = new boolean[1];
    final List<Prompt> seen = session(queries, () -> {
      stillStalled[0] = !stall.usable.isDone();
      stall.proceed.countDown();
      assertTrue(readIsUsable());
      openAfterTheStallEnds[0] = awaitOpenReaders(prompt(before).openReaders() + 1);
    });

    final Prompt failed = seen.get(before + 1);
    assertTrue(stillStalled[0], "The read must still be stalled when the last prompt appears");
    final List<String> reports = failed.errors().lines().toList();
    assertEquals(2, reports.size(), failed.errors());
    assertTrue(reports.get(0).startsWith("Error: err:FOAR0001"), failed.errors());
    assertTrue(reports.get(1).contains("revision 6 of resource 'r'"), failed.errors());
    assertTrue(failed.openReaders() > seen.get(before).openReaders(),
        "Nothing of the failed query is closed while one of its reads runs");
    assertEquals("", seen.get(before + 2).errors());
    assertTrue(seen.get(before + 2).output().contains("2"));
    assertEquals(1, seen.get(before + 3).errors().lines().count(), seen.get(before + 3).errors());
    assertEquals(seen.get(before + 2).openReaders(), seen.get(before + 3).openReaders());
    assertTrue(seen.get(before + 4).output().contains("{\"a\":6}"), seen.get(before + 4).output());
    // The last document read is a successful query's and stays open, as before (QRY-802).
    assertEquals(seen.get(before).openReaders() + 1, openAfterTheStallEnds[0]);
  }

  @Test
  @Verifies("QRY-806")
  void aShellThatEndsNamesTheReadAgainAndClosesNoReaderUnderIt() {
    final List<String> queries = fixture();
    queries.add(FAILING);

    session(queries, () -> {
    });

    assertFalse(stall.usable.isDone());
    assertEquals(-1, status, "The status that makes main end the process");
    assertEquals(1, atEnd.errors().lines().count(), atEnd.errors());
    assertTrue(atEnd.errors().contains("revision 6 of resource 'r'"), atEnd.errors());
    stall.proceed.countDown();
    assertTrue(readIsUsable(), "The end of the shell must leave the readers to the read that uses them");
    final long beforeTheFailure = prompt(queries.size() - 1).openReaders();
    assertEquals(beforeTheFailure, awaitOpenReaders(beforeTheFailure));
  }

  /**
   * A query that succeeded may leave a look-ahead read behind too: only the end of the shell meets
   * it.
   */
  @Test
  @Verifies("QRY-806")
  void aShellThatEndsNamesTheReadOfAQueryThatSucceeded() {
    final List<String> queries = fixture();
    queries.add("some $v in sdb:stalled-times(jn:doc('$json','r')) satisfies $v.a = 2");

    session(queries, () -> {
    });

    final Prompt succeeded = prompt(queries.size());
    assertEquals("", succeeded.errors());
    assertTrue(succeeded.output().contains("true"), succeeded.output());
    assertFalse(stall.usable.isDone());
    assertEquals(-1, status, "The status that makes main end the process");
    assertEquals(1, atEnd.errors().lines().count(), atEnd.errors());
    assertTrue(atEnd.errors().contains("revision 6 of resource 'r'"), atEnd.errors());
  }

  /** One bound for the end of the shell, however many of its queries left a read behind. */
  @Test
  @Verifies("QRY-806")
  void theWaitAtTheEndDoesNotAddUpOverQueries() {
    final List<String> queries = fixture();
    final int stalled = 4;
    for (int i = 0; i < stalled; i++) {
      queries.add(FAILING);
    }
    final long[] ending = new long[1];

    session(queries, () -> ending[0] = System.nanoTime());

    final Duration waited = Duration.ofNanos(System.nanoTime() - ending[0]);
    assertEquals(stalled, atEnd.errors().lines().count(), atEnd.errors());
    assertTrue(waited.compareTo(Duration.ofSeconds(2)) >= 0, waited.toString());
    // A bound for each query would take eight seconds.
    assertTrue(waited.compareTo(Duration.ofSeconds(7)) < 0, waited.toString());
  }

  @Test
  @Verifies("QRY-806")
  void aShellWhoseReadsHaveEndedClosesItsStores() {
    final long before = TransactionMetrics.activeReadOnlyTrx();
    final List<String> queries = fixture();
    queries.add(FAILING);

    session(queries, stall.proceed::countDown);

    assertTrue(readIsUsable());
    assertEquals("", atEnd.errors());
    assertEquals(0, status);
    assertEquals(before, TransactionMetrics.activeReadOnlyTrx());
  }

  /** What the shell had open and printed when it asked for the next query, or when it had ended. */
  private record Prompt(long openReaders, String output, String errors) {
  }

  private final List<Prompt> prompts = new ArrayList<>();
  private Prompt atEnd;

  private Prompt prompt(final int queriesBefore) {
    return prompts.get(queriesBefore);
  }

  /** Resource {@code r} with {@code a} equal to its revision, up to the stalled one. */
  private List<String> fixture() {
    final List<String> queries = new ArrayList<>();
    queries.add("jn:store('$json','r','{\"a\":1}')");
    for (int revision = 2; revision <= STALLED_REVISION; revision++) {
      queries.add("replace json value of jn:doc('$json','r').a with " + revision);
    }
    return queries;
  }

  /** Runs {@code queries} in one interactive session and {@code atLastPrompt} before it ends. */
  private List<Prompt> session(final List<String> queries, final Runnable atLastPrompt) {
    final PrintStream standardOutput = System.out;
    final PrintStream standardError = System.err;
    final InputStream standardInput = System.in;
    try {
      // On its own thread: a shell that waits for ever fails here instead of holding up the suite.
      assertTimeoutPreemptively(HANG, () -> runShell(queries, atLastPrompt));
    } finally {
      System.setOut(standardOutput);
      System.setErr(standardError);
      System.setIn(standardInput);
    }
    assertEquals(queries.size() + 1, prompts.size(), "Every query must return to the prompt");
    return prompts;
  }

  private int status;

  private void runShell(final List<String> queries, final Runnable atLastPrompt) {
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    final ByteArrayOutputStream errors = new ByteArrayOutputStream();
    final boolean[] entered = {false};
    final LineReader reader = mock(LineReader.class);
    when(reader.readLine(anyString())).thenAnswer(invocation -> {
      if (entered[0]) {
        entered[0] = false;
        return "";
      }
      prompts.add(snapshot(output, errors));
      if (prompts.size() > queries.size()) {
        atLastPrompt.run();
        throw new EndOfFileException();
      }
      entered[0] = true;
      return queries.get(prompts.size() - 1).replace("$json", database);
    });
    final TerminalBuilder terminals = mock(TerminalBuilder.class, RETURNS_SELF);
    final LineReaderBuilder readers = mock(LineReaderBuilder.class, RETURNS_SELF);
    when(readers.build()).thenReturn(reader);
    final Terminal terminal = mock(Terminal.class);
    try (final MockedStatic<TerminalBuilder> terminalFactory = mockStatic(TerminalBuilder.class);
        final MockedStatic<LineReaderBuilder> readerFactory = mockStatic(LineReaderBuilder.class)) {
      when(terminals.build()).thenReturn(terminal);
      terminalFactory.when(TerminalBuilder::builder).thenReturn(terminals);
      readerFactory.when(LineReaderBuilder::builder).thenReturn(readers);
      System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8));
      System.setErr(new PrintStream(errors, true, StandardCharsets.UTF_8));
      System.setIn(InputStream.nullInputStream());
      status = Main.run(new String[] {"-iq"}, null);
      atEnd = snapshot(output, errors);
    } catch (final Exception failure) {
      throw new AssertionError(failure);
    }
  }

  private static Prompt snapshot(final ByteArrayOutputStream output, final ByteArrayOutputStream errors) {
    final Prompt prompt = new Prompt(TransactionMetrics.activeReadOnlyTrx(), output.toString(StandardCharsets.UTF_8),
        errors.toString(StandardCharsets.UTF_8));
    output.reset();
    errors.reset();
    return prompt;
  }

  /**
   * Whether the stalled read, once it went on, could read through its own reader and the first one.
   */
  private static boolean readIsUsable() {
    return stall.usable.orTimeout(SOON_SECONDS, TimeUnit.SECONDS).join();
  }

  private static void awaitStall(final Semaphore reached) {
    try {
      assertTrue(reached.tryAcquire(SOON_SECONDS, TimeUnit.SECONDS));
    } catch (final InterruptedException interrupted) {
      throw new AssertionError(interrupted);
    }
  }

  /**
   * The open readers once they are down to {@code few}, or after a while; nobody asks for the close.
   */
  private static long awaitOpenReaders(final long few) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SOON_SECONDS);
    while (TransactionMetrics.activeReadOnlyTrx() > few && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    return TransactionMetrics.activeReadOnlyTrx();
  }
}
