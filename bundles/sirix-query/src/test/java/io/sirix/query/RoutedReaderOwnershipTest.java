package io.sirix.query;

import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-804 for the index-routed temporal groupings. A served grouping answers atomic values computed
 * from record keys, so it hands out no reader: the document it opens to find those keys is closed
 * before the call returns, and a second thread's readers of the same revision are not.
 */
@Isolated // The served counters are process-wide.
final class RoutedReaderOwnershipTest {

  /** More than one call, so a leak shows as growth and not as a constant offset. */
  private static final int CALLS = 3;

  private static final String OPENER = opener("rows");
  private static final String GROUP = """
      for $c in SRC let $g := $c.g, $v := $c.v group by $g
      let $n := count($v), $s := sum($v) order by $g return {"g":$g,"n":$n,"s":$s}
      """;
  /** The measures the declared temporal aggregate of {@code sums} maintains. */
  private static final String AGGREGATE = """
      for $c in SRC let $g := $c.g group by $g
      let $n := count($c), $s := sum($c.v) order by $g return {"g":$g,"n":$n,"s":$s}
      """;
  private static final String JOIN = """
      for $a in SRC for $b in SRC where $a.id eq $b.id let $g := $a.g, $v := $b.v group by $g
      let $s := sum($v) order by $g return {"g":$g,"s":$s}
      """;
  private static final String AT_POINT = "xs:dateTime($r.vf) le $P and $P lt xs:dateTime($r.vt)";
  private static final String GROUPED = "{\"g\":0,\"n\":2,\"s\":9}";
  private static final String JOINED = "{\"g\":0,\"s\":9}";
  private static final String OPEN = "jn:open('t','rows'," + TemporalReaderFixture.TX + ")";
  private static final String IN_RANGE =
      "xs:dateTime($r.vf) lt xs:dateTime('2024-04-01T00:00:00Z')" + " and xs:dateTime($r.vt) gt $P";

  @TempDir
  Path directory;

  private static String opener(final String resource) {
    return "jn:open-bitemporal('t','" + resource + "'," + TemporalReaderFixture.TX + "," + TemporalReaderFixture.VALID
        + ")";
  }

  private static String where(final String condition) {
    return "(for $r in " + OPEN + "[] where " + condition.replace("$P", TemporalReaderFixture.VALID) + " return $r)";
  }

  static Stream<Arguments> served() {
    return Stream.of(Arguments.of("the bitemporal opener", GROUP.replace("SRC", OPENER), GROUPED),
        Arguments.of("a maintained aggregate", AGGREGATE.replace("SRC", opener("sums")), GROUPED),
        Arguments.of("a maintained aggregate at a scanned point",
            AGGREGATE.replace("SRC", where(AT_POINT).replace("'rows'", "'sums'")), GROUPED),
        Arguments.of("a maintained aggregate, correlated", """
            for $e in [{"k":1},{"k":2}][] for $c in SRC let $k := $e.k, $g := $c.g group by $k,$g
            let $n := count($c), $s := sum($c.v) order by $k,$g return {"k":$k,"g":$g,"n":$n,"s":$s}
            """.replace("SRC", opener("sums")), "{\"k\":1,\"g\":0,\"n\":2,\"s\":9} {\"k\":2,\"g\":0,\"n\":2,\"s\":9}"),
        Arguments.of("an interval index scan",
            GROUP.replace("SRC", "jn:scan-valid-time-index(" + OPEN + "," + TemporalReaderFixture.VALID + ")"),
            GROUPED),
        Arguments.of("a scan at a valid-time point", GROUP.replace("SRC", where(AT_POINT)), GROUPED),
        Arguments.of("a scan over a valid-time range", GROUP.replace("SRC", where(IN_RANGE)), GROUPED),
        Arguments.of("a valid-time range over the bitemporal opener",
            GROUP.replace("SRC let",
                "SRC where xs:dateTime($c.vf) lt xs:dateTime('2024-04-01T00:00:00Z')"
                    + " and xs:dateTime($c.vt) gt xs:dateTime('2024-02-01T00:00:00Z') let")
                 .replace("SRC", OPENER),
            GROUPED),
        Arguments.of("a slice of the bitemporal opener", GROUP
                                                              .replace("SRC let",
                                                                  "SRC where xs:dateTime($c.vf) lt "
                                                                      + TemporalReaderFixture.VALID + " let")
                                                              .replace("SRC", OPENER),
            GROUPED),
        Arguments.of("a correlated grouping", """
            for $e in [{"k":1},{"k":2}][] for $c in SRC let $k := $e.k, $g := $c.g, $v := $c.v group by $k,$g
            let $n := count($v), $s := sum($v) order by $k,$g return {"k":$k,"g":$g,"n":$n,"s":$s}
            """.replace("SRC", OPENER), "{\"k\":1,\"g\":0,\"n\":2,\"s\":9} {\"k\":2,\"g\":0,\"n\":2,\"s\":9}"),
        Arguments.of("a joined grouping", JOIN.replace("SRC", OPENER), "{\"g\":0,\"s\":9}"),
        Arguments.of("a joined grouping of point scans", JOIN.replace("SRC", where(AT_POINT)), "{\"g\":0,\"s\":9}"),
        Arguments.of("a grouping with a membership filter", """
            let $other := SRC for $a in SRC where exists(for $b in $other where $a.v eq $b.v return $b)
            let $g := $a.g, $v := $a.v group by $g order by $g return {"g":$g,"s":sum($v)}
            """.replace("SRC", OPENER), "{\"g\":0,\"s\":9}"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("served")
  @Verifies("QRY-804")
  void aServedGroupingLeavesNoReaderOpen(final String name, final String query, final String expected)
      throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t")
                                                 .getDatabase()
                                                 .beginResourceSession(name.contains("maintained")
                                                     ? "sums"
                                                     : "rows"),
            1)) {
      // The first call fills the readers that are held across queries on purpose (QRY-802).
      assertEquals(expected, TemporalReaderFixture.run(chain, context, query));
      readers.recount();
      final LongSupplier route = name.contains("maintained")
          ? TemporalAggregateRoute::servedCount
          : RoutedReaderOwnershipTest::servedCount;
      final long served = route.getAsLong();
      for (int call = 0; call < CALLS; call++) {
        assertEquals(expected, TemporalReaderFixture.run(chain, context, query));
      }
      assertTrue(route.getAsLong() >= served + CALLS, "every call is served by its route");
      readers.assertUnchanged(name);
    }
  }

  /** A joined grouping whose two sides are a scan and whose predicate adds a one-sided range. */
  static Stream<Arguments> joinedRanges() {
    final String join = JOIN.replace("where $a.id eq $b.id",
        "where $a.id eq $b.id and xs:dateTime($a.vf) lt xs:dateTime('2024-04-01T00:00:00Z')"
            + " and xs:dateTime($b.vf) lt xs:dateTime('2024-04-01T00:00:00Z')");
    return Stream.of(
        Arguments.of("an interval index scan",
            join.replace("SRC", "jn:scan-valid-time-index(" + OPEN + "," + TemporalReaderFixture.VALID + ")")),
        Arguments.of("a scan at a valid-time point", join.replace("SRC", where(AT_POINT))),
        Arguments.of("a scan over a valid-time range", join.replace("SRC", where(IN_RANGE))));
  }

  /**
   * A joined range over a scanned base answers what the generic pipeline answers, and holds back no
   * more readers than it does. Both run on the generic pipeline here, which hands its documents out,
   * so they stay open until the session closes (QRY-802); what must hold is that routing them opens
   * no reader the generic pipeline does not, and that a second thread keeps reading.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("joinedRanges")
  @Verifies("QRY-804")
  void aJoinedRangeOverAScanAnswersAndOpensAsTheGenericPipeline(final String name, final String query)
      throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var routing = SirixCompileChain.createWithJsonStore(store);
        final var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final JsonResourceSession session = store.lookup("t").getDatabase().beginResourceSession("rows");
      try (final var readers = new OpenReaders(session, 1)) {
        // The first call of each chain fills the readers that are held across queries on purpose.
        assertEquals(JOINED, TemporalReaderFixture.run(generic, context, query), name);
        assertEquals(JOINED, TemporalReaderFixture.run(routing, context, query), name);

        final int routed = opened(session, routing, context, query);
        assertEquals(opened(session, generic, context, query), routed,
            "the routed chain opens what the generic pipeline opens: " + name);
        readers.assertOtherThreadReads(name);
      }
    }
  }

  /** The node transactions {@code CALLS} calls of {@code chain} leave open on {@code session}. */
  private static int opened(final JsonResourceSession session, final SirixCompileChain chain,
      final SirixQueryContext context, final String query) throws Exception {
    final int before = session.activeTrxCount();
    for (int call = 0; call < CALLS; call++) {
      assertEquals(JOINED, TemporalReaderFixture.run(chain, context, query));
    }
    return session.activeTrxCount() - before;
  }

  /** Only the bitemporal opener refuses a resource without valid time. */
  static Stream<Arguments> bitemporal() {
    return served().filter(arguments -> arguments.get()[1].toString().contains("jn:open-bitemporal"));
  }

  private static long servedCount() {
    return SirixVectorizedExecutor.groupAggServedCount() + SirixVectorizedExecutor.joinGroupServedCount();
  }

  /** The valid-time point is read after the document is open, so a malformed one fails in between. */
  @Test
  @Verifies("QRY-804")
  void aMalformedValidTimeLeavesNoReaderOpen() throws Exception {
    final String query = AGGREGATE.replace("SRC",
        where(AT_POINT).replace("'rows'", "'sums'").replace(TemporalReaderFixture.VALID, "xs:dateTime('noon')"));
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("sums"), 1)) {
      for (int call = 0; call < CALLS; call++) {
        assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context, query));
      }
      readers.assertUnchanged("a point scan with a malformed instant");
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("bitemporal")
  @Verifies("QRY-804")
  void aGroupingRefusedForItsConfigurationLeavesNoReaderOpen(final String name, final String query,
      final String expected) throws Exception {
    final String refused = query.replace("'rows'", "'plain'").replace("'sums'", "'plain'");
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("plain"), 1)) {
      for (int call = 0; call < CALLS; call++) {
        final RuntimeException refusal =
            assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context, refused));
        assertTrue(refusal.toString().contains("valid time configuration"), refusal::toString);
      }
      readers.assertUnchanged(name);
    }
  }
}
