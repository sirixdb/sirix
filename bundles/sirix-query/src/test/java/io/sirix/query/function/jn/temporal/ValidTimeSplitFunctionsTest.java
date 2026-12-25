package io.sirix.query.function.jn.temporal;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.query.MutationAuthorizer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.compiler.optimizer.stats.Histogram;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code jn:update-valid-time-portion} and {@code jn:delete-valid-time-portion}. {@code 'Jan'}
 * stands for the first instant of that month in 2026, UTC, in every query and result here, and
 * {@code SPLIT} for the update of example 2 of spec/VTP-valid-time-split.md.
 */
final class ValidTimeSplitFunctionsTest {

  private static final String R1 = "{'id':'r1','validFrom':'Jan','validTo':'Jul','city':'Berlin'}";
  private static final String R2 = "{'id':'r2','validFrom':'May','validTo':'Jul','city':'Berlin'}";
  private static final String R3 = "{'id':'r3','validFrom':'Aug','validTo':'Sep','city':'Berlin'}";
  private static final String MUNICH = "[{'op':'replace','path':'/city','value':'Munich'}]";
  private static final String SPLIT =
      "jn:update-valid-time-portion((for $c in jn:doc('crm','customers')[] where $c.id eq 'r1' return $c),'Mar','Jun',"
          + MUNICH + ")";
  private static final String R1_IN_THREE = row("r1", "Jan", "Mar", "Berlin") + "," + row("r1", "Mar", "Jun", "Munich")
      + "," + row("r1", "Jun", "Jul", "Berlin");

  @TempDir
  Path directory;

  private BasicJsonDBStore store;
  private SirixCompileChain chain;

  @BeforeEach
  void open() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("crm")));
    create("customers", "[" + R1 + "," + R2 + "," + R3 + "]");
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithJsonStore(store);
  }

  @AfterEach
  void close() {
    chain.close();
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void anUpdateReturnsTheMappingAndCommits() {
    assertEquals(text("{'operation':'update','baseRevision':1,'revision':2,'committed':true,"
        + "'selected':1,'affected':1,'created':2,'deleted':0,'records':[{'nodeKey':2,'from':'Jan','to':'Jul',"
        + "'portion':{'from':'Mar','to':'Jun'},'pieces':[" + "{'role':'leading','nodeKey':17,'from':'Jan','to':'Mar'},"
        + "{'role':'changed','nodeKey':2,'from':'Mar','to':'Jun'},"
        + "{'role':'trailing','nodeKey':22,'from':'Jun','to':'Jul'}]}]}"), run(SPLIT));
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
    assertNoWriter();
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void aDeleteReturnsTheMappingAndCommits() {
    assertEquals(
        text("{'operation':'delete','baseRevision':1,'revision':2,'committed':true,"
            + "'selected':3,'affected':2,'created':1,'deleted':2,'records':["
            + "{'nodeKey':2,'from':'Jan','to':'Jul','portion':{'from':'Mar','to':'Jul'},'pieces':["
            + "{'role':'leading','nodeKey':17,'from':'Jan','to':'Mar'}]},"
            + "{'nodeKey':7,'from':'May','to':'Jul','portion':{'from':'May','to':'Jul'},'pieces':[]}]}"),
        run("jn:delete-valid-time-portion(jn:doc('crm','customers')[],'Mar','Jul')"));
    assertStored(2, row("r1", "Jan", "Mar", "Berlin") + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void theMappingCanBeUsedInTheQuery() {
    assertEquals("2 17", run("let $m := " + SPLIT + " return ($m.revision, $m.records[0].pieces[0].nodeKey)"));
  }

  @Test
  @Verifies("VTP-601")
  void anOpenEndIsAnEmptySequence() {
    run("jn:delete-valid-time-portion(jn:doc('crm','customers')[],(),())");
    assertStored(2, "");
  }

  @Test
  @Verifies("VTP-601")
  void theBoundsAndThePatchCanBeComputed() {
    run("let $doc := jn:doc('crm','customers') let $r := $doc[0] "
        + "return jn:update-valid-time-portion($r,$doc[1].validFrom,(),"
        + "[{'op':'replace','path':'/city','value':{'was':$r.city}}])");
    assertStored(2, row("r1", "Jan", "May", "Berlin")
        + ",{'id':'r1','validFrom':'May','validTo':'Jul','city':{'was':'Berlin'}}," + R2 + "," + R3);
  }

  /** The patch goes through its text form, which must not change a value. */
  @ParameterizedTest
  @ValueSource(strings = {"\"a\\\"b\\\\c\\n/\"", "\"\u00e4\u20ac\"", "\"\"", "1.50", "-3", "1e3",
      "12345678901234567890", "true", "null", "[]", "{}", "[1,[{'a':null}]]", "jn:doc('crm','customers')[1]"})
  @Verifies("VTP-601")
  void aValueIsStoredAsItIsInTheQuery(final String value) {
    final String expected = run("[" + value + "]");
    run("jn:update-valid-time-portion(jn:doc('crm','customers')[0],(),(),[{'op':'replace','path':'/city','value':"
        + value + "}])");
    assertEquals(expected, run("[jn:doc('crm','customers')[0].city]"));
  }

  /** What is around the call decides neither whether it runs nor how often. */
  @ParameterizedTest
  @ValueSource(strings = {"let $m := SPLIT return 7", "for $i in (1) let $m := SPLIT return 7",
      "let $m := (for $i in (1) return SPLIT) return 7", "let $m := (for $i in (1) return SPLIT) return ($m, $m)",
      "let $m := (SPLIT, 7) return 7", "let $m := (7, SPLIT)[1] return 7", "for $i in (1) return SPLIT", "(7, SPLIT)",
      "count((for $i in (1) return SPLIT))", "{'a': SPLIT}.b", "[SPLIT]",
      "for $i in (1) let $m := SPLIT where $m.revision = 2 return ($m, $m)",
      "declare function local:f() { SPLIT }; let $m := local:f() return 7",
      "declare function local:f() { SPLIT }; let $m := (local:f(), 7) return ($m, $m)",
      "declare function local:f() { SPLIT }; declare function local:g() { (local:f(), 7) }; let $m := (local:g(), 7) return 7",
      "declare function local:g() { (local:f(), 7) }; declare function local:f() { SPLIT }; let $m := (local:g(), 7) return 7",
      "declare function local:f() { for $i in (1) return SPLIT }; let $m := local:f() return ($m, $m)",
      "declare %local:once function local:f() { SPLIT }; let $m := (local:f(), 7) return 7",
      "declare function local:g($a) { ($a, $a) }; local:g((for $i in (1) return SPLIT))",
      "declare function local:g($a) { 7 }; local:g((for $i in (1) return SPLIT))"})
  @Verifies("VTP-601")
  void aCallRunsExactlyOnce(final String query) {
    run(query.replace("SPLIT", SPLIT));
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void anExpressionWithoutASplitIsStillEvaluatedOnlyIfItIsUsed() {
    final String fails = "declare function local:fails() { 1 idiv 0 }; ";
    final String unused = "let $unused := (for $i in (1) return local:fails()) ";
    assertEquals("7", run(fails + unused + "return 7"));
    assertEquals("7", run(fails + unused + "let $m := " + SPLIT + " return 7"));
  }

  @Test
  @Verifies("VTP-601")
  void aQueryWithoutASplitMayStillUpdate() {
    run("declare function local:city() { 'Bonn' }; "
        + "replace json value of jn:doc('crm','customers')[2].city with local:city()");
    assertStored(2, R1 + "," + R2 + "," + R3.replace("Berlin", "Bonn"));
  }

  /** The block-parallel chain compiles a FLWOR in another way. */
  @ParameterizedTest
  @ValueSource(strings = {"let $m := (for $i in (1) return SPLIT) return 7",
      "let $m := (for $i in (1) return SPLIT) return ($m, $m)", "for $i in (1) let $m := SPLIT return 7"})
  @Verifies("VTP-601")
  void aCallRunsExactlyOnceInAParallelQuery(final String query) {
    try (SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain parallel = SirixCompileChain.createParallel(null, store)) {
      new Query(parallel, text(query.replace("SPLIT", SPLIT))).evaluate(context);
      assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
    }
  }

  /** A caller may iterate the result of a query as often as it wants. */
  @Test
  @Verifies("VTP-601")
  void readingTheResultAgainDoesNotSplitAgain() {
    final Sequence result =
        new Query(chain, text("for $i in (1) return " + SPLIT)).evaluate(context(CommitStrategy.AUTO));
    final String first = serialize(result);
    assertEquals(first, serialize(result));
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
  }

  @ParameterizedTest
  @ValueSource(strings = {"declare variable $m := SPLIT; 7", "declare variable $m := (7, SPLIT); $m",
      "declare function local:f() { SPLIT }; declare variable $m := local:f(); 7"})
  @Verifies("VTP-601")
  void aSplitInAGlobalVariableIsRefused(final String query) {
    assertRefused("VTP0008", query.replace("SPLIT", SPLIT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"(SPLIT, insert json {'a':1} into jn:doc('crm','customers')[0])",
      "let $m := SPLIT return replace json value of jn:doc('crm','customers')[1].city with 'Bonn'",
      "let $m := SPLIT return delete json jn:doc('crm','customers')[1].city",
      "let $m := SPLIT return rename json jn:doc('crm','customers')[1].city as 'town'",
      "let $m := SPLIT return append json 1 into jn:doc('crm','customers')",
      "let $m := SPLIT return jn:drop-resource('crm','customers')",
      "declare updating function local:u() { delete json jn:doc('crm','customers')[1].city }; let $m := SPLIT return local:u()",
      "declare function local:f() { SPLIT }; let $m := local:f() return delete json jn:doc('crm','customers')[1].city"})
  @Verifies("VTP-601")
  void aSplitWithAnUpdateIsRefusedBeforeTheQueryRuns(final String query) {
    assertRefused("VTP0008", query.replace("SPLIT", SPLIT));
  }

  @Test
  @Verifies("VTP-601")
  void aLoopIsRefusedAndNamesTheRevisionOfTheFirstSplit() {
    final QueryException refusal = assertThrows(QueryException.class, () -> run(
        "for $r in jn:doc('crm','customers')[] return jn:update-valid-time-portion($r,'Mar','Jun'," + MUNICH + ")"));
    assertEquals(code("VTP0008"), refusal.getCode());
    assertTrue(refusal.getMessage().contains("revision 2"), refusal.getMessage());
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
    assertNoWriter();
  }

  /**
   * Also if the first one changed nothing: whether a query is refused does not depend on the data.
   */
  @Test
  @Verifies("VTP-601")
  void aSecondSplitIsRefusedAfterOneThatAffectedNothing() {
    final QueryException refusal = assertRefused("VTP0008",
        "(jn:delete-valid-time-portion((for $c in jn:doc('crm','customers')[] where $c.id eq 'r3' return $c),'Jan','Mar'),"
            + SPLIT + ")");
    assertTrue(refusal.getMessage().contains("affected no record of revision 1"), refusal.getMessage());
  }

  @Test
  @Verifies("VTP-601")
  void aSecondSplitIsRefusedWhileTheFirstOneWaitsForItsCommit() {
    final QueryException refusal = assertThrows(QueryException.class,
        () -> evaluate(context(CommitStrategy.EXPLICIT), "(" + SPLIT + "," + SPLIT + ")"));
    assertEquals(code("VTP0008"), refusal.getCode());
    assertTrue(refusal.getMessage().contains("waiting for its commit as revision 2"), refusal.getMessage());
    final JsonNodeTrx writer = session("customers").getNodeTrx().orElseThrow();
    writer.rollback();
    writer.close();
    assertStored(1, R1 + "," + R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void everyResourceAndEveryQueryMayHaveOneSplit() {
    create("other", "[" + R1 + "]");
    final SirixQueryContext context = context(CommitStrategy.AUTO);
    evaluate(context, "(" + SPLIT + "," + SPLIT.replace("customers", "other") + ")");
    assertStored("other", 2, R1_IN_THREE);
    evaluate(context,
        "jn:delete-valid-time-portion((for $c in jn:doc('crm','customers')[] where $c.id eq 'r1' return $c),(),())");
    assertStored(3, R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void explicitCommitWaitsForTheCaller() {
    final SirixQueryContext context = context(CommitStrategy.EXPLICIT);
    final String result = evaluate(context, SPLIT);
    assertTrue(result.contains("\"baseRevision\":1,\"revision\":2,\"committed\":false,"), result);
    assertStored(1, R1 + "," + R2 + "," + R3);

    final QueryException refusal = assertThrows(QueryException.class,
        () -> evaluate(context, "jn:delete-valid-time-portion(jn:doc('crm','customers')[],(),())"));
    assertEquals(code("VTP0008"), refusal.getCode());

    final JsonNodeTrx writer = session("customers").getNodeTrx().orElseThrow();
    writer.commit();
    writer.close();
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void anExplicitQueryCanCommitItsSplit() {
    evaluate(context(CommitStrategy.EXPLICIT),
        "let $doc := jn:doc('crm','customers') let $m := " + SPLIT + " return sdb:commit($doc)");
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
    session("customers").getNodeTrx().ifPresent(JsonNodeTrx::close);
  }

  /**
   * The store owns the writer of an explicit split, as it owns that of every other explicit update.
   */
  @Test
  @Verifies("VTP-601")
  void closingTheStoreCommitsAnExplicitSplit() {
    evaluate(context(CommitStrategy.EXPLICIT), SPLIT);
    chain.close();
    store.close();
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithJsonStore(store);
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
  }

  /** The planner must not estimate with the values of the revision before. */
  @Test
  @Verifies("VTP-601")
  void aSplitInvalidatesTheStatisticsOfItsResource() {
    final StatisticsCatalog catalog = StatisticsCatalog.getInstance();
    final Histogram histogram = new Histogram.Builder(4).addValue(1).build();
    catalog.put("crm", "customers", "city", histogram);
    catalog.put("crm", "other", "city", histogram);
    try {
      run(SPLIT);
      assertNull(catalog.get("crm", "customers", "city"));
      assertSame(histogram, catalog.get("crm", "other", "city"));
    } finally {
      catalog.invalidateDatabase("crm");
    }
  }

  @Test
  @Verifies("VTP-601")
  void aSplitNeedsThePermissionToWriteAndLeavesNoTraceWithoutIt() {
    final JsonDBStore readOnly = (JsonDBStore) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonDBStore.class, MutationAuthorizer.class}, (ignored, method, arguments) -> {
          if (method.getDeclaringClass() == MutationAuthorizer.class) {
            throw new IllegalStateException(method.getName() + " " + arguments[0] + " " + arguments[1]);
          }
          return method.invoke(store, arguments);
        });
    final RuntimeException refusal =
        assertThrows(RuntimeException.class, () -> evaluate(SirixQueryContext.createWithJsonStore(readOnly), SPLIT));
    assertEquals("authorizeWrite crm customers", refusal.getMessage());
    assertNoWriter();
    assertStored(1, R1 + "," + R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  void theRevisionCarriesTheMessageAndTheTimeOfTheContext() {
    final Instant time = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(null, store,
        CommitStrategy.AUTO, "late report of a move", time);
    evaluate(context, SPLIT);
    try (var rtx = session("customers").beginNodeReadOnlyTrx(2)) {
      assertEquals("late report of a move", rtx.getCommitCredentials().getMessage());
      assertEquals(time, rtx.getRevisionTimestamp());
    }
  }

  @Test
  @Verifies("VTP-601")
  void itemsTheQueryHoldsKeepTheirRevision() {
    assertEquals("\"" + instant("Jan") + "\" 5",
        run("let $doc := jn:doc('crm','customers') let $r := $doc[0] let $m := " + SPLIT
            + " return ($r.validFrom, count(jn:doc('crm','customers')[]))"));
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void anEmptySelectionReturnsZeroCounts() {
    assertEquals(
        text("{'operation':'update','baseRevision':null,'revision':null,'committed':false,"
            + "'selected':0,'affected':0,'created':0,'deleted':0,'records':[]}"),
        run(SPLIT.replace("'r1'", "'nobody'")));
    assertEquals(
        text("{'operation':'delete','baseRevision':null,'revision':null,'committed':false,"
            + "'selected':0,'affected':0,'created':0,'deleted':0,'records':[]}"),
        run("jn:delete-valid-time-portion((),'Mar','Jun')"));
    assertStored(1, R1 + "," + R2 + "," + R3);
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void aSelectionThatIsNotAffectedCreatesNoRevision() {
    final String result = run("jn:delete-valid-time-portion(jn:doc('crm','customers')[],'Sep',())");
    assertTrue(result.contains("\"baseRevision\":1,\"revision\":1,\"committed\":false,\"selected\":3,\"affected\":0"),
        result);
    assertStored(1, R1 + "," + R2 + "," + R3);
    assertNoWriter();
  }

  /**
   * The items are of revision 1; revision 2 changed a record that is neither selected nor next to it.
   */
  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-402")
  void olderItemsAreSplitOnTheNewestRevision() {
    run("replace json value of jn:doc('crm','customers')[2].city with 'Bonn'");
    final String result = run(SPLIT.replace("'customers'", "'customers',1"));
    assertTrue(result.contains("\"baseRevision\":2,\"revision\":3,"), result);
    assertStored(3, R1_IN_THREE + "," + R2 + "," + R3.replace("Berlin", "Bonn"));
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-402")
  void aStaleItemIsRefusedAndNothingIsReverted() {
    run("replace json value of jn:doc('crm','customers')[0].city with 'Bonn'");
    assertThrows(SirixPreconditionFailedException.class,
        () -> run("jn:delete-valid-time-portion(jn:doc('crm','customers',1)[],'Mar','Jun')"));
    assertStored(2, R1.replace("Berlin", "Bonn") + "," + R2 + "," + R3);
    assertNoWriter();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "VTP0001 | jn:delete-valid-time-portion(RECORDS,'Mar','Mar') | start",
      "VTP0002 | jn:delete-valid-time-portion(RECORDS,'soon','Mar') | start",
      "VTP0002 | jn:delete-valid-time-portion((),'Mar','soon') | end",
      "VTP0006 | jn:update-valid-time-portion(RECORDS,'Mar','Jun',{'op':'remove'}) | patch",
      "VTP0006 | jn:update-valid-time-portion((),'Mar','Jun','no patch') | patch",
      "VTP0006 | jn:update-valid-time-portion(RECORDS,'Mar','Jun',()) | patch",
      "VTP0006 | jn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'replace','path':'/city','value':1e400}]) | patch",
      "VTP0006 | jn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'remove','path':'/validTo'}]) | validTo",
      "VTP0004 | jn:delete-valid-time-portion(jn:doc('crm','customers'),'Mar','Jun') | node key 1 ",
      "VTP0007 | jn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'replace','path':'/zip','value':1}]) | node key 2"})
  @Verifies("VTP-601")
  @Verifies("VTP-603")
  @Verifies("VTP-102")
  void aRefusalHasItsCodeAndChangesNothing(final String code, final String query, final String named) {
    final QueryException refusal = assertRefused(code, query.replace("RECORDS", "jn:doc('crm','customers')[]"));
    assertTrue(refusal.getMessage().contains(named), refusal.getMessage());
    assertNoWriter();
  }

  @Test
  @Verifies("VTP-601")
  void aFailureLeavesNoWriterInAnExplicitQuery() {
    final SirixQueryContext context = context(CommitStrategy.EXPLICIT);
    assertThrows(QueryException.class, () -> evaluate(context, SPLIT.replace("/city", "/zip")));
    assertNoWriter();
    assertStored(1, R1 + "," + R2 + "," + R3);
  }

  /** The writer of a Java caller stays open; what it holds is not committed by a query. */
  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-401")
  void aWriterThatIsOpenIsUsedOnlyWithoutPendingChanges() {
    try (JsonNodeTrx writer = session("customers").beginNodeTrx()) {
      run(SPLIT);
      assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
      assertFalse(writer.isClosed());

      writer.moveTo(7);
      writer.remove();
      final QueryException refusal = assertThrows(QueryException.class,
          () -> run("jn:delete-valid-time-portion(jn:doc('crm','customers')[],(),())"));
      assertEquals(code("VTP0008"), refusal.getCode());
      writer.rollback();
    }
    assertStored(2, R1_IN_THREE + "," + R2 + "," + R3);
  }

  @ParameterizedTest
  @ValueSource(strings = {"{'validFrom':'Jan'}", "7", "(jn:doc('crm','customers')[0], jn:doc('crm','other')[0])"})
  @Verifies("VTP-601")
  void whatIsNotAStoredRecordOfOneResourceIsRefused(final String records) {
    create("other", "[" + R1 + "]");
    assertThrows(QueryException.class, () -> run("jn:delete-valid-time-portion(" + records + ",(),())"));
    assertStored(1, R1 + "," + R2 + "," + R3);
    assertStored("other", 1, R1);
    assertNoWriter();
  }

  /** The closed lookup has two answers at the instant of a split, the half-open one has one. */
  @Test
  @Verifies("VTP-202")
  void theInstantOfASplitBelongsToTheLaterPiece() {
    run(SPLIT);
    assertEquals("\"Berlin\" \"Munich\"",
        run("for $r in jn:valid-at('crm','customers',xs:dateTime('Mar')) order by $r.city return $r.city"));
    assertEquals("\"Munich\"", run("for $r in jn:open-bitemporal('crm','customers',xs:dateTime('2099-01-01T00:00:00Z'),"
        + "xs:dateTime('Mar')) return $r.city"));
  }

  private QueryException assertRefused(final String code, final String query) {
    final QueryException refusal = assertThrows(QueryException.class, () -> run(query));
    assertEquals(code(code), refusal.getCode(), refusal.getMessage());
    assertStored(1, R1 + "," + R2 + "," + R3);
    return refusal;
  }

  private void assertStored(final int head, final String records) {
    assertStored("customers", head, records);
  }

  private void assertStored(final String resource, final int head, final String records) {
    assertEquals(head, session(resource).getMostRecentRevisionNumber());
    final SirixQueryContext context = context(CommitStrategy.AUTO);
    assertEquals(text("[" + records + "]"), evaluate(context, "jn:doc('crm','" + resource + "'," + head + ")"));
  }

  private void assertNoWriter() {
    assertFalse(session("customers").getNodeTrx().isPresent());
  }

  private String run(final String query) {
    return evaluate(context(CommitStrategy.AUTO), query);
  }

  private String evaluate(final SirixQueryContext context, final String query) {
    return serialize(new Query(chain, text(query)).evaluate(context));
  }

  private static String serialize(final @Nullable Sequence result) {
    final StringWriter out = new StringWriter();
    try (PrintWriter writer = new PrintWriter(out)) {
      new StringSerializer(writer).serialize(result);
    }
    return out.toString();
  }

  private SirixQueryContext context(final CommitStrategy strategy) {
    return SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, strategy);
  }

  private JsonResourceSession session(final String resource) {
    return store.lookup("crm").getDatabase().beginResourceSession(resource);
  }

  private void create(final String resource, final String json) {
    try (var database = Databases.openJsonDatabase(directory.resolve("crm"))) {
      database.createResource(ResourceConfiguration.newBuilder(resource)
                                                   .validTimePaths("validFrom", "validTo")
                                                   .customCommitTimestamps(true)
                                                   .build());
      try (var session = database.beginResourceSession(resource); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text(json)));
      }
    }
  }

  private static String row(final String id, final String from, final String to, final String city) {
    return "{'id':'" + id + "','validFrom':'" + from + "','validTo':'" + to + "','city':'" + city + "'}";
  }

  private static QNm code(final String code) {
    return new QNm("https://sirix.io", "sdb", code);
  }

  /** Double quotes for single ones, and the instants for the names of the months. */
  private static String text(final String shorthand) {
    String text = shorthand;
    for (final String month : new String[] {"Jan", "Mar", "May", "Jun", "Jul", "Aug", "Sep"}) {
      text = text.replace("'" + month + "'", "'" + instant(month) + "'");
    }
    return text.replace('\'', '"');
  }

  private static String instant(final String month) {
    return "2026-0" + ("JanFebMarAprMayJunJulAugSep".indexOf(month) / 3 + 1) + "-01T00:00:00Z";
  }
}
