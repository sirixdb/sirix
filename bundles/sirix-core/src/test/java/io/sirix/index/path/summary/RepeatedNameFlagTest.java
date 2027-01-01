package io.sirix.index.path.summary;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.StringReader;
import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-914: which changes set the flag of a path class, and which do not. */
@DisplayName("The flag of a repeated member name")
final class RepeatedNameFlagTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  enum Route {
    CURSOR, BULK, PARALLEL
  }

  @BeforeEach
  void open() {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .buildPathSummary(true)
                                                 .hashType(HashType.NONE)
                                                 .storeNodeHistory(false)
                                                 .build());
    session = database.beginResourceSession(RESOURCE);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private static void load(final JsonNodeTrx wtx, final Route route, final String json) {
    switch (route) {
      case CURSOR -> wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      case BULK -> BulkJsonTreeAssembler.assemble(wtx, new StringReader(json));
      case PARALLEL -> ParallelBulkJsonImporter.assemble(wtx, new StringReader(json));
    }
  }

  private JsonNodeTrx stored(final String json) {
    final JsonNodeTrx wtx = session.beginNodeTrx();
    load(wtx, Route.CURSOR, json);
    wtx.commit();
    return wtx;
  }

  /** The flags in the transaction, which must be the ones a reader finds after the commit. */
  private Set<String> flags(final JsonNodeTrx wtx) {
    RepeatedNameOracle.assertFlagged(wtx, wtx.getPathSummary(), "in the transaction");
    final Set<String> flagged = RepeatedNameOracle.flaggedPaths(wtx.getPathSummary());
    wtx.commit();
    try (final PathSummaryReader summary = session.openPathSummary(); final var rtx = session.beginNodeReadOnlyTrx()) {
      RepeatedNameOracle.assertFlagged(rtx, summary, "after the commit");
      assertEquals(flagged, RepeatedNameOracle.flaggedPaths(summary), "after the commit");
    }
    return flagged;
  }

  @ParameterizedTest
  @EnumSource(Route.class)
  void anImportFlagsOnlyTheNameThatAnObjectHasTwice(final Route route) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      load(wtx, route, "[{\"a\":1,\"a\":2},{\"b\":1},{\"c\":{\"d\":[],\"e\":1,\"d\":{}}}]");
      assertEquals(Set.of("/[]/a", "/[]/c/d"), flags(wtx));
    }
  }

  @ParameterizedTest
  @EnumSource(Route.class)
  void anImportOfTheSameNameInTwoObjectsFlagsNothing(final Route route) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      load(wtx, route, "[{\"a\":1},{\"a\":2,\"b\":1,\"c\":{\"a\":1}},{\"c\":{\"a\":1}}]");
      assertEquals(Set.of(), flags(wtx));
    }
  }

  @ParameterizedTest
  @EnumSource(Route.class)
  void aNameSpelledWithAnEscapeSequenceIsTheSameName(final Route route) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      load(wtx, route, "[{\"a\":1,\"\\u0061\":2},{\"\\u0062\":1},{\"b\":1,\"c\":3,\"\\u0062\":2}]");
      assertEquals(Set.of("/[]/a", "/[]/b"), flags(wtx));
    }
  }

  @ParameterizedTest
  @EnumSource(Route.class)
  void anInsertAfterAnImportInTheSameTransactionIsNoticed(final Route route) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      load(wtx, route, "[{\"a\":1,\"b\":2},{\"a\":1},{\"b\":1}]");
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(3));
      moveToElement(wtx, 2);
      wtx.insertObjectRecordAsFirstChild("a", new NumberValue(3));
      assertEquals(Set.of("/[]/b"), flags(wtx));
    }
  }

  @Test
  void aValueTooLongForItsPageHidesNoNameAndFlagsNone() {
    final String text = "\"" + "long value ".repeat(20_000) + "\"";
    try (final JsonNodeTrx wtx =
        stored("[{\"a\":1,\"s\":" + text + ",\"t\":" + text + "},{\"b\":1,\"s\":1,\"a\":1},{\"s\":" + text + "}]")) {
      wtx.commit();
    }
    session.close();
    database.close();
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(directory.resolve("database"));
    session = database.beginResourceSession(RESOURCE);
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(3));
      moveToElement(wtx, 2);
      wtx.insertObjectRecordAsLastChild("s", new NumberValue(3));
      assertEquals(Set.of("/[]/s"), flags(wtx));
    }
  }

  private static void moveToElement(final JsonNodeTrx wtx, final int index) {
    wtx.moveToDocumentRoot();
    assertTrue(wtx.moveToFirstChild());
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
  }

  private static void moveToMember(final JsonNodeTrx wtx, final int element, final int member) {
    moveToElement(wtx, element);
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < member; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
  }

  @Test
  void anInsertAtEachPlaceOfAnOldObjectIsNoticed() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":2,\"c\":3,\"d\":4},{\"x\":0}]")) {
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsFirstChild("a", new NumberValue(1));
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("b", new ArrayValue());
      moveToMember(wtx, 0, 1);
      wtx.insertObjectRecordAsLeftSibling("c", new ObjectValue());
      moveToMember(wtx, 0, 1);
      wtx.insertObjectRecordAsRightSibling("d", new NumberValue(1));
      moveToMember(wtx, 0, 1);
      wtx.insertObjectRecordAsRightSibling("x", new NumberValue(1));
      assertEquals(Set.of("/[]/a", "/[]/b", "/[]/c", "/[]/d"), flags(wtx));
    }
  }

  @Test
  void aReplacementRepeatsNothing() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":2},{\"a\":1,\"b\":2},{\"a\":1}]")) {
      for (int element = 1; element >= 0; element--) {
        moveToMember(wtx, element, 1);
        wtx.replaceObjectRecordValue(new ArrayValue());
        moveToMember(wtx, element, 0);
        wtx.replaceObjectRecordValue(new NumberValue(7));
      }
      assertEquals(Set.of(), flags(wtx));
    }
  }

  @Test
  void aRemovedMemberDoesNotCountAndTheFlagStays() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":2},{\"a\":1,\"b\":1}]")) {
      moveToMember(wtx, 0, 0);
      wtx.remove();
      moveToMember(wtx, 1, 0);
      wtx.remove();
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      assertEquals(Set.of(), flags(wtx));
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      moveToMember(wtx, 0, 1);
      wtx.remove();
      assertEquals(Set.of("/[]/a"), flags(wtx), "no removal clears a flag");
    }
  }

  @Test
  void aRenameToANameOfTheObjectIsNoticed() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":2},{\"a\":1,\"c\":2},{\"b\":1,\"c\":[1]}]")) {
      moveToMember(wtx, 0, 1);
      wtx.setObjectKeyName("c");
      assertEquals(Set.of(), flags(wtx));
      moveToMember(wtx, 0, 1);
      wtx.setObjectKeyName("a");
      moveToMember(wtx, 2, 0);
      wtx.setObjectKeyName("c");
      assertEquals(Set.of("/[]/a", "/[]/c"), flags(wtx));
    }
  }

  @Test
  void aRenameOrAMoveAboveARepetitionTakesItAlong() {
    try (final JsonNodeTrx wtx =
        stored("[{\"p\":{\"a\":1,\"a\":2}},{\"p\":{\"a\":1}},{\"q\":{\"a\":1}},{\"p\":{\"b\":1,\"b\":1}},{\"b\":1}]")) {
      moveToMember(wtx, 0, 0);
      wtx.setObjectKeyName("q");
      assertEquals(Set.of("/[]/p/a", "/[]/p/b", "/[]/q/a"), flags(wtx));
      moveToMember(wtx, 3, 0);
      final long moved = wtx.getNodeKey();
      moveToMember(wtx, 2, 0);
      wtx.moveSubtreeToFirstChild(moved);
      assertEquals(Set.of("/[]/p/a", "/[]/q/a", "/[]/q/p/b"), flags(wtx));
    }
  }

  @Test
  void aMoveIntoAnObjectWithTheNameIsNoticed() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":[1]},{\"a\":1,\"c\":2},{\"b\":[1]}]")) {
      moveToMember(wtx, 0, 0);
      final long a = wtx.getNodeKey();
      moveToMember(wtx, 0, 1);
      final long b = wtx.getNodeKey();
      moveToMember(wtx, 2, 0);
      wtx.moveSubtreeToRightSibling(a);
      assertEquals(Set.of(), flags(wtx));
      moveToElement(wtx, 1);
      wtx.moveSubtreeToFirstChild(a);
      moveToMember(wtx, 2, 0);
      wtx.moveSubtreeToLeftSibling(b);
      assertEquals(Set.of("/[]/a", "/[]/b"), flags(wtx));
    }
  }

  @Test
  void aCopyTakesItsRepetitionsAlongAndIsCheckedItself() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":{\"x\":1,\"x\":2},\"b\":1},{\"b\":{\"x\":1}}]");
        final var rtx = session.beginNodeReadOnlyTrx()) {
      moveToMember(wtx, 0, 0);
      assertTrue(rtx.moveTo(wtx.getNodeKey()));
      moveToMember(wtx, 1, 0);
      wtx.copySubtreeAsFirstChild(rtx);
      assertEquals(Set.of("/[]/a/x", "/[]/b/a/x"), flags(wtx));
      moveToMember(wtx, 0, 1);
      wtx.copySubtreeAsRightSibling(rtx);
      assertEquals(Set.of("/[]/a", "/[]/a/x", "/[]/b/a/x"), flags(wtx));
    }
  }

  @Test
  void aRollbackARevertAndATruncationBringTheFlagsOfTheirRevisionBack() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":1},{\"a\":1}]")) {
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      wtx.rollback();
      assertEquals(Set.of(), flags(wtx));
      final int clean = wtx.getRevisionNumber() - 1;
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      assertEquals(Set.of("/[]/a"), flags(wtx));
      wtx.revertTo(clean);
      assertEquals(Set.of(), flags(wtx));
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(2));
      assertEquals(Set.of("/[]/b"), flags(wtx));
      wtx.truncateTo(clean);
      wtx.rollback();
      assertEquals(Set.of(), flags(wtx));
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      assertEquals(Set.of("/[]/a"), flags(wtx));
      try (final PathSummaryReader summary = session.openPathSummary(clean)) {
        assertEquals(Set.of(), RepeatedNameOracle.flaggedPaths(summary));
      }
    }
  }

  @Test
  void aMemberOnAPageThatTheChangeDoesNotReadSetsTheFlagUnseen() {
    final StringBuilder json = new StringBuilder("[{\"a\":1},{");
    for (int i = 0; i < 3_000; i++) {
      json.append(i == 0
          ? ""
          : ",").append("\"m").append(i).append("\":1");
    }
    try (final JsonNodeTrx wtx = stored(json.append("}]").toString())) {
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("new", new NumberValue(1));
      assertEquals(Set.of(), flags(wtx), "a new path class needs no look");
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("m1500", new NumberValue(1));
      assertEquals(Set.of("/[]/m1500"), flags(wtx));
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(1));
      assertEquals(Set.of("/[]/a", "/[]/m1500"), flags(wtx), "the members are out of reach");
    }
  }
}
