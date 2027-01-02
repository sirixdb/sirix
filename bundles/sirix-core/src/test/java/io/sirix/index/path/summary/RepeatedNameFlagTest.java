package io.sirix.index.path.summary;

import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.index.path.PCRValue;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringReader;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.brackit.query.util.path.Path.parse;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-915: which changes set the flag of a path class, and which do not. */
@DisplayName("The flag of a repeated member name")
@ParameterizedClass(name = "stored as rows: {0}")
@ValueSource(booleans = {false, true})
final class RepeatedNameFlagTest {

  @Parameter
  boolean asRows;

  private ForcedForms forms;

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
    forms = asRows
        ? ForcedForms.rows()
        : ForcedForms.slotted();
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
    forms.close();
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

  /**
   * The names have keys of one to five stored bytes, two of them the same hash and one no character.
   * Each one comes into an object that has all the others, and into one that has it as well.
   */
  @Test
  void eachNameIsToldFromTheOthers() {
    final List<String> names = List.of("", "0", "1", "a", "Aa", "BB", "abc", "abd", "abcd", "abce", "abcdef", "abcdeg",
        "polygenelubricants", "value");
    final StringBuilder json = new StringBuilder("[{\"first\":1");
    for (final String name : names) {
      json.append(",\"").append(name).append("\":1");
    }
    json.append('}');
    for (final String missing : names) {
      json.append(",{\"first\":1");
      for (final String name : names) {
        if (!name.equals(missing)) {
          json.append(",\"").append(name).append("\":1");
        }
      }
      json.append('}');
    }
    try (final JsonNodeTrx wtx = stored(json.append(']').toString())) {
      for (int i = 0; i < names.size(); i++) {
        moveToElement(wtx, i + 1);
        wtx.insertObjectRecordAsLastChild(names.get(i), new NumberValue(1));
      }
      assertEquals(Set.of(), flags(wtx), "each object lacked the name");
      final Set<String> expected = new HashSet<>();
      for (int i = 0; i < names.size(); i++) {
        moveToMember(wtx, 0, i / 2);
        wtx.insertObjectRecordAsRightSibling(names.get(i), new NumberValue(1));
        expected.add("/[]/" + names.get(i));
        assertEquals(expected, flags(wtx), names.get(i));
      }
    }
  }

  /** The objects have different sizes, so some have a member in the last bytes of a page. */
  @Test
  void aMemberAtTheEndOfAPageIsSeen() {
    final int objects = 400;
    final StringBuilder json = new StringBuilder("[{\"absent\":1");
    for (int i = 0; i < objects; i++) {
      json.append(",\"p").append(i).append("\":1");
    }
    json.append('}');
    for (int i = 0; i < objects; i++) {
      json.append(",{\"x\":1,\"p")
          .append(i)
          .append("\":\"")
          .append("text ".repeat(10 + i % 13))
          .append("\",\"y\":\"")
          .append("more ".repeat(10 + i % 7))
          .append("\"}");
    }
    try (final JsonNodeTrx wtx = stored(json.append(']').toString())) {
      for (int i = 0; i < objects; i++) {
        moveToElement(wtx, i + 1);
        wtx.insertObjectRecordAsLastChild("absent", new NumberValue(1));
      }
      assertEquals(Set.of(), flags(wtx));
      final Set<String> expected = new HashSet<>();
      for (int i = 0; i < objects; i++) {
        moveToElement(wtx, i + 1);
        wtx.insertObjectRecordAsFirstChild("p" + i, new NumberValue(1));
        expected.add("/[]/p" + i);
      }
      assertEquals(expected, flags(wtx));
    }
  }

  /** One check for a record has to do for all its fields: none of them may end behind the page. */
  @Test
  void noRecordIsReadOverTheEndOfItsPage() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(65_536);
      assertEquals(page.address() + 65_536, RepeatedNames.lastStart(page) + RepeatedNames.RECORD_REACH);
    }
    // The kind, a place for each field, 255 bytes up to the last field, and the eight bytes read there.
    for (final NodeKind kind : NodeKind.values()) {
      if (kind.getId() >= 0 && NodeFieldLayout.nameKeyFieldIndexForKind(kind.getId()) >= 0) {
        assertTrue(1 + NodeFieldLayout.fieldCountForKind(kind.getId()) + 255 + Long.BYTES <= RepeatedNames.RECORD_REACH,
            kind.name());
      }
    }
    assertEquals(Long.MIN_VALUE, RepeatedNames.lastStart(MemorySegment.ofArray(new byte[1_024])),
        "a page on the heap has no address");
  }

  /**
   * The first insert finds its name near the end of the object. The next ones want all names, of
   * which most lie on pages that the transaction has not changed.
   */
  @Test
  void everyInsertIntoAnObjectOutOfReachIsNoticed() {
    try (final JsonNodeTrx wtx = stored(object(3_000))) {
      moveToElement(wtx, 0);
      final long object = wtx.getNodeKey();
      for (final String name : List.of("m2998", "m10", "m20", "m30")) {
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild(name, new NumberValue(1));
      }
      assertEquals(Set.of("/[]/m2998", "/[]/m10", "/[]/m20", "/[]/m30"), flags(wtx));
    }
  }

  /**
   * The new member comes between two others in the middle of the object, so that the walk leaves a
   * full page of the transaction for one that it has not changed.
   */
  @Test
  void aNameBehindThePageOfTheNeighboursIsNoticed() {
    try (final JsonNodeTrx wtx = stored(object(5_000))) {
      moveToElement(wtx, 0);
      wtx.moveToFirstChild();
      for (int i = 0; i < 2_500; i++) {
        wtx.moveToRightSibling();
      }
      wtx.insertObjectRecordAsRightSibling("m5", new NumberValue(1));
      assertEquals(Set.of("/[]/m5"), flags(wtx));
    }
  }

  private static String object(final int members) {
    final StringBuilder json = new StringBuilder("[{");
    for (int i = 0; i < members; i++) {
      json.append(i == 0
          ? ""
          : ",").append("\"m").append(i).append("\":1");
    }
    return json.append("}]").toString();
  }

  /**
   * A copy of the whole history brings the flag along in the revision that set it. The move changes
   * nothing of the class but the flag: as many members as before have the name.
   */
  @Test
  void aCopyOfTheHistoryKeepsTheFlagOfEachRevision() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1},{\"a\":2},{\"c\":1}]")) {
      moveToElement(wtx, 1);
      wtx.moveToFirstChild();
      final long moved = wtx.getNodeKey();
      moveToElement(wtx, 0);
      wtx.moveSubtreeToFirstChild(moved);
      wtx.commit();
      moveToElement(wtx, 2);
      wtx.insertSubtreeAsRightSibling(JsonShredder.createStringReader("{\"b\":1,\"b\":2}"), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }
    database.createResource(ResourceConfiguration.newBuilder("copy")
                                                 .buildPathSummary(true)
                                                 .hashType(HashType.NONE)
                                                 .storeNodeHistory(false)
                                                 .build());
    try (final JsonResourceSession target = database.beginResourceSession("copy")) {
      try (final var first = session.beginNodeReadOnlyTrx(1); final JsonNodeTrx wtx = target.beginNodeTrx()) {
        new JsonResourceCopy.Builder(wtx, first, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                               .build()
                                                                               .call();
      }
      final List<Set<String>> expected = List.of(Set.of(), Set.of("/[]/a"), Set.of("/[]/a", "/[]/b"));
      assertEquals(expected.size(), session.getMostRecentRevisionNumber());
      assertEquals(expected.size(), target.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= expected.size(); revision++) {
        try (final PathSummaryReader source = session.openPathSummary(revision);
            final PathSummaryReader copied = target.openPathSummary(revision)) {
          assertEquals(expected.get(revision - 1), RepeatedNameOracle.flaggedPaths(source), "source " + revision);
          assertEquals(expected.get(revision - 1), RepeatedNameOracle.flaggedPaths(copied), "copy " + revision);
        }
      }
    }
  }

  /** A page holds 256 KiB. What does not fit is kept beside it, and is a member like any other. */
  @ParameterizedTest
  @ValueSource(strings = {"x", "m2", "x y z", "x m899 m5 m700"})
  void aMemberBesideAFullPageIsTold(final String inserted) {
    final StringBuilder json = new StringBuilder("[{");
    for (int i = 0; i < 900; i++) {
      json.append("\"m").append(i).append("\":\"").append("0123456789".repeat(40)).append("\",");
    }
    json.append("\"last\":1},{\"x\":1,\"y\":1,\"z\":1}]");
    try (final JsonNodeTrx wtx = stored(json.toString())) {
      moveToElement(wtx, 0);
      final long object = wtx.getNodeKey();
      final Set<String> expected = new HashSet<>();
      for (final String name : inserted.split(" ")) {
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild(name, new NumberValue(1));
        if (name.startsWith("m")) {
          expected.add("/[]/" + name);
        }
      }
      final PageContainer pages = requireNonNull(
          wtx.getStorageEngineWriter().getChangedDocumentPage(object >> Constants.NDP_NODE_COUNT_EXPONENT));
      assertTrue(((KeyValueLeafPage) pages.getComplete()).getSideSlotCount() > 100, "fixture: a full page");
      assertEquals(expected, flags(wtx));
    }
  }

  /**
   * A transaction may fill its page. A member that is changed there and grows, as its new class has a
   * longer key, then leaves the page.
   */
  @ParameterizedTest
  @ValueSource(strings = {"m200", "m700", "m899"})
  void aRenamedMemberThatLeavesItsFullPageIsTold(final String repeated) {
    final String text = "0123456789".repeat(40);
    try (final JsonNodeTrx wtx = stored("[{\"old\":1}]")) {
      moveToElement(wtx, 0);
      final long object = wtx.getNodeKey();
      wtx.moveToFirstChild();
      final long member = wtx.getNodeKey();
      wtx.setNumberValue(2);
      for (int i = 0; i < 900; i++) {
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild("m" + i, new StringValue(text));
      }
      wtx.moveTo(member);
      wtx.setObjectKeyName(repeated);
      final PageContainer pages = requireNonNull(wtx.getStorageEngineWriter().getChangedDocumentPage(0));
      assertNotNull(((KeyValueLeafPage) pages.getModified()).getRecord((int) member), "fixture: no room in the page");
      assertEquals(Set.of("/[]/" + repeated), flags(wtx));
    }
  }

  /**
   * The page is full when the member gets its new name, so that only an object holds it: the page
   * from before the transaction still has the old name.
   */
  @Test
  void aMemberRenamedInAFullPageHasNotItsOldNameAnyMore() {
    final String text = "0123456789".repeat(40);
    try (final JsonNodeTrx wtx = stored("[{\"old\":1,\"x\":1,\"y\":1,\"w\":1,\"z\":1},{\"old\":1}]")) {
      moveToElement(wtx, 0);
      wtx.moveToFirstChild();
      final long member = wtx.getNodeKey();
      for (int i = 0; i < 900; i++) {
        insertText(wtx, "m" + i, text);
      }
      wtx.moveTo(member);
      wtx.setObjectKeyName("new");
      // So that the transaction does not remember just this name as the last one that left.
      remove(wtx, 0, "w");
      final PageContainer pages = requireNonNull(wtx.getStorageEngineWriter().getChangedDocumentPage(0));
      final KeyValueLeafPage changed = (KeyValueLeafPage) pages.getModified();
      assertNotNull(changed.getRecord((int) member), "fixture: an object");
      assertEquals(0L, changed.getInlineRecords(0) >>> member & 1L, "fixture: nothing in the page");
      insert(wtx, 0, "old");
      assertEquals(Set.of(), flags(wtx));
    }
  }

  private static void insertText(final JsonNodeTrx wtx, final String name, final String text) {
    moveToElement(wtx, 1);
    wtx.insertObjectRecordAsLastChild(name, new StringValue(text));
  }

  /** Move to the member of a name in an element of the root array. */
  private static void moveToMember(final JsonNodeTrx wtx, final int element, final String name) {
    moveToElement(wtx, element);
    assertTrue(wtx.moveToFirstChild());
    while (!name.equals(wtx.getName().getLocalName())) {
      assertTrue(wtx.moveToRightSibling(), name);
    }
  }

  private static void insert(final JsonNodeTrx wtx, final int element, final String... names) {
    for (final String name : names) {
      moveToElement(wtx, element);
      wtx.insertObjectRecordAsLastChild(name, new NumberValue(1));
    }
  }

  private static void remove(final JsonNodeTrx wtx, final int element, final String name) {
    moveToMember(wtx, element, name);
    wtx.remove();
  }

  /** A class that has its flag is not written again for the next repetition. */
  @Test
  void theFlagIsSetOnce() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"a\":2,\"b\":1,\"b\":2}]")) {
      moveToMember(wtx, 0, "b");
      final long member = wtx.getNodeKey();
      final PathSummaryReader paths = wtx.getPathSummary();
      final PathNode path = requireNonNull(paths.getPathNodeForPathNodeKey(wtx.getPathNodeKey()));
      final long object = wtx.getParentKey();
      final RepeatedNames names =
          new RepeatedNames(wtx.getStorageEngineWriter(), paths, wtx.getMaxNodeKey(), paths.getMaxNodeKey());
      assertTrue(path.isNameRepeated(), "the control");
      assertFalse(names.memberAdded(path, object, member, MemberLookup.NONE));
    }
  }

  @Test
  void aNameThatCameBackCounts() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"z\":1},{}]")) {
      insert(wtx, 1, "a");
      remove(wtx, 0, "a");
      insert(wtx, 0, "a", "a");
      assertEquals(Set.of("/[]/a"), flags(wtx));
    }
  }

  @Test
  void aNameThatCameAfterTheOthersWereReadCounts() {
    try (final JsonNodeTrx wtx = stored("[{\"a\":1,\"b\":1},{\"c\":1}]")) {
      insert(wtx, 1, "p", "q", "x");
      insert(wtx, 0, "p", "q", "x", "x");
      assertEquals(Set.of("/[]/x"), flags(wtx));
    }
  }

  /**
   * The names of more objects than are kept: the one that was read last still forgets a name that
   * left.
   */
  @Test
  void aNameThatLeftAfterTheOthersWereReadDoesNotCount() {
    final int objects = 12;
    try (final JsonNodeTrx wtx = stored("[" + "{\"a\":1,\"b\":1,\"c\":1},".repeat(objects) + "{\"p\":1,\"q\":1}]")) {
      for (int i = 0; i < objects; i++) {
        insert(wtx, i, "p", "q");
        remove(wtx, i, "a");
        remove(wtx, i, "b");
        insert(wtx, i, "a", "b");
      }
      assertEquals(Set.of(), flags(wtx));
      insert(wtx, objects - 1, "c");
      assertEquals(Set.of("/[]/c"), flags(wtx));
    }
  }

  @Test
  void aNameBelowARenamedMemberCounts() {
    try (final JsonNodeTrx wtx = stored("[{\"p\":{\"a\":1}},{\"p\":{\"a\":1}},{\"q\":{\"b\":1}}]")) {
      moveToMember(wtx, 1, "p");
      wtx.setObjectKeyName("q");
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(1));
      assertEquals(Set.of("/[]/q/a"), flags(wtx));
    }
  }

  /** Each way to version a page brings the members beside it along in its own way. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRenamedMemberBesideAStoredFullPageIsTold(final VersioningType versioning) {
    final String text = "0123456789".repeat(40);
    final StringBuilder json = new StringBuilder("[{");
    for (int i = 0; i < 900; i++) {
      json.append("\"m").append(i).append("\":\"").append(text).append("\",");
    }
    database.createResource(ResourceConfiguration.newBuilder(versioning.name())
                                                 .buildPathSummary(true)
                                                 .hashType(HashType.NONE)
                                                 .versioningApproach(versioning)
                                                 .build());
    try (final JsonResourceSession versioned = database.beginResourceSession(versioning.name());
        final JsonNodeTrx wtx = versioned.beginNodeTrx()) {
      load(wtx, Route.CURSOR, json + "\"last\":1}]");
      wtx.commit();
      moveToElement(wtx, 0);
      wtx.moveToFirstChild();
      final long first = wtx.getNodeKey();
      for (final int member : new int[] {899, 890, 0}) {
        wtx.moveTo(first + member);
        assertEquals("m" + member, wtx.getName().getLocalName(), "fixture");
        wtx.setObjectKeyName("m" + (member / 2 + 3));
      }
      final PageContainer pages = requireNonNull(wtx.getStorageEngineWriter().getChangedDocumentPage(0));
      assertTrue(((KeyValueLeafPage) pages.getComplete()).hasSideSlot((int) first + 898), "fixture: a full page");
      RepeatedNameOracle.assertFlagged(wtx, wtx.getPathSummary(), "in the transaction");
      assertEquals(Set.of("/[]/m452", "/[]/m448", "/[]/m3"), RepeatedNameOracle.flaggedPaths(wtx.getPathSummary()));
      wtx.commit();
    }
  }

  /** What the transaction changed counts, not what its page held before. */
  @Test
  void aNameThatTheTransactionTookAwayDoesNotCount() {
    try (final JsonNodeTrx wtx =
        stored("[{\"a\":1,\"b\":1,\"c\":1,\"d\":1,\"e\":1},{\"y\":1,\"z\":1,\"b\":1,\"c\":1}]")) {
      moveToMember(wtx, 0, 1);
      wtx.setObjectKeyName("y");
      moveToMember(wtx, 0, 2);
      wtx.setObjectKeyName("z");
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(1));
      assertEquals(Set.of(), flags(wtx), "renamed");

      moveToMember(wtx, 1, 2);
      wtx.remove();
      moveToMember(wtx, 1, 2);
      wtx.remove();
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("b", new NumberValue(1));
      assertEquals(Set.of(), flags(wtx), "removed");
    }
  }

  /** The second insert wants the class of each member, which an array names in another way. */
  @Test
  void membersOfEveryKindAreToldByASecondInsert() {
    final String members = "\"arr\":[1],\"obj\":{\"a\":1},\"str\":\"s\",\"num\":1.5,\"bool\":true,\"nul\":null";
    final List<String> names = List.of("arr", "obj", "str", "num", "bool", "nul");
    for (final String present : names) {
      try (final JsonNodeTrx wtx = stored("[{" + members + "},{\"x\":1,\"y\":[1]}]")) {
        moveToElement(wtx, 0);
        final long object = wtx.getNodeKey();
        for (final String name : List.of("x", "y", present)) {
          wtx.moveTo(object);
          wtx.insertObjectRecordAsLastChild(name, new ArrayValue());
        }
        assertEquals(Set.of("/[]/" + present), flags(wtx), present);
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.remove();
        wtx.commit();
      }
    }
  }

  /**
   * QRY-940: a node is hidden from a query if its name repeats, or the name of an object above it.
   */
  @Test
  void aReaderSaysWhichPathsLeadOverARepeatedName() {
    try (final JsonNodeTrx wtx =
        stored("{\"a\":{\"b\":{\"x\":1}},\"a\":2,\"c\":[{\"d\":1,\"d\":2,\"e\":1}],\"x\":{\"b\":1}}")) {
      assertEquals(Set.of("/a", "/c/[]/d"), flags(wtx));
    }
    try (final PathSummaryReader summary = session.openPathSummary()) {
      assertEquals(Set.of("a", "d"), summary.repeatedNames());
      final Map<String, Boolean> hidden = Map.of("/a", true, "/a/b", true, "/a/b/x", true, "/c", false, "/c/[]", false,
          "/c/[]/d", true, "/c/[]/e", false, "/x", false, "/x/b", false);
      for (final Map.Entry<String, Boolean> path : hidden.entrySet()) {
        final LongSet classes = summary.getPCRsForPaths(Set.of(parse(path.getKey(), PathParser.Type.JSON)));
        assertEquals(1, classes.size(), path.getKey());
        assertEquals(path.getValue(), summary.isNameRepeatedAlong(classes.iterator().nextLong()), path.getKey());
      }
      for (final Map.Entry<String, Boolean> path : hidden.entrySet()) {
        final PCRValue value;
        try (final var rtx = session.beginNodeReadOnlyTrx()) {
          value = new JsonPCRCollector(rtx).getPCRsForPaths(Set.of(parse(path.getKey(), PathParser.Type.JSON)));
        }
        assertEquals(path.getValue(), value.isNameRepeated(), path.getKey());
      }
    }
  }

  @Test
  void aDocumentWithoutARepetitionHasNoRepeatedName() {
    stored("{\"a\":{\"b\":1},\"b\":[{\"a\":1}]}").close();
    final PathSummaryReader summary = session.openPathSummary();
    assertEquals(Set.of(), summary.repeatedNames());
    summary.close();
    assertThrows(AssertionError.class, summary::repeatedNames);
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

  /**
   * The object that is left comes after the one that gets the member, so it is the last one with the
   * class.
   */
  @Test
  void aMemberThatMovedAwayDoesNotCount() {
    try (final JsonNodeTrx wtx = stored("[{\"z\":1},{\"z\":1}]")) {
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(1));
      final long moved = wtx.getNodeKey();
      moveToElement(wtx, 0);
      wtx.moveSubtreeToFirstChild(moved);
      moveToElement(wtx, 1);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(2));
      assertEquals(Set.of(), flags(wtx), "each object has the name once");
    }
  }

  /**
   * The objects stand one after the other in the file. One gets the name and loses it again; the ones
   * beside it get it after that. Nobody has it twice, and a second member of the name is noticed
   * still.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void aMemberThatLeftDoesNotCountForTheObjectsBeside(final int beside) {
    try (final JsonNodeTrx wtx = stored("[{},{},{},{},{\"a\":1}]")) {
      insert(wtx, 2, "a");
      remove(wtx, 2, "a");
      insert(wtx, beside, "a");
      assertEquals(Set.of(), flags(wtx));
      insert(wtx, beside, "a");
      assertEquals(Set.of("/[]/a"), flags(wtx));
    }
  }

  @Test
  void aNameLookedUpInTheLastRevisionMayHaveComeSince() {
    try (final JsonNodeTrx wtx = stored("[{\"z\":1},{\"a\":1,\"b\":1}]")) {
      final int stored = session.getMostRecentRevisionNumber();
      moveToElement(wtx, 0);
      wtx.insertObjectRecordAsLastChild("a", new NumberValue(1));
      moveToElement(wtx, 0);
      assertSame(wtx, ((InternalJsonNodeTrx) wtx).insertAbsentMemberAsLastChild("a", new NumberValue(2), stored));
      moveToElement(wtx, 0);
      ((InternalJsonNodeTrx) wtx).insertAbsentMemberAsLastChild("b", new NumberValue(2), stored);
      assertEquals(Set.of("/[]/a"), flags(wtx));
    }
  }

  /**
   * What the caller knows holds for one revision, so an automatic commit must not come between the
   * comparison of the revisions and the insert. It waits for the lock, and gets it afterwards.
   */
  @Test
  void noCommitComesBetweenTheComparisonAndTheInsert() throws InterruptedException {
    stored("[{\"z\":1}]").close();
    try (final JsonNodeTrx wtx = session.beginNodeTrx(1, TimeUnit.HOURS, AfterCommitState.KEEP_OPEN)) {
      moveToElement(wtx, 0);
      final Thread commit = new Thread(wtx::commit, "automatic commit");
      final List<Boolean> waited = new ArrayList<>();
      final ObjectRecordValue<String> value = new ObjectRecordValue<>() {
        @Override
        public NodeKind getKind() {
          if (waited.isEmpty()) {
            commit.start();
            while (commit.isAlive() && !waitsForTheTransaction(commit)) {
              Thread.onSpinWait();
            }
            waited.add(commit.isAlive());
          }
          return NodeKind.STRING_VALUE;
        }

        @Override
        public String getValue() {
          return "text";
        }
      };
      ((InternalJsonNodeTrx) wtx).insertAbsentMemberAsLastChild("a", value, session.getMostRecentRevisionNumber());
      assertEquals(List.of(true), waited, "the commit waits for the insert");
      commit.join(60_000);
      assertEquals(Thread.State.TERMINATED, commit.getState(), "the insert gave the lock back");
      assertEquals(Set.of(), flags(wtx));
    }
  }

  /** A commit waits for the lock of its transaction with a time limit. */
  private static boolean waitsForTheTransaction(final Thread thread) {
    final Thread.State state = thread.getState();
    if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
      return false;
    }
    for (final StackTraceElement frame : thread.getStackTrace()) {
      if (frame.getClassName().endsWith(".TransactionExecutionLock")) {
        return true;
      }
    }
    return false;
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
