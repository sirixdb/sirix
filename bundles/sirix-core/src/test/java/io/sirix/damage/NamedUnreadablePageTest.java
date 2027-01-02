package io.sirix.damage;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader.SlotLocation;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.cache.PageGuard;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.cas.CASIndexBuilder;
import io.sirix.index.hot.HOTIndexWriter;
import io.sirix.index.hot.HOTLongIndexWriter;
import io.sirix.index.name.NameIndexBuilder;
import io.sirix.index.path.PathIndexBuilder;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageConstants;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

import static io.brackit.query.util.path.Path.parse;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * FMT-248: a page that cannot be read is an error that names it, never an absent value or a read
 * without end. Each test damages a closed store, opens it as a new process would and asks.
 */
@Verifies("FMT-248")
final class NamedUnreadablePageTest {

  static final String RESOURCE = "damaged-resource";
  private static final Duration NO_END = Duration.ofSeconds(10);

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  // ---------------------------------------------------------------------------------------------
  // Overflow pages
  // ---------------------------------------------------------------------------------------------

  @Test
  @Verifies("JAPI-105")
  void jsonValueOnADamagedOverflowPageIsUnreadableNotAbsent() throws IOException {
    final Path database = json("[\"first\"," + quoted(1) + ",{\"big\":" + quoted(2) + ",\"n\":7},\"last\"]");
    final Map<Long, String> model = readJson(database);
    final Frame damaged = damageLength(database, longest(database));

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertOnlyDamagedNodesFail(rtx, model, damaged, 1);
    }
  }

  @Test
  @Verifies("JAPI-105")
  void writeTransactionReportsTheDamagedPageAndStaysUsable() throws IOException {
    final Path database = json("[\"first\"," + quoted(1) + ",{\"big\":" + quoted(2) + ",\"n\":7},\"last\"]");
    final Map<Long, String> model = readJson(database);
    final Frame damaged = damageLength(database, longest(database));

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        assertOnlyDamagedNodesFail(wtx, model, damaged, 1);
        // The page of the document is now one the transaction changed.
        wtx.moveToDocumentRoot();
        assertTrue(wtx.moveToFirstChild());
        wtx.insertStringValueAsFirstChild("new");
        assertOnlyDamagedNodesFail(wtx, model, damaged, 1);
        wtx.commit();
      }
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        rtx.moveToDocumentRoot();
        assertTrue(rtx.moveToFirstChild());
        assertTrue(rtx.moveToFirstChild());
        assertEquals("new", rtx.getValue());
      }
    }
  }

  @Test
  @Verifies("JAPI-105")
  void xmlTextOnADamagedOverflowPageIsUnreadableNotAbsent() throws IOException {
    final Path database = directory.resolve("damaged-database");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    final Map<Long, String> model = new LinkedHashMap<>();
    try (Database<XmlResourceSession> db = Databases.openXmlDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (XmlResourceSession session = db.beginResourceSession(RESOURCE)) {
        try (XmlNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(
              XmlShredder.createStringReader("<a><b>first</b><c>" + text(1) + "</c><d>last</d></a>"));
          wtx.commit();
        }
        try (XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
            model.put(axis.nextLong(), describe(rtx));
          }
        }
      }
    }
    Databases.clearGlobalCaches();
    final Frame damaged = damageLength(database, longest(database));

    try (Database<XmlResourceSession> db = Databases.openXmlDatabase(database);
        XmlResourceSession session = db.beginResourceSession(RESOURCE)) {
      try (XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        assertOnlyDamagedNodesFail(rtx, model, damaged, 1);
      }
      try (XmlNodeTrx wtx = session.beginNodeTrx()) {
        assertOnlyDamagedNodesFail(wtx, model, damaged, 1);
      }
    }
  }

  @Test
  void traversalOverADamagedPageEndsWithTheError() throws IOException {
    final Path database = json("[\"first\"," + quoted(1) + ",\"last\"]");
    final Frame damaged = damageLength(database, longest(database));

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertNamed(damaged, () -> assertTimeoutPreemptively(NO_END, () -> {
        for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
          axis.nextLong();
        }
      }));
    }
  }

  @Test
  void storageReaderNeverAnswersThatTheRecordIsAbsentAndHoldsNoGuard() throws IOException {
    final Path database = json("[\"first\"," + quoted(1) + ",\"last\"]");
    final Map<Long, String> model = readJson(database);
    final long big =
        model.entrySet().stream().filter(node -> node.getValue().contains(text(1))).findFirst().orElseThrow().getKey();
    final Frame damaged = damageLength(database, longest(database));

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        StorageEngineReader storage = session.beginStorageEngineReader()) {
      final NodeStorageEngineReader reader = (NodeStorageEngineReader) storage;
      final SlotLocation first = reader.lookupSlotWithGuard(big - 1, IndexType.DOCUMENT, -1);
      final KeyValueLeafPage page = first.page();
      first.guard().close();
      final int guards = page.getGuardCount();
      final long unguardedReleases = PageGuard.getUnguardedReleaseCount();
      for (int i = 0; i < 3; i++) {
        final SlotLocation place = reader.lookupSlotWithGuard(big, IndexType.DOCUMENT, -1);
        assertEquals(MemorySegment.NULL, place.data(), "the place alone needs no overflow page and holds no value");
        place.guard().close();
        assertNamed(damaged, () -> reader.lookupSlotOrCached(big, IndexType.DOCUMENT, -1));
        assertNamed(damaged, () -> reader.getRecord(big, IndexType.DOCUMENT, -1));
        assertNamed(damaged, () -> reader.getValue(page, big));
      }
      assertEquals(guards, page.getGuardCount(), "a failed read must release the guard it took");
      assertEquals(unguardedReleases, PageGuard.getUnguardedReleaseCount(), "and only that one");
      assertNotNull(reader.getRecord(big - 1, IndexType.DOCUMENT, -1));
    }
  }

  @Test
  void pageOfAnotherKindIsRefused() throws IOException {
    // The checksum would refuse the page before its kind is known, so this store is read without.
    final Path database = store(directory, "[\"first\"," + quoted(1) + ",\"last\"]",
        ResourceConfiguration.newBuilder(RESOURCE).verifyChecksumsOnRead(false));
    final Map<Long, String> model = readJson(database);
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    final Frame overflow = longest(database);
    StoredPageDamage.overwrite(data, overflow, StoredPageDamage.frames(data, StoredPageDamage.RECORD_PAGE).getFirst());

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final SirixCorruptionException failure = assertOnlyDamagedNodesFail(rtx, model, overflow, 1);
      assertTrue(messageOf(failure).contains("expected an overflow page but found KeyValueLeafPage"),
          messageOf(failure));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Record pages, path summary, indexes
  // ---------------------------------------------------------------------------------------------

  @Test
  void everyDamagedRecordPageIsNamed() throws IOException {
    final Path database = json("{\"a\":1,\"b\":[true,\"x\"]}");
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    final List<Frame> pages = StoredPageDamage.frames(data, StoredPageDamage.RECORD_PAGE);
    for (final Frame page : pages) {
      StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
    }
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      assertNames(assertThrows(RuntimeException.class, session::openPathSummary), pages);
      assertNames(assertThrows(RuntimeException.class, () -> {
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          rtx.moveTo(1);
        }
      }), pages);
    }
  }

  @Test
  void indexReadsNameTheDamagedPage() throws IOException {
    final Path database = json("[]");
    final IndexDef names = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    final IndexDef paths =
        IndexDefs.createPathIdxDef(Set.of(parse("/[]/a", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
    final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/a", PathParser.Type.JSON)), 0,
        IndexDef.DbType.JSON);
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"x\"}"), JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(names, paths, values), wtx);
      wtx.commit();
    }
    Databases.clearGlobalCaches();
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    final List<Frame> leaves = StoredPageDamage.frames(data, StoredPageDamage.HOT_LEAF_PAGE);
    for (final Frame leaf : leaves) {
      StoredPageDamage.flipBit(data, leaf, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
    }

    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        StorageEngineReader reader = session.beginStorageEngineReader()) {
      final var controller = session.getRtxIndexController(reader.getRevisionNumber());
      assertNames(assertThrows(RuntimeException.class, () -> controller.openPathIndex(reader, paths, null).next()),
          leaves);
      assertNames(assertThrows(RuntimeException.class,
          () -> controller.openNameIndex(reader, names, controller.createNameFilter(Set.of("a"))).next()), leaves);
      assertNames(
          assertThrows(RuntimeException.class, () -> controller.openCASIndex(reader, values, (CASFilter) null).next()),
          leaves);
      assertNames(assertThrows(RuntimeException.class, () -> reader.getHOTLeafPage(IndexType.PATH, 0)), leaves);
      assertNotNull(reader.getRecord(1, IndexType.DOCUMENT, -1), "the document stays readable");
    }
  }

  /**
   * An entry is merged into a page of the index; if that cannot be read, the entry must not be lost.
   */
  @Test
  @SuppressWarnings("unchecked")
  void indexBuildersReportAPageTheyCannotRead() {
    final SirixIOException unreadable = new SirixIOException("damaged");
    final HOTLongIndexWriter pathWriter = mock(HOTLongIndexWriter.class);
    doThrow(unreadable).when(pathWriter).indexNodeKey(anyLong(), anyLong());
    final HOTIndexWriter<QNm> nameWriter = mock(HOTIndexWriter.class);
    doThrow(unreadable).when(nameWriter).indexNodeKey(any(), anyLong());
    final HOTIndexWriter<CASValue> valueWriter = mock(HOTIndexWriter.class);
    doThrow(unreadable).when(valueWriter).indexNodeKey(any(), anyLong());
    // No mock: it would make every node of this process allocate for each call, and a later test counts that.
    final ObjectNamedStringNode node = new ObjectNamedStringNode(7, 1, -1, -1, 0, 1, -1, 1, 0,
        "x".getBytes(StandardCharsets.UTF_8), null, (byte[]) null);

    final PathSummaryReader summary = mock(PathSummaryReader.class);
    final PathIndexBuilder paths = new PathIndexBuilder(pathWriter, summary, Set.of());
    final NameIndexBuilder names =
        new NameIndexBuilder(Set.of(), Set.of(), nameWriter, mock(StorageEngineReader.class));
    final CASIndexBuilder values = new CASIndexBuilder(valueWriter, summary,
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON));
    for (final Executable entry : List.<Executable>of(() -> paths.add(1, 7), () -> paths.process(node, 1),
        () -> names.add(new QNm("a"), 7), () -> names.build(new QNm("a"), node), () -> values.add(new Str("x"), 1, 7),
        () -> values.process(node, 1))) {
      assertSame(unreadable, assertThrows(RuntimeException.class, entry));
    }
  }

  @Test
  void indexIsNotBuiltOverAnUnreadableValue() throws IOException {
    final Path database = json("[\"first\"," + quoted(1) + ",\"last\"]");
    final Frame damaged = damageLength(database, longest(database));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON);
      assertNamed(damaged, () -> assertTimeoutPreemptively(NO_END,
          () -> session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(values), wtx)));
    }
  }

  /**
   * A path node whose neighbour does not exist: the traversal must not take a node for its own child.
   */
  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3})
  void pathSummaryWithoutOneOfItsNodesEndsWithAnError(final long missing) throws IOException {
    final Path database = json("{\"a\":{\"b\":1},\"c\":2}");
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.getStorageEngineWriter().removeRecord(missing, IndexType.PATH_SUMMARY, 0);
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final RuntimeException failure = assertThrows(RuntimeException.class,
          () -> assertTimeoutPreemptively(NO_END, () -> session.openPathSummary().close()));
      assertTrue(messageOf(failure).contains("path summary is damaged"), messageOf(failure));
    }
  }

  /** The path of a changed node can be unreadable; a comparison without it would hide that. */
  @Test
  void comparisonAnswersAsBeforeOrNamesThePage() throws IOException {
    // More path nodes than one page holds, so the path summary has a page above its records.
    final StringBuilder document = new StringBuilder("{\"a\":1");
    for (int i = 0; i < 1100; i++) {
      document.append(",\"k").append(i).append("\":0");
    }
    final Path database = json(document.append('}').toString());
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.moveTo(1);
      assertTrue(wtx.moveToFirstChild());
      wtx.setNumberValue(2);
      wtx.commit();
    }
    Databases.clearGlobalCaches();
    final String expected = compare(database);
    assertTrue(expected.contains("\"path\""), expected);
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    int refused = 0;
    for (final int kind : new int[] {StoredPageDamage.INDIRECT_PAGE, StoredPageDamage.RECORD_PAGE}) {
      for (final Frame page : StoredPageDamage.frames(data, kind)) {
        StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
        try {
          assertEquals(expected, assertTimeoutPreemptively(NO_END, () -> compare(database)));
        } catch (final RuntimeException failure) {
          assertNames(failure, List.of(page));
          refused++;
        }
        StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
        Databases.clearGlobalCaches();
      }
    }
    assertTrue(refused > 0, "some of the pages are needed");
  }

  private static String compare(final Path database) {
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      return new BasicJsonDiff("damaged-database").generateDiff(session, 1, 2);
    } finally {
      Databases.clearGlobalCaches();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Fixtures and oracles
  // ---------------------------------------------------------------------------------------------

  /** Text that does not compress, longer than the longest record a page holds. */
  static String text(final int seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final StringBuilder text = new StringBuilder();
    while (text.length() < 3 * PageConstants.MAX_RECORD_SIZE + seed * 100) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    return text.toString();
  }

  private static String quoted(final int seed) {
    return '"' + text(seed) + '"';
  }

  private Path json(final String document) {
    return store(directory, document, false);
  }

  /** One revision of {@code document} in the resource the tests damage. */
  static Path store(final Path directory, final String document, final boolean pathStatistics) {
    return store(directory, document, ResourceConfiguration.newBuilder(RESOURCE).buildPathStatistics(pathStatistics));
  }

  private static Path store(final Path directory, final String document, final ResourceConfiguration.Builder resource) {
    final Path database = directory.resolve("damaged-database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(resource.build());
      try (JsonResourceSession session = db.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    return database;
  }

  private static Map<Long, String> readJson(final Path database) {
    final Map<Long, String> model = new LinkedHashMap<>();
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
        model.put(axis.nextLong(), describe(rtx));
      }
    }
    Databases.clearGlobalCaches();
    return model;
  }

  static String describe(final NodeReadOnlyTrx trx) {
    if (trx instanceof final XmlNodeReadOnlyTrx xml) {
      return xml.getKind() + " " + xml.getName() + " " + xml.getValue();
    }
    final JsonNodeReadOnlyTrx json = (JsonNodeReadOnlyTrx) trx;
    return json.getKind() + " " + json.getName() + " " + (json.isStringValue() || json.isNumberValue()
        ? json.getValue()
        : "");
  }

  private static Frame longest(final Path database) throws IOException {
    return StoredPageDamage.frames(StoredPageDamage.dataFile(database, RESOURCE), StoredPageDamage.OVERFLOW_PAGE)
                           .stream()
                           .max(Comparator.comparingInt(Frame::length))
                           .orElseThrow();
  }

  private static Frame damageLength(final Path database, final Frame frame) throws IOException {
    StoredPageDamage.flipBit(StoredPageDamage.dataFile(database, RESOURCE), frame,
        StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
    return frame;
  }

  /** Every node answers as before or fails with the error that names the damaged page. */
  private static SirixCorruptionException assertOnlyDamagedNodesFail(final NodeReadOnlyTrx trx,
      final Map<Long, String> model, final Frame damaged, final int expectedFailures) {
    SirixCorruptionException last = null;
    int failures = 0;
    assertTrue(trx.moveTo(0));
    for (final Map.Entry<Long, String> node : model.entrySet()) {
      final long before = trx.getNodeKey();
      final boolean moved;
      try {
        moved = trx.moveTo(node.getKey());
      } catch (final RuntimeException failure) {
        last = assertNames(failure, List.of(damaged));
        failures++;
        assertEquals(before, trx.getNodeKey(), "a failed move keeps the position");
        if (before != 0) {
          assertEquals(model.get(before), describe(trx), "and the node it stands on");
        }
        continue;
      }
      assertTrue(moved, "node " + node.getKey() + " exists; a page that cannot be read does not make it absent");
      assertEquals(node.getValue(), describe(trx));
    }
    assertEquals(expectedFailures, failures, "exactly the records on the damaged page fail");
    return requireNonNull(last, "a page is damaged");
  }

  private static String messageOf(final Throwable failure) {
    return requireNonNull(failure.getMessage());
  }

  private static void assertNamed(final Frame page, final Executable read) {
    assertNames(assertThrows(RuntimeException.class, read), List.of(page));
  }

  static SirixCorruptionException assertNames(final Throwable failure, final List<Frame> pages) {
    Throwable current = failure;
    while (current != null && !(current instanceof SirixCorruptionException)) {
      current = current.getCause();
    }
    if (!(current instanceof final SirixCorruptionException corruption)) {
      return fail("the failure names no page", failure);
    }
    assertTrue(pages.stream().anyMatch(page -> page.offset() == corruption.getPageKey()),
        "a damaged page is named: " + messageOf(corruption));
    for (final String part : List.of(Long.toString(corruption.getPageKey()), "'damaged-resource'",
        "'damaged-database'")) {
      assertTrue(messageOf(corruption).contains(part), part + " in: " + messageOf(corruption));
    }
    assertFalse(messageOf(corruption).contains("/"), "no path of the file system: " + messageOf(corruption));
    return corruption;
  }
}
