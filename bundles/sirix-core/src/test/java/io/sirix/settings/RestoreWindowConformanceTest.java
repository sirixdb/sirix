package io.sirix.settings;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.SlottedPages;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.RestoreWindowHistories.History;
import io.sirix.settings.RestoreWindowHistories.PageKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * VER-302, VER-307: what a restore window promises, for every versioning type, every page kind
 * stored as fragments, and windows from the smallest value on.
 *
 * <p>
 * Every history runs {@code 2 * window + 2} commits, so for each window the revisions
 * {@code window - 1}, {@code window} and {@code window + 1} commits after a full page are all read.
 */
@Verifies("VER-302")
@Verifies("VER-307")
final class RestoreWindowConformanceTest {

  private static final String RESOURCE = "restore-window";

  private static final int DATABASE_ID = 1;
  private static final int RESOURCE_ID = 2;

  /** Values far below the overflow threshold, on one page. */
  private static final int SMALL_VALUES = 100;

  /** The newest fragment and the 255 older ones its reference can name. */
  private static final int LONGEST_CHAIN = 256;

  /** Fits into a page on its own; a thousand of them do not fit into one together. */
  private static final int LARGE_VALUE = 470;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> kindsTypesAndWindows() {
    final Stream.Builder<Arguments> arguments = Stream.builder();
    for (final PageKind kind : PageKind.values()) {
      for (final VersioningType type : VersioningType.values()) {
        // Two leaves take many times longer to read; what differs there is the page above them.
        final int[] windows = kind == PageKind.HOT_CAS_TWO_LEAVES
            ? new int[] {1, 3}
            : new int[] {1, 2, 3, 5};
        for (final int window : windows) {
          arguments.add(Arguments.of(kind, type, window));
        }
      }
    }
    return arguments.build();
  }

  @ParameterizedTest(name = "{0}, {1}, window {2}: every revision reads as the model")
  @MethodSource("kindsTypesAndWindows")
  void everyRevisionReadsAsTheModel(final PageKind kind, final VersioningType type, final int window) {
    final Path path = directory.resolve("history");
    final History history = kind.newHistory();
    final List<Map<String, String>> revisions = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      final var builder = configuration(type, window);
      history.configure(builder);
      database.createResource(builder.build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        history.create(session, writer);
        writer.commit();
        revisions.add(history.expected());
        for (int commit = 2; commit <= 2 * window + 2; commit++) {
          history.change(writer, commit);
          writer.commit();
          revisions.add(history.expected());
        }
        assertEveryRevision(session, history, revisions, "same session");
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEveryRevision(session, history, revisions, "reopened");
      // A page is written from what a cold read restores, too.
      try (final var writer = session.beginNodeTrx()) {
        history.change(writer, revisions.size() + 1);
        writer.commit();
        revisions.add(history.expected());
      }
      assertEveryRevision(session, history, revisions, "written after reopening");
    }
  }

  static Stream<Arguments> windowsAroundTheLongestStoredChain() {
    return Stream.of(PageKind.DOCUMENT, PageKind.HOT_NAME, PageKind.HOT_CAS_TWO_LEAVES)
                 .flatMap(kind -> Stream.of(VersioningType.values())
                                        .flatMap(type -> Stream.of(LONGEST_CHAIN, LONGEST_CHAIN + 1, Integer.MAX_VALUE)
                                                               .map(window -> Arguments.of(kind, type, window))));
  }

  /**
   * A page names at most 255 older fragments, whatever the window: a larger one must neither stop the
   * commit that would name one more nor lose the records of the fragments that no longer fit.
   */
  @ParameterizedTest(name = "{0}, {1}, window {2}: more commits than a page can name fragments")
  @MethodSource("windowsAroundTheLongestStoredChain")
  void aWindowAboveTheLongestStoredChainStaysUsable(final PageKind kind, final VersioningType type, final int window) {
    try {
      assertLongHistoryReadsAsTheModel(kind, type, window);
    } catch (final OutOfMemoryError failure) {
      // A failed test, not a lost test process: the arrays that do not fit were never allocated.
      throw new AssertionError("the value of the window decides how much memory a page takes", failure);
    }
  }

  private void assertLongHistoryReadsAsTheModel(final PageKind kind, final VersioningType type, final int window) {
    final Path path = directory.resolve("long-history");
    final History history = kind.newHistory();
    final List<Map<String, String>> revisions = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      final var builder = configuration(type, window);
      history.configure(builder);
      database.createResource(builder.build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        history.create(session, writer);
        writer.commit();
        revisions.add(history.expected());
        for (int commit = 2; commit <= LONGEST_CHAIN + 4; commit++) {
          history.change(writer, commit);
          writer.commit();
          revisions.add(history.expected());
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
      for (final int revision : new int[] {1, 2, LONGEST_CHAIN - 2, LONGEST_CHAIN - 1, LONGEST_CHAIN, LONGEST_CHAIN + 1,
          LONGEST_CHAIN + 2, LONGEST_CHAIN + 4}) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(revisions.get(revision - 1), history.read(session, reader), "revision " + revision);
        }
      }
    }
  }

  private static void assertEveryRevision(final JsonResourceSession session, final History history,
      final List<Map<String, String>> revisions, final String when) {
    assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
        assertEquals(revisions.get(revision - 1), history.read(session, reader), "revision " + revision + ", " + when);
      }
    }
  }

  static Stream<Arguments> typesAndWindows() {
    return Stream.of(VersioningType.values())
                 .flatMap(type -> Stream.of(1, 2, 3, 4, 8).map(window -> Arguments.of(type, window)));
  }

  /**
   * The stored form, not only the content: how many older fragments each revision of a page names. A
   * page that names none and still reads completely was stored in full.
   */
  @ParameterizedTest(name = "{0}, window {1}: a page names as many older fragments as the window admits")
  @MethodSource("typesAndWindows")
  void aPageNamesAsManyOlderFragmentsAsTheWindowAdmits(final VersioningType type, final int window) {
    final Path path = directory.resolve("fragments");
    final int revisions = 2 * window + 2;
    final long[] keys = createSmallValues(path, type, window, revisions);

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= revisions; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          final PageReference reference = documentPage(reader);
          final int older = reference.getPageFragments().size();
          assertEquals(olderFragments(type, window, revision), older, "older fragments of revision " + revision);
          assertSmallValues(reader, keys, revision);
        }
      }
    }
  }

  /**
   * A value that is stored compressed inside its page, but is longer than a record in a page may be.
   * Writing the page again must neither lose it nor store it anywhere else.
   */
  @ParameterizedTest(name = "{0}: a long value compressed into a full page survives every rewrite")
  @EnumSource(VersioningType.class)
  void aLongCompressedValueSurvivesEveryRewriteOfAPageStoredInFull(final VersioningType type) {
    final Path path = directory.resolve("compressed");
    final int values = 1_100;
    final String longValue = "y".repeat(Constants.MAX_RECORD_SIZE + 1);
    final long[] keys = new long[values];
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(type, 1).stringCompressionType(StringCompressionType.FSST).build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        final long array = writer.insertArrayAsFirstChild().getNodeKey();
        for (int i = 0; i < values; i++) {
          assertTrue(writer.moveTo(array));
          keys[i] = writer.insertStringValueAsFirstChild(longValue + i).getNodeKey();
        }
        writer.commit();
        for (int revision = 2; revision <= 4; revision++) {
          assertTrue(writer.moveTo(keys[revision]));
          writer.setStringValue("changed-" + revision);
          writer.commit();
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= 4; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          for (int i = 0; i < values; i++) {
            assertTrue(reader.moveTo(keys[i]), "value " + i + " of revision " + revision);
            assertEquals(i >= 2 && i <= revision
                ? "changed-" + i
                : longValue + i, reader.getValue());
          }
          final var page =
              reader.getStorageEngineReader().getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 0, 0, revision));
          assertTrue(((KeyValueLeafPage) page.page()).getReferencesMap().isEmpty(),
              "revision " + revision + " keeps the compressed values in the page");
        }
      }
    }
  }

  static Stream<Arguments> typesWindowsAndCompressions() {
    final Stream.Builder<Arguments> arguments = Stream.builder();
    for (final VersioningType type : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3}) {
        for (final StringCompressionType compression : StringCompressionType.values()) {
          for (final boolean flushEarly : new boolean[] {false, true}) {
            arguments.add(Arguments.of(type, window, compression, flushEarly));
          }
        }
      }
    }
    return arguments.build();
  }

  /**
   * VER-301: a page whose records each fit, but no longer fit together once its fragments are merged.
   * The merge moves some of them out of the page, and the page written from it must keep them.
   */
  @ParameterizedTest(
      name = "{0}, window {1}, {2}, flushed before the commit {3}: records that no longer fit their page together are kept")
  @MethodSource("typesWindowsAndCompressions")
  @Verifies("VER-301")
  void recordsThatOutgrowTheirPageTogetherAreKept(final VersioningType type, final int window,
      final StringCompressionType compression, final boolean flushEarly) {
    // Two pages of values.
    final int values = 2_000;
    final int rewritesPerRevision = 400;
    final int revisions = 7;
    final Random random = new Random(1);
    final List<List<String>> model = new ArrayList<>();
    final List<String> current = new ArrayList<>();
    for (int i = 0; i < values; i++) {
      current.add("small-" + i);
    }
    model.add(List.copyOf(current));
    for (int revision = 2; revision <= revisions; revision++) {
      for (int i = 0; i < rewritesPerRevision; i++) {
        final var value = new StringBuilder(LARGE_VALUE);
        while (value.length() < LARGE_VALUE) {
          value.append((char) ('0' + random.nextInt(75)));
        }
        current.set(((revision - 2) * rewritesPerRevision + i) % values, value.toString());
      }
      model.add(List.copyOf(current));
    }
    assertRewrittenPageKeepsEveryRecord(type, window, compression, flushEarly, model);
  }

  /**
   * VER-301: a string that fits its page only while it is compressed. The merge decompresses it and
   * moves it out of the page, and the page written from it must keep it.
   */
  @ParameterizedTest(
      name = "{0}, window {1}, {2}, flushed before the commit {3}: strings that fit only while compressed are kept")
  @MethodSource("typesWindowsAndCompressions")
  @Verifies("VER-301")
  void stringsThatFitOnlyWhileCompressedAreKept(final VersioningType type, final int window,
      final StringCompressionType compression, final boolean flushEarly) {
    final List<List<String>> model = new ArrayList<>();
    final List<String> current = new ArrayList<>();
    // Two pages of values, and a change to each of them per revision.
    final int values = 2_000;
    for (int i = 0; i < values; i++) {
      current.add(i % 8 == 0
          ? "y".repeat(Constants.MAX_RECORD_SIZE + 1) + i
          : "small-" + i);
    }
    model.add(List.copyOf(current));
    for (int revision = 2; revision <= 2 * window + 2; revision++) {
      current.set(revision, "changed-" + revision);
      current.set(values - revision, "changed-" + revision);
      model.add(List.copyOf(current));
    }
    assertRewrittenPageKeepsEveryRecord(type, window, compression, flushEarly, model);
  }

  private void assertRewrittenPageKeepsEveryRecord(final VersioningType type, final int window,
      final StringCompressionType compression, final boolean flushEarly, final List<List<String>> model) {
    final Path path = directory.resolve("outgrown");
    final int values = model.getFirst().size();
    final long[] keys = new long[values];
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(type, window).stringCompressionType(compression).build());
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final long array = writer.insertArrayAsFirstChild().getNodeKey();
        for (int i = 0; i < values; i++) {
          assertTrue(writer.moveTo(array));
          keys[i] = writer.insertStringValueAsFirstChild(model.getFirst().get(i)).getNodeKey();
        }
        writer.commit();
        for (int revision = 2; revision <= model.size(); revision++) {
          final List<String> before = model.get(revision - 2);
          final List<String> after = model.get(revision - 1);
          for (int i = 0; i < values; i++) {
            if (!after.get(i).equals(before.get(i))) {
              assertTrue(writer.moveTo(keys[i]), "value " + i + " while writing revision " + revision);
              writer.setStringValue(after.get(i));
            }
          }
          if (flushEarly) {
            writer.getStorageEngineWriter().asyncFlush();
            writer.getStorageEngineWriter().awaitPendingAsyncFlush();
          }
          writer.commit();
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= model.size(); revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          int missing = 0;
          int wrong = 0;
          for (int i = 0; i < values; i++) {
            if (!reader.moveTo(keys[i])) {
              missing++;
            } else if (!model.get(revision - 1).get(i).equals(reader.getValue())) {
              wrong++;
            }
          }
          assertEquals("0 missing, 0 wrong", missing + " missing, " + wrong + " wrong", "revision " + revision);
        }
      }
    }
  }

  static Stream<Arguments> typesAndAutomaticCommits() {
    return Stream.of(VersioningType.values())
                 .flatMap(type -> Stream
                                        .of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH,
                                            AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)
                                        .map(state -> Arguments.of(type, state)));
  }

  /**
   * An import that commits by itself every few nodes writes the same page in many revisions, some of
   * them while the import goes on.
   */
  @ParameterizedTest(name = "{0}, {1}: an import with automatic commits and a window of 1 keeps every record")
  @MethodSource("typesAndAutomaticCommits")
  void anImportWithAutomaticCommitsKeepsEveryRecord(final VersioningType type, final AfterCommitState state) {
    final int members = 200;
    final var document = new StringBuilder("[");
    for (int i = 0; i < members; i++) {
      document.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"text\":\"value ").append(i).append("\"}");
    }
    document.append(']');

    final Path path = directory.resolve("import");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(type, 1).build());
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx(64, state)) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.toString()));
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final var stored = new StringWriter();
      new JsonSerializer.Builder(session, stored).build().call();
      assertEquals(document.toString(), stored.toString());

      final int latest = session.getMostRecentRevisionNumber();
      assertTrue(state == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH || latest >= 3, "commits: " + latest);
      long nodesBefore = 0;
      for (int revision = 1; revision <= latest; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          long nodes = 0;
          for (final var axis = new DescendantAxis(reader); axis.hasNext(); axis.nextLong()) {
            nodes++;
          }
          assertEquals(reader.getMaxNodeKey(), nodes, "revision " + revision + " reaches every node it holds");
          assertTrue(nodes >= nodesBefore, "revision " + revision + " lost nodes");
          nodesBefore = nodes;
        }
      }
    }
  }

  /** Resource creation commits revision 0, which already stores the first page of the document. */
  private static int olderFragments(final VersioningType type, final int window, final int revision) {
    return switch (type) {
      case FULL -> 0;
      case DIFFERENTIAL -> revision % window == 0
          ? 0
          : 1;
      case INCREMENTAL, SLIDING_SNAPSHOT -> Math.min(window - 1, revision);
    };
  }

  /**
   * A store whose pages name more fragments than its window admits, as earlier versions wrote for a
   * window of one: it is refused, never read or written as if it were complete, in either form of its pages.
   */
  @ParameterizedTest(name = "{0}, rows {1}: a chain longer than the window is refused")
  @CsvSource({"INCREMENTAL, false", "INCREMENTAL, true", "SLIDING_SNAPSHOT, false", "SLIDING_SNAPSHOT, true"})
  void aStoredChainLongerThanTheWindowIsRefused(final VersioningType type, final boolean rows) throws IOException {
    final Path path = directory.resolve("too-long");
    final int revisions = 4;
    final long rowPages = ForcedForms.rowPages();
    final long[] keys;
    try (final ForcedForms ignored = rows
        ? ForcedForms.rows()
        : ForcedForms.slotted()) {
      keys = createSmallValues(path, type, 3, revisions);
      assertEquals(rows, ForcedForms.rowPages() > rowPages);
    }
    setPersistedWindow(path, 1);

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= revisions; revision++) {
        final int read = revision;
        final var failure = assertThrows(RuntimeException.class, () -> {
          try (final var reader = session.beginNodeReadOnlyTrx(read)) {
            reader.moveTo(keys[0]);
          }
        }, "revision " + revision);
        assertRefusal(failure);
      }
      final var failure = assertThrows(RuntimeException.class, () -> {
        try (final var writer = session.beginNodeTrx()) {
          writer.moveTo(keys[0]);
          writer.setStringValue("never stored");
          writer.commit();
        }
      });
      assertRefusal(failure);
      assertEquals(revisions, session.getMostRecentRevisionNumber());
    }
  }

  private static void assertRefusal(final Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SirixIOException && String.valueOf(cause.getMessage()).contains("restore window is 1")) {
        return;
      }
    }
    throw new AssertionError("the refusal names the restore window", failure);
  }

  /**
   * The column path reads the fragments of a page itself. It serves a page only with its whole chain:
   * one longer than the window goes to the path that refuses it, and one longer than the 64 fragments
   * it reads at once goes to the path that restores the records.
   */
  @SlottedPages("the columns that a fragment stores beside its records")
  @ParameterizedTest(name = "columns of {0} fragments, window {1}: served {2}")
  @CsvSource({"2, 1, false", "2, 2, true", "2, 3, true", "64, 64, true", "65, 65, false"})
  void columnsAreServedOnlyFromAWholeChainWithinTheWindow(final int fragments, final int window, final boolean served)
      throws IOException {
    final Path path = directory.resolve("columns");
    final long[] keys = createSmallValues(path, VersioningType.SLIDING_SNAPSHOT, fragments, fragments);
    setPersistedWindow(path, window);

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final var reader = session.beginStorageEngineReader()) {
        final var regions =
            reader.getRecordPageFragmentRegions(new IndexLogKey(IndexType.DOCUMENT, 0, 0, reader.getRevisionNumber()),
                RegionTable.maskOf(RegionTable.KIND_STRING));
        if (served) {
          assertNotNull(regions);
          assertEquals(fragments, regions.length);
          for (final var region : regions) {
            region.close();
          }
        } else {
          assertNull(regions);
        }
      }
      if (fragments <= window) {
        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertSmallValues(reader, keys, fragments);
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}: {1} fragments, window {2}")
  @CsvSource({"INCREMENTAL, 2, 1", "INCREMENTAL, 3, 2", "INCREMENTAL, 5, 3", "SLIDING_SNAPSHOT, 2, 1",
      "SLIDING_SNAPSHOT, 3, 2", "SLIDING_SNAPSHOT, 5, 3"})
  void combiningMoreFragmentsThanTheWindowIsRefusedWithoutAnEffect(final VersioningType type, final int fragments,
      final int window) {
    final ResourceConfiguration config = configuration(type, window).build();
    final StorageEngineReader reader = reader(config, fragments);
    final List<KeyValueLeafPage> pages = pages(config, fragments);
    try {
      final PageReference reference = new PageReference().setKey(99L);
      final List<PageFragmentKey> chain =
          List.of(new PageFragmentKeyImpl(fragments - 1, 88L, DATABASE_ID, RESOURCE_ID));
      reference.setPageFragments(new ArrayList<>(chain));
      final TransactionIntentLog log = mock(TransactionIntentLog.class);

      final var read = assertThrows(SirixIOException.class, () -> type.combineRecordPages(pages, window, reader));
      final var write = assertThrows(SirixIOException.class,
          () -> type.combineRecordPagesForModification(pages, window, reader, reference, log));

      assertEquals(
          "DOCUMENT page 0 of revision " + fragments + " is stored as " + fragments
              + " fragments, but the restore window is " + window + ": records may be missing from the chain",
          read.getMessage());
      assertEquals(read.getMessage(), write.getMessage());
      assertEquals(chain, reference.getPageFragments());
      verify(log, never()).put(any(), any());
    } finally {
      pages.forEach(KeyValueLeafPage::close);
    }
  }

  /**
   * The chain a page is given when it is written: the fragment it came from, then the newest older
   * ones.
   */
  @ParameterizedTest(name = "{0}: {1} fragments, window {2}")
  @CsvSource({"INCREMENTAL, 1, 1", "INCREMENTAL, 1, 2", "INCREMENTAL, 2, 2", "INCREMENTAL, 2, 3", "INCREMENTAL, 3, 3",
      "INCREMENTAL, 3, 5", "SLIDING_SNAPSHOT, 1, 1", "SLIDING_SNAPSHOT, 1, 2", "SLIDING_SNAPSHOT, 2, 2",
      "SLIDING_SNAPSHOT, 2, 3", "SLIDING_SNAPSHOT, 3, 3", "SLIDING_SNAPSHOT, 3, 5"})
  void aWrittenPageNamesItsNewestPredecessors(final VersioningType type, final int fragments, final int window) {
    final ResourceConfiguration config = configuration(type, window).build();
    final StorageEngineReader reader = reader(config, fragments);
    final List<KeyValueLeafPage> pages = pages(config, fragments);
    final List<PageFragmentKey> older = new ArrayList<>();
    for (int revision = fragments - 1; revision >= 1; revision--) {
      older.add(new PageFragmentKeyImpl(revision, 10L * revision, DATABASE_ID, RESOURCE_ID));
    }
    final List<PageFragmentKey> expected = new ArrayList<>();
    expected.add(new PageFragmentKeyImpl(fragments, 10L * fragments, DATABASE_ID, RESOURCE_ID));
    expected.addAll(older);
    PageContainer container = null;
    try {
      final PageReference reference = new PageReference().setKey(10L * fragments);
      reference.setPageFragments(new ArrayList<>(older));
      container =
          type.combineRecordPagesForModification(pages, window, reader, reference, mock(TransactionIntentLog.class));
      assertEquals(expected.subList(0, Math.min(expected.size(), window - 1)), reference.getPageFragments());
    } finally {
      if (container != null) {
        container.getModified().close();
        container.getComplete().close();
      }
      pages.forEach(KeyValueLeafPage::close);
    }
  }

  /**
   * A window spans at most the revisions that exist. The memory the answer takes follows their
   * number, not the value of the window.
   */
  @ParameterizedTest(name = "{0}: the revision roots of an unbounded window are the revisions that exist")
  @EnumSource(value = VersioningType.class, names = {"INCREMENTAL", "SLIDING_SNAPSHOT"})
  void theRevisionRootsOfAWindowAboveTheFragmentLimitAreTheRevisionsThatExist(final VersioningType type) {
    assertArrayEquals(new int[] {5, 4, 3, 2, 1, 0}, type.getRevisionRoots(5, Integer.MAX_VALUE));
    assertArrayEquals(new int[] {5, 4, 3}, type.getRevisionRoots(5, 3), "a window below the limit is unchanged");
    assertArrayEquals(new int[] {5}, type.getRevisionRoots(5, 1), "a window of one spans one revision");
  }

  @Test
  void aWindowBelowOneIsRefused() {
    final var builder = ResourceConfiguration.newBuilder(RESOURCE).maxNumberOfRevisionsToRestore(1);
    assertThrows(IllegalArgumentException.class, () -> builder.maxNumberOfRevisionsToRestore(0));
    assertThrows(IllegalArgumentException.class, () -> builder.maxNumberOfRevisionsToRestore(-1));
    assertEquals(1, builder.build().maxNumberOfRevisionsToRestore, "a refused value changes nothing");
  }

  private static ResourceConfiguration.Builder configuration(final VersioningType type, final int window) {
    // No diff log: computing it copies every record of a touched page into the page being written,
    // which hides a record that the restore window lost.
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(type)
                                .maxNumberOfRevisionsToRestore(window)
                                .storeDiffs(false);
  }

  /** One page of values; every later revision rewrites the value with the revision's index. */
  private static long[] createSmallValues(final Path path, final VersioningType type, final int window,
      final int revisions) {
    final long[] keys = new long[SMALL_VALUES];
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(type, window).build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        final long array = writer.insertArrayAsFirstChild().getNodeKey();
        for (int i = 0; i < SMALL_VALUES; i++) {
          assertTrue(writer.moveTo(array));
          keys[i] = writer.insertStringValueAsFirstChild("original-" + i).getNodeKey();
        }
        writer.commit();
        for (int revision = 2; revision <= revisions; revision++) {
          assertTrue(writer.moveTo(keys[revision]));
          writer.setStringValue("changed-" + revision);
          writer.commit();
        }
      }
    }
    return keys;
  }

  private static void assertSmallValues(final JsonNodeReadOnlyTrx reader, final long[] keys, final int revision) {
    final HashSet<Long> distinct = new HashSet<>();
    for (int i = 0; i < SMALL_VALUES; i++) {
      assertTrue(reader.moveTo(keys[i]), "value " + i + " of revision " + revision);
      assertEquals(i >= 2 && i <= revision
          ? "changed-" + i
          : "original-" + i, reader.getValue());
      distinct.add(keys[i]);
    }
    assertEquals(SMALL_VALUES, distinct.size());
  }

  private static PageReference documentPage(final JsonNodeReadOnlyTrx reader) {
    final PageReference reference = reader.getStorageEngineReader().getLeafPageReference(0, 0, IndexType.DOCUMENT);
    assertNotNull(reference);
    return reference;
  }

  private static void setPersistedWindow(final Path database, final int window) throws IOException {
    final Path file = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                              .resolve(RESOURCE)
                              .resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
    final JsonObject settings = JsonParser.parseString(StoreTextFiles.readSettings(file)).getAsJsonObject();
    final JsonObject revisioning = settings.getAsJsonObject("revisioning");
    final String member = "numbersOfRevisiontoRestore";
    assertTrue(revisioning.has(member), settings.toString());
    revisioning.addProperty(member, window);
    StoreTextFiles.writeSettings(file, settings.toString());
  }

  private static StorageEngineReader reader(final ResourceConfiguration config, final int revision) {
    @SuppressWarnings("rawtypes")
    final ResourceSession session = mock(ResourceSession.class);
    when(session.getResourceConfig()).thenReturn(config);
    final StorageEngineReader reader = mock(StorageEngineReader.class);
    when(reader.getResourceSession()).thenReturn(session);
    when(reader.getRevisionNumber()).thenReturn(revision);
    when(reader.getDatabaseId()).thenReturn((long) DATABASE_ID);
    when(reader.getResourceId()).thenReturn((long) RESOURCE_ID);
    return reader;
  }

  /** Empty fragments of one page, newest first. */
  private static List<KeyValueLeafPage> pages(final ResourceConfiguration config, final int fragments) {
    final List<KeyValueLeafPage> pages = new ArrayList<>(fragments);
    for (int revision = fragments; revision >= 1; revision--) {
      pages.add(new KeyValueLeafPage(0L, IndexType.DOCUMENT, config, revision, null, null, false));
    }
    return pages;
  }
}
