/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-307: a dictionary answers in every revision exactly for the values of that revision, whatever
 * the transactions before and after it did and however they ended.
 */
@Isolated
final class GlobalValueDictionaryHistoryTest {

  private static final String FIELD = "code";
  private static final int EPOCH_NODES = 256;

  @TempDir
  Path temporary;

  private String priorMode;

  @BeforeEach
  void setUp() {
    priorMode = DictionaryFixture.forceGlobalDictionaries();
  }

  @AfterEach
  void tearDown() {
    DictionaryFixture.restoreMode(priorMode);
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(VersioningType.class)
  @DisplayName("FMT-307: several commits, each with several flushes, leave every revision its own dictionary")
  void everyRevisionKeepsItsDictionary(final VersioningType versioning) {
    final Path database = loaded("commits", versioning, values("load", 700));
    final List<List<String>> model = new ArrayList<>();
    final List<String> current = new ArrayList<>(values("load", 700));
    model.add(List.of());
    model.add(List.copyOf(current));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      for (int commit = 0; commit < 3; commit++) {
        final int flushesBefore = StorageEpochTestSupport.rotatedEpochs(writer);
        final List<String> added = values("commit-" + commit, 400);
        appendAll(writer, added);
        // Both are known by now: one is in the published index, the other is still held.
        final List<String> repeated = List.of(DictionaryFixture.value("load", 1), added.get(0));
        appendAll(writer, repeated);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) - flushesBefore >= 2,
            "each commit must cover several flushes");
        writer.commit();
        current.addAll(added);
        current.addAll(repeated);
        model.add(List.copyOf(current));
      }
    }
    Databases.clearGlobalCaches();
    assertHistory(database, model);
  }

  @Test
  @DisplayName("FMT-307: two columns keep two dictionaries, each with its own values")
  void columnsKeepSeparateDictionaries() {
    final Path database = temporary.resolve("columns");
    DictionaryFixture.create(database, VersioningType.SLIDING_SNAPSHOT);
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < 900; record++) {
      json.append(record == 0
          ? ""
          : ",").append(twoFields("left-" + record, "right-" + record % 50));
    }
    DictionaryFixture.load(database, json.append(']').toString(), EPOCH_NODES, "left", "right");
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      for (int record = 900; record < 1_300; record++) {
        DictionaryFixture.append(writer, twoFields("left-" + record, "right-" + record % 60));
      }
      writer.commit();
    }
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE)) {
      final List<String> right = numbered("right-", 900, 50);
      DictionaryFixture.assertRows(session, 1, 0, numbered("left-", 900, 900));
      DictionaryFixture.assertRows(session, 1, 1, right);
      for (int record = 900; record < 1_300; record++) {
        right.add("right-" + record % 60);
      }
      DictionaryFixture.assertRows(session, 2, 0, numbered("left-", 1_300, 1_300));
      DictionaryFixture.assertRows(session, 2, 1, right);
    }
  }

  @Test
  @DisplayName("FMT-307: a rollback after flushes leaves nothing, and the next commit starts from the old dictionary")
  void rollbackDropsWhatTheFlushesHeld() {
    final List<String> loaded = values("load", 300);
    final Path database = loaded("rollback", VersioningType.SLIDING_SNAPSHOT, loaded);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      appendAll(writer, values("dropped", 600));
      assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= 2);
      writer.rollback();
      appendAll(writer, values("kept", 600));
      writer.commit();
    }
    Databases.clearGlobalCaches();
    assertHistory(database, List.of(List.of(), loaded, concat(loaded, values("kept", 600))));
  }

  @Test
  @DisplayName("FMT-307: inside the transaction a held value is unknown to a lookup, never absent, and readable by id")
  void heldValuesAreNeverReportedAbsent() {
    final Path database = loaded("held", VersioningType.SLIDING_SNAPSHOT, values("load", 300));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      appendAll(writer, values("added", 400));
      assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= 2);
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      final long[] headerKeys = DictionaryFixture.headerKeys(storage);
      assertNotNull(headerKeys, "maintenance publishes its rows to the transaction at each flush");
      final ValueDictionaryHeaderNode header = GlobalValueDictionary.header(headerKeys[0], storage);
      assertNotNull(header);
      assertTrue(header.getEntryCount() > 300, "the flushes wrote their values");
      for (int id = 1; id <= header.getEntryCount(); id++) {
        final String value = GlobalValueDictionary.value(headerKeys[0], id, storage);
        assertNotNull(value, "id " + id);
        final int found = GlobalValueDictionary.probe(headerKeys[0], utf8(value), storage);
        assertTrue(found == id || found == GlobalValueDictionary.ID_UNKNOWN, value + " answered " + found);
      }
      writer.commit();
      DictionaryFixture.assertRows(session, 2, 0, concat(values("load", 300), values("added", 400)));
    }
  }

  @Test
  @DisplayName("FMT-308: a query inside the transaction gets a complete lookup index, and the flushes after it go on")
  void aQueryInsideTheTransactionGetsACompleteIndex() {
    final Path database = loaded("query", VersioningType.SLIDING_SNAPSHOT, values("load", 300));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      final List<String> rows = values("load", 300);
      for (int round = 0; round < 2; round++) {
        final int flushesBefore = StorageEpochTestSupport.rotatedEpochs(writer);
        final List<String> added = values("round-" + round, 400);
        appendAll(writer, added);
        rows.addAll(added);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) - flushesBefore >= 2);

        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final ProjectionIndexRegistry.Handle projection =
            session.getWtxIndexController(writer.getRevisionNumber())
                   .openProjectionIndex(storage, new String[] {"[]"}, new String[] {FIELD});

        assertNotNull(projection, "the projection serves the transaction's own state");
        for (int row = 0; row < rows.size(); row++) {
          assertEquals(row + 1, projection.globalDictionaryId(0, utf8(rows.get(row)), storage));
        }
        assertEquals(GlobalValueDictionary.ID_ABSENT, projection.globalDictionaryId(0, utf8("nowhere"), storage));
      }
      writer.commit();
      DictionaryFixture.assertRows(session, 2, 0, rows);
    }
  }

  @Test
  @DisplayName("FMT-307: a load that ends without a commit leaves no dictionary, and the resource loads again")
  void abortedLoadLeavesNothing() {
    final Path database = temporary.resolve("aborted");
    DictionaryFixture.create(database, VersioningType.SLIDING_SNAPSHOT);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        DictionaryFixture.arm(session, writer, FIELD);
        DictionaryFixture.importArray(writer, DictionaryFixture.array(FIELD, values("lost", 3_000)));
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= 2);
        writer.rollback();
      }
    }
    DictionaryFixture.load(database, DictionaryFixture.array(FIELD, values("second", 900)), EPOCH_NODES, FIELD);
    Databases.clearGlobalCaches();
    assertHistory(database, List.of(List.of(), values("second", 900)));
  }

  @Test
  @DisplayName("FMT-307: a crash between two flushes of a commit leaves the last published dictionary")
  void crashBetweenFlushesKeepsThePublishedDictionary() throws IOException {
    final List<String> loaded = values("load", 300);
    final Path database = loaded("crash", VersioningType.SLIDING_SNAPSHOT, loaded);
    final Path crashed = temporary.resolve("crash-image");
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      appendAll(writer, values("lost", 600));
      assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= 2);
      writer.getStorageEngineWriter().awaitPendingAsyncFlush();
      copy(database, crashed);
      writer.rollback();
    }
    Databases.clearGlobalCaches();
    // Opening the image recovers it, and the dictionary then goes on from the published one.
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(crashed);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(EPOCH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      assertEquals(1, session.getMostRecentRevisionNumber());
      appendAll(writer, values("after", 600));
      writer.commit();
    }
    assertHistory(crashed, List.of(List.of(), loaded, concat(loaded, values("after", 600))));
  }

  @Test
  @DisplayName("FMT-307: a commit in the middle of a load publishes no dictionary that cannot answer a lookup")
  void intermediateCommitOfALoadPublishesNoUnfinishedDictionary() {
    final Path database = temporary.resolve("auto-commit");
    DictionaryFixture.create(database, VersioningType.SLIDING_SNAPSHOT);
    // A load chooses its dictionaries after 32,768 records, and a batch of values ends at 16,384: the
    // later commits happen while a dictionary holds values, and one batch does not take them all.
    final List<String> values = new ArrayList<>();
    for (int record = 0; record < 51_000; record++) {
      values.add(DictionaryFixture.value("load", record / 3));
    }
    final int last;
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx(6_000, AfterCommitState.KEEP_OPEN)) {
        DictionaryFixture.arm(session, writer, FIELD);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DictionaryFixture.array(FIELD, values)),
            JsonNodeTrx.Commit.NO);
        writer.commit();
      }
      last = session.getMostRecentRevisionNumber();
      assertTrue(last > 10, "the load must commit in between, last revision " + last);
      for (int revision = 1; revision < last; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          assertNull(DictionaryFixture.headerKeys(reader.getStorageEngineReader()), "revision " + revision);
        }
      }
      DictionaryFixture.assertRows(session, last, 0, values);
    }
  }

  /** Check every revision against the values of its rows; the first entry stands for revision 0. */
  static void assertHistory(final Path database, final List<List<String>> model) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE)) {
      assertEquals(model.size() - 1, session.getMostRecentRevisionNumber());
      for (int revision = 1; revision < model.size(); revision++) {
        DictionaryFixture.assertRows(session, revision, 0, model.get(revision));
      }
    }
  }

  static void appendAll(final JsonNodeTrx writer, final List<String> values) {
    for (final String value : values) {
      DictionaryFixture.append(writer, DictionaryFixture.record(FIELD, value));
    }
  }

  private Path loaded(final String name, final VersioningType versioning, final List<String> values) {
    final Path database = temporary.resolve(name);
    DictionaryFixture.create(database, versioning);
    DictionaryFixture.load(database, DictionaryFixture.array(FIELD, values), EPOCH_NODES, FIELD);
    return database;
  }

  private static String twoFields(final String left, final String right) {
    return "{\"left\":\"" + left + "\",\"right\":\"" + right + "\"}";
  }

  private static List<String> concat(final List<String> first, final List<String> second) {
    final List<String> both = new ArrayList<>(first);
    both.addAll(second);
    return both;
  }

  private static List<String> numbered(final String prefix, final int count, final int distinct) {
    final List<String> values = new ArrayList<>(count);
    for (int value = 0; value < count; value++) {
      values.add(prefix + value % distinct);
    }
    return values;
  }

  private static List<String> values(final String prefix, final int count) {
    final List<String> values = new ArrayList<>(count);
    for (int value = 0; value < count; value++) {
      values.add(DictionaryFixture.value(prefix, value));
    }
    return values;
  }

  private static byte[] utf8(final String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  private static void copy(final Path from, final Path to) throws IOException {
    final Path lock = from.resolve(DatabaseConfiguration.DatabasePaths.LOCK.getFile());
    try (final var files = Files.walk(from)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final Path target = to.resolve(from.relativize(file).toString());
        if (Files.isDirectory(file)) {
          Files.createDirectories(target);
        } else if (!file.equals(lock)) {
          // The live process holds this file locked; Windows forbids reading it even for a copy. The
          // image does not need it: opening a database creates its lock file.
          Files.copy(file, target);
        }
      }
    }
  }
}
