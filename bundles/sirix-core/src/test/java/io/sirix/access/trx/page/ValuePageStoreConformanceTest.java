/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.backup.BackupManager;
import io.sirix.durability.Phrases;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionBulkLoad;
import io.sirix.index.projection.SegmentDictionaryLane;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.node.NodeKind;
import io.sirix.node.SegmentDictionaryDirectoryNode;
import io.sirix.node.ValueDictionaryEntryNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.PageKind;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.ValuePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-275 and FMT-276 on whole stores of both kinds: when a commit writes a value page, what every
 * revision finds below it after commits, rollbacks, reverts, truncations and reopenings, what the
 * first use of it reads, what a copy holds and what a damaged one does.
 */
@Isolated
@Verifies("FMT-275")
@Verifies("FMT-276")
final class ValuePageStoreConformanceTest {

  private static final String RESOURCE = ParentPageStores.RESOURCE;

  @TempDir
  Path directory;

  /** What one revision has below its value page. */
  private record Below(TreeMap<Long, String> tables, TreeMap<Long, String> values) {
    Below() {
      this(new TreeMap<>(), new TreeMap<>());
    }

    Below copy() {
      return new Below(new TreeMap<>(tables), new TreeMap<>(values));
    }
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  // ---------------------------------------------------------------------------------------------
  // The store
  // ---------------------------------------------------------------------------------------------

  private Path store() {
    return directory.resolve("db");
  }

  private void create(final DatabaseType type, final VersioningType versioning) {
    create(type, versioning, StringCompressionType.NONE);
  }

  private void create(final DatabaseType type, final VersioningType versioning,
      final StringCompressionType compression) {
    final DatabaseConfiguration configuration = new DatabaseConfiguration(store());
    if (type == DatabaseType.JSON) {
      Databases.createJsonDatabase(configuration);
    } else {
      Databases.createXmlDatabase(configuration);
    }
    try (final var database = open(type, store())) {
      // Without a pipeline the stored image is the image of the page, so a frame names its kind.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .stringCompressionType(compression)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .build());
    }
  }

  private static Database<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> open(
      final DatabaseType type, final Path path) {
    return type == DatabaseType.JSON
        ? Databases.openJsonDatabase(path)
        : Databases.openXmlDatabase(path);
  }

  /** Opens the store and commits what each of {@code changes} does as one revision. */
  @SafeVarargs
  private void commit(final DatabaseType type, final Consumer<NodeTrx>... changes) {
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (final Consumer<NodeTrx> change : changes) {
        change.accept(writer);
        writer.commit();
      }
    }
  }

  /** A field or an element with a name that the store does not have yet. */
  private static void addName(final NodeTrx transaction, final int number) {
    if (transaction instanceof final JsonNodeTrx writer) {
      writer.moveToDocumentRoot();
      if (!writer.moveToFirstChild()) {
        writer.insertObjectAsFirstChild();
      }
      writer.insertObjectRecordAsFirstChild("name" + number, new StringValue("text"));
    } else if (transaction instanceof final XmlNodeTrx writer) {
      writer.moveToDocumentRoot();
      if (!writer.moveToFirstChild()) {
        writer.insertElementAsFirstChild(new QNm("root"));
      }
      writer.insertElementAsFirstChild(new QNm("name" + number));
      writer.insertTextAsFirstChild("text");
    }
  }

  /** Another text for the first field or element; no new name. */
  private static void changeText(final NodeTrx transaction, final String text) {
    if (transaction instanceof final JsonNodeTrx writer) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setStringValue(text);
    } else if (transaction instanceof final XmlNodeTrx writer) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setValue(text);
    }
  }

  private static byte[] bytes(final String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static long addTable(final NodeTrx transaction, final String table) {
    return ValuePage.addSymbolTable(bytes(table), transaction.getStorageEngineWriter());
  }

  private static long addValue(final NodeTrx transaction, final String value) {
    final StorageEngineWriter writer = transaction.getStorageEngineWriter();
    final long key = ValuePage.reserveProjectionValueKeys(1, writer);
    ValuePage.putProjectionValue(new ValueDictionaryEntryNode(key, bytes(value)), writer);
    return key;
  }

  private static @Nullable String table(final StorageEngineReader reader, final long id) {
    final byte[] table = ValuePage.symbolTable(id, reader);
    return table == null
        ? null
        : new String(table, StandardCharsets.UTF_8);
  }

  private static @Nullable String value(final StorageEngineReader reader, final long key) {
    return ValuePage.projectionValue(key, reader) instanceof final ValueDictionaryEntryNode entry
        ? new String(entry.getValue(), StandardCharsets.UTF_8)
        : null;
  }

  private static void same(final Below expected, final StorageEngineReader reader, final String what) {
    // Two keys more than there are: what a later revision or a rolled back one added is not there.
    for (long key = 1; key <= expected.tables.size() + 2; key++) {
      assertEquals(expected.tables.get(key), table(reader, key), what + ", symbol table " + key);
    }
    for (long key = 1; key <= expected.values.size() + 2; key++) {
      assertEquals(expected.values.get(key), value(reader, key), what + ", value " + key);
    }
    final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
    assertEquals(expected.tables.isEmpty() && expected.values.isEmpty(), page == null, what + ", its value page");
    assertEquals(expected.tables.size(), ValuePage.latestSymbolTable(page), what + ", the latest table");
    assertEquals(!expected.values.isEmpty(), ValuePage.hasProjectionValues(page), what + ", has values");
  }

  private static void sameInEveryRevision(final List<Below> model,
      final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session, final String what) {
    assertEquals(model.size() - 1, session.getMostRecentRevisionNumber(), what);
    for (int revision = 1; revision < model.size(); revision++) {
      try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
        same(model.get(revision), reader, what + ", revision " + revision);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Old revisions, rollback, revert, truncation
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      stores.add(Arguments.of(DatabaseType.JSON, versioning));
      stores.add(Arguments.of(DatabaseType.XML, versioning));
    }
    return stores.stream();
  }

  /**
   * The keys follow the model as well: a revert and a truncation give out again what is no longer
   * there, and the texts under such a key differ, so whoever keeps one in memory too long answers
   * wrong.
   */
  @ParameterizedTest
  @MethodSource("stores")
  void everyRevisionHasTheTablesAndValuesOfTheModel(final DatabaseType type, final VersioningType versioning) {
    for (final long seed : new long[] {1, 2, 3}) {
      final Random random = new Random(seed);
      final List<Below> model = new ArrayList<>();
      model.add(new Below());
      create(type, versioning);
      var database = open(type, store());
      try {
        var session = database.beginResourceSession(RESOURCE);
        for (int step = 0; step < 40; step++) {
          final String what = type + ", " + versioning + ", seed " + seed + ", step " + step;
          final int action = random.nextInt(10);
          if (action == 0) {
            session.close();
            database.close();
            Databases.clearGlobalCaches();
            database = open(type, store());
            session = database.beginResourceSession(RESOURCE);
          } else if (action == 1 && model.size() > 2) {
            final int kept = 1 + random.nextInt(model.size() - 1);
            try (final NodeTrx writer = session.beginNodeTrx()) {
              writer.truncateTo(kept);
            }
            model.subList(kept + 1, model.size()).clear();
          } else {
            try (final NodeTrx writer = session.beginNodeTrx()) {
              if (random.nextInt(4) == 0) {
                change(writer, model.getLast().copy(), random, "rolled back " + step);
                writer.rollback();
              }
              Below below = model.getLast().copy();
              if (action <= 3 && model.size() > 2) {
                final int target = 1 + random.nextInt(model.size() - 1);
                writer.revertTo(target);
                below = model.get(target).copy();
              }
              change(writer, below, random, "step " + step);
              same(below, writer.getStorageEngineWriter(), what + ", in the transaction");
              writer.commit();
              model.add(below);
            }
          }
          sameInEveryRevision(model, session, what);
        }
        session.close();
      } finally {
        database.close();
        Databases.clearGlobalCaches();
        Databases.removeDatabase(store());
      }
    }
  }

  private static void change(final NodeTrx writer, final Below below, final Random random, final String text) {
    addName(writer, random.nextInt(8));
    for (int i = random.nextInt(3); i > 0; i--) {
      final long id = addTable(writer, "table " + i + " of " + text);
      assertEquals(below.tables.size() + 1, id, text);
      below.tables.put(id, "table " + i + " of " + text);
    }
    for (int i = random.nextInt(4); i > 0; i--) {
      final long key = addValue(writer, "value " + i + " of " + text);
      assertEquals(below.values.size() + 1, key, text);
      below.values.put(key, "value " + i + " of " + text);
    }
    // The header of a dictionary is rewritten under its key.
    if (!below.values.isEmpty() && random.nextInt(3) == 0) {
      ValuePage.putProjectionValue(new ValueDictionaryEntryNode(1, bytes("header of " + text)),
          writer.getStorageEngineWriter());
      below.values.put(1L, "header of " + text);
    }
  }

  /**
   * Keys are given out before their records are written, so a commit can fall in between (FMT-274).
   */
  @ParameterizedTest
  @EnumSource(value = DatabaseType.class, names = {"JSON", "XML"})
  void keysWithoutARecordAreStoredAndTheirRecordsCanFollow(final DatabaseType type) {
    create(type, VersioningType.SLIDING_SNAPSHOT);
    commit(type, writer -> {
      addName(writer, 0);
      assertEquals(1, ValuePage.reserveProjectionValueKeys(5, writer.getStorageEngineWriter()));
    });
    Databases.clearGlobalCaches();
    commit(type, writer -> {
      assertNull(value(writer.getStorageEngineWriter(), 3));
      ValuePage.putProjectionValue(new ValueDictionaryEntryNode(3, bytes("the third")),
          writer.getStorageEngineWriter());
      assertEquals(6, addValue(writer, "the sixth"));
    });
    Databases.clearGlobalCaches();
    try (final var database = open(type, store()); final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= 2; revision++) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
          assertNotNull(page);
          assertEquals(revision == 1
              ? 5
              : 6, page.getLargestKey(ValuePage.PROJECTION_VALUES));
          for (long key = 1; key <= 6; key++) {
            final String expected = revision == 1
                ? null
                : key == 3
                    ? "the third"
                    : key == 6
                        ? "the sixth"
                        : null;
            assertEquals(expected, value(reader, key), "value " + key + " of revision " + revision);
          }
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theDirectoryReservationSurvivesSeveralStorageEpochs(final boolean spill) {
    create(DatabaseType.JSON, VersioningType.FULL);
    final long reserved = SegmentDictionaryDirectoryNode.RESERVED_KEYS;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx trx = session.beginNodeTrx()) {
      trx.insertObjectAsFirstChild();
      final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) trx.getStorageEngineWriter();
      assertEquals(1, ValuePage.reserveProjectionValueKeys(reserved, writer));
      for (int epoch = 0; epoch < 3; epoch++) {
        final long key = reserved + 1 + epoch * 2L;
        if (spill) {
          writer.asyncFlushStorageEpoch();
        } else {
          writer.asyncFlush();
        }
        writer.awaitPendingAsyncFlush();
        final ValuePage page = writer.getValuePage(writer.getActualRevisionRootPage());
        assertNotNull(page);
        assertEquals(key - 1, page.getLargestKey(ValuePage.PROJECTION_VALUES));
        assertEquals(key, ValuePage.reserveProjectionValueKeys(2, writer));
        ValuePage.putProjectionValue(new ValueDictionaryEntryNode(key, bytes("epoch " + epoch)), writer);
      }
      // The late directory write cannot collide with any of the intervening reservations.
      assertNull(value(writer, SegmentDictionaryDirectoryNode.DIRECTORY_KEY));
      ValuePage.putProjectionValue(
          new ValueDictionaryEntryNode(SegmentDictionaryDirectoryNode.DIRECTORY_KEY, bytes("directory")), writer);
      trx.commit();
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
      final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
      assertNotNull(page);
      assertEquals(reserved + 6, page.getLargestKey(ValuePage.PROJECTION_VALUES));
      assertEquals("directory", value(reader, SegmentDictionaryDirectoryNode.DIRECTORY_KEY));
      assertNull(value(reader, reserved));
      for (int epoch = 0; epoch < 3; epoch++) {
        final long key = reserved + 1 + epoch * 2L;
        assertEquals("epoch " + epoch, value(reader, key));
        assertNull(value(reader, key + 1));
      }
    }
  }

  /** A sub-trie begins like every keyed trie of its resource (FMT-274). */
  @ParameterizedTest
  @EnumSource(value = DatabaseType.class, names = {"JSON", "XML"})
  void keyZeroIsTheDocumentRootOfTheResource(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, writer -> {
      addTable(writer, "a table");
      addValue(writer, "a value");
    });
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
      final DataRecord root = reader.getRecord(0, IndexType.DOCUMENT, -1);
      for (final int subTrie : new int[] {ValuePage.SYMBOL_TABLES, ValuePage.PROJECTION_VALUES}) {
        final DataRecord first = reader.getRecord(0, IndexType.VALUE, subTrie);
        assertNotNull(first);
        assertEquals(root.getKind(), first.getKind(), "sub-trie " + subTrie);
      }
      assertThrows(IllegalArgumentException.class, () -> table(reader, 0));
      assertThrows(IllegalArgumentException.class, () -> value(reader, 0));
    }
  }

  /** TXN-308: after a failed operation only a rollback lets the transaction work again. */
  @ParameterizedTest
  @EnumSource(value = DatabaseType.class, names = {"JSON", "XML"})
  void aTransactionThatCanOnlyBeRolledBackAddsNothing(final DatabaseType type) {
    create(type, VersioningType.SLIDING_SNAPSHOT);
    commit(type, writer -> addName(writer, 0));
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      addTable(writer, "a table");
      addValue(writer, "a value");
      final StorageEngineWriter failed = writer.getStorageEngineWriter();
      failed.markTransactionRollbackOnly(new IllegalStateException("a failed operation"));
      final byte[] later = bytes("later");
      final ValueDictionaryEntryNode entry = new ValueDictionaryEntryNode(1, later);
      assertThrows(SirixIOException.class, () -> ValuePage.addSymbolTable(later, failed));
      assertThrows(SirixIOException.class, () -> ValuePage.reserveProjectionValueKeys(1, failed));
      assertThrows(SirixIOException.class, () -> ValuePage.putProjectionValue(entry, failed));
      final ValueDictionaryEntryNode unreserved = new ValueDictionaryEntryNode(1_000, later);
      assertThrows(SirixIOException.class, () -> ValuePage.putProjectionValue(unreserved, failed),
          "the failed operation is named before a key is looked at");
      writer.rollback();
      assertEquals(1, addTable(writer, "after the rollback"));
      writer.commit();
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals("after the rollback", table(reader, 1));
        assertNull(value(reader, 1));
      }
    }
  }

  /** TXN-308: neither does it look a name up, whether it has looked one up before or not. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aTransactionThatCanOnlyBeRolledBackLooksUpNoName(final boolean lookedUpBefore) {
    create(DatabaseType.JSON, VersioningType.FULL);
    commit(DatabaseType.JSON, writer -> addName(writer, 0));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx transaction = session.beginNodeTrx()) {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      final NodeKind kind = NodeKind.OBJECT_NAMED_STRING;
      if (lookedUpBefore) {
        writer.keyForName("name", kind);
      }
      writer.markTransactionRollbackOnly(new IllegalStateException("a failed operation"));
      assertThrows(SirixIOException.class, () -> writer.keyForName("name", kind));
      assertThrows(SirixIOException.class, () -> writer.getName(1, kind));
      assertThrows(SirixIOException.class, () -> writer.getRawName(1, kind));
      transaction.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aClosedReaderHasNoValuePage(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, writer -> addTable(writer, "table"));
    try (final var database = open(type, store()); final var session = database.beginResourceSession(RESOURCE)) {
      final StorageEngineReader reader = session.beginStorageEngineReader(1);
      final RevisionRootPage revision = reader.getActualRevisionRootPage();
      assertNotNull(reader.getValuePage(revision));
      reader.close();
      assertThrows(AssertionError.class, () -> reader.getValuePage(revision));
    }
  }

  /** A load reads the nodes of its dictionaries again and again; each is decoded once (FMT-307). */
  @Test
  void aWriterKeepsTheValuesThatItRead() {
    create(DatabaseType.JSON, VersioningType.SLIDING_SNAPSHOT);
    commit(DatabaseType.JSON, writer -> addValue(writer, "a value"));
    commit(DatabaseType.JSON, writer -> {
      final StorageEngineWriter reader = writer.getStorageEngineWriter();
      assertNull(reader.cachedProjectionDictionaryRecord(1));
      final DataRecord read = ValuePage.projectionValue(1, reader);
      assertNotNull(read);
      assertSame(read, reader.cachedProjectionDictionaryRecord(1));
      ValuePage.putProjectionValue(new ValueDictionaryEntryNode(1, bytes("another value")), reader);
      assertNull(reader.cachedProjectionDictionaryRecord(1));
      assertEquals("another value", value(reader, 1));
    });
  }

  /**
   * More records than an indirect page has record pages for is out of reach here; more than one page
   * is not.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aSubTrieGrowsOverManyRecordPages(final VersioningType versioning) {
    create(DatabaseType.JSON, versioning);
    commit(DatabaseType.JSON, writer -> addName(writer, 1), writer -> {
      for (int i = 1; i <= 2_500; i++) {
        assertEquals(i, addValue(writer, "value " + i));
      }
    }, writer -> {
      for (int i = 2_501; i <= 4_000; i++) {
        assertEquals(i, addValue(writer, "value " + i));
      }
      addTable(writer, "table");
    });
    Databases.clearGlobalCaches();
    try (final var database = open(DatabaseType.JSON, store());
        final var session = database.beginResourceSession(RESOURCE)) {
      for (final int revision : new int[] {2, 3}) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          for (int i = 1; i <= 4_000; i++) {
            assertEquals(revision == 2 && i > 2_500
                ? null
                : "value " + i, value(reader, i), "revision " + revision);
          }
          assertEquals(revision == 2
              ? null
              : "table", table(reader, 1));
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // What a commit writes
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aCommitWritesAValuePageExactlyIfItAddsATableOrAValue(final DatabaseType type) throws IOException {
    create(type, VersioningType.SLIDING_SNAPSHOT);
    commit(type, writer -> addName(writer, 1), writer -> addTable(writer, "first"), writer -> addValue(writer, "first"),
        writer -> addName(writer, 2), writer -> {
          addTable(writer, "second");
          addValue(writer, "second");
          addValue(writer, "third");
        }, writer -> {
          addName(writer, 3);
          addValue(writer, "fourth");
        }, writer -> changeText(writer, "changed"), writer -> {
          // Looking is no change, neither for what is there nor for what is not.
          assertEquals("first", table(writer.getStorageEngineWriter(), 1));
          assertNull(table(writer.getStorageEngineWriter(), 3));
          assertEquals("fourth", value(writer.getStorageEngineWriter(), 4));
          assertNull(value(writer.getStorageEngineWriter(), 5));
          changeText(writer, "changed again");
        });
    final int[][] expected = {{1, 0}, {0, 1}, {0, 1}, {1, 0}, {0, 1}, {1, 1}, {0, 0}, {0, 0}};
    final List<StoredPage> pages = ParentPageStores.pages(store());
    for (int commit = 0; commit < expected.length; commit++) {
      final int revision = commit + 1;
      final String what = type + ", revision " + revision;
      // An XML writer counts the name of the node type anew in every transaction, so each of its commits
      // changes names.
      assertEquals(type == DatabaseType.XML
          ? 1
          : expected[commit][0], count(pages, revision, PageKind.NAMEPAGE), what + ", name pages");
      assertEquals(expected[commit][1], count(pages, revision, PageKind.VALUE_PAGE), what + ", value pages");
    }
  }

  private static long count(final List<StoredPage> pages, final int revision, final PageKind kind) {
    return pages.stream().filter(page -> page.revision() == revision && page.kind() == kind).count();
  }

  /**
   * The maintenance of a projection looks names up in every transaction. That is no change of a name,
   * so a commit writes the name page exactly if a name was added, also if the lookup came first.
   */
  @Test
  void aCommitOfAStoreWithAProjectionWritesANamePageExactlyIfItAddsAName() throws IOException {
    create(DatabaseType.JSON, VersioningType.SLIDING_SNAPSHOT);
    Phrases.withDictionaries(true, () -> {
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store());
          final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"}]"), JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(
                   Set.of(IndexDefs.createProjectionIdxDef(new PathParser("/[]", PathParser.Type.JSON).parse(),
                       List.of(new PathParser("/[]/a", PathParser.Type.JSON).parse(),
                           new PathParser("/[]/b", PathParser.Type.JSON).parse()),
                       List.of(Type.LON, Type.STR), 0, IndexDef.DbType.JSON)),
                   writer);
        writer.commit();
        moveToFirstField(writer);
        writer.setNumberValue(7);
        writer.commit();
        moveToFirstField(writer);
        writer.moveToRightSibling();
        writer.setStringValue("another");
        writer.commit();
        moveToFirstField(writer);
        assertEquals("a", writer.getName().getLocalName());
        writer.moveToParent();
        writer.insertObjectRecordAsFirstChild("c", new StringValue("z"));
        assertEquals("c", writer.getName().getLocalName());
        writer.commit();
        assertEquals("c", writer.getName().getLocalName());
      }
    });
    final int[][] expected = {{0, 0}, {0, 1}, {1, 0}};
    final List<StoredPage> pages = ParentPageStores.pages(store());
    for (int commit = 0; commit < expected.length; commit++) {
      final int revision = commit + 2;
      assertEquals(expected[commit][0], count(pages, revision, PageKind.NAMEPAGE),
          "name pages of revision " + revision);
      assertEquals(expected[commit][1], count(pages, revision, PageKind.VALUE_PAGE),
          "value pages of revision " + revision);
    }
    assertEquals(List.of("[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"}]",
        "[{\"a\":7,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"}]", "[{\"a\":7,\"b\":\"another\"},{\"a\":2,\"b\":\"y\"}]",
        "[{\"c\":\"z\",\"a\":7,\"b\":\"another\"},{\"a\":2,\"b\":\"y\"}]"), ParentPageStores.contents(store()));
  }

  /**
   * Both forms of a name are there for a transaction, old names and its own, and looking adds
   * nothing.
   */
  @ParameterizedTest
  @EnumSource(value = DatabaseType.class, names = {"JSON", "XML"})
  void aTransactionReadsOldAndNewNamesInBothForms(final DatabaseType type) throws IOException {
    create(type, VersioningType.SLIDING_SNAPSHOT);
    commit(type, writer -> addName(writer, 0));
    final NodeKind kind = type == DatabaseType.JSON
        ? NodeKind.OBJECT_NAMED_STRING
        : NodeKind.ELEMENT;
    commit(type, transaction -> {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      final int old = writer.keyForName("name0", kind);
      assertEquals("name0", writer.getName(old, kind));
      assertArrayEquals(bytes("name0"), writer.getRawName(old, kind));
      changeText(transaction, "another text");
    }, transaction -> {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      final int old = writer.keyForName("name0", kind);
      final int added = writer.createNameKey("added", kind);
      assertEquals("added", writer.getName(added, kind));
      assertArrayEquals(bytes("added"), writer.getRawName(added, kind));
      assertArrayEquals(bytes("name0"), writer.getRawName(old, kind));
    });
    final List<StoredPage> pages = ParentPageStores.pages(store());
    // Every transaction of an XML resource counts the name of the node type.
    assertEquals(type == DatabaseType.JSON
        ? 0
        : 1, count(pages, 2, PageKind.NAMEPAGE));
    assertEquals(1, count(pages, 3, PageKind.NAMEPAGE));
  }

  /**
   * A long load writes document pages out before its commit, and the commit reads them again to store
   * them for good. Their texts can be keys of values that this very commit added below the value
   * page.
   */
  @Test
  void aLoadReadsItsOwnValuesWhenItsPagesWereWrittenOutBeforeTheCommit() {
    final int records = 3_072;
    final Random random = new Random(1);
    final StringBuilder json = new StringBuilder(records * 100).append('[');
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"code\":\"code-").append(i % 8).append("\",\"v\":\"value ").append(i);
      // Texts that no table shortens and no page has room for: a page with keys of values has overflow
      // records then, and such a page the commit has to read again.
      for (int letter = i % 1_000 == 0
          ? 4_096
          : 0; letter > 0; letter--) {
        json.append((char) ('a' + random.nextInt(26)));
      }
      json.append("\",\"id\":").append(i).append('}');
    }
    json.append(']');
    final String lane = System.getProperty(SegmentDictionaryLane.ENABLED_PROPERTY);
    final boolean chunked = ChunkedBodyConfig.setEnabledForTesting(true);
    final int chunkBytes = ChunkedBodyConfig.setTargetChunkBytesForTesting(4096);
    System.setProperty(SegmentDictionaryLane.ENABLED_PROPERTY, "true");
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try {
      create(DatabaseType.JSON, VersioningType.FULL, StringCompressionType.FSST);
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store());
          final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final IndexDef projection =
            IndexDefs.createProjectionIdxDef(new PathParser("/[]", PathParser.Type.JSON).parse(),
                List.of(new PathParser("/[]/code", PathParser.Type.JSON).parse(),
                    new PathParser("/[]/id", PathParser.Type.JSON).parse()),
                List.of(Type.STR, Type.INT), 0, IndexDef.DbType.JSON);
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        controller.createProjectionIndexAtLoadStart(projection, writer, records);
        ParallelBulkJsonImporter.assembleBytes(writer, new ByteArrayInputStream(bytes(json.toString())), 1 << 20, 1);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) > 0, "pages were written out before the commit");
        writer.commit();
        try (final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
          assertTrue(ValuePage.hasProjectionValues(reader.getValuePage(reader.getActualRevisionRootPage())));
        }
      }
      Databases.clearGlobalCaches();
      assertEquals(List.of(json.toString()), ParentPageStores.contents(store()));
    } finally {
      StorageEpochTestSupport.setPlainTransactionBound(0);
      ProjectionBulkLoad.clearActive();
      ChunkedBodyConfig.setEnabledForTesting(chunked);
      ChunkedBodyConfig.setTargetChunkBytesForTesting(chunkBytes);
      if (lane == null) {
        System.clearProperty(SegmentDictionaryLane.ENABLED_PROPERTY);
      } else {
        System.setProperty(SegmentDictionaryLane.ENABLED_PROPERTY, lane);
      }
    }
  }

  private static void moveToFirstField(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
  }

  /** The page stays where it is, in revisions made by a commit and by a revert. */
  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aRevisionWithoutAnAdditionNamesTheValuePageOfTheOneItIsMadeFrom(final DatabaseType type) {
    create(type, VersioningType.DIFFERENTIAL);
    commit(type, writer -> addName(writer, 1), writer -> addTable(writer, "first"), writer -> addName(writer, 2),
        writer -> addTable(writer, "second"));
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(3);
      writer.commit();
      writer.revertTo(1);
      writer.commit();
      assertEquals(place(session, 2), place(session, 3));
      assertNotNull(place(session, 2));
      assertEquals(place(session, 2), place(session, 5));
      assertNull(place(session, 1));
      assertNull(place(session, 6));
    }
  }

  private static @Nullable Long place(final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session,
      final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final var reference = reader.getActualRevisionRootPage().getValuePageReference();
      return reference == null
          ? null
          : reference.getKey();
    }
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aTransactionReadsItsOwnValuePageAndThoseOfOlderRevisions(final DatabaseType type) {
    create(type, VersioningType.INCREMENTAL);
    commit(type, writer -> addTable(writer, "first"), writer -> addTable(writer, "second"));
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final NodeTrx transaction = session.beginNodeTrx()) {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      assertEquals(2, latestTable(writer, writer.getActualRevisionRootPage()));
      addTable(transaction, "third");
      assertEquals(3, latestTable(writer, writer.getActualRevisionRootPage()));
      assertEquals(1, latestTable(writer, writer.loadRevRoot(1)));
      assertEquals(2, latestTable(writer, writer.loadRevRoot(2)));
    }
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void onlyAPositiveNumberOfKeysIsGivenOutAndARefusalAddsNothing(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, transaction -> {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      for (final long count : new long[] {0, -1, Long.MIN_VALUE}) {
        assertThrows(IllegalArgumentException.class, () -> ValuePage.reserveProjectionValueKeys(count, writer));
      }
      addName(transaction, 0);
    }, transaction -> assertEquals(1, addValue(transaction, "the first value")));
    try (final var database = open(type, store()); final var session = database.beginResourceSession(RESOURCE)) {
      assertNull(place(session, 1));
      assertNotNull(place(session, 2));
    }
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void anUnreservedProjectionKeyDoesNotPrepareAValuePage(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, transaction -> {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      final ValueDictionaryEntryNode unreserved = new ValueDictionaryEntryNode(1, bytes("unreserved"));
      assertThrows(IllegalArgumentException.class, () -> ValuePage.putProjectionValue(unreserved, writer));
      assertNull(writer.getValuePage(writer.getActualRevisionRootPage()));
      addName(transaction, 0);
    }, transaction -> assertEquals(1, addValue(transaction, "reserved")), transaction -> {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      final ValueDictionaryEntryNode unreserved = new ValueDictionaryEntryNode(2, bytes("unreserved"));
      assertThrows(IllegalArgumentException.class, () -> ValuePage.putProjectionValue(unreserved, writer));
      changeText(transaction, "changed");
    });
    try (final var database = open(type, store()); final var session = database.beginResourceSession(RESOURCE)) {
      assertNull(place(session, 1));
      assertNotNull(place(session, 2));
      assertEquals(place(session, 2), place(session, 3));
    }
  }

  /**
   * What a transaction changes in its value page is there for its own next read, be it its first page
   * or a copy.
   */
  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aTransactionReadsThePageThatItPreparedLast(final DatabaseType type) {
    create(type, VersioningType.FULL);
    for (int commit = 0; commit < 2; commit++) {
      try (final var database = open(type, store());
          final var session = database.beginResourceSession(RESOURCE);
          final NodeTrx transaction = session.beginNodeTrx()) {
        final StorageEngineWriter writer = transaction.getStorageEngineWriter();
        final ValuePage before = writer.getValuePage(writer.getActualRevisionRootPage());
        assertEquals(commit == 0, before == null);
        final ValuePage prepared = writer.prepareValuePage();
        assertNotSame(before, prepared);
        assertSame(prepared, writer.getValuePage(writer.getActualRevisionRootPage()));
        assertSame(prepared, writer.prepareValuePage());
        addTable(transaction, "table");
        transaction.commit();
      }
    }
  }

  private static long latestTable(final StorageEngineReader reader, final RevisionRootPage revision) {
    return ValuePage.latestSymbolTable(reader.getValuePage(revision));
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void theRecordsOfAnUnknownSubTrieAreRefusedByName(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, writer -> addTable(writer, "table"));
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader(1);
        final NodeTrx transaction = session.beginNodeTrx()) {
      for (final StorageEngineReader asked : List.of(reader, transaction.getStorageEngineWriter())) {
        for (final int number : new int[] {-1, 2, 63, 64}) {
          final var refused =
              assertThrows(IllegalArgumentException.class, () -> asked.getRecord(1, IndexType.VALUE, number));
          assertTrue(refused.getMessage().startsWith("Unknown sub-trie " + number + " of a value page"),
              refused.getMessage());
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // What a read reads
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void theValuePageIsReadAtItsFirstUseAndOnce(final DatabaseType type) {
    create(type, VersioningType.FULL);
    commit(type, writer -> addName(writer, 1), writer -> addTable(writer, "table"),
        writer -> addValue(writer, "value"));
    Databases.clearGlobalCaches();
    try (final PageReadCounts counts = PageReadCounts.install();
        final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
        counts.take();
        assertNull(table(reader, 1));
        assertNull(value(reader, 1));
        assertEquals(Map.of(), counts.take(), "the revision root says that there is nothing");
      }
      try (final StorageEngineReader reader = session.beginStorageEngineReader(3)) {
        assertEquals(0, counts.take().getOrDefault("ValuePage", 0), "a transaction does not read it to begin");
        assertEquals("table", table(reader, 1));
        // The value page brings the shape table with it, in one read (FMT-277). Only JSON has one.
        assertEquals(type == DatabaseType.JSON
            ? Map.of("ValuePage", 1, "ShapeTablePage", 1, "KeyValueLeafPage", 1)
            : Map.of("ValuePage", 1, "KeyValueLeafPage", 1), counts.take(), "the first table");
        assertEquals("table", table(reader, 1));
        assertEquals(Map.of(), counts.take(), "the table again");
        assertEquals("value", value(reader, 1));
        assertEquals(Map.of("KeyValueLeafPage", 1), counts.take(), "the first value");
      }
      try (final StorageEngineReader reader = session.beginStorageEngineReader(3)) {
        counts.take();
        assertEquals("table", table(reader, 1));
        assertEquals("value", value(reader, 1));
        assertEquals(Map.of(), counts.take(), "another transaction");
      }
    }
  }

  /**
   * Commits that change neither tables nor values leave the page where it is: one read serves them
   * all.
   */
  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aValuePageOfManyRevisionsIsReadOnce(final DatabaseType type) {
    create(type, VersioningType.INCREMENTAL);
    commit(type, writer -> {
      addTable(writer, "table");
      addValue(writer, "value");
    }, writer -> addName(writer, 1), writer -> addName(writer, 2), writer -> addTable(writer, "another"));
    Databases.clearGlobalCaches();
    try (final PageReadCounts counts = PageReadCounts.install();
        final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= 3; revision++) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          assertEquals("table", table(reader, 1));
          assertNull(table(reader, 2), "a table of a later revision");
        }
      }
      assertEquals(1, counts.take().getOrDefault("ValuePage", 0), "three revisions, one page");
      try (final StorageEngineReader reader = session.beginStorageEngineReader(4)) {
        assertEquals("another", table(reader, 2));
      }
      assertEquals(1, counts.take().getOrDefault("ValuePage", 0), "the page of the last revision");
    }
    Databases.clearGlobalCaches();
    try (final PageReadCounts counts = PageReadCounts.install()) {
      commit(type, writer -> addName(writer, 3));
      assertTrue(counts.take().getOrDefault("ValuePage", 0) <= 1,
          "a commit and the reads of both revisions for its diff");
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Copies and damage
  // ---------------------------------------------------------------------------------------------

  /**
   * Revision 1 has nothing below a value page, 2 a table, 3 a value as well and 4 one more of both.
   */
  private List<Below> fourRevisions(final DatabaseType type) {
    create(type, VersioningType.INCREMENTAL);
    commit(type, writer -> addName(writer, 1), writer -> addTable(writer, "a"), writer -> addValue(writer, "b"),
        writer -> {
          addTable(writer, "c");
          addValue(writer, "d");
        });
    Databases.clearGlobalCaches();
    return List.of(new Below(), new Below(), new Below(new TreeMap<>(Map.of(1L, "a")), new TreeMap<>()),
        new Below(new TreeMap<>(Map.of(1L, "a")), new TreeMap<>(Map.of(1L, "b"))),
        new Below(new TreeMap<>(Map.of(1L, "a", 2L, "c")), new TreeMap<>(Map.of(1L, "b", 2L, "d"))));
  }

  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aBackupAndWhatIsRestoredFromItHaveWhatEveryRevisionHad(final DatabaseType type) {
    final List<Below> model = fourRevisions(type);
    BackupManager.backupDatabase(store(), directory.resolve("backup"));
    BackupManager.restoreDatabase(directory.resolve("backup"), directory.resolve("restored"));
    // What is read below does not come from the first store.
    Databases.removeDatabase(store());
    for (final String copy : new String[] {"backup", "restored"}) {
      Databases.clearGlobalCaches();
      try (final var database = open(type, directory.resolve(copy));
          final var session = database.beginResourceSession(RESOURCE)) {
        sameInEveryRevision(model, session, copy);
      }
    }
  }

  private enum Damage {
    VALUE_PAGE, SYMBOL_TABLES, PROJECTION_VALUES
  }

  @ParameterizedTest
  @EnumSource(Damage.class)
  void aDamagedPageIsAnErrorForWhoNeedsItAndForNobodyElse(final Damage damage) throws IOException {
    final DatabaseType type = DatabaseType.JSON;
    final List<Below> model = fourRevisions(type);
    final long damagedAt;
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader(4)) {
      final ValuePage page = Objects.requireNonNull(reader.getValuePage(reader.getActualRevisionRootPage()));
      damagedAt = switch (damage) {
        case VALUE_PAGE -> Objects.requireNonNull(place(session, 4));
        case SYMBOL_TABLES -> Objects.requireNonNull(page.getSubTrieReference(ValuePage.SYMBOL_TABLES)).getKey();
        case PROJECTION_VALUES ->
          Objects.requireNonNull(page.getSubTrieReference(ValuePage.PROJECTION_VALUES)).getKey();
      };
    }
    // The page stands behind its length; the damage is in its first bytes.
    flip(damagedAt + 6);
    Databases.clearGlobalCaches();
    try (final var database = open(type, store()); final var session = database.beginResourceSession(RESOURCE)) {
      for (int attempt = 0; attempt < 2; attempt++) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(4)) {
          for (int again = 0; again < 2; again++) {
            if (damage != Damage.PROJECTION_VALUES) {
              assertThrows(SirixCorruptionException.class, () -> table(reader, 1));
            } else {
              assertEquals("a", table(reader, 1));
            }
            if (damage != Damage.SYMBOL_TABLES) {
              assertThrows(SirixCorruptionException.class, () -> value(reader, 1));
            } else {
              assertEquals("b", value(reader, 1));
            }
          }
        }
        for (int revision = 1; revision <= 3; revision++) {
          try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
            same(model.get(revision), reader, "revision " + revision);
          }
        }
        if (damage == Damage.VALUE_PAGE) {
          // Nothing says any more whether the pages of the document name whole values.
          assertThrows(SirixCorruptionException.class, () -> document(session, 4));
          assertEquals("text", document(session, 3));
        } else {
          assertEquals("text", document(session, 4), "the document names neither a table nor a value");
        }
      }
      // The failure is not kept: once the byte is right again, so is the answer.
      flip(damagedAt + 6);
      sameInEveryRevision(model, session, "repaired");
    }
  }

  private static String document(final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session,
      final int revision) {
    try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveTo(2);
      assertEquals(2, reader.getNodeKey());
      return reader.getValue();
    }
  }

  private void flip(final long offset) throws IOException {
    final Path file = store().resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
    try (final RandomAccessFile data = new RandomAccessFile(file.toFile(), "rw")) {
      data.seek(offset);
      final int octet = data.read();
      data.seek(offset);
      data.write(octet ^ 0x55);
    }
  }

  /** Bytes, not characters: the texts above would hide a table that is cut at a zero byte. */
  @ParameterizedTest
  @EnumSource(DatabaseType.class)
  void aTableOfAnyBytesComesBackAsItWas(final DatabaseType type) {
    final byte[] table = new byte[2_000];
    new Random(7).nextBytes(table);
    table[0] = 0;
    table[1_999] = 0;
    create(type, VersioningType.FULL);
    commit(type, writer -> ValuePage.addSymbolTable(table, writer.getStorageEngineWriter()));
    Databases.clearGlobalCaches();
    try (final var database = open(type, store());
        final var session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader()) {
      assertArrayEquals(table, ValuePage.symbolTable(1, reader));
    }
  }
}
