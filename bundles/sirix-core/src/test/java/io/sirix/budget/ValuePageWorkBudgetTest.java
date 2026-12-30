/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.durability.Phrases;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.page.PageKind;
import io.sirix.page.ValuePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-277: what the value page costs whole commits and reads, counted in pages and bytes, on stores
 * that use nothing of it, symbol tables, or whole values of a projection.
 */
@Isolated
@Verifies("FMT-275")
@Verifies("FMT-277")
final class ValuePageWorkBudgetTest {

  private static final int RECORDS = 400;

  /** The commits before the counted ones fill the window of the versioning. */
  private static final int WARM_COMMITS = 5;
  private static final int COMMITS = 4;

  /** The largest reference of a revision root: 8 bytes of offset, 8 of checksum, its flags. */
  private static final int REFERENCE_BYTES = 18;

  /** Head, two counters, two heights, two references. */
  private static final int VALUE_PAGE_BYTES = 80;

  @TempDir
  Path directory;

  private int number;

  private enum Store {
    PLAIN, SYMBOL_TABLES, PROJECTION
  }

  private enum Change {
    NEITHER, NAMES, VALUES
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * A commit writes a name page if it adds a name and a value page if it adds a table or a value. It
   * reads a value page only if it wrote it: for the first document page of the new revision.
   */
  @ParameterizedTest
  @EnumSource(Store.class)
  void aCommitWritesAndReadsThePagesOfWhatItAdds(final Store kind) {
    Phrases.withDictionaries(true, () -> {
      for (final Change change : Change.values()) {
        final Path store = directory.resolve(kind + "-" + change);
        create(store, kind);
        final Map<String, Integer> read;
        try (final PageReadCounts counts = PageReadCounts.install();
            final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
            final JsonResourceSession session = database.beginResourceSession("resource");
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          commit(writer, kind, change, WARM_COMMITS);
          counts.take();
          commit(writer, kind, change, COMMITS);
          read = counts.take();
        }
        Databases.clearGlobalCaches();

        final String what = kind + ", " + change + ", " + read;
        final boolean adds = change == Change.VALUES && kind != Store.PLAIN;
        final int names = pages(store, PageKind.NAMEPAGE);
        final int values = pages(store, PageKind.VALUE_PAGE);
        assertEquals(change == Change.NAMES
            ? COMMITS
            : 0, names, "name pages written: " + what);
        if (adds && kind == Store.SYMBOL_TABLES) {
          // A commit goes on with the last table as long as that one is good enough.
          assertTrue(values > 0 && values <= COMMITS, "value pages written: " + values + ", " + what);
        } else {
          assertEquals(adds
              ? COMMITS
              : 0, values, "value pages written: " + what);
        }
        assertEquals(values, read.getOrDefault("ValuePage", 0), "value pages read: " + what);
      }
    });
  }

  /**
   * A reference in each revision root and a page of a few dozen bytes in the commits that add
   * something.
   */
  @Test
  void aValuePageCostsAReferenceAndAFewDozenBytes() throws IOException {
    final Path store = directory.resolve("bytes");
    create(store, Store.PLAIN);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(writer, Store.PLAIN, Change.NEITHER, 1);
      ValuePage.addSymbolTable(new byte[] {1, 2, 3}, writer.getStorageEngineWriter());
      commit(writer, Store.PLAIN, Change.NEITHER, 1);
      commit(writer, Store.PLAIN, Change.NEITHER, 1);
    }
    final int[] roots = new int[5];
    for (final StoredPage page : ParentPageStores.pages(store)) {
      if (page.kind() == PageKind.REVISIONROOTPAGE) {
        roots[page.revision()] = page.image().length;
      } else if (page.kind() == PageKind.VALUE_PAGE) {
        assertEquals(3, page.revision());
        assertTrue(page.image().length <= VALUE_PAGE_BYTES, "bytes of the value page: " + page.image().length);
      }
    }
    for (int revision = 3; revision <= 4; revision++) {
      final int more = roots[revision] - roots[2];
      assertTrue(more > 0 && more <= REFERENCE_BYTES, "bytes in the root of revision " + revision + ": " + more);
    }
  }

  /** One page at the first document page, none for the next reads and the next transactions. */
  @ParameterizedTest
  @EnumSource(Store.class)
  void aReadReadsTheValuePageOnceAndTheNamePageForNames(final Store kind) {
    Phrases.withDictionaries(true, () -> {
      final Path store = directory.resolve("read");
      final long text = create(store, kind);
      try (final PageReadCounts counts = PageReadCounts.install();
          final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          final JsonResourceSession session = database.beginResourceSession("resource")) {
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          reader.moveTo(text);
          assertNotNull(reader.getValue());
          assertPages(kind == Store.PLAIN
              ? 0
              : 1, 0, counts.take(), "the first text");
          assertNotNull(reader.getName());
          assertPages(0, 1, counts.take(), "the first name");
          reader.moveTo(text);
          assertNotNull(reader.getValue());
          assertEquals(Map.of(), counts.take(), "the text again");
        }
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          reader.moveTo(text);
          assertNotNull(reader.getValue());
          assertNotNull(reader.getName());
          assertPages(0, 0, counts.take(), "another transaction");
        }
      }
    });
  }

  /**
   * A query that reads a projection alone needs the value page for its first value, and no name page.
   */
  @Test
  void aValueOfAProjectionReadsTheValuePageOnceAndNoNamePage() {
    Phrases.withDictionaries(true, () -> {
      final Path store = directory.resolve("projection");
      create(store, Store.PROJECTION);
      try (final PageReadCounts counts = PageReadCounts.install();
          final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          final JsonResourceSession session = database.beginResourceSession("resource");
          final StorageEngineReader reader = session.beginStorageEngineReader()) {
        final byte[] stored = ProjectionIndexHOTStorage.readMetadataBlob(reader, 0);
        assertNotNull(stored);
        final long dictionary = ProjectionIndexMetadata.parse(stored).valueDictionaryHeaderKey(1);
        assertPages(0, 0, counts.take(), "the metadata of the projection");
        assertNotNull(GlobalValueDictionary.value(dictionary, 5, reader));
        assertPages(1, 0, counts.take(), "the first value");
        assertNotNull(GlobalValueDictionary.value(dictionary, 5, reader));
        assertEquals(Map.of(), counts.take(), "the value again");
      }
    });
  }

  private static void assertPages(final int valuePages, final int namePages, final Map<String, Integer> read,
      final String what) {
    assertEquals(valuePages, read.getOrDefault("ValuePage", 0), what + ", value pages: " + read);
    assertEquals(namePages, read.getOrDefault("NamePage", 0), what + ", name pages: " + read);
  }

  /** The pages of a kind that the last {@link #COMMITS} revisions of a store have written. */
  private static int pages(final Path store, final PageKind kind) {
    final List<StoredPage> pages;
    try {
      pages = ParentPageStores.pages(store);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
    int count = 0;
    for (final StoredPage page : pages) {
      if (page.kind() == kind && page.revision() > 1 + WARM_COMMITS) {
        count++;
      }
    }
    return count;
  }

  // ---------------------------------------------------------------------------------------------
  // The store: an array of objects with a number and a text
  // ---------------------------------------------------------------------------------------------

  /** Makes a store of one revision and returns the key of one of its texts. */
  private long create(final Path store, final Store kind) {
    number = 0;
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .stringCompressionType(kind == Store.SYMBOL_TABLES
                                                       ? StringCompressionType.FSST
                                                       : StringCompressionType.NONE)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder("[");
        for (int record = 0; record < RECORDS; record++) {
          json.append(record == 0
              ? ""
              : ",").append("{\"n\":").append(record).append(",\"t\":\"").append(text(kind, record)).append("\"}");
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        if (kind == Store.PROJECTION) {
          session.getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(
                     Set.of(IndexDefs.createProjectionIdxDef(new PathParser("/[]", PathParser.Type.JSON).parse(),
                         List.of(new PathParser("/[]/n", PathParser.Type.JSON).parse(),
                             new PathParser("/[]/t", PathParser.Type.JSON).parse()),
                         List.of(Type.LON, Type.STR), 0, IndexDef.DbType.JSON)),
                     writer);
        }
        writer.commit();
        firstRecord(writer);
        writer.moveToFirstChild();
        writer.moveToRightSibling();
        return writer.getNodeKey();
      }
    } finally {
      Databases.clearGlobalCaches();
    }
  }

  /** Phrases of one vocabulary, which a symbol table makes shorter, or short texts of their own. */
  private static String text(final Store kind, final int seed) {
    return kind == Store.SYMBOL_TABLES
        ? Phrases.of(new SplittableRandom(seed), seed / RECORDS)
        : "text " + seed * 7919L;
  }

  private void commit(final JsonNodeTrx writer, final Store kind, final Change change, final int commits) {
    for (int commit = 0; commit < commits; commit++) {
      number++;
      firstRecord(writer);
      switch (change) {
        case NEITHER -> {
          writer.moveToFirstChild();
          writer.setNumberValue(1_000_000 + number);
        }
        case NAMES -> writer.insertObjectRecordAsLastChild("name" + number, new NumberValue(number));
        case VALUES -> changeTexts(writer, kind);
      }
      writer.commit();
    }
  }

  /**
   * One text that no revision had. For a new symbol table all texts take the words of another
   * vocabulary.
   */
  private void changeTexts(final JsonNodeTrx writer, final Store kind) {
    final int texts = kind == Store.SYMBOL_TABLES
        ? RECORDS
        : 1;
    for (int record = 0; record < texts; record++) {
      final long key = writer.getNodeKey();
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.setStringValue(text(kind, number * RECORDS + record));
      writer.moveTo(key);
      writer.moveToRightSibling();
    }
  }

  private static void firstRecord(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
  }
}
