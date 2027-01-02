/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.damage.StoredPageDamage;
import io.sirix.durability.Phrases;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.page.ForcedForms;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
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
import java.util.Map;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-277: the small pages under one revision root come with one read if their commit wrote them next to
 * each other, in two groups, and a page that lies elsewhere, belongs to the other group or is damaged is
 * left to the read that asks for it.
 *
 * <p>
 * Counted are the read buffers borrowed, one for each access to the file, and the pages made of them.
 */
@Isolated
@Verifies("FMT-277")
final class RootPagesReadTogetherWorkBudgetTest {
  private static final int RECORDS = 3000;
  private static final int NAME_PAGE = 2;

  private VersioningType versioned = VersioningType.SLIDING_SNAPSHOT;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void pagesOfOneCommitComeInTwoReads() {
    stored(store -> read(store, 1, (reader, counts) -> {
      final RevisionRootPage root = reader.getActualRevisionRootPage();
      assertAccesses(1, () -> assertNotNull(reader.getPathSummaryPage(root)));
      assertEquals(Map.of("IndirectPage", 1, "NamePage", 1, "PathSummaryPage", 1), counts.take());
      assertAccesses(0, () -> assertNotNull(reader.getNamePage(root)));
      assertAccesses(1, () -> assertNotNull(reader.getValuePage(root)));
      assertEquals(Map.of("ShapeTablePage", 1, "ValuePage", 1), counts.take());
      assertAccesses(0, () -> assertNotNull(reader.getValuePage(root)));
      // The first row needs the inner page and the shapes, and both are there: its page and the symbol table are read.
      assertNotNull(reader.getRecord(1, IndexType.DOCUMENT, -1));
      assertEquals(Map.of("KeyValueLeafPage", 2), counts.take());
    }));
  }

  @Test
  void theNamePageBringsThePathSummaryAndNoValues() {
    stored(store -> read(store, 1, (reader, counts) -> {
      final RevisionRootPage root = reader.getActualRevisionRootPage();
      assertAccesses(1, () -> assertNotNull(reader.getNamePage(root)));
      assertEquals(Map.of("IndirectPage", 1, "NamePage", 1, "PathSummaryPage", 1), counts.take());
      assertAccesses(0, () -> assertNotNull(reader.getPathSummaryPage(root)));
    }));
  }

  @Test
  void theValuePageBringsNoNames() {
    stored(store -> read(store, 1, (reader, counts) -> {
      assertAccesses(1, () -> assertNotNull(reader.getValuePage(reader.getActualRevisionRootPage())));
      final Map<String, Integer> read = counts.take();
      assertEquals(1, read.get("ValuePage"), read::toString);
      assertEquals(0, read.getOrDefault("NamePage", 0) + read.getOrDefault("PathSummaryPage", 0), read::toString);
    }));
  }

  /** The second revision adds a text and takes the names and the path summary over from the first one. */
  @Test
  void aPageOfAnOlderCommitIsNotFetchedWithThoseOfANewerOne() {
    stored(store -> {
      addTexts(store);
      read(store, 2, (reader, counts) -> {
        final RevisionRootPage root = reader.getActualRevisionRootPage();
        assertTrue(
            Math.abs(root.getNamePageReference().getKey()
                - root.getIndirectDocumentIndexPageReference().getKey()) > 4096,
            "the second commit wrote no names");
        assertAccesses(1, () -> assertNotNull(reader.getNamePage(root)));
        final Map<String, Integer> read = counts.take();
        assertEquals(0, read.getOrDefault("IndirectPage", 0), read::toString);
        assertEquals(1, read.get("NamePage"), read::toString);
      });
    });
  }

  @Test
  void aDamagedPageOfTheGroupConcernsOnlyTheReadThatNeedsIt() {
    stored(store -> {
      final Path file = StoredPageDamage.dataFile(store, "resource");
      try {
        for (final StoredPageDamage.Frame frame : StoredPageDamage.frames(file, NAME_PAGE)) {
          StoredPageDamage.flipBit(file, frame, Integer.SIZE + 3 * Byte.SIZE);
        }
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
      read(store, 1, (reader, counts) -> {
        final RevisionRootPage root = reader.getActualRevisionRootPage();
        assertNotNull(reader.getPathSummaryPage(root));
        assertNotNull(reader.getValuePage(root));
        final SirixCorruptionException refused = assertThrows(SirixCorruptionException.class,
            () -> reader.getNamePage(root));
        assertTrue(refused.getMessage().contains("" + root.getNamePageReference().getKey()), refused.getMessage());
      });
    });
  }

  /**
   * Each commit adds a name, so that the path summary and the names have a fragment in each revision: one
   * read for the two roots, one for the two newest fragments and one for the four older ones, which lie
   * close together in this small store. Full and differential versioning store revision 3 whole.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void thePathSummaryComesWithItsNames(final VersioningType versioning) {
    versioned = versioning;
    stored(store -> {
      addNames(store, 2);
      read(store, 3, (reader, counts) -> {
        final boolean whole = versioning == VersioningType.FULL || versioning == VersioningType.DIFFERENTIAL;
        final int fragments = whole
            ? 1
            : 3;
        assertAccesses(whole
            ? 2
            : 3, () -> openSummary(reader));
        final Map<String, Integer> read = counts.take();
        assertEquals(2 * fragments, read.get("KeyValueLeafPage"), read::toString);
        assertAccesses(0, () -> openSummary(reader));
      });
    });
  }

  /** A reader that stands in front of another one costs what that one costs. */
  @Test
  void aForwardingReaderBringsThePathSummaryWithItsNamesToo() {
    stored(store -> {
      addNames(store, 2);
      read(store, 3, (reader, counts) -> assertAccesses(3, () -> openSummary(new InFrontOf(reader))));
    });
  }

  /** The second commit writes the path summary, for a path without a name, and many texts before it. */
  @Test
  void namesFarFromThePathSummaryAreLeftToTheReadThatNeedsThem() {
    stored(store -> {
      addTexts(store);
      read(store, 2, (reader, counts) -> {
        final PageReference names =
            reader.getLeafPageReference(0, NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET, IndexType.NAME);
        final PageReference summary = reader.getLeafPageReference(0, 0, IndexType.PATH_SUMMARY);
        assertTrue(summary.getKey() - names.getKey() > 4096, "the second commit wrote no names");
        counts.take();

        assertAccesses(0, reader::readPathSummaryWithNames);
        assertEquals(Map.of(), counts.take());
        openSummary(reader);
      });
    });
  }

  @Test
  void aDamagedPageOfNamesIsReportedByTheReadThatNeedsIt() {
    stored(store -> {
      addNames(store, 1);
      final Path file = StoredPageDamage.dataFile(store, "resource");
      final long names;
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          final JsonResourceSession session = database.beginResourceSession("resource");
          final StorageEngineReader reader = session.beginStorageEngineReader(2)) {
        names = reader.getLeafPageReference(0, NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET, IndexType.NAME).getKey();
      }
      try {
        for (final StoredPageDamage.Frame frame : StoredPageDamage.frames(file, StoredPageDamage.RECORD_PAGE)) {
          if (frame.offset() == names) {
            StoredPageDamage.flipBit(file, frame, Integer.SIZE + 40 * Byte.SIZE);
          }
        }
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
      Databases.clearGlobalCaches();
      read(store, 2, (reader, counts) -> {
        assertNotNull(reader.getRecord(0, IndexType.PATH_SUMMARY, 0));
        final SirixCorruptionException refused =
            assertThrows(SirixCorruptionException.class, () -> openSummary(reader));
        assertTrue(refused.getMessage().contains("" + names), refused.getMessage());
      });
    });
  }

  private static final class InFrontOf extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader reader;

    private InFrontOf(final StorageEngineReader reader) {
      this.reader = reader;
    }

    @Override
    protected StorageEngineReader delegate() {
      return reader;
    }
  }

  private static void openSummary(final StorageEngineReader reader) {
    final ResourceSession<?, ?> session = reader.getResourceSession();
    // Not closed here: that would close the reader, which the test goes on with.
    assertTrue(PathSummaryReader.getInstance(reader, session).moveToFirstChild());
  }

  /** A commit of many texts and of a path without a name. */
  private static void addTexts(final Path store) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final long array = writer.getNodeKey();
      for (int row = 0; row < RECORDS; row++) {
        writer.moveTo(array);
        writer.insertStringValueAsLastChild(Phrases.of(new SplittableRandom(row), 1));
      }
      writer.moveTo(array);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("[5]"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    Databases.clearGlobalCaches();
  }

  private static void addNames(final Path store, final int commits) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int commit = 0; commit < commits; commit++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"name" + commit + "\":1}"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  @FunctionalInterface
  private interface StoreTest {
    void run(Path store);
  }

  @FunctionalInterface
  private interface ReaderTest {
    void run(StorageEngineReader reader, PageReadCounts counts);
  }

  private static void assertAccesses(final int expected, final Runnable read) {
    final long before = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
    read.run();
    assertEquals(expected, EngineWorkCounters.SCRATCH_READ_BORROWS.read() - before);
  }

  private static void read(final Path store, final int revision, final ReaderTest test) {
    try (final PageReadCounts counts = PageReadCounts.install();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      assertEquals(1, reader.getActualRevisionRootPage().getCurrentMaxLevelOfDocumentIndexIndirectPages());
      counts.take();
      test.run(reader, counts);
    }
  }

  /** A store of one revision with names, a symbol table and rows. */
  private void stored(final StoreTest test) {
    Phrases.withDictionaries(true, () -> {
      final Path store = directory.resolve("store");
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder("resource")
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(versioned)
                                                     .byteHandlerPipeline(new ByteHandlerPipeline())
                                                     .stringCompressionType(StringCompressionType.FSST)
                                                     .build());
        final StringBuilder json = new StringBuilder("[");
        for (int row = 0; row < RECORDS; row++) {
          json.append(row == 0
              ? ""
              : ",").append("{\"n\":").append(row).append(",\"t\":\"");
          json.append(Phrases.of(new SplittableRandom(row), 0)).append("\"}");
        }
        try (final ForcedForms _ = ForcedForms.rows();
            final JsonResourceSession session = database.beginResourceSession("resource");
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
              JsonNodeTrx.Commit.IMPLICIT);
        }
      }
      Databases.clearGlobalCaches();
      test.run(store);
    });
  }
}
