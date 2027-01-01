/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.damage.StoredPageDamage;
import io.sirix.durability.Phrases;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.page.ForcedForms;
import io.sirix.page.RevisionRootPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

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
        writer.commit();
      }
      Databases.clearGlobalCaches();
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
                                                     .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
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
