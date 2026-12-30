/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.UberPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A long transaction writes a page ahead of its commit, reads it back and changes it again. The
 * page that the commit stores then still has the checksums of its older fragments, and its
 * reference still has the checksum of the page that was written ahead.
 */
@Verifies("FMT-249")
final class OwnedFragmentChecksumsTest {

  private static final int NUMBERS = 3 * Constants.NDP_NODE_COUNT;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * Every second transaction changes all records of the pages, so one fragment holds a whole page.
   */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void pagesThatWereWrittenAheadAreReadInEveryRevision(final VersioningType versioning) {
    final Path path = directory.resolve("store");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final int revisions = 7;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("r")
                                                              .versioningApproach(versioning)
                                                              .maxNumberOfRevisionsToRestore(3)
                                                              .build()));
      try (JsonResourceSession session = database.beginResourceSession("r")) {
        try (JsonNodeTrx nodes = session.beginNodeTrx()) {
          nodes.insertSubtreeAsFirstChild(JsonShredder.createStringReader(numbers()));
        }
        for (int revision = 2; revision <= revisions; revision++) {
          try (JsonNodeTrx nodes = session.beginNodeTrx()) {
            change(nodes, revision, revision % 2 == 0
                ? 1
                : 97);
            final StorageEngineWriter engine = nodes.getStorageEngineWriter();
            engine.asyncFlushStorageEpoch();
            engine.awaitPendingAsyncFlush();
            change(nodes, revision, 201);
            nodes.commit();
          }
        }
      }
    }

    final long[] expected = new long[NUMBERS];
    for (int revision = 1; revision <= revisions; revision++) {
      Databases.clearGlobalCaches();
      if (revision > 1) {
        apply(expected, revision, revision % 2 == 0
            ? 1
            : 97);
        apply(expected, revision, 201);
      }
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeReadOnlyTrx nodes = session.beginNodeReadOnlyTrx(revision)) {
        assertEquals(revisions, session.getMostRecentRevisionNumber());
        assertArrayEquals(expected, read(nodes), versioning + " revision " + revision);
      }
    }
  }

  /**
   * The page is rebuilt from its committed fragments through the reference of the page that was
   * written ahead. That reference names the same page afterwards.
   */
  @ParameterizedTest
  @CsvSource({"DIFFERENTIAL, true", "INCREMENTAL, true", "SLIDING_SNAPSHOT, true", "DIFFERENTIAL, false",
      "INCREMENTAL, false", "SLIDING_SNAPSHOT, false"})
  void theReferenceStillNamesThePageThatWasWrittenAhead(final VersioningType versioning, final boolean chainIsRead) {
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build();
    @SuppressWarnings("rawtypes")
    final ResourceSession session = mock(ResourceSession.class);
    when(session.getResourceConfig()).thenReturn(configuration);
    final StorageEngineReader reader = mock(StorageEngineReader.class);
    when(reader.getResourceSession()).thenReturn(session);
    when(reader.getRevisionNumber()).thenReturn(3);
    when(reader.getUberPage()).thenReturn(new UberPage(3));
    final PageReference reference = new PageReference().setKey(99);
    reference.setHash(0x99);
    reference.setPageFragments(new ArrayList<>(List.of(new PageFragmentKeyImpl(2, 88))));
    final KeyValueLeafPage ahead = page(configuration, 3);
    ahead.setOlderFragmentChecksums(new long[] {0x88});
    final KeyValueLeafPage committed = page(configuration, 2);

    final PageContainer container = versioning.combineOwnedRecordPagesForModification(chainIsRead
        ? List.of(ahead, committed)
        : List.of(ahead), 3, reader, reference, mock(TransactionIntentLog.class));

    assertArrayEquals(new long[] {0x88}, container.getModified().getOlderFragmentChecksums());
    assertEquals(List.of(new PageFragmentKeyImpl(2, 88)), reference.getPageFragments());
    assertEquals(99, reference.getKey());
    assertTrue(reference.hasHash());
    assertEquals(0x99, reference.getHashAsLong());
    container.getModified().close();
    container.getComplete().close();
    committed.close();
    ahead.close();
  }

  private static KeyValueLeafPage page(final ResourceConfiguration configuration, final int revision) {
    final KeyValueLeafPage page =
        new KeyValueLeafPage(1, IndexType.DOCUMENT, configuration, revision, null, null, false);
    page.ensureSlottedPage();
    return page;
  }

  private static String numbers() {
    return "[" + "0,".repeat(NUMBERS - 1) + "0]";
  }

  private static void change(final JsonNodeTrx nodes, final int revision, final int step) {
    assertTrue(nodes.moveToDocumentRoot() && nodes.moveToFirstChild() && nodes.moveToFirstChild());
    for (int i = 0; i < NUMBERS; i++) {
      if (i % step == 0) {
        nodes.setNumberValue(value(revision, i, step));
      }
      assertEquals(i + 1 < NUMBERS, nodes.moveToRightSibling());
    }
  }

  private static void apply(final long[] numbers, final int revision, final int step) {
    for (int i = 0; i < numbers.length; i += step) {
      numbers[i] = value(revision, i, step);
    }
  }

  private static long value(final int revision, final int place, final int step) {
    return 1_000_000L * revision + 10L * place + step % 7;
  }

  private static long[] read(final JsonNodeReadOnlyTrx nodes) {
    final long[] numbers = new long[NUMBERS];
    assertTrue(nodes.moveToDocumentRoot() && nodes.moveToFirstChild() && nodes.moveToFirstChild());
    for (int i = 0; i < NUMBERS; i++) {
      numbers[i] = nodes.getNumberValue().longValue();
      assertEquals(i + 1 < NUMBERS, nodes.moveToRightSibling());
    }
    return numbers;
  }
}
