/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 8: a writer that has written pages out before its commit reads records back from them and lets go of
 * the pages, and so does a lookup of a reader. Such a record does not refer to its page, whichever fragment of the
 * page it comes from: the older one has rows, the newer one slots.
 */
@Isolated
@Verifies("FMT-272")
final class RowPageDetachedRecordConformanceTest {

  private static final int MEMBERS = 3_000;
  /** Every so many members one is changed, so that both fragments have records of each page. */
  private static final int STEP = 7;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  /** What a test does with a writer that has changed some members of an object that the store has as rows. */
  @FunctionalInterface
  private interface Work {
    void run(JsonNodeTrx writer, long firstMember);
  }

  private List<String> write(final VersioningType versioning, final boolean flush, final Work work) {
    final Path file = directory.resolve(versioning + "-" + flush);
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .versioningApproach(versioning)
                                                   .storeDiffs(false)
                                                   .maxNumberOfRevisionsToRestore(4)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final ForcedForms _ = ForcedForms.rows(); final JsonNodeTrx writer = session.beginNodeTrx()) {
          final StringBuilder object = new StringBuilder("{");
          for (int i = 0; i < MEMBERS; i++) {
            object.append(i == 0
                ? "\""
                : ",\"").append(name(i)).append("\":[").append(i).append(']');
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(object.append('}').toString()));
        }
        Databases.clearGlobalCaches();
        try (final ForcedForms _ = ForcedForms.slotted(); final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          assertTrue(writer.moveToFirstChild());
          final long first = writer.getNodeKey();
          for (int i = STEP; i < MEMBERS; i += STEP) {
            moveToMember(writer, first, i);
            writer.insertNumberValueAsFirstChild(-i);
          }
          if (flush) {
            writer.getStorageEngineWriter().asyncFlushStorageEpoch();
            writer.getStorageEngineWriter().awaitPendingAsyncFlush();
          }
          work.run(writer, first);
          writer.commit();
        }
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          return links(reader);
        }
      }
    }
  }

  /** Every node by its key, as a walk along links that are wrong need not end. */
  private static List<String> links(final JsonNodeReadOnlyTrx reader) {
    final List<String> links = new ArrayList<>();
    for (long key = 1; key <= reader.getMaxNodeKey(); key++) {
      links.add(key + (reader.moveTo(key)
          ? " " + reader.getKind() + " " + reader.getLeftSiblingKey() + " " + reader.getRightSiblingKey() + " "
              + reader.getParentKey() + " " + reader.getFirstChildKey() + " " + reader.getLastChildKey()
          : " removed"));
    }
    return links;
  }

  private static String name(final int member) {
    return "m" + member % 20 + "_" + member / 20;
  }

  /** A member and its number have two keys in a row. */
  private static void moveToMember(final JsonNodeTrx writer, final long first, final int member) {
    assertTrue(writer.moveTo(first + 2L * member));
    assertEquals(name(member), writer.getName().getLocalName());
  }

  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void aRecordForAWriterDoesNotReferToItsPage(final VersioningType versioning) {
    write(versioning, true, (writer, first) -> {
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      for (int member = 0; member < MEMBERS; member++) {
        final long key = first + 2L * member;
        final KeyValueLeafPage page =
            storage.getModifiedPageForRead(key >> Constants.NDP_NODE_COUNT_EXPONENT, IndexType.DOCUMENT, -1);
        assertNotNull(page);
        assertTrue(storage.isReadOnlyPageForRead(page), "the page was written out");
        assertTrue(page.holdsRows() && page.slottedRest() != null, "the page has fragments of both forms");
        final DataRecord record = storage.getDetachedRecordForRead(page, key);
        assertNotNull(record);
        assertEquals(key, record.getNodeKey());
        assertFalse(record instanceof final FlyweightNode node && node.isBound(), "member " + member);
        storage.releasePageForRead(page);
      }
    });
  }

  /** A lookup lets go of a page of rows before it gives the record. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void aRecordThatALookupGivesDoesNotReferToItsPage(final VersioningType versioning) {
    write(versioning, false, (_, _) -> {});
    final Path file = directory.resolve(versioning + "-false");
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final NodeStorageEngineReader reader =
          assertInstanceOf(NodeStorageEngineReader.class, cursor.getStorageEngineReader());
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToFirstChild());
      final long first = cursor.getNodeKey();
      for (int member = 0; member < MEMBERS; member++) {
        final DataRecord record = reader.lookupSlotOrCached(first + 2L * member, IndexType.DOCUMENT, -1).cachedRecord();
        assertNotNull(record, "the page has no rows");
        assertEquals(first + 2L * member, record.getNodeKey());
        assertFalse(record instanceof final FlyweightNode node && node.isBound(), "member " + member);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void changedMembersAreRemovedAfterAFlushAsWithoutOne(final VersioningType versioning) {
    final Work removal = (writer, first) -> {
      for (int member = MEMBERS / STEP * STEP; member > 0; member -= 5 * STEP) {
        moveToMember(writer, first, member);
        writer.remove();
      }
    };
    assertEquals(write(versioning, false, removal), write(versioning, true, removal));
  }
}
