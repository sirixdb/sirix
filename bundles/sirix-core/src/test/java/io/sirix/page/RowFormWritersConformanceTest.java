/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265: every way that writes document pages asks each of them for its form, and only those of a JSON document. */
@Verifies("FMT-265")
@Isolated
final class RowFormWritersConformanceTest {

  private static final String RESOURCE = "resource";
  private static final int OBJECTS = 4_000;
  private static final String LONG = "a longer text ".repeat(100);

  /** The ways of the table in FMT-265. */
  enum Way {
    COMMIT(AfterCommitState.KEEP_OPEN, 0),
    COMMIT_WITH_A_PIPELINE(AfterCommitState.KEEP_OPEN, 0, builder -> builder.byteHandlerPipeline(
        new ByteHandlerPipeline(new FFILz4Compressor()))),
    COMMIT_WITH_A_SYMBOL_TABLE(AfterCommitState.KEEP_OPEN, 0, builder -> builder.stringCompressionType(
        StringCompressionType.FSST)),
    AUTOMATIC_COMMIT(AfterCommitState.KEEP_OPEN, 3_000),
    FLUSH_WITHIN_THE_TRANSACTION(AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, 3_000),
    FLUSH_WITH_A_SYMBOL_TABLE(AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, 3_000, builder -> builder.stringCompressionType(
        StringCompressionType.FSST)),
    ASYNCHRONOUS_COMMIT(AfterCommitState.KEEP_OPEN_ASYNC_COMMIT, 3_000),
    PARALLEL_IMPORT(AfterCommitState.KEEP_OPEN, 0),
    SPILLED_EPOCHS(AfterCommitState.KEEP_OPEN, 0);

    private final AfterCommitState after;
    private final int maxNodes;
    private final UnaryOperator<ResourceConfiguration.Builder> settings;

    Way(final AfterCommitState after, final int maxNodes) {
      this(after, maxNodes, builder -> builder);
    }

    Way(final AfterCommitState after, final int maxNodes, final UnaryOperator<ResourceConfiguration.Builder> settings) {
      this.after = after;
      this.maxNodes = maxNodes;
      this.settings = settings;
    }
  }

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
  }

  /** Objects of a few shapes, some with a text in an overflow page. */
  private static String document() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < OBJECTS; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"time\":\"2024-01-").append(10 + i % 20).append(
              "T10:00:00Z\",\"state\":\"state ").append(i % 5).append("\",\"open\":").append(i % 3 == 0);
      if (i % 400 == 7) {
        json.append(",\"text\":\"").append(LONG).append(i).append('"');
      }
      if (i % 2 == 0) {
        json.append(",\"tags\":[\"a").append(i % 7).append("\",").append(i % 11).append(']');
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private Path write(final String name, final Way way, final VersioningType versioning,
      final UnaryOperator<ResourceConfiguration.Builder> settings) throws IOException {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    if (way == Way.SPILLED_EPOCHS) {
      StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    }
    final String document = document();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(settings.apply(way.settings.apply(ResourceConfiguration.newBuilder(RESOURCE)
                                                                                    .storageType(StorageType.FILE_CHANNEL)
                                                                                    .versioningApproach(versioning)))
                                      .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = way.maxNodes == 0
              ? session.beginNodeTrx(way.after)
              : session.beginNodeTrx(way.maxNodes, way.after)) {
        if (way == Way.PARALLEL_IMPORT) {
          ParallelBulkJsonImporter.assembleBytes(writer, new ByteArrayInputStream(document.getBytes(
              StandardCharsets.UTF_8)), 1 << 14, 3);
        } else {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        }
        assertTrue(way != Way.SPILLED_EPOCHS || StorageEpochTestSupport.rotatedEpochs(writer) > 0, "no spilled epoch");
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    return path;
  }

  private static Path resource(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE);
  }

  private static String read(final Path path, final int revision) throws IOException {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final StringWriter out = new StringWriter()) {
      new JsonSerializer.Builder(session, out).revisions(new int[] {revision < 0
          ? session.getMostRecentRevisionNumber()
          : revision}).build().call();
      return out.toString();
    } finally {
      Databases.clearGlobalCaches();
    }
  }

  @ParameterizedTest
  @EnumSource(Way.class)
  void aWayThatWritesDocumentPagesLeavesNoneUnasked(final Way way) throws IOException {
    final long slottedBefore = ForcedForms.slottedPages();
    final Path path;
    try (final ForcedForms _ = ForcedForms.rows()) {
      path = write("rows", way, VersioningType.SLIDING_SNAPSHOT, builder -> builder);
    }
    assertEquals(slottedBefore, ForcedForms.slottedPages(), () -> "declined " + ForcedForms.declined());
    if (way != Way.COMMIT_WITH_A_PIPELINE) { // whose file has no image that can be read as it stands
      final int[] slotted = {0};
      StoredDocumentPages.visit(resource(path), (_, _) -> slotted[0]++);
      assertEquals(0, slotted[0], "pages that were not asked");
      assertTrue(StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE) >= 20, "row pages");
    }
    assertEquals(document(), read(path, -1));
  }

  @ParameterizedTest
  @EnumSource(Way.class)
  void aWriterChoosesRowsWhereTheyAreSmaller(final Way way) throws IOException {
    final long rows = ForcedForms.rowPages();
    final Path path;
    try (final ForcedForms _ = ForcedForms.counted()) {
      path = write("chosen", way, VersioningType.SLIDING_SNAPSHOT, builder -> builder);
    }
    assertTrue(ForcedForms.rowPages() - rows >= 20, "row pages, " + ForcedForms.declined());
    assertEquals(document(), read(path, -1));
  }

  /** What a transaction flushed as rows it reads back when it changes the page again, over the older fragments. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPageThatIsFlushedAndChangedAgainHasEveryChange(final VersioningType versioning) throws IOException {
    try (final ForcedForms _ = ForcedForms.rows()) {
      final Path path = write("again", Way.COMMIT, versioning, builder -> builder);
      final int pages = StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE);
      final String[] parts = document().split("\"id\":\\d+", -1);
      final int[] ids = new int[OBJECTS];
      Arrays.setAll(ids, i -> i);
      final Random random = new Random(5);
      for (int revision = 2; revision <= 4; revision++) {
        final long stored = ForcedForms.rowPages();
        try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
            final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx(300, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
          final long[] keys = keysOfIds(writer);
          for (int change = 0; change < 1_500; change++) {
            final int object = random.nextInt(OBJECTS);
            ids[object] = random.nextInt(1_000_000);
            assertTrue(writer.moveTo(keys[object]));
            writer.setNumberValue(ids[object]);
          }
          writer.commit();
        }
        assertTrue(ForcedForms.rowPages() - stored > 2L * pages, "no page was flushed and changed again");
        final StringBuilder expected = new StringBuilder(parts[0]);
        for (int i = 0; i < OBJECTS; i++) {
          expected.append("\"id\":").append(ids[i]).append(parts[i + 1]);
        }
        assertEquals(expected.toString(), read(path, -1), "revision " + revision);
      }
      assertEquals(document(), read(path, 1));
    }
  }

  private static long[] keysOfIds(final JsonNodeTrx writer) {
    final long[] keys = new long[OBJECTS];
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    for (int i = 0; i < OBJECTS; i++) {
      final long object = writer.getNodeKey();
      writer.moveToFirstChild();
      keys[i] = writer.getNodeKey();
      writer.moveTo(object);
      writer.moveToRightSibling();
    }
    return keys;
  }

  /** A revert names the pages of the older revision again, and the pages it changes are asked. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRevertKeepsThePagesOfTheOlderRevisionAndAsksWhatItChanges(final VersioningType versioning) throws IOException {
    try (final ForcedForms _ = ForcedForms.rows()) {
      final Path path = write("revert", Way.COMMIT, versioning, builder -> builder);
      final int first = StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE);
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.remove();
        writer.commit();
        writer.revertTo(1);
        writer.commit();
      }
      Databases.clearGlobalCaches();
      final int all = StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE);
      assertTrue(all > first && all <= first + 8, first + " row pages, then " + all);
      final int[] slotted = {0};
      StoredDocumentPages.visit(resource(path), (_, _) -> slotted[0]++);
      assertEquals(0, slotted[0]);
      assertEquals(document(), read(path, 1));
      assertEquals(document(), read(path, 3));
    }
  }

  @ParameterizedTest
  @EnumSource(value = HashType.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
  void aResourceWithHashesHasRowPages(final HashType hashes) throws IOException {
    try (final ForcedForms _ = ForcedForms.rows()) {
      final Path path = write("hashes", Way.COMMIT, VersioningType.FULL, builder -> builder.hashType(hashes));
      assertTrue(StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE) > 0);
      assertEquals(document(), read(path, -1));
    }
  }

  @ParameterizedTest
  @EnumSource(value = Way.class, names = {"COMMIT", "FLUSH_WITHIN_THE_TRANSACTION"})
  void aResourceWithDeweyIdsHasRowPages(final Way way) throws IOException {
    try (final ForcedForms _ = ForcedForms.rows()) {
      final Path path = write("ids", way, VersioningType.FULL, builder -> builder.useDeweyIDs(true));
      assertTrue(StoredDocumentPages.count(resource(path), PageKind.ROW_PAGE) > 0);
      assertEquals(document(), read(path, -1));
    }
  }
}
