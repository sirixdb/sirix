/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The integer lanes in a real resource: after every commit, revert, reopen and interrupted commit,
 * under each versioning strategy, the projection of every revision holds the rows a plain list holds.
 */
@Isolated
@Verifies("FMT-231")
final class ProjectionIntegerFormsStoreTest {

  private static final String RESOURCE = "orders";
  private static final String[] FIELDS = {"due", "status", "amount"};
  private static final long[] STATUS = {100, 200, 404, 1_000_000_007L};
  private static final long FIRST_DAY = Instant.parse("2024-01-01T00:00:00Z").getEpochSecond();
  private static final DateTimeFormatter SECOND =
      DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);
  private static final IndexDef DEFINITION =
      IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
          Arrays.stream(FIELDS).map(field -> parse("/[]/" + field, PathParser.Type.JSON)).toList(),
          List.of(Type.DATI, Type.LON, Type.LON), 0, IndexDef.DbType.JSON);

  @TempDir
  Path directory;

  private final SplittableRandom random = new SplittableRandom(231);
  /** Rows of the current revision in document order, and of each committed one. */
  private List<long[]> rows = new ArrayList<>();
  private final List<List<long[]>> history = new ArrayList<>();

  @AfterEach
  void clearCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionHoldsTheRowsOfTheModel(final VersioningType versioning) throws IOException {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                             .versioningApproach(versioning)
                                             .maxNumberOfRevisionsToRestore(3)
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .build());
      try (JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
        load(session, 2_500);
        for (int commit = 0; commit < 4; commit++) {
          edit(session, wtx -> {
            updateAmounts(wtx, 40);
            deleteRows(wtx, 25);
            insertRows(wtx, 30);
          });
        }
        // One amount off the steps takes the common divisor away from its row group.
        edit(session, wtx -> setAmount(wtx, 700, 12_345_678_901L));
        revert(session, 3);
        edit(session, wtx -> updateAmounts(wtx, 10));
        assertHistory(session);
      }
    }
    clearCaches();
    try (var db = Databases.openJsonDatabase(database); var session = db.beginResourceSession(RESOURCE)) {
      assertHistory(session);
    }
    assertEquals(new TreeSet<>(List.of(IntegerLaneModel.DIVISOR, IntegerLaneModel.DICTIONARY)), formsSeen,
        "the store used both new forms");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void anInterruptedCommitLeavesTheRowsOfTheLastRevision(final VersioningType versioning) throws IOException {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                             .versioningApproach(versioning)
                                             .maxNumberOfRevisionsToRestore(3)
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .build());
      try (JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
        load(session, 1_500);
        edit(session, wtx -> updateAmounts(wtx, 30));
      }
    }
    clearCaches();
    final Path data = database.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
    final Path revisions = data.resolveSibling("sirix.revisions");
    final byte[] acknowledged = Files.readAllBytes(data);
    final byte[] acknowledgedRevisions = Files.readAllBytes(revisions);
    try (var db = Databases.openJsonDatabase(database); var session = db.beginResourceSession(RESOURCE)) {
      edit(session, wtx -> {
        updateAmounts(wtx, 300);
        deleteRows(wtx, 200);
      });
    }
    history.removeLast();
    rows = new ArrayList<>(history.getLast());
    clearCaches();
    // The pages of the lost commit reached the disk in part, its beacons and its record did not.
    final byte[] interrupted = Files.readAllBytes(data);
    System.arraycopy(acknowledged, 0, interrupted, 0, (int) IOStorage.DATA_REGION_START);
    Files.write(data, Arrays.copyOf(interrupted, Math.max(acknowledged.length, interrupted.length - 3_001)));
    Files.write(revisions, acknowledgedRevisions);
    Files.createFile(database.resolve("resources").resolve(RESOURCE).resolve("log").resolve(".commit"));

    try (var db = Databases.openJsonDatabase(database); var session = db.beginResourceSession(RESOURCE)) {
      assertHistory(session);
      edit(session, wtx -> {
        updateAmounts(wtx, 50);
        insertRows(wtx, 5);
      });
      assertHistory(session);
    }
    clearCaches();
    try (var db = Databases.openJsonDatabase(database); var session = db.beginResourceSession(RESOURCE)) {
      assertHistory(session);
    }
  }

  // ==================== the writer and its model ====================

  private interface Edit {
    void on(JsonNodeTrx wtx);
  }

  private long[] newRow() {
    return new long[] {FIRST_DAY + 86_400L * random.nextInt(400), STATUS[random.nextInt(STATUS.length)],
        250L * random.nextInt(4_000)};
  }

  private static String json(final long[] row) {
    return "{\"due\":\"" + SECOND.format(Instant.ofEpochSecond(row[0])) + "\",\"status\":" + row[1] + ",\"amount\":"
        + row[2] + "}";
  }

  private void load(final JsonResourceSession session, final int count) {
    final StringBuilder text = new StringBuilder("[");
    for (int i = 0; i < count; i++) {
      rows.add(newRow());
      text.append(i == 0
          ? ""
          : ",").append(json(rows.getLast()));
    }
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(DEFINITION), wtx);
      wtx.commit();
    }
    history.add(new ArrayList<>(rows));
  }

  private void edit(final JsonResourceSession session, final Edit edit) {
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      edit.on(wtx);
      wtx.commit();
    }
    history.add(new ArrayList<>(rows));
  }

  private void revert(final JsonResourceSession session, final int revision) {
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.revertTo(revision);
      wtx.commit();
    }
    rows = new ArrayList<>(history.get(revision - 1));
    history.add(new ArrayList<>(rows));
  }

  private void moveToRow(final JsonNodeTrx wtx, final int row) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.moveToFirstChild();
    for (int i = 0; i < row; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
  }

  private void setAmount(final JsonNodeTrx wtx, final int row, final long amount) {
    moveToRow(wtx, row);
    wtx.moveToFirstChild();
    wtx.moveToRightSibling();
    wtx.moveToRightSibling();
    wtx.setNumberValue(amount);
    final long[] changed = rows.get(row).clone();
    changed[2] = amount;
    rows.set(row, changed);
  }

  private void updateAmounts(final JsonNodeTrx wtx, final int count) {
    for (int i = 0; i < count; i++) {
      setAmount(wtx, random.nextInt(rows.size()), 250L * random.nextInt(4_000));
    }
  }

  private void deleteRows(final JsonNodeTrx wtx, final int count) {
    for (int i = 0; i < count; i++) {
      final int row = random.nextInt(rows.size());
      moveToRow(wtx, row);
      wtx.remove();
      rows.remove(row);
    }
  }

  private void insertRows(final JsonNodeTrx wtx, final int count) {
    for (int i = 0; i < count; i++) {
      final int row = random.nextInt(rows.size());
      moveToRow(wtx, row);
      rows.add(row + 1, newRow());
      wtx.insertSubtreeAsRightSibling(JsonShredder.createStringReader(json(rows.get(row + 1))), JsonNodeTrx.Commit.NO);
    }
  }

  // ==================== the reader ====================

  private final TreeSet<Integer> formsSeen = new TreeSet<>();

  private void assertHistory(final JsonResourceSession session) {
    assertEquals(history.size(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= history.size(); revision++) {
      ProjectionIndexRegistry.clear();
      ProjectionIndexCatalog.clearCache();
      final var handle = ProjectionIndexCatalog.load(session, revision, DEFINITION);
      assertNotNull(handle, "revision " + revision);
      final List<long[]> expected = history.get(revision - 1);
      int at = 0;
      for (final byte[] payload : handle.rowGroupPayloads(
          ProjectionIndexCatalog.rowGroupMaterializer(session, revision, DEFINITION.getID(), handle.rowGroupCount()))) {
        final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(payload);
        for (int row = 0; row < page.getRowCount(); row++, at++) {
          assertArrayEquals(expected.get(at),
              new long[] {page.numericColumn(0)[row], page.numericColumn(1)[row], page.numericColumn(2)[row]},
              "revision " + revision + ", row " + at);
        }
      }
      assertEquals(expected.size(), at, "rows of revision " + revision);
      final var columns = handle.columnStoreOrNull();
      assertNotNull(columns, "revision " + revision + " is served by columns");
      final var fetcher = ProjectionIndexCatalog.columnSegmentFetcher(session, revision);
      for (int column = 0; column < FIELDS.length; column++) {
        for (final byte[] body : columns.columnBytes(column, fetcher)) {
          final int selector = body[IntegerLaneModel.LANE_OFFSET + 8] & 0xFF;
          if (selector > Long.SIZE) {
            formsSeen.add(selector);
          }
        }
      }
    }
  }
}
