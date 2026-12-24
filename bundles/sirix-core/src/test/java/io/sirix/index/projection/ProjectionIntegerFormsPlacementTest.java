/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodeWorkspace;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedColumn;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.function.IntToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A body in one of the new forms lies where its plain form would (FMT-240, placement): a commit
 * that rewrites a HOT leaf writes no body that the plain form keeps in a page of its own, and no
 * body gets a page that the plain form does without.
 */
@Verifies("FMT-240")
final class ProjectionIntegerFormsPlacementTest {

  private static final Path DATABASE = JsonTestHelper.PATHS.PATH1.getFile();
  private static final String RESOURCE = "placement";
  private static final int BODY = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(0);
  private static final int INLINE = ProjectionIndexHOTStorage.INLINE_SEGMENT_MAX_BYTES;

  @BeforeEach
  void setUp() throws IOException {
    JsonTestHelper.deleteEverything();
    Databases.createJsonDatabase(new DatabaseConfiguration(DATABASE));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
    }
  }

  @AfterEach
  void tearDown() throws IOException {
    JsonTestHelper.deleteEverything();
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  private static Column column(final int rows, final IntToLongFunction cell) {
    final long[] values = new long[rows];
    Arrays.setAll(values, cell);
    return Column.of(values);
  }

  private static Column withGaps(final int rows) {
    final boolean[] present = new boolean[rows];
    for (int row = 0; row < rows; row++) {
      present[row] = row % 7 != 3;
    }
    final Column full = column(rows, row -> new long[] {0, 9, 10}[row % 3]);
    return new Column(full.kind(), full.values(), present);
  }

  private static int plainLength(final Column column) {
    return column.laneOffset() + IntegerLaneModel.plain(column.cells()).length;
  }

  private static boolean ownPage(final JsonNodeReadOnlyTrx rtx, final long rowGroup) {
    return ProjectionIndexHOTStorage.segmentPageOffset(rtx.getStorageEngineReader(), 0,
        ProjectionIndexHOTStorage.columnSegmentSlotKey(rowGroup, BODY), 0) >= 0;
  }

  private static void assertPlaces(final Column[] columns) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(wtx.getStorageEngineWriter(), 0);
        for (int i = 0; i < columns.length; i++) {
          storage.putRowGroupAsColumnSegmentSlots(i + 1, columns[i].encoded());
        }
        wtx.commit();
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        for (int i = 0; i < columns.length; i++) {
          final String what =
              "column " + i + ", plain " + plainLength(columns[i]) + ", stored " + columns[i].body().length;
          assertTrue(columns[i].body().length <= INLINE, what);
          assertEquals(plainLength(columns[i]) > INLINE, ownPage(rtx, i + 1), what);
          assertEquals(columns[i].values().length,
              ProjectionIndexRowGroupPage.deserialize(
                  ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(rtx.getStorageEngineReader(), 0, i + 1))
                                         .getRowCount());
        }
      }
    }
  }

  @Test
  void aBodyLiesWhereItsPlainFormWould() {
    final long[] status = {200, 201, 204, 301, 302, 404, 500, 503};
    assertPlaces(new Column[] {
        // Dictionary of 474 bytes for a plain body of 1,185, and one for a plain body of 213.
        column(1_024, row -> status[row & 7]), column(80, row -> (row & 1) == 0
            ? 1L << 17
            : row % 3),
        // Divisor: 426 bytes for 2,593, and 67 for 271.
        column(1_024, row -> 86_400L * (row & 7)), column(100, row -> 86_400L * (row & 3)),
        // A plain body of exactly the limit, and one of a byte more.
        column(958, row -> new long[] {0, 9, 10}[row % 3]), column(959, row -> new long[] {0, 9, 10}[row % 3]),
        // The same limit for cells far from zero: the distance between them counts, not their size.
        column(958, row -> 1_704_067_200_000L + new long[] {0, 9, 10}[row % 3]),
        // And with a bit per row for the values that are missing, 96 bytes.
        withGaps(766), withGaps(767)});
  }

  @Test
  void aDivisorBodyThatMightFitTheLeafGetsNoPage() {
    // Codes of 2 bits reach 2 or 3 times 5: four bits either way, 512 and 513 bytes in the plain form.
    assertPlaces(new Column[] {column(958, row -> 5L * (row % 4)), column(959, row -> 5L * (row % 4))});
    // 3 times 6 needs five bits where 2 times 6 needs four, and only the smaller one is certain.
    final Column unsure = column(900, row -> 6L * (row % 4));
    assertEquals(596, plainLength(unsure));
    assertEquals(483, ProjectionIndexColumnSegmentCodec.placedLength(unsure.kind(), unsure.body(), 900));
  }

  @Test
  void otherSegmentsCountWithTheirOwnLength() {
    // A boolean body whose words would read as a dictionary lane of a wide range.
    final ProjectionIndexRowGroupPage flags =
        new ProjectionIndexRowGroupPage(new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN});
    final boolean[] none = new boolean[1];
    for (int row = 0; row < 1_024; row++) {
      final boolean flag = switch (row >>> 3) {
        case 8 -> (IntegerLaneModel.DICTIONARY >>> (row & 7) & 1) != 0;
        case 9, 16 -> (row & 7) == 0;
        default -> false;
      };
      assertTrue(flags.appendRow(row + 1L, new long[1], new boolean[] {flag}, new String[1], new boolean[] {true}, none,
          none));
    }
    final byte[] body = IntegerLaneModel.bodyOf(ProjectionIndexColumnSegmentCodec.encode(flags.serialize()));
    assertEquals(IntegerLaneModel.DICTIONARY, body[IntegerLaneModel.LANE_OFFSET + 8]);
    assertEquals(body.length,
        ProjectionIndexColumnSegmentCodec.placedLength(ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN, body, 1_024));

    final Column plain = column(1_024, row -> row % 8);
    assertEquals(plain.body().length,
        ProjectionIndexColumnSegmentCodec.placedLength(plain.kind(), plain.body(), 1_024));
    final EncodedRowGroup encoded = plain.encoded();
    assertEquals(encoded.segments()[0].length,
        ProjectionIndexColumnSegmentCodec.placedLength(plain.kind(), encoded.segments()[0], 1_024));
  }

  @Test
  void aPatchedColumnKeepsItsPlace() {
    final Column before = column(1_024, row -> 100_003L * (row % 700));
    final Column after = column(1_024, row -> 86_400L * (row & 7));
    assertTrue(before.body().length > INLINE && after.body().length <= INLINE);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        new ProjectionIndexHOTStorage(wtx.getStorageEngineWriter(), 0).putRowGroupAsColumnSegmentSlots(1,
            before.encoded());
        wtx.commit();
      }
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(wtx.getStorageEngineWriter(), 0);
        final byte[] prior = storage.getVerifiedRowGroupDescriptor(1);
        final EncodedColumn[] replacements =
            {ProjectionIndexColumnSegmentCodec.encodeColumn(after.page(), 0, new EncodeWorkspace())};
        final long[] changed = new long[1];
        final byte[] patched = ProjectionIndexColumnSegmentCodec.spliceColumns(prior, replacements, 1, changed);
        assertEquals(1, storage.putColumnPatches(1, prior, patched, replacements, 1, changed).segmentsWritten());
        wtx.commit();
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        assertTrue(ownPage(rtx, 1));
      }
    }
  }
}
