package io.sirix.durability;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.ProjectionTemporalCodec;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A value is stored exactly, or the store refuses it with an exception and keeps what it had. It
 * never stores a value that only comes near.
 */
final class ExactOrRefusedTest {

  private static final String RESOURCE = "resource";
  private static final List<Type> TEMPORAL = List.of(Type.DATI, Type.DATE);

  @TempDir
  java.nio.file.Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Text that only looks like a time or a date, beside such as is one. */
  static Stream<String> nearlyTimes() {
    return Stream.of("2024-02-29T00:00:00", "2024-02-29T00:00:00Z", "2023-02-29T00:00:00", "2024-02-30T00:00:00",
        "2024-04-31T10:00:00", "2024-13-01T00:00:00", "2024-00-10T00:00:00", "2024-01-00T00:00:00",
        "2024-01-01T24:00:00", "2024-01-01T23:60:00", "2024-01-01T23:59:60", "2024-01-01T23:59:59.5",
        "2024-01-01T23:59:59.000", "2024-01-01T23:59:59+00:00", "2024-01-01T23:59:59+01:00", "2024-01-01T23:59:59z",
        "2024-01-01t23:59:59", "2024-01-01 23:59:59", " 2024-01-01T23:59:59", "2024-01-01T23:59:59 ", "2024-1-1T1:1:1",
        "0000-01-01T00:00:00", "0001-01-01T00:00:00", "-0001-01-01T00:00:00", "9999-12-31T23:59:59",
        "+10000-01-01T00:00:00", "1900-02-29T00:00:00", "2000-02-29T00:00:00", "2024-01-01T", "2024-01-01",
        "2024-02-30", "1582-10-10", "0000-02-29", "9999-12-31", "2024-01-1", "2024-01-011", "٢٠٢٤-٠١-٠١", "2024/01/01",
        "20240101", "", "T", "null", "0", "1704067200");
  }

  @ParameterizedTest
  @MethodSource("nearlyTimes")
  @Verifies("FMT-240")
  void aTimeIsStoredExactlyOrRefused(final String text) {
    for (final Type type : TEMPORAL) {
      final java.nio.file.Path store = directory.resolve(type.getName().getLocalName());
      create(store,
          writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"at\":\"" + (type == Type.DATI
              ? "2020-01-02T03:04:05"
              : "2020-01-02") + "\"}]"), JsonNodeTrx.Commit.NO),
          type);
      final boolean stored = attempt(store, writer -> {
        writer.moveTo(3);
        writer.setStringValue(text);
      });
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(stored
            ? 2
            : 1, session.getMostRecentRevisionNumber());
        read(session, 1, type, type == Type.DATI
            ? "2020-01-02T03:04:05"
            : "2020-01-02");
        if (stored) {
          read(session, 2, type, text);
        }
      }
    }
  }

  private static void read(final JsonResourceSession session, final int revision, final Type type, final String text) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveTo(3));
      assertEquals(text, reader.getValue(), "the document");
      final var storage = reader.getStorageEngineReader();
      final ProjectionIndexMetadata metadata =
          ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(storage, 0));
      final ProjectionIndexRowGroupPage rows = ProjectionIndexRowGroupPage.deserialize(
          ProjectionIndexHOTStorage.readAllRowGroupsFromColumnSegmentSlots(storage, 0, metadata.rowGroupCount())
                                   .iterator()
                                   .next());
      if (!rows.columnUnrepresentable(0)) {
        final String kept = ProjectionTemporalCodec.formatToString(
            ProjectionTemporalCodec.displayOf(rows.columnKind(0)), rows.numericColumn(0)[0]);
        assertEquals(text, rows.columnPureUtcTimestamp(0)
            ? kept + "Z"
            : kept, "the " + type + " column does not say that it cannot hold the text");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(doubles = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0, Double.MIN_VALUE,
      Double.MAX_VALUE, 0.1})
  @Verifies("FMT-219")
  void anOddDoubleIsStoredExactlyOrRefused(final double value) {
    final java.nio.file.Path store = directory.resolve("doubles");
    create(store, writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,{\"name\":1}]"),
        JsonNodeTrx.Commit.NO), null);
    for (final Number number : List.of(value, (float) value)) {
      if (attempt(store, writer -> {
        writer.moveTo(2);
        writer.setNumberValue(number);
      })) {
        latest(store, reader -> {
          assertTrue(reader.moveTo(2));
          assertEquals(number, reader.getNumberValue());
        });
      }
      if (attempt(store, writer -> {
        writer.moveTo(3);
        writer.insertObjectRecordAsFirstChild("odd", new NumberValue(number));
      })) {
        latest(store, reader -> {
          assertTrue(reader.moveTo(3));
          assertTrue(reader.moveToFirstChild());
          assertEquals(number, reader.getNumberValue());
        });
      }
    }
  }

  private static void create(final java.nio.file.Path store, final Consumer<JsonNodeTrx> content,
      final @Nullable Type projected) {
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        content.accept(writer);
        if (projected != null) {
          session.getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
                     List.of(Path.parse("/[]/at", PathParser.Type.JSON)), List.of(projected), 0, IndexDef.DbType.JSON)),
                     writer);
        }
        writer.commit();
      }
    }
  }

  /** Whether the change is committed. A refusal leaves the newest revision and its content alone. */
  private static boolean attempt(final java.nio.file.Path store, final Consumer<JsonNodeTrx> change) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      final JsonNodeTrx writer = session.beginNodeTrx();
      try {
        change.accept(writer);
        writer.commit();
        return true;
      } catch (final RuntimeException refusal) {
        assertNotNull(refusal.getMessage(), "a refusal says why");
        writer.rollback();
        assertEquals(newest, session.getMostRecentRevisionNumber(), "a refusal commits nothing");
        return false;
      } finally {
        writer.close();
      }
    }
  }

  private static void latest(final java.nio.file.Path store, final Consumer<JsonNodeReadOnlyTrx> check) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      check.accept(reader);
    }
  }
}
