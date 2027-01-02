package io.sirix.index.projection;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * TXN-914: the second revision of a store builds a projection whose columns need side pages and edits
 * the document, so that the edit replaces pages that the append batch of the build still owns. The
 * steps after it edit the committed projection. An ordinary writer spills the batch beside the data file,
 * one that flushes in the background writes it into the data file.
 */
public final class BuildThenEditHistory implements ModelledHistory {

  /** How many different steps there are; the first one builds. */
  public static final int STEPS = 3;

  private static final String RESOURCE = "resource";

  /** A text that is longer than what a slot holds. */
  private static final int LONG = 1_500;

  /** A record of the array and its row. */
  private record Row(String text, long number) {
  }

  /** The records of a revision in document order, and whether it has the projection. */
  private record Revision(List<Row> rows, boolean projected) {
  }

  private final VersioningType versioning;
  private final AfterCommitState afterCommit;
  private final Path location;
  private final List<Revision> revisions = new ArrayList<>(List.of(new Revision(List.of(), false)));

  public BuildThenEditHistory(final VersioningType versioning, final AfterCommitState afterCommit,
      final Path location) {
    this.versioning = versioning;
    this.afterCommit = afterCommit;
    this.location = location;
  }

  @Override
  public void create() {
    final List<Row> rows = new ArrayList<>();
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 4; i++) {
      final Row row = new Row(text(LONG, i), i);
      json.append(i == 0
          ? ""
          : ",").append(json(row));
      rows.add(row);
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(location));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx(0, afterCommit)) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
    revisions.add(new Revision(rows, false));
  }

  @Override
  public String step() {
    final Revision newest = revisions.getLast();
    final int seed = 100 * revisions.size();
    final List<Row> rows = new ArrayList<>(newest.rows());
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(0, afterCommit)) {
      if (!newest.projected()) {
        final IndexDef definition = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/s", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON)),
            List.of(Type.STR, Type.LON), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition), writer);
      }

      final Row longer = new Row(text(LONG + seed, seed), rows.getFirst().number());
      moveToArray(writer);
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setStringValue(longer.text());
      rows.set(0, longer);

      final Row last = new Row(text(LONG, seed + 1), seed);
      moveToArray(writer);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(json(last)), JsonNodeTrx.Commit.NO);
      rows.add(last);

      moveToArray(writer);
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.remove();
      rows.remove(1);

      writer.commit();
    }
    revisions.add(new Revision(rows, true));
    return newest.projected()
        ? "edit"
        : "build and edit";
  }

  @Override
  public void revertedElsewhere(final int revision) {
    revisions.add(revisions.get(revision));
  }

  @Override
  public int newestRevision() {
    return revisions.size() - 1;
  }

  @Override
  public BuildThenEditHistory continuedAt(final Path copy, final int newest) {
    final BuildThenEditHistory continued = new BuildThenEditHistory(versioning, afterCommit, copy);
    continued.revisions.addAll(revisions.subList(1, newest + 1));
    return continued;
  }

  @Override
  public int recoveredRevision(final Path crashed) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(crashed);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  @Override
  public long everyRevision(final Path store, final int newest, final String what, final boolean recovered) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(newest, session.getMostRecentRevisionNumber(), what);
      for (int revision = 1; revision <= newest; revision++) {
        final Revision expected = revisions.get(revision);
        final String where = what + ", revision " + revision;
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(expected.rows(), document(reader), where);
          assertEquals(expected.projected()
              ? expected.rows()
              : null, projection(reader, where), where + ", projection");
        }
      }
    }
    return newest;
  }

  private static List<Row> document(final JsonNodeReadOnlyTrx reader) {
    final List<Row> rows = new ArrayList<>();
    moveToArray(reader);
    for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
      final long record = reader.getNodeKey();
      reader.moveToFirstChild();
      final String text = reader.getValue();
      reader.moveToRightSibling();
      rows.add(new Row(text, reader.getNumberValue().longValue()));
      reader.moveTo(record);
    }
    return rows;
  }

  private static @Nullable List<Row> projection(final JsonNodeReadOnlyTrx reader, final String where) {
    final byte[] stored = ProjectionIndexHOTStorage.readMetadataBlob(reader.getStorageEngineReader(), 0);
    if (stored == null) {
      return null;
    }
    final ProjectionIndexMetadata metadata = ProjectionIndexMetadata.parse(stored);
    assertNotNull(metadata, where);
    assertFalse(metadata.isStale(), where + ": the projection is served");
    final List<Row> rows = new ArrayList<>();
    for (int group = 1; group <= metadata.rowGroupCount(); group++) {
      final byte[] bytes =
          ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader.getStorageEngineReader(), 0, group);
      if (bytes == null) {
        continue;
      }
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(bytes);
      assertEquals(ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT, page.columnKind(0), where);
      assertFalse(page.columnUnrepresentable(0) || page.columnUnrepresentable(1), where);
      for (int row = 0; row < page.getRowCount(); row++) {
        final byte[] text = page.stringDictionary(0)[page.stringDictIdColumn(0)[row]];
        rows.add(new Row(new String(text, StandardCharsets.UTF_8), page.numericColumn(1)[row]));
      }
    }
    return rows;
  }

  private static void moveToArray(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    reader.moveToFirstChild();
  }

  private static String json(final Row row) {
    return "{\"s\":\"" + row.text() + "\",\"n\":" + row.number() + '}';
  }

  private static String text(final int length, final long seed) {
    return new Random(seed).ints(length, 'a', 'z' + 1)
                           .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                           .toString();
  }

  @Override
  public Phrases.Use valuePageUse() {
    throw new UnsupportedOperationException("This store has no value page.");
  }
}
