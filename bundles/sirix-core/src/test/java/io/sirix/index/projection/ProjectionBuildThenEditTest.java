package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * TXN-914: one transaction builds a projection, edits the document and commits. The expected
 * projection is that of a second resource with the same steps and a commit between the build and the
 * edits; both are read after the database was closed.
 */
@Verifies("TXN-914")
final class ProjectionBuildThenEditTest {

  /** Rows of one row group. */
  private static final int GROUP = ProjectionIndexRowGroupPage.MAX_ROWS;

  @TempDir
  Path directory;

  /** What a transaction does with the array of records between the build and the commit. */
  private enum Edit {
    INSERT_FIRST {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"s\":\"y\",\"n\":-1}"), JsonNodeTrx.Commit.NO);
      }
    },
    INSERT_LAST {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        trx.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"s\":\"" + text(700, 9) + "\",\"n\":12}"),
            JsonNodeTrx.Commit.NO);
      }
    },
    SHORTEN {
      @Override
      void apply(final JsonNodeTrx trx) {
        value(trx, 0);
        trx.setStringValue("z");
      }
    },
    LENGTHEN {
      @Override
      void apply(final JsonNodeTrx trx) {
        value(trx, 0);
        trx.setStringValue(text(3_000, 5));
      }
    },
    SET_NUMBER_OF_THE_LAST {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        trx.moveToLastChild();
        trx.moveToFirstChild();
        trx.moveToRightSibling();
        trx.setNumberValue(77);
      }
    },
    REMOVE_THE_FIRST {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        trx.moveToFirstChild();
        trx.remove();
      }
    },
    REMOVE_ALL {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        while (trx.moveToFirstChild()) {
          trx.remove();
          array(trx);
        }
      }
    },
    REMOVE_THE_ARRAY {
      @Override
      void apply(final JsonNodeTrx trx) {
        array(trx);
        trx.remove();
      }
    },
    REPLACE_A_FIELD {
      @Override
      void apply(final JsonNodeTrx trx) {
        value(trx, 0);
        trx.remove();
        array(trx);
        trx.moveToFirstChild();
        trx.insertObjectRecordAsFirstChild("s", new StringValue(text(800, 6)));
        trx.moveToParent();
        trx.insertObjectRecordAsLastChild("other", new NumberValue(3));
      }
    };

    abstract void apply(JsonNodeTrx trx);
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditAfterTheBuildIsCommitted(final Edit edit) {
    for (final int records : new int[] {1, 2, 40}) {
      for (final int length : new int[] {0, 300, 600, 20_000}) {
        compare(records + "x" + length + edit, settings(), records, length, 1, edit);
      }
    }
  }

  /** A payload of up to 512 bytes is stored in its slot, a longer one in a side page. */
  @Test
  void everyLengthAroundTheLimitOfTheSlotIsCommitted() {
    for (int length = 440; length <= 520; length++) {
      compare("length" + length, settings(), 1, length, 1, Edit.INSERT_FIRST);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {GROUP - 1, GROUP, GROUP + 1, 3 * GROUP})
  void rowGroupsAroundTheirSizeAreCommitted(final int records) {
    compare("first" + records, settings(), records, 20, 1, Edit.INSERT_FIRST);
    compare("last" + records, settings(), records, 20, 1, Edit.INSERT_LAST);
    compare("both" + records, settings(), records, 20, 1, Edit.REMOVE_THE_FIRST, Edit.SET_NUMBER_OF_THE_LAST,
        Edit.INSERT_LAST);
  }

  /** The build fills the append batch several times, so that pages are settled, in flight and waiting. */
  @Test
  void aBuildOfManyRowGroupsIsCommitted() {
    compare("many", settings(), 40 * GROUP, 12, 2, Edit.INSERT_FIRST, Edit.INSERT_LAST, Edit.LENGTHEN);
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyVersioningTypeIsCommitted(final VersioningType versioning) {
    compare(versioning.name(), settings().versioningApproach(versioning).maxNumberOfRevisionsToRestore(3), 3, 900, 2,
        Edit.values());
  }

  /** A transaction that is rolled back leaves no projection, and the next one builds it. */
  @Test
  void aRollbackAfterTheEditLeavesTheResourceUsable() {
    final Path store = directory.resolve("rollback");
    create(store, settings());
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
         JsonResourceSession session = database.beginResourceSession("resource");
         JsonNodeTrx trx = session.beginNodeTrx()) {
      load(trx, 2, 600);
      trx.commit();
      build(session, trx, 1);
      Edit.INSERT_FIRST.apply(trx);
      trx.rollback();
      build(session, trx, 1);
      Edit.INSERT_FIRST.apply(trx);
      trx.commit();
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
    assertEquals(3, rows(store, 2, 0).size());
  }

  private void compare(final String name, final ResourceConfiguration.Builder settings, final int records,
      final int length, final int projections, final Edit... edits) {
    final Path together = directory.resolve(name);
    final Path apart = directory.resolve(name + "-apart");
    final int revision = history(together, settings, records, length, projections, false, edits);
    final int expected = history(apart, settings, records, length, projections, true, edits);
    assertEquals(1, revision);
    assertEquals(2, expected);
    for (int projection = 0; projection < projections; projection++) {
      final List<byte[]> found = rowGroups(together, 1, projection);
      final List<byte[]> wanted = rowGroups(apart, 2, projection);
      assertEquals(wanted.size(), found.size(), name + ": row groups");
      for (int group = 0; group < wanted.size(); group++) {
        assertArrayEquals(wanted.get(group), found.get(group), name + ": row group " + (group + 1));
      }
      assertEquals(records(together, 1), rows(together, 1, projection), name + ": one row for each record");
    }
  }

  private static int history(final Path store, final ResourceConfiguration.Builder settings, final int records,
      final int length, final int projections, final boolean commitBetween, final Edit... edits) {
    create(store, settings);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
         JsonResourceSession session = database.beginResourceSession("resource");
         JsonNodeTrx trx = session.beginNodeTrx()) {
      load(trx, records, length);
      build(session, trx, projections);
      if (commitBetween) {
        trx.commit();
      }
      for (final Edit edit : edits) {
        if (trx.moveToDocumentRoot() && trx.moveToFirstChild() && (trx.hasFirstChild()
            || edit.name().startsWith("INSERT"))) {
          edit.apply(trx);
        }
      }
      trx.commit();
      return session.getMostRecentRevisionNumber();
    }
  }

  private static ResourceConfiguration.Builder settings() {
    return ResourceConfiguration.newBuilder("resource").buildPathSummary(true);
  }

  private static void create(final Path store, final ResourceConfiguration.Builder settings) {
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(settings.build());
    }
  }

  private static void load(final JsonNodeTrx trx, final int records, final int length) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"s\":\"").append(text(length, i)).append("\",\"n\":").append(i * 7_919L % 104_729).append('}');
    }
    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()), JsonNodeTrx.Commit.NO);
  }

  private static void build(final JsonResourceSession session, final JsonNodeTrx trx, final int projections) {
    final Set<IndexDef> definitions = new TreeSet<>((a, b) -> Integer.compare(a.getID(), b.getID()));
    for (int id = 0; id < projections; id++) {
      definitions.add(IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
          List.of(parse("/[]/s", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON)),
          List.of(Type.STR, Type.LON), id, IndexDef.DbType.JSON));
    }
    trx.moveToDocumentRoot();
    session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(definitions, trx);
  }

  private static void array(final JsonNodeTrx trx) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
  }

  private static void value(final JsonNodeTrx trx, final int record) {
    array(trx);
    trx.moveToFirstChild();
    for (int i = 0; i < record; i++) {
      trx.moveToRightSibling();
    }
    trx.moveToFirstChild();
  }

  private static String text(final int length, final long seed) {
    final Random random = new Random(seed);
    final StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    return text.toString();
  }

  private static List<byte[]> rowGroups(final Path store, final int revision, final int projection) {
    final List<byte[]> groups = new ArrayList<>();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
         JsonResourceSession session = database.beginResourceSession("resource");
         JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final ProjectionIndexMetadata metadata = ProjectionIndexMetadata.parse(
          ProjectionIndexHOTStorage.readMetadataBlob(reader.getStorageEngineReader(), projection));
      assertNotNull(metadata);
      assertFalse(metadata.isStale(), "the projection is served");
      for (int group = 1; group <= metadata.rowGroupCount(); group++) {
        groups.add(ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader.getStorageEngineReader(),
            projection, group));
      }
    }
    return groups;
  }

  /** The record keys of the rows. */
  private static Set<Long> rows(final Path store, final int revision, final int projection) {
    final Set<Long> keys = new TreeSet<>();
    for (final byte[] group : rowGroups(store, revision, projection)) {
      if (group != null) {
        final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(group);
        Arrays.stream(page.recordKeys(), 0, page.getRowCount()).forEach(keys::add);
      }
    }
    return keys;
  }

  private static Set<Long> records(final Path store, final int revision) {
    final Set<Long> keys = new TreeSet<>();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
         JsonResourceSession session = database.beginResourceSession("resource");
         JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      if (reader.moveToFirstChild() && reader.moveToFirstChild()) {
        do {
          keys.add(reader.getNodeKey());
        } while (reader.moveToRightSibling());
      }
    }
    return keys;
  }
}
