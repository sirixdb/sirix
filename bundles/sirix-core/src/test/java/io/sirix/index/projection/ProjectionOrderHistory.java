/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.replay.JsonIdentityDeltaReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A document whose edited siblings are records or containers of records, a projection over the
 * records, and beside it a plain list of the siblings in document order. {@link #commit} compares
 * the persisted rows with the list and checks FMT-310 on them; it reads nothing but the row groups.
 */
final class ProjectionOrderHistory implements AutoCloseable {

  private static final String RESOURCE = "resource";
  private static final int MAX_LOCAL_DIVISIONS = 8;

  /** What the edited siblings are. */
  enum Layout {
    /** Array elements that are the records. */
    RECORDS("/[]", "/[]/score", 2),
    /** Array elements that hold an array of records each. */
    CONTAINERS("/[]/lines/[]", "/[]/lines/[]/score", 2),
    /** XML elements that are the records. */
    ELEMENTS("/r/e", "/r/e/s", 2);

    private final String root;
    private final String field;
    /** Ancestors between the document root and the edited siblings, the document root included. */
    private final int depth;

    Layout(final String root, final String field, final int depth) {
      this.root = root;
      this.field = field;
      this.depth = depth;
    }
  }

  /**
   * @param siblings siblings loaded before the projection is created, at least one
   * @param epochNodes nodes after which the transaction flushes its pages, or 0 for never
   * @param projections projections over the same records
   * @param aggregates whether temporal aggregates are declared on the first projection
   */
  record Setup(Layout layout, int siblings, VersioningType versioning, int epochNodes, int projections,
      boolean aggregates) {
    static Setup of(final Layout layout, final int siblings) {
      return new Setup(layout, siblings, VersioningType.SLIDING_SNAPSHOT, 0, 1, false);
    }
  }

  /** One edited sibling and the values of the rows at or below it. */
  private record Sibling(long key, long[] scores) {
  }

  /** One persisted row. */
  private record Row(long recordKey, long score, SirixDeweyID label) {
  }

  private final Setup setup;
  private final Path path;
  private final List<IndexDef> projections;
  private final List<Sibling> siblings = new ArrayList<>();
  private final Map<Integer, long[]> scoresByRevision = new HashMap<>();
  private final Set<Long> placedScores = new HashSet<>();
  private Map<Long, SirixDeweyID> labels = new HashMap<>();
  private Database<?> database;
  private ResourceSession<?, ?> session;
  private NodeTrx writer;
  private long parentKey;
  private long nextScore;
  private long placedRows;
  private int placedSiblings;
  private long relabelledRows;
  private long relabelledLoadedRows;
  private long firstScoreAfterLoad;

  private ProjectionOrderHistory(final Setup setup, final Path path) {
    this.setup = setup;
    this.path = path;
    final PathParser.Type type = isXml()
        ? PathParser.Type.XML
        : PathParser.Type.JSON;
    final List<IndexDef> definitions = new ArrayList<>(setup.projections());
    for (int id = 0; id < setup.projections(); id++) {
      final List<io.brackit.query.util.path.Path<QNm>> fields = new ArrayList<>();
      final List<Type> types = new ArrayList<>();
      fields.add(parse(setup.layout().field, type));
      types.add(Type.LON);
      if (setup.aggregates()) {
        fields.add(parse("/[]/g", type));
        types.add(Type.LON);
        for (final String bound : List.of("lo", "hi")) {
          fields.add(parse("/[]/" + bound, type));
          types.add(Type.STR);
        }
      }
      definitions.add(IndexDefs.createProjectionIdxDef(parse(setup.layout().root, type), fields, types, id, isXml()
          ? IndexDef.DbType.XML
          : IndexDef.DbType.JSON));
    }
    this.projections = List.copyOf(definitions);
  }

  /** Create the database in {@code path}, load the siblings and create the projections. */
  static ProjectionOrderHistory create(final Path path, final Setup setup) {
    final ProjectionOrderHistory history = new ProjectionOrderHistory(setup, path);
    final DatabaseConfiguration configuration = new DatabaseConfiguration(path);
    assertTrue(history.isXml()
        ? Databases.createXmlDatabase(configuration)
        : Databases.createJsonDatabase(configuration));
    history.open(true);
    history.load();
    return history;
  }

  private boolean isXml() {
    return setup.layout() == Layout.ELEMENTS;
  }

  private void open(final boolean create) {
    if (isXml()) {
      final Database<XmlResourceSession> xml = Databases.openXmlDatabase(path);
      database = xml;
      if (create) {
        assertTrue(xml.createResource(resource()));
      }
      final XmlResourceSession opened = xml.beginResourceSession(RESOURCE);
      session = opened;
      writer = setup.epochNodes() == 0
          ? opened.beginNodeTrx()
          : opened.beginNodeTrx(setup.epochNodes(), AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    } else {
      final Database<JsonResourceSession> json = Databases.openJsonDatabase(path);
      database = json;
      if (create) {
        assertTrue(json.createResource(resource()));
      }
      final JsonResourceSession opened = json.beginResourceSession(RESOURCE);
      session = opened;
      writer = setup.epochNodes() == 0
          ? opened.beginNodeTrx()
          : opened.beginNodeTrx(setup.epochNodes(), AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    }
  }

  private ResourceConfiguration resource() {
    final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(RESOURCE);
    if (setup.aggregates()) {
      builder.validTimePaths("lo", "hi");
    }
    return builder.storageType(StorageType.FILE_CHANNEL)
                  .versioningApproach(setup.versioning())
                  .hashType(HashType.NONE)
                  .buildPathSummary(true)
                  .build();
  }

  private void load() {
    if (writer instanceof final XmlNodeTrx xml) {
      xml.insertElementAsFirstChild(new QNm("r"));
      parentKey = xml.getNodeKey();
    } else {
      ((JsonNodeTrx) writer).insertArrayAsFirstChild();
      parentKey = writer.getNodeKey();
    }
    for (int index = 0; index < setup.siblings(); index++) {
      insert(index, 1);
    }
    // XML resolves the projection's paths against a path summary that already holds them.
    if (writer instanceof final XmlNodeTrx xml) {
      final XmlIndexController controller =
          ((XmlResourceSession) session).getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(new LinkedHashSet<>(projections), xml);
    } else {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      final JsonIndexController controller =
          ((JsonResourceSession) session).getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(new LinkedHashSet<>(projections), json);
      if (setup.aggregates()) {
        TemporalAggregateDeclarations.declare(controller, json, "/[]", List.of("g"), List.of("sum(score)"));
      }
    }
    commit();
    placedRows = 0L;
    relabelledRows = 0L;
    relabelledLoadedRows = 0L;
    firstScoreAfterLoad = nextScore;
  }

  int size() {
    return siblings.size();
  }

  /** Rows of inserted or moved siblings since the load. */
  long placedRows() {
    return placedRows;
  }

  /**
   * Rows that a commit gave another label although it neither inserted nor moved them, since the
   * load.
   */
  long relabelledRows() {
    return relabelledRows;
  }

  /** Those of {@link #relabelledRows} that were loaded; an updated row does not count as loaded. */
  long relabelledLoadedRows() {
    return relabelledLoadedRows;
  }

  /** Insert one sibling with {@code rows} rows as the {@code index}-th one. */
  void insert(final int index, final int rows) {
    final long[] scores = new long[rows];
    for (int row = 0; row < rows; row++) {
      scores[row] = nextScore++;
    }
    moveToPlace(index);
    if (writer instanceof final XmlNodeTrx xml) {
      if (index == 0) {
        xml.insertElementAsFirstChild(new QNm("e"));
      } else {
        xml.insertElementAsRightSibling(new QNm("e"));
      }
      final long key = xml.getNodeKey();
      xml.insertElementAsFirstChild(new QNm("s"));
      xml.insertTextAsFirstChild(Long.toString(scores[0]));
      placed(index, new Sibling(key, scores));
      return;
    }
    final JsonNodeTrx json = (JsonNodeTrx) writer;
    if (index == 0) {
      json.insertObjectAsFirstChild();
    } else {
      json.insertObjectAsRightSibling();
    }
    final long key = json.getNodeKey();
    if (setup.layout() == Layout.RECORDS) {
      json.insertObjectRecordAsFirstChild("score", new NumberValue(scores[0]));
      if (setup.aggregates()) {
        assertTrue(json.moveTo(key));
        json.insertObjectRecordAsFirstChild("g", new NumberValue(scores[0] % 3));
      }
    } else {
      final StringBuilder lines = new StringBuilder("{\"lines\":[");
      for (int row = 0; row < rows; row++) {
        lines.append(row == 0
            ? "{\"score\":"
            : ",{\"score\":").append(scores[row]).append('}');
      }
      json.insertSubtreeAsFirstChild(JsonShredder.createStringReader(lines.append("]}").toString()),
          JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
    }
    placed(index, new Sibling(key, scores));
  }

  void insertViaUnindexedContainerMove(final int index, final int rows) {
    final JsonNodeTrx json = (JsonNodeTrx) writer;
    final long[] scores = new long[rows];
    final StringBuilder content = new StringBuilder("{\"stash\":[{\"lines\":[");
    for (int row = 0; row < rows; row++) {
      scores[row] = nextScore++;
      if (row > 0) {
        content.append(',');
      }
      content.append("{\"score\":").append(scores[row]).append('}');
    }
    content.append("]}]}");
    assertTrue(json.moveTo(siblings.getFirst().key()));
    json.insertSubtreeAsFirstChild(JsonShredder.createStringReader(content.toString()), JsonNodeTrx.Commit.NO,
        JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
    assertTrue(json.moveTo(siblings.getFirst().key()));
    assertTrue(json.moveToFirstChild());
    final long stash = json.getNodeKey();
    assertTrue(json.moveToFirstChild());
    final long key = json.getNodeKey();
    moveToPlace(index);
    if (index == 0) {
      json.moveSubtreeToFirstChild(key);
    } else {
      json.moveSubtreeToRightSibling(key);
    }
    placed(index, new Sibling(key, scores));
    assertTrue(json.moveTo(stash));
    json.remove();
  }

  /** Take the sibling at {@code from} out and put it back as the {@code to}-th one. */
  void move(final int from, final int to) {
    if (from == to) {
      return;
    }
    final Sibling moved = siblings.remove(from);
    moveToPlace(to);
    if (writer instanceof final XmlNodeTrx xml) {
      if (to == 0) {
        xml.moveSubtreeToFirstChild(moved.key());
      } else {
        xml.moveSubtreeToRightSibling(moved.key());
      }
    } else if (to == 0) {
      ((JsonNodeTrx) writer).moveSubtreeToFirstChild(moved.key());
    } else {
      ((JsonNodeTrx) writer).moveSubtreeToRightSibling(moved.key());
    }
    placed(to, moved);
  }

  void remove(final int index) {
    assertTrue(writer.moveTo(siblings.remove(index).key()));
    writer.remove();
  }

  /**
   * Change the value of a record in place. Only {@link Layout#RECORDS} and {@link Layout#ELEMENTS}.
   */
  void update(final int index) {
    final Sibling sibling = siblings.get(index);
    final long score = nextScore++;
    assertTrue(writer.moveTo(sibling.key()));
    if (writer instanceof final XmlNodeTrx xml) {
      assertTrue(xml.moveToFirstChild());
      assertTrue(xml.moveToFirstChild());
      xml.setValue(Long.toString(score));
    } else {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      assertTrue(json.moveToLastChild());
      json.setNumberValue(score);
    }
    if (placedScores.remove(sibling.scores()[0])) {
      placedScores.add(score);
    } else {
      labels.put(score, labels.get(sibling.scores()[0]));
    }
    siblings.set(index, new Sibling(sibling.key(), new long[] {score}));
  }

  private void moveToPlace(final int index) {
    assertTrue(writer.moveTo(index == 0
        ? parentKey
        : siblings.get(index - 1).key()));
  }

  private void placed(final int index, final Sibling sibling) {
    siblings.add(index, sibling);
    placedSiblings++;
    placedRows += sibling.scores().length;
    for (final long score : sibling.scores()) {
      placedScores.add(score);
    }
  }

  NodeTrx writer() {
    return writer;
  }

  ProjectionIndexChangeListener firstProjectionListener() {
    return new ProjectionIndexChangeListener(writer.getStorageEngineWriter(), writer.getPathSummary(),
        projections.getFirst(), writer);
  }

  ProjectionIndexHOTStorage firstProjectionStorage() {
    return new ProjectionIndexHOTStorage(writer.getStorageEngineWriter(), projections.getFirst().getID());
  }

  /** Commit, then compare the new revision's rows with the list and check their labels. */
  void commit() {
    writer.commit();
    final int revision = session.getMostRecentRevisionNumber();
    scoresByRevision.put(revision, scores());
    final Map<Long, SirixDeweyID> current = new HashMap<>();
    SirixDeweyID relabelled = null;
    for (final Row row : assertRevision(revision)) {
      current.put(row.score(), row.label());
      if (!placedScores.contains(row.score()) && !row.label().equals(labels.get(row.score()))) {
        relabelledRows++;
        relabelled = row.label();
        if (row.score() < firstScoreAfterLoad) {
          relabelledLoadedRows++;
        }
      }
    }
    labels = current;
    placedScores.clear();
    if (relabelled != null && placedSiblings == 1) {
      assertOneCluster(revision, relabelled);
    }
    placedSiblings = 0;
  }

  /**
   * FMT-310 clause 4 after one sibling was placed: the rows below the prefix that the relabelled
   * siblings share are no more than its bound, and more than the bound of the next longer prefix.
   */
  private void assertOneCluster(final int revision, final SirixDeweyID relabelled) {
    final int[] divisions = relabelled.getDivisionValues();
    int first = 1;
    for (int node = 0; node < setup.layout().depth; first++) {
      if ((divisions[first] & 1) != 0) {
        node++;
      }
    }
    int last = first;
    while ((divisions[last] & 1) == 0) {
      last++;
    }
    final int end = last;
    final int shared = 1 + last - first;
    final long rows = labels.values()
                            .stream()
                            .map(SirixDeweyID::getDivisionValues)
                            .filter(label -> label.length > end && Arrays.equals(label, 0, end, divisions, 0, end))
                            .count();
    final String cluster = "revision " + revision + " relabelled " + rows + " rows below " + shared + " divisions";
    assertTrue(shared >= 2 && shared < MAX_LOCAL_DIVISIONS, cluster);
    assertTrue(shared == 2 || rows <= clusterBound(shared), cluster);
    assertTrue(shared == MAX_LOCAL_DIVISIONS - 1 || rows > clusterBound(shared + 1), cluster);
  }

  /** Rows a cluster of siblings that share so many divisions may hold (FMT-310 clause 4). */
  static long clusterBound(final int shared) {
    return shared == 2
        ? Long.MAX_VALUE
        : 32L << 3 * (7 - shared);
  }

  private long[] scores() {
    return siblings.stream().flatMapToLong(sibling -> Arrays.stream(sibling.scores())).toArray();
  }

  /** Close everything, drop every cache, and compare each committed revision with what it was. */
  void assertEveryRevisionAfterReopening() {
    close();
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
    open(false);
    for (final int revision : scoresByRevision.keySet()) {
      assertRevision(revision);
    }
  }

  private List<Row> assertRevision(final int revision) {
    final long[] expected = scoresByRevision.get(revision);
    List<Row> first = null;
    for (final IndexDef projection : projections) {
      final List<Row> rows = rows(session, revision, projection);
      assertEquals(boxed(expected), rows.stream().map(Row::score).toList(),
          "revision " + revision + " of projection " + projection.getID() + " is not in document order");
      Row previous = null;
      for (final Row row : rows) {
        assertTrue(previous == null || previous.label().compareTo(row.label()) < 0,
            "revision " + revision + " does not order record " + row.recordKey() + " after its predecessor");
        assertLocalLabels(revision, row);
        previous = row;
      }
      if (first == null) {
        first = rows;
      }
    }
    return first;
  }

  /**
   * The label is the local labels of the ancestors and the record; each ends with its only odd
   * division.
   */
  private void assertLocalLabels(final int revision, final Row row) {
    final int[] divisions = row.label().getDivisionValues();
    int local = 1;
    int nodes = 0;
    for (int index = 1; index < divisions.length; index++) {
      local++;
      if ((divisions[index] & 1) != 0) {
        assertTrue(local <= MAX_LOCAL_DIVISIONS,
            "revision " + revision + " gives record " + row.recordKey() + " a local label of " + local + " divisions");
        local = 1;
        nodes++;
      }
    }
    assertEquals(1, local, "a label ends with an odd division");
    assertTrue(nodes > setup.layout().depth, "a label covers the record and its ancestors");
  }

  private static List<Long> boxed(final long[] values) {
    final List<Long> list = new ArrayList<>(values.length);
    for (final long value : values) {
      list.add(value);
    }
    return list;
  }

  private static List<Row> rows(final ResourceSession<?, ?> session, final int revision, final IndexDef projection) {
    final ProjectionIndexRegistry.@Nullable Handle handle = ProjectionIndexCatalog.load(session, revision, projection);
    assertNotNull(handle, "revision " + revision + " has no projection");
    final List<Row> rows = new ArrayList<>();
    for (final byte[] payload : handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, revision, projection.getID(), handle.rowGroupCount()))) {
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < page.getRowCount(); row++) {
        rows.add(
            new Row(page.recordKeys()[row], page.numericColumn(0)[row], new SirixDeweyID(page.copyOrderLabelAt(row))));
      }
    }
    return rows;
  }

  /**
   * Replay every revision into a new resource as target-state imports and compare the projections.
   */
  void assertImportHasTheSameRows(final Path targetPath) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(targetPath)));
    final JsonResourceSession source = (JsonResourceSession) session;
    try (Database<JsonResourceSession> target = Databases.openJsonDatabase(targetPath)) {
      assertTrue(target.createResource(resource()));
      try (JsonResourceSession imported = target.beginResourceSession(RESOURCE);
          JsonNodeTrx importWriter = imported.beginNodeTrx()) {
        ((JsonIndexController) imported.getWtxIndexController(1)).createProjectionIndexesAtLoadStart(
            Set.copyOf(projections), importWriter);
        final InternalJsonNodeTrx importer = (InternalJsonNodeTrx) importWriter;
        try (JsonNodeReadOnlyTrx loaded = source.beginNodeReadOnlyTrx(1)) {
          importer.importRevision(JsonIdentityDeltaReader.snapshot(loaded, 1), loaded);
        }
        for (int revision = 2; revision <= source.getMostRecentRevisionNumber(); revision++) {
          try (JsonNodeReadOnlyTrx before = source.beginNodeReadOnlyTrx(revision - 1);
              JsonNodeReadOnlyTrx after = source.beginNodeReadOnlyTrx(revision)) {
            importer.importRevision(JsonIdentityDeltaReader.between(before, after, revision), after);
          }
        }
      }
      try (JsonResourceSession imported = target.beginResourceSession(RESOURCE)) {
        for (final int revision : scoresByRevision.keySet()) {
          final List<Row> rows = rows(imported, revision, projections.getFirst());
          assertEquals(boxed(scoresByRevision.get(revision)), rows.stream().map(Row::score).toList(),
              "imported revision " + revision + " is not in document order");
          for (final Row row : rows) {
            assertLocalLabels(revision, row);
          }
        }
      }
    }
  }

  @Override
  public void close() {
    if (writer != null && !writer.isClosed()) {
      writer.close();
    }
    session.close();
    database.close();
  }
}
