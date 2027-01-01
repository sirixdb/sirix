/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import com.google.gson.JsonObject;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathException;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.PausedDerivedMaintenance;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.DerivedIndexSnapshot;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateIndexes;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.changelog.TemporalAggregateCatchUpBudget;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;

import static java.util.Objects.requireNonNull;

/**
 * What a resource of the failed-write tests holds beside its document ({@code spec: TXN-706}), with
 * the few operations the tests need: create the store, append one record, and read everything a
 * revision answers.
 */
public enum FaultedShape {
  /** A JSON document whose commits publish diff files. */
  JSON(FaultedStore.Flavor.JSON),
  /** The same with a path, a value and a name index. */
  JSON_INDEXES(FaultedStore.Flavor.JSON),
  /** The same with a projection index. */
  JSON_PROJECTION(FaultedStore.Flavor.JSON),
  /** The same with a projection and a derived temporal aggregate in its hidden sibling resource. */
  JSON_DERIVED(FaultedStore.Flavor.JSON),
  /** An XML document. */
  XML(FaultedStore.Flavor.XML),
  /** The same with a path, a value and a name index. */
  XML_INDEXES(FaultedStore.Flavor.XML);

  private static final PathParser.Type JSON_PATH = PathParser.Type.JSON;

  private final FaultedStore.Flavor flavor;

  FaultedShape(final FaultedStore.Flavor flavor) {
    this.flavor = flavor;
  }

  /**
   * The document model.
   *
   * @return the document model of the resource
   */
  public FaultedStore.Flavor flavor() {
    return flavor;
  }

  /**
   * Creates the database; revision 1 holds record 1 and the index definitions.
   *
   * @param database the database directory to create
   * @param storageType the storage backend
   */
  public void create(final java.nio.file.Path database, final StorageType storageType) {
    createDatabase(database);
    try (final Database<? extends ResourceSession<?, ?>> db = open(database)) {
      createResource(db, storageType);
    }
  }

  /**
   * Creates a database without a resource.
   *
   * @param database the database directory to create
   */
  public void createDatabase(final java.nio.file.Path database) {
    final DatabaseConfiguration configuration = new DatabaseConfiguration(database);
    if (flavor == FaultedStore.Flavor.JSON) {
      Databases.createJsonDatabase(configuration);
    } else {
      Databases.createXmlDatabase(configuration);
    }
  }

  /**
   * Creates the resource; revision 1 holds record 1 and the index definitions.
   *
   * @param db the open database
   * @param storageType the storage backend
   */
  public void createResource(final Database<? extends ResourceSession<?, ?>> db, final StorageType storageType) {
    final ResourceConfiguration.Builder resource =
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(storageType);
    if (this == JSON_DERIVED) {
      resource.validTimePaths("lo", "hi");
    }
    db.createResource(resource.build());
    fill(db);
    if (this == JSON_DERIVED) {
      maintainAll(db);
    }
  }

  /**
   * Ends with the derived resource at the last revision. A store that is closed before would have work
   * left, which the worker of each later process does before or after it is paused, as it happens.
   */
  private void maintainAll(final Database<? extends ResourceSession<?, ?>> db) {
    try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final DerivedIndexMaintainer.Resource derived = requireNonNull(pausedDerived(session));
      while (derived.maintainNextBatch()) {
        // Until nothing is left.
      }
      derived.resume();
    }
  }

  /**
   * The first commit of an empty resource: revision 1 with record 1 and the index definitions.
   *
   * @param db the open database
   */
  public void fill(final Database<? extends ResourceSession<?, ?>> db) {
    try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      if (wtx instanceof final JsonNodeTrx json) {
        json.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + jsonRecord(1) + "]"),
            JsonNodeTrx.Commit.NO);
        declare((JsonResourceSession) session, json);
      } else {
        final XmlNodeTrx xml = (XmlNodeTrx) wtx;
        xml.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root>" + xmlRecord(1) + "</root>"),
            XmlNodeTrx.Commit.No);
        if (this == XML_INDEXES) {
          ((XmlResourceSession) session).getWtxIndexController(xml.getRevisionNumber())
                                        .createIndexes(xmlIndexes(), xml);
        }
      }
      wtx.commit();
      wtx.close();
    }
  }

  /**
   * Opens the database. The maintenance of a derived resource is paused before any session wakes it,
   * so that the tests alone decide when it writes.
   *
   * @param database the database directory
   * @return a handle of the database
   */
  public Database<? extends ResourceSession<?, ?>> open(final java.nio.file.Path database) {
    final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
    if (this == JSON_DERIVED) {
      PausedDerivedMaintenance.of(db);
    }
    return db;
  }

  private static String jsonRecord(final int value) {
    return "{\"g\":1,\"n\":" + value + ",\"s\":\"v" + value
        + "\",\"lo\":\"2024-01-01T00:00:00Z\",\"hi\":\"2025-01-01T00:00:00Z\"}";
  }

  private static String xmlRecord(final int value) {
    return "<r k=\"v" + value + "\"><g>" + value + "</g></r>";
  }

  /**
   * One mutation: appends a record.
   *
   * @param wtx the write transaction
   * @param value what the record holds
   */
  public void append(final NodeTrx wtx, final int value) {
    if (wtx instanceof final JsonNodeTrx json) {
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertSubtreeAsLastChild(JsonShredder.createStringReader(jsonRecord(value)), JsonNodeTrx.Commit.NO);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) wtx;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.moveToLastChild();
      xml.insertSubtreeAsRightSibling(XmlShredder.createStringReader(xmlRecord(value)), XmlNodeTrx.Commit.No);
    }
  }

  /**
   * Defines a name index in a JSON resource, which the next commit writes into the index catalogue.
   *
   * @param session a session of the resource
   * @param wtx a write transaction of the session
   */
  public static void defineIndex(final JsonResourceSession session, final JsonNodeTrx wtx) {
    session.getWtxIndexController(wtx.getRevisionNumber())
           .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON)), wtx);
  }

  /**
   * A string that does not compress well.
   *
   * @param length the number of its characters
   * @return the string, always the same for one length
   */
  public static String incompressible(final int length) {
    return new SplittableRandom(length).ints(length, '0', 'z')
                                       .collect(StringBuilder::new, StringBuilder::appendCodePoint,
                                           StringBuilder::append)
                                       .toString();
  }

  /**
   * One mutation: appends a string.
   *
   * @param wtx a write transaction of a JSON resource
   * @param value the string
   */
  public static void appendString(final JsonNodeTrx wtx, final String value) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.insertStringValueAsLastChild(value);
  }

  private static Path<QNm> json(final String path) {
    return Path.parse(path, JSON_PATH);
  }

  private static IndexDef projection() {
    return IndexDefs.createProjectionIdxDef(json("/[]"),
        List.of(json("/[]/g"), json("/[]/n"), json("/[]/lo"), json("/[]/hi")),
        List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
  }

  private static Set<IndexDef> xmlIndexes() {
    return Set.of(IndexDefs.createPathIdxDef(Set.of(Path.parse("/root/r/g")), 0, IndexDef.DbType.XML),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(Path.parse("/root/r/@k")), 0, IndexDef.DbType.XML),
        IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML));
  }

  private void declare(final JsonResourceSession session, final JsonNodeTrx wtx) {
    final JsonIndexController controller = session.getWtxIndexController(wtx.getRevisionNumber());
    if (this == JSON_INDEXES) {
      controller.createIndexes(Set.of(IndexDefs.createPathIdxDef(Set.of(json("/[]/g")), 0, IndexDef.DbType.JSON),
          IndexDefs.createCASIdxDef(false, Type.STR, Set.of(json("/[]/s")), 0, IndexDef.DbType.JSON),
          IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON)), wtx);
    } else if (this == JSON_PROJECTION || this == JSON_DERIVED) {
      controller.createIndexes(Set.of(projection()), wtx);
      if (this == JSON_DERIVED) {
        TemporalAggregateDeclarations.declare(controller, wtx, "/[]", List.of("g"), List.of("sum(n)"));
      }
    }
  }

  /**
   * The derived resource of a session, which the tests drive by hand so that its writes have fixed
   * places among the others.
   *
   * @param session a session of the resource, of a database that {@link #open} opened
   * @return the paused maintainer, or {@code null} for a shape without derived aggregates
   */
  public DerivedIndexMaintainer.@Nullable Resource pausedDerived(final ResourceSession<?, ?> session) {
    if (this != JSON_DERIVED) {
      return null;
    }
    return requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
  }

  /**
   * Everything one revision answers: its document, and what its indexes find for the record
   * {@code value}.
   *
   * @param session a session of the resource
   * @param revision the revision to read
   * @param value a record to look up
   * @return the answers as text
   */
  public String answers(final ResourceSession<?, ?> session, final int revision, final int value) {
    final StringBuilder answers = new StringBuilder(FaultedStore.content(session, revision));
    try {
      if (session instanceof final JsonResourceSession json) {
        try (final JsonNodeReadOnlyTrx rtx = json.beginNodeReadOnlyTrx(revision)) {
          jsonAnswers(answers, json, rtx, value);
        }
      } else if (this == XML_INDEXES) {
        try (final XmlNodeReadOnlyTrx rtx = ((XmlResourceSession) session).beginNodeReadOnlyTrx(revision)) {
          final XmlIndexController controller = ((XmlResourceSession) session).getRtxIndexController(revision);
          final StorageEngineReader reader = rtx.getStorageEngineReader();
          keys(answers, " path",
              controller.openPathIndex(reader, definition(controller.getIndexes().getIndexDef(0, IndexType.PATH)),
                  controller.createPathFilter(Set.of("/root/r/g"), rtx)));
          keys(answers, " value",
              controller.openCASIndex(reader, definition(controller.getIndexes().getIndexDef(0, IndexType.CAS)),
                  controller.createCASFilter(Set.of("/root/r/@k"), new Str("v" + value), SearchMode.EQUAL,
                      new XmlPCRCollector(rtx))));
          keys(answers, " name", controller.openNameIndex(reader, name(controller.getIndexes().getIndexDefs()),
              controller.createNameFilter(Set.of("g"))));
        }
      }
    } catch (final PathException failure) {
      throw new IllegalStateException(failure);
    }
    return answers.toString();
  }

  private void jsonAnswers(final StringBuilder answers, final JsonResourceSession session,
      final JsonNodeReadOnlyTrx rtx, final int value) throws PathException {
    final int revision = rtx.getRevisionNumber();
    final JsonIndexController controller = session.getRtxIndexController(revision);
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    if (this == JSON_INDEXES) {
      keys(answers, " path",
          controller.openPathIndex(reader, definition(controller.getIndexes().getIndexDef(0, IndexType.PATH)),
              controller.createPathFilter(Set.of("/[]/g"), rtx)));
      keys(answers, " value",
          controller.openCASIndex(reader, definition(controller.getIndexes().getIndexDef(0, IndexType.CAS)),
              controller.createCASFilter(Set.of("/[]/s"), new Str("v" + value), SearchMode.EQUAL,
                  new JsonPCRCollector(rtx))));
      keys(answers, " name", controller.openNameIndex(reader, name(controller.getIndexes().getIndexDefs()),
          controller.createNameFilter(Set.of("n"))));
    } else if (this == JSON_PROJECTION || this == JSON_DERIVED) {
      final ProjectionIndexRegistry.Handle handle =
          requireNonNull(ProjectionIndexCatalog.load(session, revision, projection()), "projection");
      for (final byte[] payload : handle.rowGroupPayloads(
          ProjectionIndexCatalog.rowGroupMaterializer(session, revision, 0, handle.rowGroupCount()))) {
        final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(payload);
        answers.append(" projection").append(Arrays.toString(Arrays.copyOf(page.numericColumn(1), page.getRowCount())));
      }
    }
    if (revision > 1) {
      // Revision 1 has no diff: its predecessor is the empty bootstrap revision.
      answers.append(" diff");
      for (final JsonObject operation : rtx.getUpdateOperations()) {
        answers.append(operation);
      }
    }
  }

  /**
   * The document and the diff of one revision of a JSON resource, node by node and operation by
   * operation. That is what {@link #answers} gives for {@link #JSON}, without writing a long value
   * out as JSON text only to compare it.
   *
   * @param session a session of the resource
   * @param revision the revision to read
   * @return kind, name and value of each node in document order, then the update operations
   */
  public static List<@Nullable Object> nodesAndDiff(final JsonResourceSession session, final int revision) {
    final List<@Nullable Object> found = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      for (final var nodes = new DescendantAxis(rtx, IncludeSelf.YES); nodes.hasNext();) {
        nodes.nextLong();
        found.add(rtx.getKind());
        found.add(rtx.getName());
        found.add(rtx.getValue());
      }
      if (revision > 1) {
        found.addAll(rtx.getUpdateOperations());
      }
    }
    return found;
  }

  /**
   * The sum the derived aggregate gives for one revision.
   *
   * @param session a session of the resource
   * @param derived its derived resource, maintained up to {@code revision}
   * @param revision the revision to ask for
   * @return the sum over the revision's records
   */
  public static String derivedSum(final JsonResourceSession session, final DerivedIndexMaintainer.Resource derived,
      final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision);
        final DerivedIndexSnapshot snapshot = requireNonNull(derived.openCatchUpSnapshot(reader), "derived snapshot")) {
      final var indexes = session.getRtxIndexController(revision).getIndexes();
      final TemporalAggregateIndexes.CatchUp tail = TemporalAggregateIndexes.catchUp(reader, snapshot.sourceRevision(),
          definition(indexes.getIndexDef(0, IndexType.TEMPORAL_AGGREGATE)),
          definition(indexes.getIndexDef(0, IndexType.PROJECTION)), new TemporalAggregateCatchUpBudget.Budget());
      final StringBuilder sums = new StringBuilder();
      try (final TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(snapshot.reader(), 0)) {
        storage.groups(1, (key, head) -> {
          final AggregateSummary summary = tail.point(storage.parts(), head.parts(), key,
              new TemporalAggregateDomain().point(Instant.parse("2024-06-01T00:00:00Z")));
          sums.append(summary.sum(0)).append(';');
        });
      }
      return sums.toString();
    }
  }

  private static IndexDef definition(final @Nullable IndexDef definition) {
    return requireNonNull(definition, "the index definition is missing from the catalogue");
  }

  private static IndexDef name(final Set<IndexDef> definitions) {
    return definitions.stream().filter(IndexDef::isNameIndex).findFirst().orElseThrow();
  }

  private static void keys(final StringBuilder answers, final String label, final Iterator<NodeReferences> found) {
    answers.append(label);
    while (found.hasNext()) {
      answers.append(found.next().getNodeKeys());
    }
  }
}
