/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.settings.VersioningType;
import org.roaringbitmap.longlong.LongIterator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Asks a small resource everything that this process may answer out of its memory, one list of
 * answers for each revision ({@code spec: TXN-404}): the content, the names, node keys and hashes,
 * the commit's author, message and timestamp, the revision at that time, the paths, the path
 * classes, the index definitions, every index and projection, the history of the records, and the
 * read-only transaction that queries share. Every commit writes another name and another value, so
 * that the answers of a removed revision differ from those of the commit that takes its number.
 */
final class RevisionAnswers {

  private static final IndexDef PROJECTION =
      IndexDefs.createProjectionIdxDef(path("/[]"), List.of(path("/[]/v")), List.of(Type.LON), 0, IndexDef.DbType.JSON);

  private RevisionAnswers() {
    throw new AssertionError("static utility");
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.JSON);
  }

  /** Creates a store whose revision 1 holds an empty container. */
  static void create(final java.nio.file.Path store, final Flavor flavor, final StorageType storage,
      final VersioningType versioning) {
    FaultedStore.create(store, flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                             .storageType(storage)
                             .versioningApproach(versioning)
                             .storeNodeHistory(true));
  }

  /**
   * Commits one more record that no other commit writes. The commit of value 2 also defines the
   * indexes, and the commit of value 3 one more, which a truncation to revision 2 removes.
   */
  static void commit(final ResourceSession<?, ?> session, final NodeTrx wtx, final int value) {
    if (wtx instanceof final JsonNodeTrx json) {
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertObjectAsFirstChild();
      json.insertObjectRecordAsFirstChild("v", new NumberValue(value));
      json.moveToParent();
      json.insertObjectRecordAsFirstChild("name" + value, new StringValue("text" + value));
      final JsonIndexController controller =
          ((JsonResourceSession) session).getWtxIndexController(json.getRevisionNumber());
      if (value == 2) {
        controller.createIndexes(Set.of(PROJECTION, IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
            IndexDefs.createPathIdxDef(Set.of(path("/[]/v")), 0, IndexDef.DbType.JSON),
            IndexDefs.createCASIdxDef(false, Type.LON, Set.of(path("/[]/v")), 0, IndexDef.DbType.JSON)), json);
      } else if (value == 3) {
        controller.createIndexes(Set.of(IndexDefs.createPathIdxDef(Set.of(path("/[]/name3")), 1, IndexDef.DbType.JSON)),
            json);
      }
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) wtx;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("name" + value));
      xml.insertTextAsFirstChild("text" + value);
      final XmlIndexController controller =
          ((XmlResourceSession) session).getWtxIndexController(xml.getRevisionNumber());
      if (value == 2) {
        controller.createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML),
            IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML)), xml);
      } else if (value == 3) {
        controller.createIndexes(Set.of(
            IndexDefs.createPathIdxDef(Set.of(Path.parse("/root/name3", PathParser.Type.XML)), 1, IndexDef.DbType.XML)),
            xml);
      }
    }
    wtx.commit("commit of " + value);
  }

  /**
   * What the resource answers for each of its revisions, the first one first. It asks for the newest
   * revision first, which leaves the readers of that revision where the session keeps them for the
   * next caller.
   */
  static List<List<String>> of(final ResourceSession<?, ?> session) {
    final List<List<String>> answers = new ArrayList<>();
    for (int revision = session.getMostRecentRevisionNumber(); revision >= 1; revision--) {
      answers.addFirst(session instanceof final JsonResourceSession json
          ? ofJson(json, revision)
          : ofRevision((XmlResourceSession) session, revision));
    }
    return answers;
  }

  private static List<String> ofJson(final JsonResourceSession session, final int revision) {
    final List<String> answers = ofRevision(session, revision);
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      final JsonPCRCollector classes = new JsonPCRCollector(rtx);
      for (final String name : List.of("v", "name2", "name3", "name4", "name100", "name200")) {
        answers.add(
            "path class " + name + " " + new TreeSet<>(classes.getPCRsForPaths(Set.of(path("/[]/" + name))).getPCRs()));
      }
    }
    if (revision > 1) {
      answers.add("projection " + projection(session, revision));
    }
    return answers;
  }

  private static List<Long> projection(final JsonResourceSession session, final int revision) {
    final ProjectionIndexRegistry.Handle handle = ProjectionIndexCatalog.load(session, revision, PROJECTION);
    assertNotNull(handle, "revision " + revision);
    final List<Long> values = new ArrayList<>();
    for (final byte[] payload : handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, revision, PROJECTION.getID(), handle.rowGroupCount()))) {
      final ProjectionIndexRowGroupPage rows = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < rows.getRowCount(); row++) {
        values.add(rows.numericColumn(0)[row]);
      }
    }
    return values;
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> List<String> ofRevision(
      final ResourceSession<R, W> session, final int revision) {
    final List<String> answers = new ArrayList<>();
    answers.add("content " + FaultedStore.content(session, revision));
    final RevisionInfo info = session.getHistory(revision, revision).getFirst();
    assertEquals(revision, info.getRevision());
    answers.add("commit by " + info.getUser().getName() + " at " + info.getRevisionTimestamp() + ": "
        + info.getCommitMessage().orElse("none"));
    answers.add("revision at that time " + session.getRevisionNumber(info.getRevisionTimestamp()));
    try (R rtx = session.beginNodeReadOnlyTrx(revision)) {
      answers.addAll(nodes("node", rtx));
      answers.addAll(indexes(session, rtx));
    }
    answers.addAll(nodes("shared node", session.getOrCreateSharedReadOnlyTrx(revision)));
    // A shared transaction holds its revision, and a truncation is refused while one is open.
    session.closeSharedReadOnlyTrxs(revision);
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      final DescendantAxis axis = new DescendantAxis(summary);
      while (axis.hasNext()) {
        final long key = axis.nextLong();
        answers.add("path " + key + " " + summary.getPath() + " " + summary.getReferences());
      }
    }
    return answers;
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor> List<String> nodes(final String what, final R rtx) {
    final List<String> answers = new ArrayList<>();
    rtx.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(rtx);
    while (axis.hasNext()) {
      axis.nextLong();
      final String name = rtx instanceof final JsonNodeReadOnlyTrx json
          ? String.valueOf(json.getName())
          : String.valueOf(((XmlNodeReadOnlyTrx) rtx).getName());
      answers.add(what + " " + rtx.getNodeKey() + " " + rtx.getKind() + " " + name + " " + rtx.getPathNodeKey() + " "
          + rtx.getHash());
    }
    return answers;
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> List<String> indexes(
      final ResourceSession<R, W> session, final R rtx) {
    final IndexController<R, W> controller = session.getRtxIndexController(rtx.getRevisionNumber());
    final List<IndexDef> definitions = new ArrayList<>(controller.getIndexes().getIndexDefs());
    definitions.sort(Comparator.comparing(IndexDef::getType).thenComparingInt(IndexDef::getID));
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    final List<String> answers = new ArrayList<>();
    for (final IndexDef definition : definitions) {
      final Iterator<NodeReferences> postings = switch (definition.getType()) {
        case PATH -> controller.openPathIndex(reader, definition, null);
        case NAME -> controller.openNameIndex(reader, definition, new NameFilter(Set.of(), Set.of()));
        case CAS -> controller.openCASIndex(reader, definition, (CASFilter) null);
        default -> Collections.emptyIterator();
      };
      final StringBuilder entries = new StringBuilder();
      while (postings.hasNext()) {
        final LongIterator nodes = postings.next().nodeKeyIterator();
        while (nodes.hasNext()) {
          entries.append(' ').append(nodes.next());
        }
        entries.append(';');
      }
      answers.add("index " + definition.getType() + " " + definition.getID() + entries);
    }
    return answers;
  }
}
