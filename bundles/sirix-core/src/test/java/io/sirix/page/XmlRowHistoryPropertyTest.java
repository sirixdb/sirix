/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.diff.DiffFactory;
import io.sirix.diff.DiffObserver;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.roaringbitmap.longlong.LongIterator;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Random histories of a document of XML in two stores: in one each page has the slotted form, in the other the form that {@link FragmentForms}
 * says. Every node of every revision has to be the same in both, with each way to get to it.
 */
@Verifies("FMT-260")
@Verifies("FMT-272")
final class XmlRowHistoryPropertyTest {

  private static final int SEEDS = Integer.getInteger("sirix.xmlrows.seeds", 6);
  private static final int COMMITS = 9;
  private static final int REVERT_AT = 6;
  private static final int CHANGES_OF_A_FLUSH = 5;

  /** Of the history with this seed; with hashes each ancestor of a change is another record too. */
  private static final HashType[] HASHES = {HashType.NONE, HashType.ROLLING};

  /** Whether the resource of the history with this seed has DeweyIDs. */
  private static final boolean[] LABELS = {false, true, true, false, true};

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyNodeOfEveryRevisionIsTheSame(final VersioningType versioning) {
    final FragmentForms[] forms = FragmentForms.values();
    for (int seed = 0; seed < SEEDS; seed++) {
      final FragmentForms form = forms[1 + seed % (forms.length - 1)];
      final int window = 1 + new Random(seed).nextInt(4);
      final Path slotted = directory.resolve("slotted" + seed);
      final Path rows = directory.resolve("rows" + seed);
      final long before = ForcedForms.rowPages();
      final List<String> written;
      try (ForcedForms _ = ForcedForms.slotted()) {
        written = write(slotted, versioning, window, seed);
      }
      try (ForcedForms _ = form.force()) {
        assertEquals(written, write(rows, versioning, window, seed));
      }
      assertTrue(ForcedForms.rowPages() > before, () -> "no row page, " + ForcedForms.declined());
      Databases.clearGlobalCaches();
      requireSame(slotted, rows, written, "seed " + seed + ", " + form + ", window " + window);
      Databases.clearGlobalCaches();
      requireSameOperations(slotted, rows, form, seed, "seed " + seed + ", " + form + ", window " + window);
      Databases.clearGlobalCaches();
    }
  }

  /** @return the document after each commit, as the writer reads it */
  private static List<String> write(final Path file, final VersioningType versioning, final int window, final long seed) {
    final XmlHistory history = new XmlHistory(seed, seed % 2 == 1);
    final List<String> documents = new ArrayList<>();
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .hashType(HASHES[(int) (seed / 2) % HASHES.length])
                                                   .useDeweyIDs(LABELS[(int) (seed % LABELS.length)])
                                                   .build());
      try (XmlResourceSession session = database.beginResourceSession("resource");
          XmlNodeTrx writer = seed % 3 == 2
              ? session.beginNodeTrx(CHANGES_OF_A_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
              : session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(history.document(150)));
        documents.add(text(session, 1));
        for (int commit = 0; commit < COMMITS; commit++) {
          for (int change = 0; change < 1 + commit * 2; change++) {
            history.change(writer);
          }
          if (commit == REVERT_AT) {
            writer.revertTo(2);
            history.change(writer);
          }
          writer.commit();
          documents.add(text(session, writer.getRevisionNumber() - 1));
        }
      }
    }
    return documents;
  }

  private static String text(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static void requireSame(final Path slotted, final Path rows, final List<String> written, final String history) {
    try (Database<XmlResourceSession> expectedDatabase = Databases.openXmlDatabase(slotted);
        Database<XmlResourceSession> database = Databases.openXmlDatabase(rows);
        XmlResourceSession expectedSession = expectedDatabase.beginResourceSession("resource");
        XmlResourceSession session = database.beginResourceSession("resource")) {
      for (int revision = 1; revision <= written.size(); revision++) {
        final String where = history + ", revision " + revision;
        assertEquals(written.get(revision - 1), text(session, revision), where);
        try (XmlNodeReadOnlyTrx expected = expectedSession.beginNodeReadOnlyTrx(revision);
            XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
          final long end = expected.getMaxNodeKey();
          assertEquals(end, cursor.getMaxNodeKey());
          final Random random = new Random(revision);
          for (long key = 0; key <= end; key++) {
            requireSameNode(expected, cursor, key, where);
            requireSameNode(expected, cursor, random.nextLong(end + 1), where);
          }
        }
      }
    }
  }

  private static void requireSameNode(final XmlNodeReadOnlyTrx expected, final XmlNodeReadOnlyTrx cursor, final long key,
      final String history) {
    final String where = history + ", node " + key;
    assertEquals(expected.moveTo(key), cursor.moveTo(key), where);
    if (cursor.getNodeKey() != key) {
      return;
    }
    assertEquals(describe(expected, key), describe(cursor, key), where);
    final Object node = expected.getNode();
    assertEquals(node.toString(), cursor.getNode().toString(), where);
    assertEquals(describe(expected, key), describe(cursor, key), where); // from the view this time
  }

  private static String describe(final XmlNodeReadOnlyTrx cursor, final long key) {
    final StringBuilder text = new StringBuilder(160);
    final NodeKind kind = cursor.getKind();
    text.append(kind).append(' ').append(cursor.getNodeKey()).append(" parent ").append(cursor.getParentKey());
    if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
      text.append(" left ").append(cursor.getLeftSiblingKey()).append(" right ").append(cursor.getRightSiblingKey());
      text.append(" first ").append(cursor.getFirstChildKey()).append(" last ").append(cursor.getLastChildKey());
      text.append(" children ").append(cursor.getChildCount()).append(" descendants ").append(cursor.getDescendantCount());
      text.append(" ways");
      if (cursor.moveToFirstChild()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getKind());
        cursor.moveToLastChild();
        cursor.moveTo(key);
      }
      if (cursor.moveToRightSibling()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getValue());
        cursor.moveTo(key);
      }
      if (cursor.moveToLeftSibling()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getPathNodeKey());
        cursor.moveTo(key);
      }
    }
    text.append(" hash ").append(cursor.getHash()).append(" revisions ").append(cursor.getNode().getPreviousRevisionNumber()).append(' ')
        .append(cursor.getNode().getLastModifiedRevisionNumber());
    text.append(" label ").append(cursor.getDeweyID());
    if (cursor.isNameNode()) {
      text.append(" name ").append(cursor.getName()).append(' ').append(cursor.getPrefixKey()).append(' ')
          .append(cursor.getLocalNameKey()).append(' ').append(cursor.getURIKey()).append(" path ").append(cursor.getPathNodeKey());
    }
    if (cursor.isValueNode()) {
      text.append(" value ").append(cursor.getValue());
    }
    if (kind == NodeKind.ELEMENT) {
      describeKeys(cursor, key, text);
    }
    return text.toString();
  }

  private static void describeKeys(final XmlNodeReadOnlyTrx cursor, final long key, final StringBuilder text) {
    final int attributes = cursor.getAttributeCount();
    final int namespaces = cursor.getNamespaceCount();
    text.append(" attributes ").append(cursor.getAttributeKeys()).append(" namespaces ").append(cursor.getNamespaceKeys());
    for (int i = 0; i < attributes; i++) {
      text.append(' ').append(cursor.getAttributeKey(i));
      cursor.moveToAttribute(i);
      text.append('=').append(cursor.getName()).append(cursor.getValue());
      cursor.moveTo(key);
    }
    for (int i = 0; i < namespaces; i++) {
      cursor.moveToNamespace(i);
      text.append(' ').append(cursor.getNodeKey()).append(cursor.getName()).append(cursor.getNamespaceURI());
      cursor.moveTo(key);
    }
  }

  // ----- Operations on the stored documents

  /** The history of nodes, the differences of revisions, indexes that are built from the stored pages and kept, and a truncation. */
  private static void requireSameOperations(final Path slotted, final Path rows, final FragmentForms form, final long seed,
      final String history) {
    final List<String> expected;
    try (ForcedForms _ = ForcedForms.slotted()) {
      expected = operations(slotted, seed);
    }
    try (ForcedForms _ = form.force()) {
      final List<String> found = operations(rows, seed);
      for (int i = 0; i < Math.min(expected.size(), found.size()); i++) {
        assertEquals(expected.get(i), found.get(i), history);
      }
      assertEquals(expected.size(), found.size(), history);
    }
  }

  private static List<String> operations(final Path file, final long seed) {
    final List<String> results = new ArrayList<>();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(file);
        XmlResourceSession session = database.beginResourceSession("resource")) {
      final int newest = session.getMostRecentRevisionNumber();
      for (int older = 1; older < newest; older++) {
        results.add(differences(session, older + 1, older));
      }
      results.add(differences(session, newest, 1));
      final Random random = new Random(seed);
      for (int node = 0; node < 60; node++) {
        final int revision = 1 + random.nextInt(newest);
        try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          if (reader.moveTo(random.nextLong(reader.getMaxNodeKey() + 1))) {
            results.add(history(session, reader));
          }
        }
      }
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        final Set<IndexDef> definitions = Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML),
            IndexDefs.createPathIdxDef(Set.of(), 1, IndexDef.DbType.XML),
            IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 2, IndexDef.DbType.XML));
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions, writer);
        writer.commit();
        results.add(indexes(session, writer.getRevisionNumber() - 1));
        final XmlHistory changes = new XmlHistory(seed + 1_000, false);
        for (int commit = 0; commit < 3; commit++) {
          for (int change = 0; change < 6; change++) {
            changes.change(writer);
          }
          writer.commit();
          results.add(indexes(session, writer.getRevisionNumber() - 1));
        }
      }
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(newest - 1);
      }
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        final XmlHistory changes = new XmlHistory(seed + 2_000, false);
        for (int change = 0; change < 6; change++) {
          changes.change(writer);
        }
        writer.commit();
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        results.add(text(session, revision));
      }
    }
    return results;
  }

  private static String differences(final XmlResourceSession session, final int newer, final int older) {
    final StringBuilder differences = new StringBuilder("differences of " + older + " and " + newer + ":");
    DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<>(session, newer, older, DiffOptimized.NO, Set.of(new DiffObserver() {
      @Override
      public void diffListener(final DiffType type, final long newKey, final long oldKey, final DiffDepth depth) {
        differences.append(' ').append(type).append(' ').append(newKey).append('/').append(oldKey);
      }

      @Override
      public void diffDone() {
        // The text is complete when the call returns.
      }
    })));
    return differences.toString();
  }

  /** The node in all revisions that have it. */
  private static String history(final XmlResourceSession session, final XmlNodeReadOnlyTrx node) {
    final long key = node.getNodeKey();
    final StringBuilder history = new StringBuilder("history:");
    final AllTimeAxis<XmlNodeReadOnlyTrx, XmlNodeTrx> axis = new AllTimeAxis<>(session, node);
    while (axis.hasNext()) {
      try (XmlNodeReadOnlyTrx reader = axis.next()) {
        history.append("\n  ").append(reader.getRevisionNumber()).append(": ").append(describe(reader, key));
      }
    }
    return history.toString();
  }

  private static String indexes(final XmlResourceSession session, final int revision) {
    final StringBuilder entries = new StringBuilder("indexes of " + revision);
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final var controller = session.getRtxIndexController(revision);
      final List<IndexDef> definitions = new ArrayList<>(controller.getIndexes().getIndexDefs());
      definitions.sort(Comparator.comparing(IndexDef::getID));
      for (final IndexDef definition : definitions) {
        final Iterator<NodeReferences> found = switch (definition.getType()) {
          case PATH -> controller.openPathIndex(reader.getStorageEngineReader(), definition, null);
          case NAME -> controller.openNameIndex(reader.getStorageEngineReader(), definition, new NameFilter(Set.of(), Set.of()));
          case CAS -> controller.openCASIndex(reader.getStorageEngineReader(), definition, (CASFilter) null);
          default -> throw new IllegalStateException("no such index was made: " + definition);
        };
        assertTrue(found.hasNext(), () -> "nothing in " + definition);
        entries.append("\n  ").append(definition.getType()).append(':');
        while (found.hasNext()) {
          final LongIterator nodes = found.next().nodeKeyIterator();
          while (nodes.hasNext()) {
            entries.append(' ').append(nodes.next());
          }
          entries.append(';');
        }
      }
    }
    return entries.toString();
  }
}
