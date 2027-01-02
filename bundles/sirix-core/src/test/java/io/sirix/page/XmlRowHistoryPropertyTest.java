/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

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
                                                   .build());
      try (XmlResourceSession session = database.beginResourceSession("resource"); XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(history.document(150)));
        documents.add(text(session, 1));
        for (int commit = 0; commit < COMMITS; commit++) {
          for (int change = 0; change < 1 + commit * 2; change++) {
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
    text.append(" revisions ").append(cursor.getNode().getPreviousRevisionNumber()).append(' ')
        .append(cursor.getNode().getLastModifiedRevisionNumber());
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
}
