/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-914 for XML: a rename moves every path at and below the renamed node, so records and fields
 * come and go by it. Mostly the path class of the node stays and only its name changes.
 */
final class XmlRenameProjectionTest {

  /**
   * Renames in {@code <r><e id="1"><s>a</s></e><e id="2"><s>b</s></e></r>}, and the rows after them.
   */
  enum Rename {
    /** The element around the records goes, and all of them with it. */
    ELEMENT_ABOVE_THE_RECORDS(List.of(), "", "v"),
    /** It comes back, and they do. */
    ELEMENT_ABOVE_THE_RECORDS_AND_BACK(List.of("a 1", "b 2"), "", "v", "", "r"),
    /** One of two records, whose class the other one keeps. */
    ONE_RECORD(List.of("b 2"), "0", "x"),
    /** Both, one after the other. */
    BOTH_RECORDS(List.of(), "0", "x", "1", "x"),
    /** Both, and one back. */
    BOTH_RECORDS_AND_ONE_BACK(List.of("b 2"), "0", "x", "1", "x", "1", "e"),
    /** A field of one record. */
    ONE_FIELD(List.of("- 1", "b 2"), "00", "x"),
    /** The field of all records. */
    FIELD_OF_ALL_RECORDS(List.of("- 1", "- 2"), "00", "x", "10", "x"),
    /** The same, and one back. */
    FIELD_OF_ALL_RECORDS_AND_ONE_BACK(List.of("- 1", "b 2"), "00", "x", "10", "x", "10", "s"),
    /** An attribute of all records. */
    ATTRIBUTE_OF_ALL_RECORDS(List.of("a -", "b -"), "0@", "k", "1@", "k"),
    /** The same, and one back. */
    ATTRIBUTE_OF_ALL_RECORDS_AND_ONE_BACK(List.of("a 1", "b -"), "0@", "k", "1@", "k", "0@", "id");

    private final List<String> rows;
    private final String[] steps;

    /** @param steps a place, as child numbers below the root element, and the new name, alternating */
    Rename(final List<String> rows, final String... steps) {
      this.rows = rows;
      this.steps = steps;
    }

    private void apply(final XmlNodeTrx writer, final boolean commits) {
      for (int step = 0; step < steps.length; step += 2) {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        for (final char place : steps[step].toCharArray()) {
          if (place == '@') {
            assertTrue(writer.moveToAttribute(0));
            continue;
          }
          assertTrue(writer.moveToFirstChild());
          for (char i = '0'; i < place; i++) {
            assertTrue(writer.moveToRightSibling());
          }
        }
        writer.setName(new QNm(steps[step + 1]));
        if (commits) {
          writer.commit();
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Rename.class)
  @DisplayName("TXN-914: after renames in one transaction the index holds the records and fields of the new paths")
  void renamesInOneTransaction(final Rename rename, @TempDir final java.nio.file.Path directory) {
    check(rename, false, directory);
  }

  @ParameterizedTest
  @EnumSource(Rename.class)
  @DisplayName("TXN-914: after renames with a commit each the index holds the records and fields of the new paths")
  void renamesWithACommitEach(final Rename rename, @TempDir final java.nio.file.Path directory) {
    check(rename, true, directory);
  }

  @Test
  @DisplayName("TXN-914: an element that became a field by its new name is followed from then on")
  void aFieldByRenameIsFollowed(@TempDir final java.nio.file.Path directory) {
    final java.nio.file.Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (XmlResourceSession session = database.beginResourceSession("r");
          XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><e id=\"1\"><q>a</q></e></r>"),
            XmlNodeTrx.Commit.No);
        index(session, writer);
        writer.commit();
        // The class of q is known as none of the index's before it gets the name of a field.
        value(writer, "b");
        name(writer, "s");
        value(writer, "c");
        // Here the rows are written, and only what comes after them may still be missed.
        name(writer, "q");
        value(writer, "d");
        name(writer, "s");
        value(writer, "e");
        writer.commit();
        try (var reader = session.beginNodeReadOnlyTrx()) {
          assertEquals(List.of("e 1"), rows(reader.getStorageEngineReader()));
        }
      }
    }
  }

  private static void toField(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    assertTrue(writer.moveToFirstChild());
    assertTrue(writer.moveToFirstChild());
  }

  private static void value(final XmlNodeTrx writer, final String value) {
    toField(writer);
    assertTrue(writer.moveToFirstChild());
    writer.setValue(value);
  }

  private static void name(final XmlNodeTrx writer, final String name) {
    toField(writer);
    writer.setName(new QNm(name));
  }

  private static void index(final XmlResourceSession session, final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(
               Set.of(IndexDefs.createProjectionIdxDef(path("/r/e"), List.of(path("/r/e/s"), path("/r/e/@id")),
                   List.of(Type.STR, Type.LON), 0, IndexDef.DbType.XML, new ProjectionSortedSpec(List.of(0)))),
               writer);
  }

  private static void check(final Rename rename, final boolean commits, final java.nio.file.Path directory) {
    final java.nio.file.Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (XmlResourceSession session = database.beginResourceSession("r")) {
        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              XmlShredder.createStringReader("<r><e id=\"1\"><s>a</s></e><e id=\"2\"><s>b</s></e></r>"),
              XmlNodeTrx.Commit.No);
          index(session, writer);
          writer.commit();
        }
        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          rename.apply(writer, commits);
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          final StorageEngineReader pages = reader.getStorageEngineReader();
          assertEquals(rename.rows, rows(pages));
          assertEquals(rename.rows.size(), SortedViewKeys.read(pages, 0).size(), "keys of the sorted view");
        }
      }
    }
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }

  /** Each row in order, a dash for a field that is not there. */
  private static List<String> rows(final StorageEngineReader reader) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, 0));
    final List<String> rows = new ArrayList<>();
    for (final int group : ProjectionIndexFences.readPhysicalOrder(reader, 0, metadata.rowGroupCount())) {
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(
          ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, 0, group));
      for (int row = 0; row < page.getRowCount(); row++) {
        rows.add((present(page, 0, row)
            ? new String(page.stringDictionary(0)[page.stringDictIdColumn(0)[row]], StandardCharsets.UTF_8)
            : "-") + ' '
            + (present(page, 1, row)
                ? String.valueOf(page.numericColumn(1)[row])
                : "-"));
      }
    }
    return rows;
  }

  private static boolean present(final ProjectionIndexRowGroupPage page, final int column, final int row) {
    return (page.presenceColumnBits(column)[row >>> 6] >>> row & 1L) != 0;
  }
}
