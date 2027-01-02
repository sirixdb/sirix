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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-914 for XML: the cell of a projected element depends on what stands directly inside it, so
 * whatever is put into the element or taken out of it changes its row. An index that was there
 * before such a change has to hold the same rows, and the same sorted view, as one that is built
 * after it.
 */
final class XmlFieldContentProjectionTest {

  /** A change inside a projected element, whose path class the index does not name. */
  enum Change {
    /** The text gets an element behind it. */
    ELEMENT_BEHIND_THE_TEXT("<s>plain</s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.insertElementAsRightSibling(new QNm("x"));
    }),
    /** The same before the text. */
    ELEMENT_BEFORE_THE_TEXT("<s>plain</s><t>7</t>", writer -> {
      to(writer, 0);
      writer.insertElementAsFirstChild(new QNm("x"));
    }),
    /** An import does not go through the calls for single nodes. */
    IMPORT_BESIDE_THE_TEXT("<s>plain</s><t>7</t>", writer -> {
      to(writer, 1);
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<z><x>8</x></z>"), XmlNodeTrx.Commit.No);
    }),
    /** An element that had none gets one that is no text. */
    ELEMENT_IN_AN_EMPTY_FIELD("<s/><t>7</t>", writer -> {
      to(writer, 0);
      writer.insertElementAsFirstChild(new QNm("x"));
    }),
    /** What stood beside the text goes, so the field has a value again. */
    ELEMENT_REMOVED_FROM_BESIDE_THE_TEXT("<s>plain<x/></s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.remove();
    }),
    /** The only content goes, so the field is empty. */
    ONLY_ELEMENT_REMOVED("<s><x/></s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.remove();
    }),
    /** A comment has no path class at all. */
    COMMENT_BEHIND_THE_TEXT("<s>plain</s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.insertCommentAsRightSibling("c");
    }),
    /** A processing instruction has a name, and so a path class like an element. */
    INSTRUCTION_BEHIND_THE_TEXT("<s>plain</s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.insertPIAsRightSibling("p", "c");
    }),
    /** An element in the document before, in a field that gets its class only now. */
    NEW_FIELD_WITH_CONTENT("<u>1</u><t>7</t>", writer -> {
      to(writer, 0);
      writer.insertElementAsLeftSibling(new QNm("s")).insertTextAsFirstChild("new");
      writer.insertElementAsRightSibling(new QNm("x"));
    }),
    /** A rename makes a field of an element that already has content. */
    RENAMED_TO_A_FIELD("<q>plain<x/></q><t>7</t>", writer -> {
      to(writer, 0);
      writer.setName(new QNm("s"));
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.remove();
    }),
    /** A change further down leaves the value as it is. */
    ELEMENT_BELOW_AN_ELEMENT("<s><x><y/></x></s><t>7</t>", writer -> {
      to(writer, 0);
      writer.moveToFirstChild();
      writer.insertElementAsFirstChild(new QNm("z"));
    });

    private final String document;
    private final Consumer<XmlNodeTrx> change;

    Change(final String record, final Consumer<XmlNodeTrx> change) {
      document = "<r><e>" + record + "</e></r>";
      this.change = change;
    }

    /** Goes to a field of the record, counted from 0. */
    private static void to(final XmlNodeTrx writer, final int field) {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      for (int i = 0; i < field; i++) {
        assertTrue(writer.moveToRightSibling());
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Change.class)
  @DisplayName("TXN-914: a change inside a projected XML element reaches its row and its place in the sorted view")
  void aChangeInsideAProjectedElementReachesItsRow(final Change change, @TempDir final java.nio.file.Path directory) {
    final java.nio.file.Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (XmlResourceSession session = database.beginResourceSession("r");
          XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(change.document), XmlNodeTrx.Commit.No);
        index(session, writer, 0);
        writer.commit();

        change.change.accept(writer);
        writer.commit();

        index(session, writer, 1);
        writer.commit();

        try (var reader = session.beginNodeReadOnlyTrx()) {
          final StorageEngineReader pages = reader.getStorageEngineReader();
          assertEquals(rows(pages, 1), rows(pages, 0), "the rows of the index that was there before the change");
          assertEquals(view(pages, 1), view(pages, 0), "its sorted view");
        }
      }
    }
  }

  private static void index(final XmlResourceSession session, final XmlNodeTrx writer, final int number) {
    writer.moveToDocumentRoot();
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(
               Set.of(IndexDefs.createProjectionIdxDef(path("/r/e"), List.of(path("/r/e/s"), path("/r/e/t")),
                   List.of(Type.STR, Type.LON), number, IndexDef.DbType.XML, new ProjectionSortedSpec(List.of(0, 1)))),
               writer);
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }

  /** Each row in order, and what a column says that it cannot hold. */
  private static List<String> rows(final StorageEngineReader reader, final int index) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, index));
    final List<String> rows = new ArrayList<>();
    for (final int group : ProjectionIndexFences.readPhysicalOrder(reader, index, metadata.rowGroupCount())) {
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(
          ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, index, group));
      for (int row = 0; row < page.getRowCount(); row++) {
        final byte[] text = page.stringDictionary(0)[page.stringDictIdColumn(0)[row]];
        rows.add(page.recordKeys()[row] + ": " + (text == null
            ? null
            : new String(text, StandardCharsets.UTF_8)) + ", " + page.numericColumn(1)[row]);
      }
      rows.add("not held: " + page.columnUnrepresentable(0) + ", " + page.columnUnrepresentable(1));
    }
    return rows;
  }

  private static List<String> view(final StorageEngineReader reader, final int index) {
    return SortedViewKeys.read(reader, index).stream().map(Arrays::toString).toList();
  }
}
