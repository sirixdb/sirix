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
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One small document and edit per statement of {@code docs/PROJECTION_INDEX_XML.md}. Every case is
 * run with the index created after the load and with the index armed before it, and each revision
 * is compared with {@link XmlProjectionOracle}.
 */
@Verifies("TXN-916")
final class ProjectionIndexXmlRowsTest {

  private static final String RECORDS = "<rs><r id='1'><n>a</n><s>7</s></r><r id='2'><n>b</n><s>11</s></r></rs>";

  @TempDir
  private File directory;

  enum Case {
    SET_TEXT(RECORDS, "/rs/r", trx -> text(trx, "7").setValue("8")), SET_ATTRIBUTE(RECORDS, "/rs/r",
        trx -> attribute(trx, "1").setValue("5")), INSERT_ATTRIBUTE("<rs><r/></rs>", "/rs/r",
            trx -> element(trx, "r", 0).insertAttribute(new QNm("id"), "4")), REMOVE_ATTRIBUTE(RECORDS, "/rs/r",
                trx -> attribute(trx, "1").remove()), INSERT_RECORD(RECORDS, "/rs/r",
                    trx -> element(trx, "r", 0).insertElementAsLeftSibling(new QNm("r"))), INSERT_FIELD("<rs><r/></rs>",
                        "/rs/r",
                        trx -> element(trx, "r", 0).insertElementAsFirstChild(new QNm("s"))
                                                   .insertTextAsFirstChild("3")), REMOVE_RECORD(RECORDS, "/rs/r",
                                                       trx -> element(trx, "r", 0).remove()), REMOVE_FIELD(RECORDS,
                                                           "/rs/r",
                                                           trx -> element(trx, "s", 0).remove()), REMOVE_LAST_RECORD(
                                                               "<rs><r id='1'/></rs>", "/rs/r",
                                                               trx -> element(trx, "r", 0).remove()), MOVE_RECORD(
                                                                   RECORDS, "/rs/r", trx -> {
                                                                     final long first =
                                                                         element(trx, "r", 0).getNodeKey();
                                                                     element(trx, "r", 1).moveSubtreeToRightSibling(
                                                                         first);
                                                                   }), MOVE_FIELD_TO_OTHER_RECORD(RECORDS, "/rs/r",
                                                                       trx -> {
                                                                         final long field =
                                                                             element(trx, "s", 0).getNodeKey();
                                                                         element(trx, "r", 1).moveSubtreeToFirstChild(
                                                                             field);
                                                                       }), MOVE_RECORD_OUT("<rs><r id='1'/><x/></rs>",
                                                                           "/rs/r", trx -> {
                                                                             final long record =
                                                                                 element(trx, "r", 0).getNodeKey();
                                                                             element(trx, "x",
                                                                                 0).moveSubtreeToFirstChild(record);
                                                                           }), MOVE_RECORD_IN(
                                                                               "<rs><r id='1'/><x><r id='2'/></x></rs>",
                                                                               "/rs/r", trx -> {
                                                                                 final long record =
                                                                                     element(trx, "r", 1).getNodeKey();
                                                                                 element(trx, "r",
                                                                                     0).moveSubtreeToRightSibling(
                                                                                         record);
                                                                               }), RENAME_FIELD(
                                                                                   "<rs><r><x>4</x></r></rs>", "/rs/r",
                                                                                   trx -> element(trx, "x", 0).setName(
                                                                                       new QNm("s"))), RENAME_ATTRIBUTE(
                                                                                           "<rs><r x='4'/></rs>",
                                                                                           "/rs/r",
                                                                                           trx -> attribute(trx,
                                                                                               "4").setName(
                                                                                                   new QNm(
                                                                                                       "id"))), RENAME_TO_RECORD(
                                                                                                           "<rs><r id='1'/><x id='2'/></rs>",
                                                                                                           "/rs/r",
                                                                                                           trx -> element(
                                                                                                               trx, "x",
                                                                                                               0).setName(
                                                                                                                   new QNm(
                                                                                                                       "r"))), RENAME_FROM_RECORD(
                                                                                                                           RECORDS,
                                                                                                                           "/rs/r",
                                                                                                                           trx -> element(
                                                                                                                               trx,
                                                                                                                               "r",
                                                                                                                               0).setName(
                                                                                                                                   new QNm(
                                                                                                                                       "x"))), RENAME_ONLY_RECORD(
                                                                                                                                           "<rs><r id='1'/></rs>",
                                                                                                                                           "/rs/r",
                                                                                                                                           trx -> element(
                                                                                                                                               trx,
                                                                                                                                               "r",
                                                                                                                                               0).setName(
                                                                                                                                                   new QNm(
                                                                                                                                                       "x"))), RENAME_ANCESTOR(
                                                                                                                                                           RECORDS,
                                                                                                                                                           "/rs/r",
                                                                                                                                                           trx -> element(
                                                                                                                                                               trx,
                                                                                                                                                               "rs",
                                                                                                                                                               0).setName(
                                                                                                                                                                   new QNm(
                                                                                                                                                                       "x"))), REPLACE_SUBTREE(
                                                                                                                                                                           RECORDS,
                                                                                                                                                                           "/rs/r",
                                                                                                                                                                           trx -> element(
                                                                                                                                                                               trx,
                                                                                                                                                                               "r",
                                                                                                                                                                               0).replaceNode(
                                                                                                                                                                                   XmlShredder.createStringReader(
                                                                                                                                                                                       "<r id='9'><s>1</s></r>"))), TEXTS_THAT_MERGE(
                                                                                                                                                                                           "<rs><r><s>1<x/>2</s></r></rs>",
                                                                                                                                                                                           "/rs/r",
                                                                                                                                                                                           trx -> element(
                                                                                                                                                                                               trx,
                                                                                                                                                                                               "x",
                                                                                                                                                                                               0).remove()), CHILD_IN_FIELD(
                                                                                                                                                                                                   RECORDS,
                                                                                                                                                                                                   "/rs/r",
                                                                                                                                                                                                   trx -> element(
                                                                                                                                                                                                       trx,
                                                                                                                                                                                                       "s",
                                                                                                                                                                                                       0).insertElementAsFirstChild(
                                                                                                                                                                                                           new QNm(
                                                                                                                                                                                                               "x"))), COMMENT_IN_FIELD(
                                                                                                                                                                                                                   RECORDS,
                                                                                                                                                                                                                   "/rs/r",
                                                                                                                                                                                                                   trx -> element(
                                                                                                                                                                                                                       trx,
                                                                                                                                                                                                                       "s",
                                                                                                                                                                                                                       0).insertCommentAsFirstChild(
                                                                                                                                                                                                                           "c")), REPEATED_FIELD(
                                                                                                                                                                                                                               "<rs><r><s>1</s><s>2</s></r></rs>",
                                                                                                                                                                                                                               "/rs/r",
                                                                                                                                                                                                                               trx -> element(
                                                                                                                                                                                                                                   trx,
                                                                                                                                                                                                                                   "s",
                                                                                                                                                                                                                                   0).remove()), FIELD_WITH_CHILDREN(
                                                                                                                                                                                                                                       "<rs><r><s>1<x/></s></r></rs>",
                                                                                                                                                                                                                                       "/rs/r",
                                                                                                                                                                                                                                       trx -> {
                                                                                                                                                                                                                                       }), EMPTY_FIELD(
                                                                                                                                                                                                                                           "<rs><r id=''><n/><s/></r></rs>",
                                                                                                                                                                                                                                           "/rs/r",
                                                                                                                                                                                                                                           trx -> {
                                                                                                                                                                                                                                           }), SPACE_AROUND_NUMBER(
                                                                                                                                                                                                                                               "<rs><r id=' 3 '><s>\n4\n</s></r></rs>",
                                                                                                                                                                                                                                               "/rs/r",
                                                                                                                                                                                                                                               trx -> {
                                                                                                                                                                                                                                               }), NOT_A_NUMBER(
                                                                                                                                                                                                                                                   "<rs><r id='x'><s>1d</s><d><e>0x1p3</e></d></r></rs>",
                                                                                                                                                                                                                                                   "/rs/r",
                                                                                                                                                                                                                                                   trx -> {
                                                                                                                                                                                                                                                   }), NEGATIVE_ZERO(
                                                                                                                                                                                                                                                       "<rs><r id='-0'/></rs>",
                                                                                                                                                                                                                                                       "/rs/r",
                                                                                                                                                                                                                                                       trx -> {
                                                                                                                                                                                                                                                       }), BEYOND_DOUBLE(
                                                                                                                                                                                                                                                           "<rs><r id='9007199254740993'/></rs>",
                                                                                                                                                                                                                                                           "/rs/r",
                                                                                                                                                                                                                                                           trx -> {
                                                                                                                                                                                                                                                           }), DATE_IN_ANOTHER_FORM(
                                                                                                                                                                                                                                                               "<rs><r id='1'><t>2026-01-02T03:04:05</t></r></rs>",
                                                                                                                                                                                                                                                               "/rs/r",
                                                                                                                                                                                                                                                               trx -> text(
                                                                                                                                                                                                                                                                   trx,
                                                                                                                                                                                                                                                                   "2026-01-02T03:04:05").setValue(
                                                                                                                                                                                                                                                                       "2 January")), NO_RECORD_YET(
                                                                                                                                                                                                                                                                           "<rs/>",
                                                                                                                                                                                                                                                                           "/rs/r",
                                                                                                                                                                                                                                                                           trx -> element(
                                                                                                                                                                                                                                                                               trx,
                                                                                                                                                                                                                                                                               "rs",
                                                                                                                                                                                                                                                                               0).insertElementAsFirstChild(
                                                                                                                                                                                                                                                                                   new QNm(
                                                                                                                                                                                                                                                                                       "r"))), NESTED_RECORDS(
                                                                                                                                                                                                                                                                                           "<rs><r id='1'><s>1</s><r id='2'><s>2</s></r></r><r id='3'/></rs>",
                                                                                                                                                                                                                                                                                           "//r",
                                                                                                                                                                                                                                                                                           trx -> text(
                                                                                                                                                                                                                                                                                               trx,
                                                                                                                                                                                                                                                                                               "2").setValue(
                                                                                                                                                                                                                                                                                                   "5")), NEST_A_RECORD(
                                                                                                                                                                                                                                                                                                       "<rs><r id='1'/><r id='2'/></rs>",
                                                                                                                                                                                                                                                                                                       "//r",
                                                                                                                                                                                                                                                                                                       trx -> {
                                                                                                                                                                                                                                                                                                         final long record =
                                                                                                                                                                                                                                                                                                             element(
                                                                                                                                                                                                                                                                                                                 trx,
                                                                                                                                                                                                                                                                                                                 "r",
                                                                                                                                                                                                                                                                                                                 1).getNodeKey();
                                                                                                                                                                                                                                                                                                         element(
                                                                                                                                                                                                                                                                                                             trx,
                                                                                                                                                                                                                                                                                                             "r",
                                                                                                                                                                                                                                                                                                             0).moveSubtreeToFirstChild(
                                                                                                                                                                                                                                                                                                                 record);
                                                                                                                                                                                                                                                                                                       });

    private final String document;
    private final String recordPath;
    private final Consumer<XmlNodeTrx> edit;

    Case(final String document, final String recordPath, final Consumer<XmlNodeTrx> edit) {
      this.document = document;
      this.recordPath = recordPath;
      this.edit = edit;
    }
  }

  @ParameterizedTest
  @EnumSource(Case.class)
  void indexCreatedAfterLoad(final Case each) {
    run(each, false);
  }

  @ParameterizedTest
  @EnumSource(Case.class)
  void indexArmedBeforeLoad(final Case each) {
    run(each, true);
  }

  private void run(final Case each, final boolean armed) {
    final IndexDef definition = definition(each.recordPath, 0);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, each.document, armed, Set.of(definition));
      XmlProjectionOracle.assertIndex(session, 1, definition, each.name());
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        each.edit.accept(trx);
        trx.commit();
      }
      XmlProjectionOracle.assertIndex(session, 2, definition, each.name());
      XmlProjectionOracle.assertIndex(session, 1, definition, each.name() + ", older revision");
    }
  }

  @Test
  void aCommentInAFieldLeavesItsValue() {
    final IndexDef definition = definition("/rs/r", 0);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, "<rs><r><s>1<!--c-->2</s></r></rs>", false, Set.of(definition));
      ProjectionIndexCatalog.clearCache();
      final var handle = ProjectionIndexCatalog.load(session, 1, definition);
      final var page = ProjectionIndexRowGroupPage.deserialize(
          handle.rowGroupPayloads(ProjectionIndexCatalog.rowGroupMaterializer(session, 1, 0, 1)).getFirst());
      assertFalse(page.columnUnrepresentable(2));
      assertEquals(12, page.numericColumn(2)[0]);
    }
  }

  @Test
  void revertAndTruncationKeepTheIndexOfTheRevision() {
    final IndexDef definition = definition("/rs/r", 0);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, RECORDS, false, Set.of(definition));
      for (int edit = 0; edit < 3; edit++) {
        try (final XmlNodeTrx trx = session.beginNodeTrx()) {
          element(trx, "r", 0).insertElementAsLeftSibling(new QNm("r"));
          trx.commit();
        }
      }
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.revertTo(2).commit();
      }
      XmlProjectionOracle.assertIndex(session, 5, definition, "revert");
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.truncateTo(3);
      }
      XmlProjectionOracle.assertIndex(session, 3, definition, "truncation");
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "r", 0).remove();
        trx.commit();
      }
      XmlProjectionOracle.assertIndex(session, 4, definition, "commit after the truncation");
      XmlProjectionOracle.assertIndex(session, 2, definition, "older revision after the truncation");
    }
  }

  /**
   * The URI and the local name decide, the prefix does not, and a path without a prefix has no
   * namespace.
   */
  @Test
  void namespacesAreComparedByUri() {
    final Path<QNm> qualified = new Path<QNm>().child(new QNm("rs")).child(new QNm("u", "p", "r"));
    final IndexDef inNamespace = IndexDefs.createProjectionIdxDef(qualified,
        List.of(qualified.copy().child(new QNm("u", "p", "n")), qualified.copy().attribute(new QNm("id"))),
        List.of(Type.STR, Type.LON), 0, IndexDef.DbType.XML);
    final IndexDef withoutNamespace = IndexDefs.createProjectionIdxDef(path("/rs/r"), List.of(path("/rs/r/n")),
        List.of(Type.STR), 1, IndexDef.DbType.XML);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session,
          "<rs><q:r xmlns:q='u' id='1'><q:n>a</q:n><n>b</n></q:r><r><n>c</n></r><r xmlns='u'><n>d</n></r></rs>", false,
          Set.of(inNamespace, withoutNamespace));
      XmlProjectionOracle.assertIndex(session, 1, inNamespace, "in the namespace");
      XmlProjectionOracle.assertIndex(session, 1, withoutNamespace, "without a namespace");
      try (final var trx = session.beginNodeReadOnlyTrx()) {
        assertEquals(List.of("a", "d"),
            XmlProjectionOracle.rows(trx, inNamespace).stream().map(row -> row.cells().get(0).text()).toList());
        assertEquals(1, XmlProjectionOracle.rows(trx, withoutNamespace).size());
      }
    }
  }

  /** An element in a field takes its value away, and is the value of another column itself. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFieldInsideAnotherField(final boolean seenBefore) {
    final IndexDef definition = IndexDefs.createProjectionIdxDef(path("/rs/r"),
        List.of(path("/rs/r/s/e"), path("/rs/r/s")), List.of(Type.STR, Type.LON), 0, IndexDef.DbType.XML);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, seenBefore
          ? "<rs><r><s>1</s></r><r><s>2<e>x</e></s></r><r><s>3</s></r></rs>"
          : "<rs><r><s>1</s></r><r><s>2</s></r><r><s>3</s></r></rs>", false, Set.of(definition));
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "s", 0).insertElementAsFirstChild(new QNm("e"));
        trx.commit();
      }
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "e", 0).insertTextAsFirstChild("y");
        element(trx, "s", 2).insertElementAsFirstChild(new QNm("e"));
        trx.commit();
      }
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "e", 0).remove();
        trx.commit();
      }
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "e", 0).remove();
        trx.commit();
      }
      for (int revision = 1; revision <= 5; revision++) {
        XmlProjectionOracle.assertIndex(session, revision, definition, "a field in a field");
      }
    }
  }

  @Test
  void severalIndexesAtOnce() {
    final IndexDef records = definition("/rs/r", 0);
    final IndexDef fields = IndexDefs.createProjectionIdxDef(path("/rs/r/s"), List.of(path("/rs/r/s/@id")),
        List.of(Type.STR), 1, IndexDef.DbType.XML);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, RECORDS, false, Set.of(records, fields));
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        element(trx, "s", 1).insertAttribute(new QNm("id"), "x");
        element(trx, "r", 0).remove();
        trx.commit();
      }
      for (int revision = 1; revision <= 2; revision++) {
        XmlProjectionOracle.assertIndex(session, revision, records, "first");
        XmlProjectionOracle.assertIndex(session, revision, fields, "second");
      }
    }
  }

  private static XmlNodeTrx element(final XmlNodeTrx trx, final String name, final int ordinal) {
    trx.moveToDocumentRoot();
    int seen = 0;
    for (final DescendantAxis axis = new DescendantAxis(trx); axis.hasNext();) {
      axis.nextLong();
      if (trx.getKind() == NodeKind.ELEMENT && trx.getName().getLocalName().equals(name) && seen++ == ordinal) {
        return trx;
      }
    }
    throw new IllegalArgumentException("no element " + name + " at " + ordinal);
  }

  private static XmlNodeTrx text(final XmlNodeTrx trx, final String value) {
    trx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(trx); axis.hasNext();) {
      axis.nextLong();
      if (trx.getKind() == NodeKind.TEXT && trx.getValue().equals(value)) {
        return trx;
      }
    }
    throw new IllegalArgumentException("no text " + value);
  }

  private static XmlNodeTrx attribute(final XmlNodeTrx trx, final String value) {
    trx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(trx, IncludeSelf.NO); axis.hasNext();) {
      final long element = axis.nextLong();
      if (trx.getKind() == NodeKind.ELEMENT) {
        for (int index = 0; index < trx.getAttributeCount(); index++) {
          assertTrue(trx.moveToAttribute(index));
          if (trx.getValue().equals(value)) {
            return trx;
          }
          trx.moveTo(element);
        }
      }
    }
    throw new IllegalArgumentException("no attribute " + value);
  }

  private Database<XmlResourceSession> open() {
    final var file = directory.toPath().resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final var database = Databases.openXmlDatabase(file);
    database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
    return database;
  }

  private static void load(final XmlResourceSession session, final String document, final boolean armed,
      final Set<IndexDef> definitions) {
    try (final XmlNodeTrx trx = session.beginNodeTrx()) {
      final XmlIndexController controller = (XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber());
      if (armed) {
        controller.createProjectionIndexesAtLoadStart(definitions, trx, -1);
      }
      new XmlShredder.Builder(trx, XmlShredder.createStringReader(document), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                           .call();
      if (!armed) {
        controller.createIndexes(definitions, trx);
      }
      trx.commit();
    }
  }

  private static IndexDef definition(final String record, final int id) {
    return IndexDefs.createProjectionIdxDef(path(record), List.of(path(record + "/@id"), path(record + "/n"),
        path(record + "/s"), path(record + "/d/e"), path(record + "/t")),
        List.of(Type.LON, Type.STR, Type.LON, Type.DBL, Type.DATI), id, IndexDef.DbType.XML);
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }
}
