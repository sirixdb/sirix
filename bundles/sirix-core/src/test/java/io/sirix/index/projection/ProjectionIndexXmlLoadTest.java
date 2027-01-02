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
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Armed loads with several row groups, so that rows are built while the load goes on (TXN-916, item
 * 6). An edit in the same transaction can reach back to such a row; it must not fail, and the index
 * must be right or unavailable.
 */
@Verifies("TXN-916")
final class ProjectionIndexXmlLoadTest {

  private static final int RECORDS = 5_000;
  private static final int NESTED_EVERY = 7;

  @TempDir
  private File directory;

  enum Edit {
    NONE(true, trx -> {
    }), TEXT_OF_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.moveToFirstChild();
      trx.moveToFirstChild();
      trx.setValue("changed");
    }), ATTRIBUTE_OF_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.moveToAttribute(0);
      trx.setValue("77");
    }), REMOVED_ATTRIBUTE(false, trx -> {
      moveToRecord(trx, 0);
      trx.moveToAttribute(0);
      trx.remove();
    }), NEW_FIELD_IN_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 1);
      trx.insertElementAsFirstChild(new QNm("s"));
    }), ELEMENT_IN_A_FIELD_OF_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.moveToFirstChild();
      trx.insertElementAsFirstChild(new QNm("new"));
    }), REMOVE_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.remove();
    }), INSERT_BEFORE_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.insertElementAsLeftSibling(new QNm("r"));
    }), RENAME_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.setName(new QNm("x"));
    }), RENAME_THE_ROOT(false, trx -> {
      trx.moveToDocumentRoot();
      trx.moveToFirstChild();
      trx.setName(new QNm("other"));
    }), MOVE_THE_LAST_RECORD_TO_THE_FRONT(false, trx -> {
      trx.moveToDocumentRoot();
      trx.moveToFirstChild();
      final long root = trx.getNodeKey();
      trx.moveToLastChild();
      final long last = trx.getNodeKey();
      trx.moveTo(root);
      trx.moveSubtreeToFirstChild(last);
    }), REPLACE_THE_FIRST_RECORD(false, trx -> {
      moveToRecord(trx, 0);
      trx.replaceNode(XmlShredder.createStringReader("<r id='5'><n>z</n></r>"));
    }), TEXT_OF_THE_LAST_RECORD(true, trx -> {
      moveToLastRecord(trx);
      trx.moveToFirstChild();
      trx.moveToFirstChild();
      trx.setValue("changed");
    }), REMOVE_THE_LAST_RECORD(false, trx -> {
      moveToLastRecord(trx);
      trx.remove();
    }), INSERT_BEFORE_THE_LAST_RECORD(false, trx -> {
      moveToLastRecord(trx);
      trx.insertElementAsLeftSibling(new QNm("r"));
    }), INSERT_AFTER_THE_LAST_RECORD(true, trx -> {
      moveToLastRecord(trx);
      trx.insertElementAsRightSibling(new QNm("r"));
    }), TWO_RECORDS_IN_THE_LAST_ONE(false, trx -> {
      moveToLastRecord(trx);
      trx.insertElementAsFirstChild(new QNm("r"));
      trx.insertElementAsLeftSibling(new QNm("r"));
    }), A_RECORD_IN_THE_FIRST_ONE(false, trx -> {
      moveToRecord(trx, 0);
      trx.insertElementAsFirstChild(new QNm("r"));
    }), A_RECORD_IN_THE_LAST_BUT_TWO(false, trx -> {
      // Complete, but its row is not built: with records inside records the new one needs its own.
      moveToLastRecord(trx);
      trx.moveToLeftSibling();
      trx.moveToLeftSibling();
      trx.insertElementAsFirstChild(new QNm("r"));
      trx.insertAttribute(new QNm("id"), "9");
    }), TEXT_OF_THE_LAST_BUT_TWO(false, trx -> {
      moveToLastRecord(trx);
      trx.moveToLeftSibling();
      trx.moveToLeftSibling();
      trx.moveToFirstChild();
      trx.moveToFirstChild();
      trx.setValue("changed");
    }), OUTSIDE_THE_RECORDS(true, trx -> {
      trx.moveToDocumentRoot();
      trx.moveToFirstChild();
      trx.insertAttribute(new QNm("made"), "today");
    });

    private final boolean staysUsable;
    private final Consumer<XmlNodeTrx> change;

    Edit(final boolean staysUsable, final Consumer<XmlNodeTrx> change) {
      this.staysUsable = staysUsable;
      this.change = change;
    }
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditInTheTransactionOfTheLoad(final Edit edit) {
    check(edit, definition("/rs/r"));
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditInTheTransactionOfALoadWithNestedRecords(final Edit edit) {
    check(edit, definition("//r"));
  }

  private void check(final Edit edit, final IndexDef definition) {
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        load(session, trx, definition);
        edit.change.accept(trx);
        trx.commit();
      }
      assertRightOrUnavailable(session, 1, definition, edit);
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.moveToDocumentRoot();
        trx.moveToFirstChild();
        trx.insertElementAsFirstChild(new QNm("r"));
        trx.insertAttribute(new QNm("id"), "3");
        trx.commit();
      }
      assertRightOrUnavailable(session, 2, definition, edit);
    }
  }

  private static void assertRightOrUnavailable(final XmlResourceSession session, final int revision,
      final IndexDef definition, final Edit edit) {
    ProjectionIndexCatalog.clearCache();
    final boolean usable = ProjectionIndexCatalog.load(session, revision, definition) != null;
    if (edit.staysUsable) {
      assertTrue(usable, edit + " does not touch a row");
    }
    if (usable) {
      XmlProjectionOracle.assertIndex(session, revision, definition, edit.name());
    }
  }

  /** With automatic commits the rows of the first records are built before the edit. */
  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditAfterRowsHaveBeenBuilt(final Edit edit) {
    checkAfterAutomaticCommits(edit, definition("/rs/r"));
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void anEditAfterRowsOfNestedRecordsHaveBeenBuilt(final Edit edit) {
    checkAfterAutomaticCommits(edit, definition("//r"));
  }

  private void checkAfterAutomaticCommits(final Edit edit, final IndexDef definition) {
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      final int loaded;
      try (final XmlNodeTrx trx = session.beginNodeTrx(3_000)) {
        load(session, trx, definition);
        loaded = session.getMostRecentRevisionNumber();
        assertTrue(loaded > 1, "the load committed on its way");
        edit.change.accept(trx);
        trx.commit();
      }
      final int last = session.getMostRecentRevisionNumber();
      for (int revision = loaded; revision <= last; revision++) {
        ProjectionIndexCatalog.clearCache();
        if (ProjectionIndexCatalog.load(session, revision, definition) != null) {
          XmlProjectionOracle.assertIndex(session, revision, definition, edit.name());
        } else {
          assertTrue(revision < last || !edit.staysUsable, edit + " does not touch a row that had been built");
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"/rs/r", "//r"})
  void aLoadWithAutomaticCommits(final String records) {
    final IndexDef definition = definition(records);
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      try (final XmlNodeTrx trx = session.beginNodeTrx(3_000)) {
        load(session, trx, definition);
        trx.commit();
      }
      final int last = session.getMostRecentRevisionNumber();
      assertTrue(last > 3, "the load committed on its way");
      XmlProjectionOracle.assertIndex(session, last, definition, "automatic commits");
    }
  }

  @Test
  void severalRowGroupsAreBuilt() {
    final IndexDef definition = definition("//r");
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        load(session, trx, definition);
        trx.commit();
      }
      ProjectionIndexCatalog.clearCache();
      final var handle = ProjectionIndexCatalog.load(session, 1, definition);
      assertNotNull(handle);
      assertTrue(handle.rowGroupCount() > 3);
      try (final var trx = session.beginNodeReadOnlyTrx(1)) {
        assertEquals(RECORDS + (RECORDS + NESTED_EVERY - 1) / NESTED_EVERY,
            XmlProjectionOracle.rows(trx, definition).size());
      }
    }
  }

  private static void moveToRecord(final XmlNodeTrx trx, final int ordinal) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    trx.moveToFirstChild();
    for (int record = 0; record < ordinal; record++) {
      trx.moveToRightSibling();
    }
  }

  private static void moveToLastRecord(final XmlNodeTrx trx) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    trx.moveToLastChild();
  }

  private static void load(final XmlResourceSession session, final XmlNodeTrx trx, final IndexDef definition) {
    final StringBuilder xml = new StringBuilder(RECORDS * 64).append("<rs>");
    for (int record = 0; record < RECORDS; record++) {
      xml.append("<r id='").append(record).append("'><n>name").append(record % 50).append("</n>");
      if (record % NESTED_EVERY == 0) {
        xml.append("<r id='").append(record).append("'><n>inner</n></r>");
      }
      xml.append("<s>").append(record % 13).append("</s></r>");
    }
    xml.append("</rs>");
    ((XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber())).createProjectionIndexesAtLoadStart(
        Set.of(definition), trx, -1);
    new XmlShredder.Builder(trx, XmlShredder.createStringReader(xml.toString()), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                               .call();
  }

  private Database<XmlResourceSession> open() {
    final var file = directory.toPath().resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final var database = Databases.openXmlDatabase(file);
    database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
    return database;
  }

  private static IndexDef definition(final String record) {
    return IndexDefs.createProjectionIdxDef(path(record),
        List.of(path(record + "/@id"), path(record + "/n"), path(record + "//s")),
        List.of(Type.LON, Type.STR, Type.LON), 0, IndexDef.DbType.XML);
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }
}
