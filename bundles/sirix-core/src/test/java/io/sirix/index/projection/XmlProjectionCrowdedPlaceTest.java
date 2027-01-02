package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A place between two elements that is split again and again. The order labels there grow until
 * they are written again shorter (FMT-310), which moves the labels of all records in those
 * elements.
 */
@Verifies("TXN-916")
final class XmlProjectionCrowdedPlaceTest {

  private static final int COMMITS = 50;
  private static final int INSERTIONS = 4;

  @TempDir
  private File directory;

  /**
   * @param wrapper the element inserted each time; its records are inside it, or it is one itself
   */
  @ParameterizedTest
  @CsvSource({"/rs/r, r, false", "//r, r, false", "//r, r, true", "//r, g, false", "//r, g, true", "/rs/g/r, g, false"})
  void everyRowKeepsItsPlace(final String records, final String wrapper, final boolean deweyIds) {
    final IndexDef definition = IndexDefs.createProjectionIdxDef(path(records),
        List.of(path(records + "/@id"), path(records + "/s")), List.of(Type.LON, Type.LON), 0, IndexDef.DbType.XML);
    final var file = directory.toPath().resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final var database = Databases.openXmlDatabase(file)) {
      database.createResource(
          ResourceConfiguration.newBuilder("r").buildPathSummary(true).useDeweyIDs(deweyIds).build());
      try (final XmlResourceSession session = database.beginResourceSession("r")) {
        try (final XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(
              "<rs><r id='1'><s>1</s></r><g><r id='2'/></g><" + wrapper + "/><" + wrapper + "/></rs>"));
          ((XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber())).createIndexes(
              Set.of(definition), trx);
          trx.commit();
        }
        final int created = session.getMostRecentRevisionNumber();
        XmlProjectionOracle.assertIndex(session, created, definition, "before");
        int id = 10;
        long newest = -1;
        for (int commit = 0; commit < COMMITS; commit++) {
          try (final XmlNodeTrx trx = session.beginNodeTrx()) {
            for (int insertion = 0; insertion < INSERTIONS; insertion++) {
              if (newest < 0) {
                trx.moveToDocumentRoot();
                trx.moveToFirstChild();
                trx.moveToLastChild();
              } else {
                trx.moveTo(newest);
              }
              if (insertion % 2 == 0) {
                trx.insertElementAsLeftSibling(new QNm(wrapper));
              } else {
                trx.insertElementAsRightSibling(new QNm(wrapper));
              }
              newest = trx.getNodeKey();
              // Two records inside, one of them in the other.
              trx.insertElementAsFirstChild(new QNm("r"));
              trx.insertAttribute(new QNm("id"), Integer.toString(id++));
              trx.moveToParent();
              trx.insertElementAsFirstChild(new QNm("r"));
              trx.insertAttribute(new QNm("id"), Integer.toString(id++));
            }
            trx.commit();
          }
          XmlProjectionOracle.assertIndex(session, created + commit + 1, definition, records + " in " + wrapper);
        }
        for (int revision = created; revision <= created + COMMITS; revision++) {
          XmlProjectionOracle.assertIndex(session, revision, definition, "again");
        }
        assertTrue(id > 400, "the place was split often enough");
      }
    }
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }
}
