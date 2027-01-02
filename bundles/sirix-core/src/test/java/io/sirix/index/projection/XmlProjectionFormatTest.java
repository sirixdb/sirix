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
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionStructuralOrderDirectory.RelabelSink;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the stored bytes of an XML projection say, read back after the commit. */
@Verifies("FMT-312")
final class XmlProjectionFormatTest {

  private static final int LONG = 0;
  private static final int DOUBLE = 1;
  private static final int TEXT = 2;
  private static final int DECIMAL = 3;
  private static final int BOOLEAN = 4;

  @TempDir
  private File directory;

  @ParameterizedTest(name = "[{0}] in column {1} gives the flags {2}")
  @CsvSource(ignoreLeadingAndTrailingWhitespace = false, textBlock = """
      7,0,0
      -7,0,0
      0,0,0
      9007199254740992,0,0
      007,0,2
      +7,0,2
      7.0,0,2
      7e0,0,2
      ' 7',0,2
      7.5,0,1
      -0,0,1
      x,0,1
      -9007199254740992,0,0
      9007199254740993,0,1
      -9007199254740993,0,1
      9007199254740992.5,0,1
      9007199254740992.0,0,2
      1.00000000000000000001,0,1
      1e-400,0,1
      9007199254740994,0,1
      1.5,1,4
      -0.5,1,4
      12,1,4
      123456789012.345,1,4
      1.50,1,6
      .5,1,6
      5.,1,6
      1e2,1,6
      0.1234567890123456,1,6
      '1.5 ',1,6
      x,1,1
      INF,1,1
      NaN,1,1
      -0,1,1
      1.5,3,4
      1.50,3,6
      9007199254740993,3,6
      007,2,0
      x,2,0
      true,4,0
      1,4,1
      """)
  void theFlagsOfOneText(final String text, final int column, final int flags) {
    final ProjectionIndexRowGroupPage page = pageOf("<rs><r " + attribute(column) + "='" + text + "'/></rs>");
    final int actual = flags(page, column);
    // A cell without a value came from no number, so 0x04 says nothing there.
    assertEquals(flags, (flags & 1) == 0
        ? actual
        : actual & ~4);
  }

  /** The instant of a text that ends in {@code Z} is stored, but not that it ends so. */
  @ParameterizedTest
  @CsvSource({"2027-01-02T03:04:05, 5, 0", "2027-01-02T03:04:05Z, 5, 5", "2027-01-02T03:04:05.5Z, 5, 1",
      "2027-01-02T03:04:05+01:00, 5, 1", "0000-01-02T03:04:05Z, 5, 1", "2027-01-02, 5, 1", "today, 5, 1",
      "2027-01-02, 6, 0", "2027-1-2, 6, 1", "2027-01-02Z, 6, 1"})
  void theFlagsOfADate(final String text, final int column, final int flags) {
    assertEquals(flags, flags(pageOf("<rs><r " + attribute(column) + "='" + text + "'/></rs>"), column));
  }

  /** One text of another form takes the assertion for all instants of a row group away. */
  @ParameterizedTest
  @CsvSource(quoteCharacter = '`',
      value = {"<r/><r f='2027-01-02T03:04:06Z'/>, 5", "<r f='2027-01-02T03:04:05'/>, 1", "<r f='today'/>, 1"})
  void everyInstantEndsInZOrTheColumnDoesNotSaySo(final String others, final int flags) {
    assertEquals(flags, flags(pageOf("<rs><r f='2027-01-02T03:04:05Z'/>" + others + "</rs>"), 5));
  }

  /** One cell marks the column of its row group, whatever the other cells hold. */
  @Test
  void oneCellMarksTheColumn() {
    final ProjectionIndexRowGroupPage page =
        pageOf("<rs><r a='1' b='1.5'/><r a='02' b='2.5'/><r a='3' b='x'/><r/></rs>");
    assertEquals(2, flags(page, LONG));
    assertEquals(1, flags(page, DOUBLE) & 1);
    assertEquals(0, flags(page, TEXT));
    assertEquals(4, page.getRowCount());
  }

  /**
   * The key of a row is the node key of its element, and stays when the element moves and changes.
   */
  @Test
  void theRowKeyIsTheNodeKeyOfTheElement() {
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, "<rs><r a='1'/><r a='2'/><r a='3'/></rs>");
      final long[] before = keysInDocumentOrder(session, 1);
      assertArrayEquals(before, recordKeys(session, 1));
      try (final XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.moveTo(before[1]);
        trx.moveToAttribute(0);
        trx.setValue("9");
        trx.moveTo(before[2]);
        trx.moveSubtreeToRightSibling(before[0]);
        trx.commit();
      }
      assertArrayEquals(new long[] {before[1], before[2], before[0]}, recordKeys(session, 2));
      assertArrayEquals(before, recordKeys(session, 1));
    }
  }

  /**
   * The label of an element begins with that of the element around it, and the shorter one sorts
   * first.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theLabelOfAnInnerElementBeginsWithTheOuterOne(final boolean innerFirst) {
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, "<rs><r a='1'><x/><r a='2'/></r><r a='3'/></rs>");
      try (final XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
        trx.moveToDocumentRoot();
        trx.moveToFirstChild();
        trx.moveToFirstChild();
        final long outer = trx.getNodeKey();
        trx.moveToRightSibling();
        final long next = trx.getNodeKey();
        trx.moveTo(outer);
        trx.moveToLastChild();
        final long inner = trx.getNodeKey();
        final LongFunction<ImmutableNode> nodes =
            key -> trx.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
        final var directory = ProjectionStructuralOrderDirectory.inMemory();
        if (innerFirst) {
          directory.fullLabelBytes(inner, nodes, RelabelSink.SEALED);
        }
        final byte[] outerLabel = directory.fullLabelBytes(outer, nodes, RelabelSink.SEALED);
        final byte[] innerLabel = directory.fullLabelBytes(inner, nodes, RelabelSink.SEALED);
        final byte[] nextLabel = directory.fullLabelBytes(next, nodes, RelabelSink.SEALED);
        final int[] outerDivisions = directory.fullLabel(outer, nodes, RelabelSink.SEALED).getDivisionValues();
        final int[] innerDivisions = directory.fullLabel(inner, nodes, RelabelSink.SEALED).getDivisionValues();
        assertTrue(innerDivisions.length > outerDivisions.length);
        for (int division = 0; division < outerDivisions.length; division++) {
          assertEquals(outerDivisions[division], innerDivisions[division]);
        }
        assertTrue(compare(outerLabel, innerLabel) < 0, "the outer element comes first");
        assertTrue(compare(innerLabel, nextLabel) < 0, "the inner element comes before the next outer one");
      }
    }
  }

  private static int compare(final byte[] left, final byte[] right) {
    return ProjectionIndexRowGroupPage.compareOrderLabels(left, 0, left.length, right, 0, right.length);
  }

  private static int flags(final ProjectionIndexRowGroupPage page, final int column) {
    return (page.columnUnrepresentable(column)
        ? ProjectionIndexRowGroupPage.COLUMN_FLAG_UNREPRESENTABLE
        : 0)
        | (page.columnNumericNonIntegral(column)
            ? ProjectionIndexRowGroupPage.COLUMN_FLAG_NON_INTEGRAL
            : 0)
        | (page.columnPureDoubleSource(column) || page.columnPureUtcTimestamp(column)
            ? ProjectionIndexRowGroupPage.COLUMN_FLAG_PURE_DOUBLE_SOURCE
            : 0);
  }

  private ProjectionIndexRowGroupPage pageOf(final String document) {
    try (final var database = open(); final var session = database.beginResourceSession("r")) {
      load(session, document);
      return page(session, 1);
    }
  }

  private static ProjectionIndexRowGroupPage page(final XmlResourceSession session, final int revision) {
    ProjectionIndexCatalog.clearCache();
    final var handle = ProjectionIndexCatalog.load(session, revision, definition());
    assertNotNull(handle);
    final List<byte[]> payloads = handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, revision, 0, handle.rowGroupCount()));
    assertEquals(1, payloads.size());
    return ProjectionIndexRowGroupPage.deserialize(payloads.getFirst());
  }

  private static long[] recordKeys(final XmlResourceSession session, final int revision) {
    final ProjectionIndexRowGroupPage page = page(session, revision);
    return Arrays.copyOf(page.recordKeys(), page.getRowCount());
  }

  private static long[] keysInDocumentOrder(final XmlResourceSession session, final int revision) {
    try (final XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      return XmlProjectionOracle.rows(trx, definition())
                                .stream()
                                .mapToLong(XmlProjectionOracle.Row::recordKey)
                                .toArray();
    }
  }

  private Database<XmlResourceSession> open() {
    final var file = directory.toPath().resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final var database = Databases.openXmlDatabase(file);
    database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
    return database;
  }

  private static void load(final XmlResourceSession session, final String document) {
    try (final XmlNodeTrx trx = session.beginNodeTrx()) {
      new XmlShredder.Builder(trx, XmlShredder.createStringReader(document), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                           .call();
      ((XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber())).createIndexes(Set.of(definition()),
          trx);
      trx.commit();
    }
  }

  private static String attribute(final int column) {
    return String.valueOf((char) ('a' + column));
  }

  private static IndexDef definition() {
    return IndexDefs.createProjectionIdxDef(path("/rs/r"),
        List.of(path("/rs/r/@a"), path("/rs/r/@b"), path("/rs/r/@c"), path("/rs/r/@d"), path("/rs/r/@e"),
            path("/rs/r/@f"), path("/rs/r/@g")),
        List.of(Type.LON, Type.DBL, Type.STR, Type.DEC, Type.BOOL, Type.DATI, Type.DATE), 0, IndexDef.DbType.XML);
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }
}
