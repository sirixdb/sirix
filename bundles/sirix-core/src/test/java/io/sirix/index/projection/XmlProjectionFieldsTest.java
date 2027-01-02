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
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-916, items 1 and 2, on the path classes of a document; and the names of the columns. */
@Verifies("TXN-916")
final class XmlProjectionFieldsTest {

  private static final String DOCUMENT = """
      <rs id="0"><r id="1"><n/><in><n/><z id="5"><n/></z></in><r id="2"><n/><m/></r></r><x><r><m/></r></x></rs>""";

  @TempDir
  private File directory;

  /** Each record class with the classes of the fields that the spec gives it, as column=path. */
  @ParameterizedTest(name = "{0} with {1}")
  @CsvSource(delimiter = '|', value = {
      // A child of the record, not of the record inside it.
      "//r | //r/n | /rs/r: 0=/rs/r/n; /rs/r/r: 0=/rs/r/r/n; /rs/x/r:",
      // Everything below the record, also in the record inside it.
      "//r | //r//n | /rs/r: 0=/rs/r/in/n 0=/rs/r/in/z/n 0=/rs/r/n 0=/rs/r/r/n; /rs/r/r: 0=/rs/r/r/n; /rs/x/r:",
      "//r | //r/@id | /rs/r: 0=/rs/r/@id; /rs/r/r: 0=/rs/r/r/@id; /rs/x/r:",
      "//r | //r//@id | /rs/r: 0=/rs/r/@id 0=/rs/r/in/z/@id 0=/rs/r/r/@id; /rs/r/r: 0=/rs/r/r/@id; /rs/x/r:",
      "//r | //r/in//n | /rs/r: 0=/rs/r/in/n 0=/rs/r/in/z/n; /rs/r/r:; /rs/x/r:",
      "//r | //r//z/n | /rs/r: 0=/rs/r/in/z/n; /rs/r/r:; /rs/x/r:",
      "//r | //r//r/n | /rs/r: 0=/rs/r/r/n; /rs/r/r:; /rs/x/r:",
      // Another name at a step leads nowhere; an attribute is no element of that name.
      "/rs/r | /rs/r/in/m | /rs/r:", "/rs/r | /rs/r/id | /rs/r:", "/rs/r | /rs/r/@n | /rs/r:",
      // Several fields keep their columns.
      "/rs/r | /rs/r/n, /rs/r/@id, /rs/r/r/m | /rs/r: 0=/rs/r/n 1=/rs/r/@id 2=/rs/r/r/m", "/rs/y | /rs/y/n | ''"})
  void aFieldBelongsToTheRecordThatItsPathStartsAt(final String record, final String fields, final String expected) {
    final XmlProjectionFields resolved =
        new XmlProjectionFields(path(record), Arrays.stream(fields.split(", ")).map(field -> path(field)).toList());
    withPaths(paths -> {
      resolved.resolve(paths);
      final Map<String, String> found = new TreeMap<>();
      for (final LongIterator records = paths.getPCRsForPath(path(record)).iterator(); records.hasNext();) {
        final long key = records.nextLong();
        assertTrue(resolved.isRecord(key));
        final XmlProjectionFields.Classes classes = resolved.of(key);
        final TreeSet<String> columns = new TreeSet<>();
        for (int field = 0; field < classes.keys().length; field++) {
          columns.add(classes.columns()[field] + "=" + pathOf(paths, classes.keys()[field]));
        }
        assertEquals(classes.keys().length, columns.size(), "a class is named once for a column");
        found.put(pathOf(paths, key), (":" + " ").repeat(columns.isEmpty()
            ? 0
            : 1) + String.join(" ", columns));
      }
      final StringBuilder text = new StringBuilder();
      found.forEach((key, columns) -> text.append(text.isEmpty()
          ? ""
          : "; ")
                                          .append(key)
                                          .append(columns.isEmpty()
                                              ? ":"
                                              : columns));
      assertEquals(expected, text.toString());
    });
  }

  /** The child of a child has the name of the step as well, but the path has one step only. */
  @Test
  void aRecordThatIsAFieldOfTheOneAroundItIsNoFieldOfTheNextOne() {
    final XmlProjectionFields fields = new XmlProjectionFields(path("//r"), List.of(path("//r/r")));
    withPaths("<r><r><r/></r></r>", paths -> {
      fields.resolve(paths);
      final long outer = onlyClass(paths, "/r");
      final long middle = onlyClass(paths, "/r/r");
      final long inner = onlyClass(paths, "/r/r/r");
      assertArrayEquals(new long[] {middle}, fields.of(outer).keys());
      assertArrayEquals(new long[] {inner}, fields.of(middle).keys());
      assertEquals(0, fields.of(inner).keys().length);
    });
  }

  private static long onlyClass(final PathSummaryReader paths, final String path) {
    final LongIterator classes = paths.getPCRsForPath(path(path)).iterator();
    final long only = classes.nextLong();
    assertFalse(classes.hasNext());
    return only;
  }

  @Test
  void aColumnOfADefinitionIsNamedByItsFieldPathAfterTheRecordPath() {
    final IndexDef definition = IndexDefs.createProjectionIdxDef(path("/rs/r"),
        List.of(path("/rs/r/@id"), path("/rs/r/in/z")), List.of(Type.LON, Type.STR), 0, IndexDef.DbType.XML);
    assertEquals("@id", XmlProjectionFields.column(definition, 0));
    assertEquals("in/z", XmlProjectionFields.column(definition, 1));
  }

  @Test
  void aClassThatIsNoRecordHasNoFields() {
    final XmlProjectionFields fields = new XmlProjectionFields(path("/rs/r"), List.of(path("/rs/r/n")));
    withPaths(paths -> {
      fields.resolve(paths);
      final long inner = paths.getPCRsForPath(path("/rs/r/r")).iterator().nextLong();
      assertFalse(fields.isRecord(inner));
      assertEquals(0, fields.of(inner).keys().length);
    });
  }

  @ParameterizedTest
  @CsvSource({"/rs/r, /rs/r", "/rs/r, /rs", "/rs/r, /rs/x/n", "/rs/r, //r/n", "//r, /rs/r/n", "/rs/r, /x/r/n"})
  void aFieldPathBeginsWithTheRecordPath(final String record, final String field) {
    assertThrows(IllegalArgumentException.class, () -> new XmlProjectionFields(path(record), List.of(path(field))));
  }

  @ParameterizedTest
  @CsvSource({"/n, n", "/in/z, in/z", "//n, /n", "/in//n, in//n", "/@id, @id", "//@id, /@id", "/in/@id, in/@id",
      "/*, *", "/in/*/n, in/*/n"})
  void aColumnIsNamedByItsStepsBelowTheRecord(final String below, final String name) {
    assertEquals(name, XmlProjectionFields.column(path(below)));
  }

  @Test
  void theNameOfAColumnHasTheNamespaceAndNotThePrefix() {
    final String name = XmlProjectionFields.column(new Path<QNm>().child(new QNm("urn:o", "o", "q")));
    assertEquals("{5:urn:o}q", name);
    assertEquals(name, XmlProjectionFields.column(new Path<QNm>().child(new QNm("urn:o", "other", "q"))));
    assertEquals("q", XmlProjectionFields.column(new Path<QNm>().child(new QNm("", "", "q"))));
    assertEquals("q", XmlProjectionFields.column(new Path<QNm>().child(new QNm("q"))));
  }

  @Test
  void pathsAreTheSameByAxesNamespacesAndLocalNames() {
    assertTrue(XmlProjectionFields.samePath(path("/rs/r"), path("/rs/r")));
    assertFalse(XmlProjectionFields.samePath(path("/rs/r"), path("/rs")));
    assertFalse(XmlProjectionFields.samePath(path("/rs"), path("/rs/r")));
    assertFalse(XmlProjectionFields.samePath(path("/rs/r"), path("/rs/x")));
    assertFalse(XmlProjectionFields.samePath(path("/rs/r"), path("/rs//r")));
    assertFalse(XmlProjectionFields.samePath(path("/rs/id"), path("/rs/@id")));
    assertTrue(XmlProjectionFields.samePath(new Path<QNm>().child(new QNm("urn:o", "a", "q")),
        new Path<QNm>().child(new QNm("urn:o", "b", "q"))));
    assertFalse(XmlProjectionFields.samePath(new Path<QNm>().child(new QNm("urn:o", "a", "q")),
        new Path<QNm>().child(new QNm("urn:p", "a", "q"))));
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.XML);
  }

  private static String pathOf(final PathSummaryReader paths, final long key) {
    final PathNode node = paths.getPathNodeForPathNodeKey(key);
    return String.valueOf(node.getPath());
  }

  private interface Check {
    void with(PathSummaryReader paths);
  }

  private void withPaths(final Check check) {
    withPaths(DOCUMENT, check);
  }

  private void withPaths(final String document, final Check check) {
    final File file = new File(directory, "db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file.toPath()));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file.toPath())) {
      database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
        try (final PathSummaryReader paths = session.openPathSummary()) {
          check.with(paths);
        }
      }
    }
  }
}
