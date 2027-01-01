package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** JAPI-310 by example, through the importers of the Java API. */
@Verifies("JAPI-310")
final class ImportConformanceTest {

  /** Far above what these imports take; only an endless one gets here. */
  private static final Duration LIMIT = Duration.ofMinutes(1);

  private static final String RESOURCE = "shredded";

  @TempDir
  private Path directory;

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      textBlock = """
          # three paragraphs with an id, one of them changed
          <l><p id="1">alpha</p><p id="2">beta</p><p id="3">gamma</p></l> | <l><p id="1">alpha</p><p id="2">delta</p><p id="3">gamma</p></l>
          # the id stands on the parent of the parent of the text
          <l><s id="1"><p>one two three</p></s><s id="2"><p>four five six</p></s></l> | <l><s id="2"><p>one two three</p></s><s id="1"><p>four five six</p></s></l>
          # an id only in the stored document
          <l><p id="1">alpha beta</p></l> | <l><p>alpha beta</p></l>
          # an id only in the new document
          <l><p>alpha beta</p></l> | <l><p id="1">alpha beta</p></l>
          # an id that repeats
          <l><p id="1">alpha</p><p id="1">beta</p></l> | <l><p id="1">beta</p><p id="1">gamma</p><p id="1">alpha</p></l>
          # a declaration that repeats the one of the parent, for the prefix of the element
          <m:a xmlns:m="u"><m:b>alpha</m:b></m:a> | <m:a xmlns:m="u"><m:b xmlns:m="u">alpha</m:b></m:a>
          <m:a xmlns:m="u"><m:b xmlns:m="u">alpha</m:b></m:a> | <m:a xmlns:m="u"><m:b>alpha</m:b></m:a>
          # a new text where a text stood that is now in another element
          <l><p>alpha beta gamma</p></l> | <l><p>one two three<b>alpha beta gamma</b></p></l>
          <l><p>alpha beta gamma</p></l> | <l><p><b>alpha beta gamma</b>one two three</p></l>
          <l><p>alpha beta gamma<b>delta</b></p></l> | <l><p><b>delta</b>one two three</p><p>alpha beta gamma</p></l>
          # an id on the root element
          <l id="1"><p>alpha</p></l> | <l id="2"><p>alpha</p><p>beta</p></l>
          """)
  void anImportThatMatchesByAnIdAttributeEnds(final String stored, final String imported) throws IOException {
    final Path database = directory.resolve("database");
    new FMSEImport().shredder(write("stored.xml", stored), database);
    final Path document = write("imported.xml", imported);

    assertTimeoutPreemptively(LIMIT, () -> new FMSEImport().xmlDataImport(database, document, new QNm("id")));

    try (final var opened = Databases.openXmlDatabase(database);
        final var session = opened.beginResourceSession(RESOURCE)) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals(stored, serialize(session, 1));
      assertEquals(imported, serialize(session, 2));
    }
  }

  /** Each pair holds one element with the same id whose names are bound to other namespaces. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      textBlock = """
          # the default namespace: another one, none any more, one where none was
          <l><p xmlns="urn:1" id="1">a</p></l> | <l><p xmlns="urn:2" id="1">a</p></l>
          <l><p xmlns="urn:1" id="1">a</p></l> | <l><p id="1">a</p></l>
          <l><p id="1">a</p></l> | <l><p xmlns="urn:1" id="1">a</p></l>
          # none, said by a declaration: on an element that is kept and on a new one
          <l><p xmlns="urn:1" id="1">a</p></l> | <l><p xmlns="" id="1">a</p></l>
          <l id="1"/> | <l id="1"><p xmlns="">a</p></l>
          <l xmlns="urn:1" id="1"/> | <l xmlns="urn:1" id="1"><p xmlns="">a</p></l>
          # a prefix of the element, without and with an attribute that uses it
          <l><m:p xmlns:m="urn:1" id="1">a</m:p></l> | <l><m:p xmlns:m="urn:2" id="1">a</m:p></l>
          <l><m:p xmlns:m="urn:1" id="1" m:b="x">a</m:p></l> | <l><m:p xmlns:m="urn:2" id="1" m:b="x">a</m:p></l>
          # the element leaves the prefix to an attribute, and takes it from one
          <l><m:p xmlns:m="urn:1" id="1">a</m:p></l> | <l><p xmlns:m="urn:2" id="1" m:b="x">a</p></l>
          <l><p xmlns:m="urn:1" id="1" m:b="x">a</p></l> | <l><m:p xmlns:m="urn:2" id="1">a</m:p></l>
          # element and attribute exchange their prefixes, and two attributes do
          <l><m:p xmlns:m="urn:1" xmlns:n="urn:2" id="1" n:b="x">a</m:p></l> | <l><n:p xmlns:n="urn:1" xmlns:m="urn:2" id="1" m:b="x">a</n:p></l>
          <l><p xmlns:m="urn:1" xmlns:n="urn:2" id="1" m:b="x" n:b="y">a</p></l> | <l><p xmlns:n="urn:1" xmlns:m="urn:2" id="1" n:b="x" m:b="y">a</p></l>
          """)
  void anImportStoresNamesThatAreBoundAnew(final String stored, final String imported) throws IOException {
    anImportThatMatchesByAnIdAttributeEnds(stored, imported);
  }

  /** JAPI-310: both input forms name the durable revision and keep prior revisions readable. */
  @Test
  void aFileImportAnswersWithItsStoredRevision() throws IOException {
    final FMSEImport importer = new FMSEImport();
    final Path database = directory.resolve("database");
    importer.shredder(write("stored.xml", "<l>first</l>"), database);
    try (final var opened = Databases.openXmlDatabase(database);
        final var session = opened.beginResourceSession(RESOURCE)) {
      assertEquals(2, importer.importNewVersion(session, write("second.xml", "<l>second</l>"), null));
      assertEquals(3, importer.importNewVersion(session, write("third.xml", "<l>third</l>"), null));
      assertEquals("<l>first</l>", serialize(session, 1));
      assertEquals("<l>second</l>", serialize(session, 2));
      assertEquals("<l>third</l>", serialize(session, 3));
    }
  }

  @Test
  void anXmlImportThatFailsSaysSoAndCommitsNothing() throws IOException {
    final Path database = directory.resolve("database");
    new FMSEImport().shredder(write("stored.xml", "<l><p>alpha</p></l>"), database);
    final Path broken = write("broken-xml-of-the-import-test.xml", "<l><p>alpha</p><p>beta</l>");
    final Set<Path> temporaryBefore = temporaryFilesOf(broken);

    final FMSEImport importer = new FMSEImport();
    final QNm idName = new QNm("id");
    assertThrows(RuntimeException.class, () -> importer.xmlDataImport(database, broken, idName));

    try (final var opened = Databases.openXmlDatabase(database);
        final var session = opened.beginResourceSession(RESOURCE)) {
      assertEquals(1, session.getMostRecentRevisionNumber());
      assertEquals("<l><p>alpha</p></l>", serialize(session, 1));
    }
    assertEquals(temporaryBefore, temporaryFilesOf(broken));
  }

  @Test
  void aJsonImportThatFailsSaysSoAndCommitsNothing() throws IOException {
    final Path database = directory.resolve("database");
    new JsonFMSEImport().shredder(write("stored.json", "[1,2]"), database);
    final Path broken = write("broken-json-of-the-import-test.json", "[1,2,{\"a\":");
    final Set<Path> temporaryBefore = temporaryFilesOf(broken);

    final JsonFMSEImport importer = new JsonFMSEImport();
    assertThrows(RuntimeException.class, () -> importer.jsonDataImport(database, broken));

    try (final var opened = Databases.openJsonDatabase(database);
        final var session = opened.beginResourceSession(RESOURCE)) {
      assertEquals(1, session.getMostRecentRevisionNumber());
      assertEquals("[1,2]", serialize(session));
    }
    assertEquals(temporaryBefore, temporaryFilesOf(broken));
  }

  private static Set<Path> temporaryFilesOf(final Path document) throws IOException {
    try (final Stream<Path> files = Files.list(Path.of(System.getProperty("java.io.tmpdir")))) {
      return files.filter(file -> file.getFileName().toString().startsWith(document.getFileName().toString()))
                  .collect(Collectors.toSet());
    }
  }

  private Path write(final String name, final String content) throws IOException {
    return Files.writeString(directory.resolve(name), content);
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String serialize(final JsonResourceSession session) {
    final StringWriter out = new StringWriter();
    new JsonSerializer.Builder(session, out).build().call();
    return out.toString();
  }
}
