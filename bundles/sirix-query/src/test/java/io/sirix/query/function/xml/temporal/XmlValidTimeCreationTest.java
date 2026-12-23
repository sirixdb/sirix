package io.sirix.query.function.xml.temporal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.access.ValidTimeConfig;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The valid-time options of {@code xn:store} and {@code xn:load} (CONF-112). */
@Verifies("CONF-112")
final class XmlValidTimeCreationTest {
  private static final ValidTimeConfig ATTRIBUTES = new ValidTimeConfig("@validFrom", "@validTo");

  @TempDir
  Path directory;

  @Test
  void storeAndLoadPersistThePathsOfEveryResourceTheyCreate() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
    final XmlValidTimeFixture fixture = new XmlValidTimeFixture(directory.resolve("stores"));
    final String options = ",{" + XmlValidTimeFixture.ATTRIBUTES + "})";
    // Into a missing and into an existing database, one node, a sequence and a loaded source.
    fixture.query("xn:store('db','created',<a/>" + options);
    fixture.query("xn:store('db','added',<a/>" + options);
    fixture.query("xn:store('db',(),(<a/>,<b/>)" + options);
    fixture.query("xn:load('db','loaded','" + source.toUri() + "'" + options);
    // A call without the options keeps the store's setting: none.
    fixture.query("xn:store('db','plain',<a/>)");
    fixture.query("xn:store('db','no-convention',<a/>,{'useConventionalValidTime':false()})");

    for (final String resource : resources(fixture)) {
      final ValidTimeConfig expected = resource.equals("plain") || resource.equals("no-convention")
          ? null
          : ATTRIBUTES;
      assertEquals(expected, paths(fixture, resource), resource);
      assertEquals(1, revisions(fixture, resource), resource);
    }
    // created, added, two of the sequence, loaded, plain, no-convention.
    assertEquals(7, resources(fixture).size(), resources(fixture).toString());
  }

  @Test
  void theConventionalPathsAreAttributesAndWinOverExplicitPaths() {
    final XmlValidTimeFixture fixture = new XmlValidTimeFixture(directory.resolve("stores"));
    fixture.query("xn:store('db','a',<a/>,{'useConventionalValidTime':true()})");
    fixture.query("xn:store('db','b',<a/>,{'useConventionalValidTime':'true'," + XmlValidTimeFixture.ATTRIBUTES + "})");
    fixture.query(
        "xn:store('db','c',<a/>,{'useConventionalValidTime':'false'," + XmlValidTimeFixture.ATTRIBUTES + "})");
    assertEquals(new ValidTimeConfig("@_validFrom", "@_validTo"), paths(fixture, "a"));
    assertEquals(new ValidTimeConfig("@_validFrom", "@_validTo"), paths(fixture, "b"));
    assertEquals(ATTRIBUTES, paths(fixture, "c"));
  }

  @Test
  void aBarePathNamesAChildElement() {
    final XmlValidTimeFixture fixture = new XmlValidTimeFixture(directory.resolve("stores"));
    fixture.store("<a/>", XmlValidTimeFixture.CHILDREN);
    assertEquals(new ValidTimeConfig("validFrom", "validTo"), paths(fixture, XmlValidTimeFixture.RESOURCE));
  }

  /** The other options of the call are kept beside the paths. */
  @Test
  void thePathsCombineWithTheOtherOptions() {
    final XmlValidTimeFixture fixture = new XmlValidTimeFixture(directory.resolve("stores"));
    fixture.store("<a/>", XmlValidTimeFixture.ATTRIBUTES + ",'hashType':'ROLLING','commitMessage':'first'");
    try (final var database = Databases.openXmlDatabase(fixture.location().resolve("db"));
        final var session = database.beginResourceSession(XmlValidTimeFixture.RESOURCE)) {
      assertEquals(ATTRIBUTES, session.getResourceConfig().getValidTimeConfig());
      assertEquals("ROLLING", session.getResourceConfig().hashType.name());
      assertEquals("first", session.getHistory().getFirst().getCommitMessage().orElseThrow());
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
      // A path CONF-112 refuses is named.
      "'validFromPath':'$.validFrom','validToPath':'@validTo' | $.validFrom",
      "'validFromPath':'@validFrom','validToPath':'a/b' | a/b",
      "'validFromPath':'','validToPath':'@validTo' | validFromPath", "'validFromPath':'@v','validToPath':'@v' | @v",
      "'validFromPath':'@validFrom','validToPath':'validTo' | validTo",
      // One path without the other.
      "'validFromPath':'@validFrom' | validToPath", "'validToPath':'@validTo' | validFromPath",
      // Values of the wrong kind.
      "'validFromPath':1,'validToPath':'@validTo' | validFromPath",
      "'validFromPath':'@validFrom','validToPath':() | validToPath",
      "'useConventionalValidTime':'yes' | useConventionalValidTime",
      "'useConventionalValidTime':() | useConventionalValidTime",
      "'autoCreateValidTimeIndex':'yes' | autoCreateValidTimeIndex",
      // The index does not exist for XML yet: refused, never ignored.
      "'autoCreateValidTimeIndex':true(),'validFromPath':'@validFrom','validToPath':'@validTo' | autoCreateValidTimeIndex",
      "'autoCreateValidTimeIndex':'true' | autoCreateValidTimeIndex"})
  void aRefusedOptionLeavesNothingBehind(final String options, final String named) throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
    for (final String call : List.of("xn:store('db','refused',<a/>,{" + options + "})",
        "xn:store('db',(),(<a/>,<b/>),{" + options + "})",
        "xn:load('db','refused','" + source.toUri() + "',{" + options + "})")) {
      final XmlValidTimeFixture missing = new XmlValidTimeFixture(Files.createTempDirectory(directory, "missing"));
      final QueryException refused = assertThrows(QueryException.class, () -> missing.query(call), call);
      assertTrue(refused.getMessage().contains(named), refused.getMessage());
      assertFalse(Files.exists(missing.location().resolve("db")), call + " created the database");

      final XmlValidTimeFixture existing = new XmlValidTimeFixture(Files.createTempDirectory(directory, "existing"));
      existing.query("xn:store('db','kept',<a/>)");
      assertThrows(QueryException.class, () -> existing.query(call), call);
      assertEquals(List.of("kept"), resources(existing), call);
    }
  }

  /** {@code false} asks for what this version does, so it is accepted. */
  @Test
  void decliningTheIndexIsAccepted() {
    final XmlValidTimeFixture fixture = new XmlValidTimeFixture(directory.resolve("stores"));
    fixture.store("<a/>", XmlValidTimeFixture.ATTRIBUTES + ",'autoCreateValidTimeIndex':false()");
    assertEquals(ATTRIBUTES, paths(fixture, XmlValidTimeFixture.RESOURCE));
    fixture.query("xn:store('db','plain',<a/>,{'autoCreateValidTimeIndex':'false'})");
    assertNull(paths(fixture, "plain"));
  }

  private static List<String> resources(final XmlValidTimeFixture fixture) {
    try (final var database = Databases.openXmlDatabase(fixture.location().resolve("db"))) {
      return database.listResources().stream().map(path -> path.getFileName().toString()).sorted().toList();
    }
  }

  private static ValidTimeConfig paths(final XmlValidTimeFixture fixture, final String resource) {
    try (final var database = Databases.openXmlDatabase(fixture.location().resolve("db"));
        final var session = database.beginResourceSession(resource)) {
      return session.getResourceConfig().getValidTimeConfig();
    }
  }

  private static int revisions(final XmlValidTimeFixture fixture, final String resource) {
    try (final var database = Databases.openXmlDatabase(fixture.location().resolve("db"));
        final var session = database.beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }
}
