package io.sirix.access;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.spec.Verifies;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The valid-time paths of an XML resource (CONF-112). */
@Verifies("CONF-112")
final class XmlValidTimePathTest {

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource(quoteCharacter = '"', value = {
      // The four rows of the CONF-112 table.
      "@validFrom, true, \"\", validFrom", "@Q{http://example.org/t}validFrom, true, http://example.org/t, validFrom",
      "validFrom, false, \"\", validFrom", "Q{http://example.org/t}validFrom, false, http://example.org/t, validFrom",
      // Dots and slashes inside the URI belong to the URI; a dot in a name belongs to the name.
      "@Q{http://a.b.c/d/e.f#g}v, true, http://a.b.c/d/e.f#g, v",
      "Q{urn:x:$.y}valid.from, false, urn:x:$.y, valid.from",
      // An empty URI is no namespace; Q alone is a name.
      "@Q{}v, true, \"\", v", "Q{}v, false, \"\", v", "Q, false, \"\", Q", "@Q, true, \"\", Q", "Qv, false, \"\", Qv",
      "_validFrom, false, \"\", _validFrom", "@über-1, true, \"\", über-1"})
  void aPathIsOneStep(final String path, final boolean attribute, final String uri, final String localName) {
    assertEquals(new XmlValidTimePath(attribute, uri, localName), XmlValidTimePath.parse(path));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // Empty, or empty after the parts that are not the name.
      "", "@", "Q{}", "@Q{urn:a}",
      // More than one step.
      "a/b", "@a/b", "a/@b", "/a", "a/", "./a", "Q{urn:a}a/b", "Q{urn:a}a/Q{urn:a}b",
      // Wildcards, predicates, other axes, JSON forms.
      "*", "@*", "Q{urn:a}*", "a[1]", "attribute::a", "$.validFrom", "$",
      // A name that is no NCName: a prefix, a digit first, white space.
      "p:validFrom", "@p:validFrom", "1a", "-a", " a", "a ", "@ a", "a b", "@@a",
      // Braces.
      "Q{urn:a", "Q{urn{a}v", "Q{{}v", "Q{urn}a}v", "{urn:a}v", "Q{urn:a}}v", "@Q{{}}v", "q{urn:a}v"})
  void anyOtherPathIsRefusedByName(final String path) {
    final IllegalArgumentException refused =
        assertThrows(IllegalArgumentException.class, () -> XmlValidTimePath.parse(path));
    assertTrue(refused.getMessage().contains("'" + path + "'"), refused.getMessage());
  }

  @Test
  void aPairIsOfOneKindAndNamesTwoNodes() {
    final XmlValidTimePaths attributes = paths("@validFrom", "@Q{urn:t}validFrom");
    assertEquals(new XmlValidTimePath(true, "", "validFrom"), attributes.from());
    assertEquals(new XmlValidTimePath(true, "urn:t", "validFrom"), attributes.to());
    assertTrue(attributes.attributes());
    assertFalse(paths("from", "to").attributes());

    // Mixed kinds, in both orders, and one node under one or two spellings.
    for (final String[] pair : new String[][] {{"@from", "to"}, {"from", "@to"}, {"@v", "@v"}, {"v", "v"},
        {"@v", "@Q{}v"}, {"Q{}v", "v"}, {"Q{urn:t}v", "Q{urn:t}v"}}) {
      final IllegalArgumentException refused =
          assertThrows(IllegalArgumentException.class, () -> paths(pair[0], pair[1]));
      assertTrue(
          refused.getMessage().contains("'" + pair[0] + "'") && refused.getMessage().contains("'" + pair[1] + "'"),
          refused.getMessage());
    }
  }

  /**
   * CONF-112 has two rules for a pair, and each has its own remedy: the error states the broken one.
   */
  @ParameterizedTest
  @CsvSource({"@from,to,must both select attributes or both select child elements",
      "from,@to,must both select attributes or both select child elements", "@v,@Q{}v,must differ",
      "Q{urn:t}v,Q{urn:t}v,must differ"})
  void aRefusedPairNamesTheRuleItBreaks(final String from, final String to, final String rule) {
    final IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> paths(from, to));
    assertTrue(refused.getMessage().endsWith(rule), refused.getMessage());
  }

  @Test
  void theFirstAndTheSecondPathAreBothChecked() {
    assertTrue(assertThrows(IllegalArgumentException.class, () -> paths("a/b", "@to")).getMessage().contains("'a/b'"));
    assertTrue(assertThrows(IllegalArgumentException.class, () -> paths("@from", "*")).getMessage().contains("'*'"));
  }

  @Test
  void theConventionalPathsOfAnXmlResourceAreAttributes() {
    final ValidTimeConfig conventional = ValidTimeConfig.withConventionalXmlPaths();
    assertEquals("@_validFrom", conventional.getValidFromPath());
    assertEquals("@_validTo", conventional.getValidToPath());
    assertTrue(XmlValidTimePaths.of(conventional).attributes());
    // The JSON convention is unchanged.
    assertEquals(new ValidTimeConfig("_validFrom", "_validTo"), ValidTimeConfig.withConventionalPaths());
  }

  @Test
  void anXmlResourceKeepsItsPathsAcrossAReopen() {
    final Path file = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final String from = "@Q{http://a.b/c}validFrom";
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      assertTrue(database.createResource(configuration("prices", from, "@validTo")));
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file);
        final XmlResourceSession session = database.beginResourceSession("prices")) {
      assertEquals(new ValidTimeConfig(from, "@validTo"), session.getResourceConfig().getValidTimeConfig());
    }
  }

  @ParameterizedTest
  @CsvSource({"$.validFrom,@validTo,$.validFrom", "@validFrom,meta/validTo,meta/validTo", "@validFrom,validTo,validTo",
      "@v,@v,@v"})
  void aRefusedPathLeavesNoXmlResource(final String from, final String to, final String named) {
    final Path file = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      final ResourceConfiguration refusedConfiguration = configuration("prices", from, to);
      final IllegalArgumentException refused =
          assertThrows(IllegalArgumentException.class, () -> database.createResource(refusedConfiguration));
      assertTrue(refused.getMessage().contains("'" + named + "'"), refused.getMessage());
      assertFalse(database.existsResource("prices"));
      assertFalse(Files.exists(file.resolve("resources").resolve("prices")));
      // The name is still free.
      assertTrue(database.createResource(configuration("prices", "@validFrom", "@validTo")));
    }
  }

  @Test
  void aJsonResourceKeepsTheJsonPaths() {
    final Path file = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      assertTrue(database.createResource(configuration("dollar", "$.validFrom", "$.meta.validTo")));
      assertTrue(database.createResource(configuration("plain", "validFrom", "validTo")));
    }
  }

  private static ResourceConfiguration configuration(final String name, final String from, final String to) {
    return ResourceConfiguration.newBuilder(name).validTimePaths(from, to).build();
  }

  private static XmlValidTimePaths paths(final String from, final String to) {
    return XmlValidTimePaths.of(new ValidTimeConfig(from, to));
  }
}
