package io.sirix.access;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.brackit.query.util.path.PathParser;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.TextFileChecksum;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CONF-114: the text files of a store end with the checksum of everything before it. */
@Verifies("CONF-114")
final class TextFileChecksumConformanceTest {

  private static final Path FILE = Path.of("some", "file");

  private static final String RESOURCE = "records";

  @TempDir
  Path temporary;

  private Path database;

  @BeforeEach
  void createStore() {
    database = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(new ResourceConfiguration.Builder(RESOURCE).validTimePaths("from", "größe").build());
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"größe\":1}]"), JsonNodeTrx.Commit.NO);
        final IndexDef definition =
            IndexDefs.createPathIdxDef(Set.of(parse("/[]/größe", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition), writer);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** The digits were computed with the reference implementation of XXH3, not with this product. */
  @Test
  @DisplayName("files made by hand from the table are what the writer emits and what the reader accepts")
  void handMadeFiles() {
    assertJson("{\"a\":1}", "{\"a\":1,\"checksum\":\"72320ca0186ede72\"}");
    assertJson("{\"größe\":\"ä\"}", "{\"größe\":\"ä\",\"checksum\":\"0f63639755f46c28\"}");
    final byte[] document = utf8("<indexes/>");
    final byte[] file = utf8("<indexes/><?checksum a5fd043047e4dfe1?>");
    assertArrayEquals(file, TextFileChecksum.sealXml(document));
    assertArrayEquals(document, TextFileChecksum.openXml(file, FILE));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "}", "{}", "{ }", "{   }", "[1]", "{\"a\":1} "})
  @DisplayName("the checksum is a further member, so a text without a member is refused and not written")
  void textWithoutAMember(final String text) {
    assertThrows(IllegalArgumentException.class, () -> TextFileChecksum.sealJson(text));
  }

  @Test
  @DisplayName("the shortest object with a member is sealed")
  void shortestObject() {
    assertEquals("{\"\":0}", TextFileChecksum.openJson(TextFileChecksum.sealJson("{\"\":0}"), FILE));
  }

  private static void assertJson(final String object, final String file) {
    assertArrayEquals(utf8(file), TextFileChecksum.sealJson(object));
    assertEquals(object, TextFileChecksum.openJson(utf8(file), FILE));
  }

  @Test
  @DisplayName("the three files of a store end with the XXH3-64 of the bytes before it")
  void filesOfAStore() throws IOException {
    assertEndsWithChecksum(settingsFile(), ",\"checksum\":\"", "\"}");
    assertEndsWithChecksum(databaseFile(), ",\"checksum\":\"", "\"}");
    assertEndsWithChecksum(catalogueFile(), "<?checksum ", "?>");
    assertTrue(Files.readString(settingsFile(), StandardCharsets.UTF_8).contains("größe"));
    assertTrue(Files.readString(catalogueFile(), StandardCharsets.UTF_8).contains("größe"));
  }

  private static void assertEndsWithChecksum(final Path file, final String before, final String after)
      throws IOException {
    final byte[] content = Files.readAllBytes(file);
    final int length = content.length - before.length() - 16 - after.length();
    final String digits = String.format("%016x", LongHashFunction.xx3().hashBytes(content, 0, length));
    assertEquals(before + digits + after, new String(content, length, content.length - length, StandardCharsets.UTF_8),
        file.toString());
  }

  @Test
  @DisplayName("every flipped bit and every shortened length of the resource settings is refused")
  void damagedResourceSettings() throws IOException {
    ResourceConfiguration.deserialize(resource());
    assertEveryDamageRefused(settingsFile(), () -> ResourceConfiguration.deserialize(resource()));
  }

  @Test
  @DisplayName("every flipped bit and every shortened length of the database settings is refused")
  void damagedDatabaseSettings() throws IOException {
    DatabaseConfiguration.deserializeForTool(database);
    assertEveryDamageRefused(databaseFile(), () -> DatabaseConfiguration.deserializeForTool(database));
  }

  @Test
  @DisplayName("every flipped bit and every shortened length of an index catalogue is refused")
  void damagedCatalogue() throws IOException {
    final Path file = catalogueFile();
    assertEveryDamageRefused(file, () -> TextFileChecksum.openXml(Files.readAllBytes(file), file));
  }

  @Test
  @DisplayName("a store with a damaged catalogue refuses the revision that needs it, and leaves the file alone")
  void damagedCatalogueIsNotOpened() throws IOException {
    final String text = Files.readString(catalogueFile(), StandardCharsets.UTF_8);
    final byte[] damaged = utf8(text.replace("id=\"0\"", "id=\"1\""));
    Files.write(catalogueFile(), damaged);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      // Either call may be the one that reads the catalogue, so both stay in the lambda.
      final SirixIOException refusal =
          assertThrows(SirixIOException.class, () -> session.getRtxIndexController(1).getIndexes());
      assertTrue(messages(refusal).contains("1.xml"), messages(refusal));
      assertTrue(messages(refusal).contains("checksum"), messages(refusal));
    }
    assertArrayEquals(damaged, Files.readAllBytes(catalogueFile()));
  }

  @Test
  @DisplayName("text behind the checksum, a member behind it and an upper-case digit are refused")
  void nothingFollowsTheChecksum() {
    final String file = new String(TextFileChecksum.sealJson("{\"a\":10}"), StandardCharsets.UTF_8);
    for (final String changed : new String[] {file + "\n", file + " ",
        file.substring(0, file.length() - 1) + ",\"b\":1}",
        file.substring(0, 21) + file.substring(21).toUpperCase(Locale.ROOT), "{\"a\":10}", "{}", ""}) {
      final var utf8Value = utf8(changed);
      assertThrows(SirixIOException.class, () -> TextFileChecksum.openJson(utf8Value, FILE), changed);
    }
  }

  @Test
  @DisplayName("a checksum with nothing before it is no file of a store")
  void nothingStandsBeforeTheChecksum() {
    final byte[] checksumAlone = TextFileChecksum.sealXml(new byte[0]);
    final var pathValue = Path.of("1.xml");
    assertThrows(SirixIOException.class, () -> TextFileChecksum.openXml(checksumAlone, pathValue));
  }

  @Test
  @DisplayName("settings of another format are refused for their version, whether or not they end as ours do")
  void anotherFormatIsNamedBeforeTheChecksum() throws IOException {
    final Path file = resource().resolve("ressetting.obj");
    final String settings = Files.readString(file);
    final String foreign = settings.replace("\"binaryEncoding\":\"V0\"", "\"binaryEncoding\":\"V7\"");
    assertNotEquals(settings, foreign);
    final String unsealed = foreign.substring(0, foreign.indexOf(",\"checksum\"")) + '}';
    final String otherOrder =
        new String(TextFileChecksum.sealJson("{\"later\":[{}]," + unsealed.substring(1)), StandardCharsets.UTF_8);
    for (final String content : new String[] {foreign, unsealed, otherOrder}) {
      Files.writeString(file, content);
      final var resourceValue = resource();
      final UnsupportedFormatVersionException refusal =
          assertThrows(UnsupportedFormatVersionException.class, () -> ResourceConfiguration.deserialize(resourceValue));
      assertTrue(refusal.getMessage().contains("V7"), refusal.getMessage());
      assertEquals(content, Files.readString(file));
    }
  }

  @Test
  @DisplayName("the switch that turns page checksums off does not turn this one off")
  void pageChecksumSwitchDoesNotMatter() throws IOException {
    final JsonObject settings = JsonParser.parseString(Files.readString(settingsFile())).getAsJsonObject();
    settings.addProperty("verifyChecksumsOnRead", false);
    StoreTextFiles.writeSettings(settingsFile(), settings.toString());
    ResourceConfiguration.deserialize(resource());
    assertEveryDamageRefused(settingsFile(), () -> ResourceConfiguration.deserialize(resource()));
  }

  @Test
  @DisplayName("a rewrite of one member leaves a file whose checksum holds")
  void rewritesKeepTheChecksum() throws IOException {
    final byte[] before = Files.readAllBytes(settingsFile());
    ResourceConfiguration.publishRequirePreconditions(resource(), true);
    assertEndsWithChecksum(settingsFile(), ",\"checksum\":\"", "\"}");
    assertTrue(ResourceConfiguration.deserialize(resource()).requiresPreconditions());
    ResourceConfiguration.publishRequirePreconditions(resource(), false);
    assertArrayEquals(before, Files.readAllBytes(settingsFile()));
  }

  private static void assertEveryDamageRefused(final Path file, final Executable read) throws IOException {
    final byte[] intact = Files.readAllBytes(file);
    final byte[] changed = intact.clone();
    for (int bit = 0; bit < intact.length * 8; bit++) {
      changed[bit >>> 3] ^= (byte) (1 << (bit & 7));
      Files.write(file, changed);
      final int damaged = bit;
      final RuntimeException refusal =
          assertThrows(RuntimeException.class, read, () -> "bit " + (damaged & 7) + " of byte " + (damaged >>> 3));
      assertTrue(messages(refusal).contains(file.toString()), () -> "bit " + damaged + ": " + messages(refusal));
      changed[bit >>> 3] = intact[bit >>> 3];
    }
    for (int length = 0; length < intact.length; length++) {
      Files.write(file, Arrays.copyOf(intact, length));
      final int shortened = length;
      assertThrows(RuntimeException.class, read, () -> "length " + shortened);
    }
    Files.write(file, intact);
  }

  private static String messages(final Throwable failure) {
    final StringBuilder text = new StringBuilder();
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      text.append(cause.getMessage()).append('\n');
    }
    return text.toString();
  }

  private static byte[] utf8(final String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private Path resource() {
    return database.resolve("resources").resolve(RESOURCE);
  }

  private Path settingsFile() {
    return resource().resolve("ressetting.obj");
  }

  private Path databaseFile() {
    return database.resolve("dbsetting.obj");
  }

  private Path catalogueFile() {
    return resource().resolve("indexes").resolve("1.xml");
  }
}
