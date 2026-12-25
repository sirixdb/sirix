package io.sirix.access;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.ResourceConfiguration.ResourcePaths;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-109: the optional boolean {@code requirePreconditions} resource setting. It defaults to
 * false and is omitted when false, so a resource that never enables it keeps its settings bytes;
 * reopen uses the persisted value; an explicit rewrite changes it and nothing else; a value that is
 * not a boolean is refused naming the member; and it never binds an embedded Java write. The 428 an
 * enabled resource answers over REST is covered by RequiredPreconditionHttpTest.
 */
final class RequirePreconditionsSettingConformanceTest {

  private static final String RESOURCE = "resource";

  private static final String MEMBER = "requirePreconditions";

  @TempDir
  Path temporary;

  private Path create(final boolean requirePreconditions) {
    final Path database = temporary.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(RESOURCE);
      if (requirePreconditions) {
        builder.requirePreconditions(true);
      }
      assertTrue(db.createResource(builder.build()));
    }
    return database;
  }

  private static Path resource(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE);
  }

  private static Path settingsFile(final Path database) {
    return resource(database).resolve(ResourcePaths.CONFIG_BINARY.getPath());
  }

  private static JsonObject settings(final Path database) throws IOException {
    return JsonParser.parseString(Files.readString(settingsFile(database), StandardCharsets.UTF_8)).getAsJsonObject();
  }

  @Test
  @DisplayName("CONF-109: the default is false and the member is omitted from the settings")
  void defaultIsOffAndOmitted() throws IOException {
    final Path database = create(false);
    assertFalse(ResourceConfiguration.newBuilder(RESOURCE).build().requiresPreconditions());
    assertFalse(settings(database).has(MEMBER), "a resource that never enables it writes no such member");
    assertFalse(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());
  }

  @Test
  @DisplayName("CONF-109: an enabled creation persists true and a reopened resource reads it back")
  void enabledCreationRoundTrips() throws IOException {
    final Path database = create(true);
    final JsonObject settings = settings(database);
    assertTrue(settings.get(MEMBER).getAsJsonPrimitive().isBoolean());
    assertTrue(settings.get(MEMBER).getAsBoolean());
    assertTrue(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());

    // Reopen uses the persisted value, not the default a new configuration would have.
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      assertTrue(session.getResourceConfig().requiresPreconditions());
    }
  }

  @Test
  @DisplayName("CONF-109: a rewrite changes the policy and preserves every other persisted value")
  void rewritePreservesEveryOtherSetting() throws IOException {
    final Path database = create(false);
    final byte[] original = Files.readAllBytes(settingsFile(database));
    final ResourceConfiguration before = ResourceConfiguration.deserialize(resource(database));

    ResourceConfiguration.publishRequirePreconditions(resource(database), true);
    final JsonObject enabled = settings(database);
    assertTrue(enabled.get(MEMBER).getAsBoolean());
    enabled.remove(MEMBER);
    assertEquals(JsonParser.parseString(new String(original, StandardCharsets.UTF_8)), enabled,
        "only the one member was added");
    final ResourceConfiguration after = ResourceConfiguration.deserialize(resource(database));
    assertTrue(after.requiresPreconditions());
    assertEquals(before.getID(), after.getID());
    assertEquals(before.resourceUuid, after.resourceUuid);
    assertEquals(before.getIncarnationId(), after.getIncarnationId(), "a policy rewrite draws no incarnation id");
    assertEquals(before.hashType, after.hashType);
    assertEquals(before.hasDescendantCounts(), after.hasDescendantCounts());

    // Enabling twice is idempotent, and disabling removes the member again.
    ResourceConfiguration.publishRequirePreconditions(resource(database), true);
    assertTrue(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());
    ResourceConfiguration.publishRequirePreconditions(resource(database), false);
    assertFalse(settings(database).has(MEMBER));
    assertArrayEquals(original, Files.readAllBytes(settingsFile(database)),
        "disabled again, the settings are the bytes of a resource that never enabled it");
    ResourceConfiguration.publishRequirePreconditions(resource(database), false);
    assertFalse(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());
  }

  @Test
  @DisplayName("CONF-109: a live configuration adopts the policy it publishes, and reopen keeps it")
  void liveConfigurationAdoptsThePublishedPolicy() {
    final Path database = create(false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      final ResourceConfiguration live = session.getResourceConfig();
      assertFalse(live.requiresPreconditions());
      live.publishRequirePreconditions(true);
      assertTrue(live.requiresPreconditions());
      assertTrue(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());
      live.publishRequirePreconditions(false);
      assertFalse(live.requiresPreconditions());
      live.publishRequirePreconditions(true);
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      assertTrue(session.getResourceConfig().requiresPreconditions());
    }
  }

  @Test
  @DisplayName("CONF-109: an ordinary settings rewrite keeps the persisted policy")
  void serializeRoundTripsThePolicy() throws IOException {
    final Path database = create(true);
    final ResourceConfiguration read = ResourceConfiguration.deserialize(resource(database));
    ResourceConfiguration.serialize(read);
    assertTrue(settings(database).get(MEMBER).getAsBoolean());
    assertTrue(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions());
  }

  @Test
  @DisplayName("CONF-109: a value that is not a boolean, or a duplicate, is refused naming the member")
  void invalidValuesAreRefused() throws IOException {
    final Path database = create(false);
    final String original = Files.readString(settingsFile(database), StandardCharsets.UTF_8);
    final String head = original.substring(0, original.lastIndexOf('}'));
    for (final String value : new String[] {"\"true\"", "1", "null", "{}", "[true]"}) {
      Files.writeString(settingsFile(database), head + ",\"" + MEMBER + "\":" + value + "}", StandardCharsets.UTF_8);
      final SirixIOException refused =
          assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(resource(database)), value);
      assertTrue(refused.getMessage().contains(MEMBER), refused.getMessage());
      // A rewrite validates what it replaces and leaves an invalid document alone.
      final SirixIOException rewrite = assertThrows(SirixIOException.class,
          () -> ResourceConfiguration.publishRequirePreconditions(resource(database), true), value);
      assertTrue(rewrite.getMessage().contains(MEMBER), rewrite.getMessage());
      assertEquals(head + ",\"" + MEMBER + "\":" + value + "}",
          Files.readString(settingsFile(database), StandardCharsets.UTF_8));
    }
    Files.writeString(settingsFile(database), head + ",\"" + MEMBER + "\":true,\"" + MEMBER + "\":true}",
        StandardCharsets.UTF_8);
    final SirixIOException duplicate =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(resource(database)));
    assertTrue(duplicate.getMessage().contains("duplicate settings field '" + MEMBER + "'"), duplicate.getMessage());

    Files.writeString(settingsFile(database), head + ",\"" + MEMBER + "\":false}", StandardCharsets.UTF_8);
    assertFalse(ResourceConfiguration.deserialize(resource(database)).requiresPreconditions(),
        "an explicit false is the boolean it says");
  }

  @Test
  @DisplayName("CONF-109: an embedded Java write carries no precondition and still succeeds")
  void embeddedWritesAreNotBound() {
    final Path database = create(true);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      assertTrue(session.getResourceConfig().requiresPreconditions());
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3]"), JsonNodeTrx.Commit.NO);
      wtx.commit();
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }
}
