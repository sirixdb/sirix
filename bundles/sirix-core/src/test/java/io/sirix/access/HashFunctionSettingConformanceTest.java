package io.sirix.access;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CONF-102: the settings name the hash function of nodes by one spelling, {@code XX3}. */
@Verifies("CONF-102")
final class HashFunctionSettingConformanceTest {

  @TempDir
  Path temporary;

  @Test
  @DisplayName("the written name is XX3, and settings with it open")
  void writtenName() throws IOException {
    final Path database = create();
    assertEquals("XX3", settings(database).get("hashFunction").getAsString());
    Databases.clearGlobalCaches();
    assertEquals(0, latestRevision(database));
  }

  @ParameterizedTest(name = "''{0}''")
  @ValueSource(strings = {"xx3", "Xx3", "XXH3", "XX3 ", " XX3", "XX3_64", "xx3()", "com.openhft.hashing.XXH3$AsLongHashFunction@xx3",
      "XX4", "SHA256", ""})
  @DisplayName("every other text is refused by name, also another spelling, and the file stays as it is")
  void otherNames(final String name) throws IOException {
    final Path database = create();
    final Path file = settingsFile(database);
    final JsonObject settings = settings(database);
    settings.addProperty("hashFunction", name);
    StoreTextFiles.writeSettings(file, settings.toString());
    final byte[] before = Files.readAllBytes(file);
    Databases.clearGlobalCaches();

    final String refusal =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(file.getParent())).getMessage();
    assertTrue(refusal.contains("hashFunction"), refusal);
    assertTrue(refusal.contains("'" + name + "'"), refusal);
    assertTrue(refusal.contains("'XX3'"), refusal);
    assertThrows(RuntimeException.class, () -> latestRevision(database));
    assertArrayEquals(before, Files.readAllBytes(file));
  }

  private Path create() {
    return CountModel.JSON.create(temporary,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
  }

  private static int latestRevision(final Path database) {
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static Path settingsFile(final Path database) {
    return database.resolve("resources").resolve(CountModel.RESOURCE).resolve("ressetting.obj");
  }

  private static JsonObject settings(final Path database) throws IOException {
    return JsonParser.parseString(Files.readString(settingsFile(database))).getAsJsonObject();
  }
}
