package io.sirix.access;

import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CONF-103: dbsetting.obj holds five members in their order and nothing else. */
@Verifies("CONF-103")
final class DatabaseSettingsFormConformanceTest {

  private static final List<String> MEMBERS =
      List.of("\"ID\":3", "\"databaseId\":17", "\"databaseType\":\"JSON\"", "\"maxSegmentAllocationSize\":4096");

  private static final List<String> NAMES = List.of("ID", "databaseId", "databaseType", "maxSegmentAllocationSize");

  @TempDir
  Path database;

  private Path file;

  @BeforeEach
  void setUp() {
    file = database.resolve("dbsetting.obj");
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a file made by hand is read, and written again with the same bytes")
  void handMadeFile() throws IOException {
    write(MEMBERS);
    final byte[] written = Files.readAllBytes(file);
    final DatabaseConfiguration read = DatabaseConfiguration.deserialize(database);
    assertEquals(3, read.getMaxResourceID());
    assertEquals(17, read.getDatabaseId());
    assertEquals(DatabaseType.JSON, read.getDatabaseType());
    assertEquals(4096, read.getMaxSegmentAllocationSize());
    DatabaseConfiguration.serialize(read);
    assertArrayEquals(written, Files.readAllBytes(file));
  }

  @Test
  @DisplayName("each missing, renamed and misplaced member is refused with its name")
  void missingRenamedAndMisplacedMembers() throws IOException {
    for (int index = 0; index < MEMBERS.size(); index++) {
      final List<String> missing = new ArrayList<>(MEMBERS);
      missing.remove(index);
      assertRefused(missing, NAMES.get(index));

      final List<String> renamed = new ArrayList<>(MEMBERS);
      renamed.set(index, renamed.get(index).replaceFirst("\"", "\"x"));
      assertRefused(renamed, NAMES.get(index));

      final List<String> last = new ArrayList<>(missing);
      last.add(MEMBERS.get(index));
      if (index < MEMBERS.size() - 1) {
        assertRefused(last, NAMES.get(index));
      }
    }
  }

  @Test
  @DisplayName("a member behind the last one is refused with its name")
  void unknownMember() throws IOException {
    final List<String> more = new ArrayList<>(MEMBERS);
    more.add("\"laterSetting\":true");
    assertRefused(more, "laterSetting");
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"databaseType\":\"json\"", "\"databaseType\":\"CSV\"", "\"databaseType\":\"\""})
  void unknownDatabaseTypes(final String member) throws IOException {
    final List<String> members = new ArrayList<>(MEMBERS);
    members.set(2, member);
    assertRefused(members, "databaseType");
  }

  @ParameterizedTest
  @ValueSource(strings = {"0;\"ID\":\"x\"", "0;\"ID\":{}", "0;\"ID\":null", "1;\"databaseId\":true",
      "2;\"databaseType\":[]", "3;\"maxSegmentAllocationSize\":\"big\""})
  void valuesOfTheWrongKind(final String change) throws IOException {
    final List<String> members = new ArrayList<>(MEMBERS);
    final int index = change.charAt(0) - '0';
    members.set(index, change.substring(2));
    assertRefused(members, NAMES.get(index));
  }

  private void assertRefused(final List<String> members, final String named) throws IOException {
    write(members);
    final byte[] before = Files.readAllBytes(file);
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> DatabaseConfiguration.deserialize(database), members.toString());
    assertTrue(refusal.getMessage().contains(file.getFileName().toString()), refusal.getMessage());
    assertTrue(refusal.getMessage().contains(named), refusal.getMessage());
    assertArrayEquals(before, Files.readAllBytes(file));
  }

  private void write(final List<String> members) throws IOException {
    StoreTextFiles.writeSettings(file, '{' + String.join(",", members) + '}');
    Databases.clearGlobalCaches();
  }
}
