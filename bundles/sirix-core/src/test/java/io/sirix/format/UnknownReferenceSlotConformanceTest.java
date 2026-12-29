/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.io.StorageType;
import io.sirix.page.NamePage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A store of a later release whose revision roots hold a reference in a slot that 1.0 does not know
 * is refused wherever such a root is read, and no tool drops the slot (FMT-227).
 */
@Verifies("FMT-227")
class UnknownReferenceSlotConformanceTest {

  private static final String RESOURCE = "r";
  private static final int NEWEST = 3;
  /** The highest slot that the two-byte length of the slot bitmap can name. */
  private static final int LAST_POSSIBLE_SLOT = Short.MAX_VALUE * Byte.SIZE - 1;

  @TempDir
  Path directory;

  private Path database;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Three revisions; the root of the newest one holds a reference in {@code slot}. */
  private void createLaterStore(final StorageType storage, final int slot) throws IOException {
    database = directory.resolve("written");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storage).build());
      try (final JsonResourceSession session = opened.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        for (int revision = 2; revision <= NEWEST; revision++) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertNumberValueAsFirstChild(revision);
            if (revision == NEWEST) {
              final RevisionRootPage root = writer.getStorageEngineWriter().getActualRevisionRootPage();
              final PageReference path = root.getPathPageReference();
              final PageReference unknown = root.getOrCreateReference(slot);
              unknown.setKey(path.getKey());
              unknown.setHash(path.getHashAsLong());
            }
            writer.commit();
          }
        }
      }
    }
    Databases.clearGlobalCaches();
    // The writer of this version cannot read its own root again and asks for a recovery of the resource
    // at this path. A later release would not have done so.
    Files.deleteIfExists(marker());
    database = Files.move(database, directory.resolve("database"));
    Databases.openJsonDatabase(database).close(); // gives the moved database an ID of its own
  }

  private Path marker() {
    return resource().resolve(ResourceConfiguration.ResourcePaths.TRANSACTION_INTENT_LOG.getPath()).resolve(".commit");
  }

  private Path resource() {
    return database.resolve("resources").resolve(RESOURCE);
  }

  /**
   * Every file but the lock of the database, which each open writes anew and which is no stored data.
   */
  private static Map<String, byte[]> files(final Path root) throws IOException {
    final Map<String, byte[]> files = new TreeMap<>();
    try (final Stream<Path> paths = Files.walk(root)) {
      for (final Path path : paths.filter(Files::isRegularFile).filter(file -> !file.endsWith(".lock")).toList()) {
        files.put(root.relativize(path).toString(), Files.readAllBytes(path));
      }
    }
    return files;
  }

  private static void assertUnchanged(final Map<String, byte[]> before, final Path root, final String what)
      throws IOException {
    final Map<String, byte[]> after = files(root);
    assertEquals(before.keySet(), after.keySet(), what);
    before.forEach((name, bytes) -> assertArrayEquals(bytes, after.get(name), what + ": " + name));
  }

  private void assertRefused(final int slot, final String what, final Executable read) {
    Databases.clearGlobalCaches();
    final Throwable refusal = assertThrows(RuntimeException.class, read, what);
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = refusal; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    assertTrue(messages.toString().contains("Unknown reference slot " + slot + " "), what + ": " + messages);
  }

  private void withSession(final SessionAction action) {
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        final JsonResourceSession session = opened.beginResourceSession(RESOURCE)) {
      action.run(session);
    }
  }

  @FunctionalInterface
  private interface SessionAction {
    void run(JsonResourceSession session);
  }

  private static String export(final JsonResourceSession session, final int... revisions) {
    final StringWriter text = new StringWriter();
    JsonSerializer.newBuilder(session, text, revisions).build().call();
    return text.toString();
  }

  @ParameterizedTest(name = "{0}, slot {1}")
  @CsvSource({"FILE_CHANNEL, 15", "FILE_CHANNEL, 16", "FILE_CHANNEL, 262135", "MEMORY_MAPPED, 15", "MEMORY_MAPPED, 16",
      "MEMORY_MAPPED, 262135"})
  @DisplayName("every route refuses a revision root with a reference in an unknown slot, and changes no byte")
  void everyRouteRefusesAnUnknownSlot(final StorageType storage, final int slot) throws IOException {
    assertTrue(slot <= LAST_POSSIBLE_SLOT);
    createLaterStore(storage, slot);
    final Map<String, byte[]> stored = files(database);

    withSession(session -> assertRefused(slot, "open by number", () -> session.beginNodeReadOnlyTrx(NEWEST).close()));
    withSession(session -> assertRefused(slot, "export", () -> export(session, NEWEST)));
    withSession(session -> assertRefused(slot, "storage reader", () -> {
      try (final Reader reader = storage.getInstance(session.getResourceConfig()).createReader()) {
        reader.readRevisionRootPage(NEWEST, session.getResourceConfig());
      }
    }));
    withSession(session -> assertRefused(slot, "newest revision", () -> session.beginNodeReadOnlyTrx().close()));
    withSession(session -> assertRefused(slot, "export of all revisions", () -> export(session, 1, 2, NEWEST)));
    withSession(session -> assertRefused(slot, "writer", () -> session.beginNodeTrx().close()));
    withSession(session -> assertRefused(slot, "page reader", () -> session.beginStorageEngineReader(NEWEST).close()));
    assertRefused(slot, "backup", () -> BackupManager.backupDatabase(database, directory.resolve("backup")));
    assertUnchanged(stored, database, "refusals");

    withSession(session -> {
      assertEquals("[1]", export(session, 1), "a revision without the slot still reads");
      assertEquals("[2,1]", export(session, 2), "a revision without the slot still reads");
    });
    assertUnchanged(stored, database, "reading the earlier revisions");
  }

  @ParameterizedTest(name = "{0}, slot {1}")
  @CsvSource({"FILE_CHANNEL, 15", "FILE_CHANNEL, 262135", "MEMORY_MAPPED, 16"})
  @DisplayName("the recovery of an interrupted commit refuses an unknown slot and truncates nothing")
  void recoveryRefusesAnUnknownSlot(final StorageType storage, final int slot) throws IOException {
    createLaterStore(storage, slot);
    Files.createFile(marker());
    // What an interrupted commit left behind the last one: a recovery cuts it off.
    Files.write(resource().resolve("data").resolve("sirix.data"), new byte[4096], StandardOpenOption.APPEND);
    final Map<String, byte[]> stored = files(database);
    withSession(session -> assertRefused(slot, "writer with a marker", () -> session.beginNodeTrx().close()));
    assertUnchanged(stored, database, "refused recovery");
    withSession(session -> assertRefused(slot, "second attempt", () -> session.beginNodeTrx().close()));
    assertUnchanged(stored, database, "second refused recovery");
  }

  @Test
  @DisplayName("a restore refuses a copy whose newest revision root has an unknown slot")
  void restoreRefusesAnUnknownSlot() throws IOException {
    createLaterStore(StorageType.FILE_CHANNEL, 15);
    // A later release made this copy: its files are those of the store.
    final Path backup = directory.resolve("backup");
    try (final Stream<Path> paths = Files.walk(database)) {
      for (final Path path : paths.toList()) {
        final Path copy = backup.resolve(database.relativize(path).toString());
        if (Files.isDirectory(path)) {
          Files.createDirectories(copy);
        } else if (!path.endsWith(".lock")) {
          Files.copy(path, copy);
        }
      }
    }
    final Map<String, byte[]> stored = files(backup);
    assertRefused(15, "restore", () -> BackupManager.restoreDatabase(backup, directory.resolve("restored")));
    assertUnchanged(stored, backup, "the copy");
  }

  @Test
  @DisplayName("every index type and page kind that 1.0 does not assign is refused")
  void everyUnassignedIdentifierIsRefused() {
    final Set<Integer> indexTypes = new HashSet<>();
    Arrays.stream(IndexType.values()).forEach(type -> indexTypes.add((int) type.getID()));
    final Set<Integer> pageKinds = new HashSet<>();
    Arrays.stream(PageKind.values()).forEach(kind -> pageKinds.add((int) kind.getID()));
    assertUnassignedRefused(indexTypes, id -> IndexType.getType((byte) id), "IndexType");
    assertUnassignedRefused(pageKinds, id -> PageKind.getKind((byte) id), "PageKind");
  }

  @Test
  @DisplayName("the dictionaries of a name page are 0 to 2 for JSON and 0 to 5 for XML, and no further one")
  void theDictionariesOfTheNamePageAreClosed() {
    for (int slot = 0; slot < Constants.INP_REFERENCE_COUNT; slot++) {
      assertEquals(slot <= 2, NamePage.isNameDictionarySlot(DatabaseType.JSON, slot), "JSON slot " + slot);
      assertEquals(slot <= 5, NamePage.isNameDictionarySlot(DatabaseType.XML, slot), "XML slot " + slot);
    }
  }

  private static void assertUnassignedRefused(final Set<Integer> assigned, final IntFunction<Object> lookup,
      final String registry) {
    for (int id = Byte.MIN_VALUE; id <= Byte.MAX_VALUE; id++) {
      if (!assigned.contains(id)) {
        final int unassigned = id;
        final String message =
            assertThrows(IllegalStateException.class, () -> lookup.apply(unassigned), registry + " " + id).getMessage();
        assertTrue(message.startsWith("Unknown " + registry + " id: " + id), message);
      }
    }
  }
}
