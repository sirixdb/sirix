/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.counts.CountSubprocess;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-110 (descendant-count setting), on the Java surfaces of sirix-core: the builder, the
 * persisted {@code ressetting.obj} member, its refusals on read, its immutability and the absence
 * of a process property. The store builders, {@code jn:store}/{@code xn:store} options, REST
 * creation and the CLI commands carry the same refusal in their own modules' tests (sirix-query,
 * sirix-rest-api, sirix-kotlin-cli).
 *
 * <p>
 * Written from {@code spec/CONF-configuration.md} alone, before the implementation (CONV-103). It
 * is a test of its own and not an extension of the existing settings tests, as the requirement's
 * Verify entry asks. Every test is planned at descendant-count step 2 ({@link CountSteps#COUNTS});
 * members that do not exist yet are bound in {@link CountSeam}.
 */
final class DescendantCountSettingConformanceTest {

  private static final String MEMBER = CountSeam.SETTING;

  @TempDir
  Path temporary;

  private static Path settingsFile(final Path database) {
    return database.resolve("resources").resolve(CountModel.RESOURCE).resolve("ressetting.obj");
  }

  private static JsonObject settings(final Path database) {
    try {
      return JsonParser.parseString(Files.readString(settingsFile(database))).getAsJsonObject();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static List<String> memberOrder(final JsonObject settings) {
    return new ArrayList<>(settings.keySet());
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: default creation persists \"descendantCounts\":true immediately after incarnationId")
  void defaultCreationPersistsTrueAfterIncarnationId(final CountModel model) {
    final Path database = model.create(temporary,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
    final JsonObject settings = settings(database);
    assertTrue(settings.has(MEMBER), "the writer MUST always emit the member");
    assertTrue(settings.get(MEMBER).getAsJsonPrimitive().isBoolean(), "the member is a JSON boolean");
    assertTrue(settings.get(MEMBER).getAsBoolean(), "descendantCounts MUST default to true");
    final List<String> order = memberOrder(settings);
    assertEquals(order.indexOf("incarnationId") + 1, order.indexOf(MEMBER),
        "descendantCounts is persisted immediately after incarnationId: " + order);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertTrue(CountSeam.hasDescendantCounts(session.getResourceConfig()));
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: an explicit false round-trips through serialize, cold reopen and a settings rewrite")
  void explicitFalseRoundTripsAndLeavesEveryOtherFieldUnchanged(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.NO_COUNTS);
    final JsonObject created = settings(database);
    assertTrue(created.has(MEMBER), "the writer MUST emit the member when it is false too");
    assertFalse(created.get(MEMBER).getAsBoolean());
    final byte[] createdBytes = Files.readAllBytes(settingsFile(database));

    final long id;
    final Object uuid;
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final ResourceConfiguration reopened = session.getResourceConfig();
      assertFalse(CountSeam.hasDescendantCounts(reopened), "reopen MUST use the persisted value (CONF-101)");
      id = reopened.getID();
      uuid = reopened.resourceUuid;
    }

    final ResourceConfiguration read = ResourceConfiguration.deserialize(settingsFile(database).getParent());
    assertFalse(CountSeam.hasDescendantCounts(read));
    ResourceConfiguration.serialize(read);
    assertArrayEquals(createdBytes, Files.readAllBytes(settingsFile(database)),
        "a settings rewrite keeps every field, including descendantCounts, unchanged");

    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final ResourceConfiguration again = session.getResourceConfig();
      assertFalse(CountSeam.hasDescendantCounts(again));
      assertEquals(id, again.getID(), "the resource ID is unchanged");
      assertEquals(uuid, again.resourceUuid, "the resource UUID is unchanged");
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = {"CONF-110", "JAPI-112"})
  @DisplayName("CONF-110: ROLLING with descendantCounts false is refused naming both settings, creating nothing")
  void rollingWithoutCountsIsRefusedBeforeAnythingIsCreated(final CountModel model) {
    final Path database = model.create(temporary,
        ResourceConfiguration.newBuilder("other").storageType(StorageType.FILE_CHANNEL).build());
    final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
        () -> CountSeam.builder(CountModel.RESOURCE, false).hashKind(HashType.ROLLING).build());
    assertTrue(refusal.getMessage().contains(MEMBER), "the refusal names descendantCounts: " + refusal.getMessage());
    assertTrue(refusal.getMessage().contains("hashKind") || refusal.getMessage().contains("hashType"),
        "the refusal names the hash setting: " + refusal.getMessage());
    assertFalse(Files.exists(database.resolve("resources").resolve(CountModel.RESOURCE)),
        "no resource directory may be created by a refused combination");
    try (final Database<?> db = model.open(database)) {
      assertFalse(db.existsResource(CountModel.RESOURCE));
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: a ROLLING resource created without the option persists true")
  void rollingWithoutTheOptionPersistsTrue(final CountModel model) {
    final Path database = model.create(temporary,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE)
                             .hashKind(HashType.ROLLING)
                             .storageType(StorageType.FILE_CHANNEL)
                             .build());
    assertTrue(settings(database).get(MEMBER).getAsBoolean(), "hashes require counts; the default is true");
  }

  /** Settings documents CONF-110 refuses on read, as (case, mutation of the member). */
  static Stream<Arguments> refusedDocuments() {
    return Stream.of(Arguments.of("absent"), Arguments.of("duplicated"), Arguments.of("string"), Arguments.of("number"),
        Arguments.of("rolling-with-false"));
  }

  private static String mutate(final String document, final String mutation) {
    final JsonObject parsed = JsonParser.parseString(document).getAsJsonObject();
    switch (mutation) {
      case "absent" -> {
        parsed.remove(MEMBER);
        return parsed.toString();
      }
      case "string" -> {
        parsed.addProperty(MEMBER, "true");
        return parsed.toString();
      }
      case "number" -> {
        parsed.addProperty(MEMBER, 1);
        return parsed.toString();
      }
      case "rolling-with-false" -> {
        parsed.addProperty(MEMBER, false);
        parsed.addProperty("hashKind", HashType.ROLLING.name());
        return parsed.toString();
      }
      case "duplicated" -> {
        // Gson's tree cannot hold a duplicate key, so the duplicate is spliced into the text.
        final String member = "\"" + MEMBER + "\":";
        final int at = document.indexOf(member);
        assertTrue(at >= 0, "the created document carries the member");
        return document.substring(0, at) + member + "true," + document.substring(at);
      }
      default -> throw new IllegalArgumentException(mutation);
    }
  }

  @ParameterizedTest
  @MethodSource("refusedDocuments")
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: an absent, duplicated, string, number or ROLLING+false member is refused, document unchanged")
  void malformedMembersAreRefusedOnReadWithoutRewriting(final String mutation) throws Exception {
    final Path database = CountModel.JSON.create(temporary, CountModel.Settings.COUNTS_NONE);
    final Path file = settingsFile(database);
    final String mutated = mutate(Files.readString(file), mutation);
    Files.writeString(file, mutated);
    final byte[] before = Files.readAllBytes(file);

    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(file.getParent()));
    assertTrue(refusal.getMessage().contains(MEMBER), "the refusal names the member: " + refusal.getMessage());
    assertThrows(RuntimeException.class, () -> {
      try (final Database<?> db = CountModel.JSON.open(database);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
        session.getMostRecentRevisionNumber();
      }
    }, "opening a resource whose document is refused must fail");
    assertArrayEquals(before, Files.readAllBytes(file), "a refused document is never rewritten");
    assertEquals(mutated, new String(Files.readAllBytes(file), StandardCharsets.UTF_8));
  }

  @ParameterizedTest
  @EnumSource(CountModel.Settings.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: no reopen, truncate, revert, backup restore or settings rewrite changes the persisted value")
  void noOperationChangesThePersistedValue(final CountModel.Settings pair) throws Exception {
    for (final CountModel model : CountModel.values()) {
      final Path directory = Files.createDirectories(temporary.resolve(model.name() + "-" + pair.name()));
      final Path database = model.create(directory, pair);
      final boolean expected = pair.counts;
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        for (int revision = 0; revision < 3; revision++) {
          try (final NodeTrx writer = model.writer(session, 0, AfterCommitState.KEEP_OPEN)) {
            if (revision == 0) {
              model.importAsFirstChild(writer, model == CountModel.JSON
                  ? "[1,{\"a\":2}]"
                  : "<r><a/></r>");
            } else {
              CountModel.moveToTopLevel(writer);
              model.importAsFirstChild(writer, model == CountModel.JSON
                  ? "[" + revision + "]"
                  : "<e/>");
            }
            writer.commit();
          }
        }
        try (final NodeTrx writer = model.writer(session, 0, AfterCommitState.KEEP_OPEN)) {
          writer.revertTo(1);
          writer.commit();
        }
        try (final NodeTrx writer = model.writer(session, 0, AfterCommitState.KEEP_OPEN)) {
          writer.truncateTo(2);
        }
      }
      assertEquals(expected, settings(database).get(MEMBER).getAsBoolean(), "after commits, revert and truncate");

      final ResourceConfiguration read = ResourceConfiguration.deserialize(settingsFile(database).getParent());
      ResourceConfiguration.serialize(read);
      assertEquals(expected, settings(database).get(MEMBER).getAsBoolean(), "after a settings rewrite");

      final Path backup = directory.resolve("backup");
      final Path restored = directory.resolve("restored");
      BackupManager.backupDatabase(database, backup);
      BackupManager.restoreDatabase(backup, restored);
      assertEquals(expected, settings(restored).get(MEMBER).getAsBoolean(), "after a backup restore");
      Databases.clearGlobalCaches();
      try (final Database<?> db = model.open(restored); final ResourceSession<?, ?> session = model.session(db)) {
        assertEquals(expected, CountSeam.hasDescendantCounts(session.getResourceConfig()), "after a cold reopen");
      }
    }
  }

  /** The child of the clean-subprocess check: creates a default resource and prints the member. */
  public static final class DefaultInCleanProcess {
    public static void main(final String[] arguments) throws Exception {
      final Path database = Path.of(arguments[0]);
      Databases.createJsonDatabase(new DatabaseConfiguration(database));
      try (final Database<?> db = Databases.openJsonDatabase(database)) {
        db.createResource(
            ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
      }
      final JsonObject persisted = settings(database);
      System.out.println(persisted.get("hashKind").getAsString() + " " + persisted.get(MEMBER));
    }
  }

  static Stream<Arguments> processProperties() {
    return Stream.of(Arguments.of(List.of("-Dsirix.hashType=ROLLING"), "ROLLING true"),
        Arguments.of(List.of("-Dsirix.descendantCounts=false"), "NONE true"),
        Arguments.of(List.of("-DdescendantCounts=false"), "NONE true"),
        Arguments.of(List.of("-Dsirix.counts=false", "-Dsirix.descendantCounts=0"), "NONE true"));
  }

  @ParameterizedTest
  @MethodSource("processProperties")
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: in a clean process the default stays true and no system property changes it")
  void noProcessPropertySelectsTheValue(final List<String> properties, final String expected) throws Exception {
    final Path database = temporary.resolve("clean");
    assertEquals(expected,
        CountSubprocess.run(temporary, DefaultInCleanProcess.class, properties, database.toString()));
  }
}
