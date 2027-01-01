/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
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
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-111 (supported hash kinds) on the sirix-core surfaces: the persisted {@code hashKind} domain
 * NONE and ROLLING, its creation default, refusal of POSTORDER and unknown values on read, and the
 * {@code sirix.hashType} process property in clean subprocesses. The store builders,
 * {@code jn:store}/{@code xn:store} options, the query stores' legacy {@code hashType} override,
 * REST creation (REST-216) and the CLI commands are tested in their own modules.
 *
 * <p>
 * Written from {@code spec/CONF-configuration.md} alone, before POSTORDER's removal (CONV-103). The
 * test never names {@code HashType.POSTORDER} in code: the constant disappears with the
 * implementation, and the refusals must hold for its spelling. Planned at descendant-count step 1
 * ({@link CountSteps#HASH_KINDS}).
 */
final class HashKindConfigurationConformanceTest {

  private static final String SUPPORTED = "NONE and ROLLING";

  @TempDir
  Path temporary;

  private static Path settingsFile(final Path database) {
    return database.resolve("resources").resolve(CountModel.RESOURCE).resolve("ressetting.obj");
  }

  private static ResourceConfiguration configuration(final HashType kind) {
    return ResourceConfiguration.newBuilder(CountModel.RESOURCE)
                                .hashType(kind)
                                .storageType(StorageType.FILE_CHANNEL)
                                .build();
  }

  static Stream<Arguments> modelsAndKinds() {
    return Stream.of(CountModel.values())
                 .flatMap(model -> Stream.of(HashType.NONE, HashType.ROLLING).map(kind -> Arguments.of(model, kind)));
  }

  @ParameterizedTest
  @MethodSource("modelsAndKinds")
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: NONE and ROLLING are created, serialized and reopened cold with their persisted choice")
  void supportedKindsRoundTrip(final CountModel model, final HashType kind) throws Exception {
    final Path database = model.create(temporary, configuration(kind));
    final JsonObject persisted = JsonParser.parseString(Files.readString(settingsFile(database))).getAsJsonObject();
    assertEquals(kind.name(), persisted.get("hashKind").getAsString());
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertEquals(kind, session.getResourceConfig().hashType, "reopen MUST use the persisted kind");
    }
    assertEquals(kind, ResourceConfiguration.deserialize(settingsFile(database).getParent()).hashType);
  }

  @ParameterizedTest
  @ValueSource(strings = {"POSTORDER", "postorder", "SHA256", ""})
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: a settings document carrying POSTORDER or an unknown kind is refused, bytes unchanged")
  void unsupportedPersistedKindIsRefusedWithoutRewriting(final String value) throws Exception {
    final Path database = CountModel.JSON.create(temporary, configuration(HashType.NONE));
    final Path file = settingsFile(database);
    final JsonObject settings = JsonParser.parseString(Files.readString(file)).getAsJsonObject();
    settings.addProperty("hashKind", value);
    StoreTextFiles.writeSettings(file, settings.toString());
    final byte[] before = Files.readAllBytes(file);

    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(file.getParent()));
    assertTrue(refusal.getMessage().contains("hashKind"), "names the member: " + refusal.getMessage());
    assertTrue(
        refusal.getMessage().contains("'" + value + "'") || (!value.isEmpty() && refusal.getMessage().contains(value)),
        "names the rejected value: " + refusal.getMessage());
    assertThrows(RuntimeException.class, () -> {
      try (final Database<?> db = CountModel.JSON.open(database);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
        session.getMostRecentRevisionNumber();
      }
    });
    assertArrayEquals(before, Files.readAllBytes(file), "the document is not rewritten");
  }

  @ParameterizedTest
  @ValueSource(strings = {"POSTORDER", "postorder", "unknown"})
  @CountPlanned(step = CountSteps.HASH_KINDS, value = {"CONF-111", "JAPI-113"})
  @DisplayName("CONF-111: the Java parsing path refuses an unsupported kind naming it and NONE and ROLLING")
  void javaParsingRefusesUnsupportedKinds(final String name) {
    final IllegalArgumentException refusal =
        assertThrows(IllegalArgumentException.class, () -> HashType.fromString(name));
    assertTrue(refusal.getMessage().contains(name), "names the choice: " + refusal.getMessage());
    assertTrue(refusal.getMessage().contains("NONE") && refusal.getMessage().contains("ROLLING"),
        "names the supported kinds " + SUPPORTED + ": " + refusal.getMessage());
  }

  /** Child of the process-property checks: resolves the default and tries to create a resource. */
  public static final class CreateWithProcessDefault {
    public static void main(final String[] arguments) {
      final Path database = Path.of(arguments[0]);
      final String outcome;
      try {
        final ResourceConfiguration configuration =
            ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build();
        Databases.createJsonDatabase(new DatabaseConfiguration(database));
        try (final Database<?> db = Databases.openJsonDatabase(database)) {
          db.createResource(configuration);
        }
        outcome = "created " + configuration.hashType.name();
      } catch (final Throwable refused) {
        final Throwable cause = refused.getCause() != null && refused instanceof ExceptionInInitializerError
            ? refused.getCause()
            : refused;
        final boolean anything = Files.exists(database.resolve("resources").resolve(CountModel.RESOURCE));
        System.out.println(
            "refused " + cause.getClass().getSimpleName() + " created-anything=" + anything + " " + cause.getMessage());
        return;
      }
      System.out.println(outcome);
    }
  }

  static Stream<Arguments> processDefaults() {
    return Stream.of(Arguments.of(List.of(), "created NONE"),
        Arguments.of(List.of("-Dsirix.hashType=NONE"), "created NONE"),
        Arguments.of(List.of("-Dsirix.hashType=ROLLING"), "created ROLLING"));
  }

  @ParameterizedTest
  @MethodSource("processDefaults")
  @CountPlanned(step = CountSteps.HASH_KINDS, value = {"CONF-111", "CONF-104"})
  @DisplayName("CONF-111: in a clean process NONE is the unset default and sirix.hashType keeps its precedence")
  void supportedProcessDefaultsKeepTheirPrecedence(final List<String> properties, final String expected)
      throws Exception {
    assertEquals(expected,
        CountSubprocess.run(temporary, CreateWithProcessDefault.class, properties, temporary.resolve("db").toString()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"POSTORDER", "unknown"})
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: sirix.hashType=POSTORDER or an unknown value fails before creation, never falls back")
  void unsupportedProcessDefaultFailsBeforeCreation(final String value) throws Exception {
    final String outcome = CountSubprocess.run(temporary, CreateWithProcessDefault.class,
        List.of("-Dsirix.hashType=" + value), temporary.resolve("db").toString());
    assertTrue(outcome.startsWith("refused IllegalArgumentException created-anything=false"),
        "an unsupported process choice is refused before any resource exists: " + outcome);
    assertTrue(outcome.contains(value) && outcome.contains("NONE") && outcome.contains("ROLLING"),
        "the refusal names the choice and the supported kinds: " + outcome);
    assertFalse(outcome.startsWith("created"), "no fallback to a default");
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: the builder's unset hash kind is NONE in a process without sirix.hashType")
  void unsetBuilderKindIsNoneWithoutTheProperty(final CountModel model) {
    if (System.getProperty(ResourceConfiguration.HASH_TYPE_PROPERTY) != null) {
      // The clean-subprocess case above owns this verdict when the test JVM sets the property.
      return;
    }
    final Path database = model.create(temporary,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertEquals(HashType.NONE, session.getResourceConfig().hashType);
    }
  }
}
