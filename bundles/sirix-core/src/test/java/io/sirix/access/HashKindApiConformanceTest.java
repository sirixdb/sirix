/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSteps;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-113 (hash-kind API domain): {@code HashType} exposes exactly NONE and ROLLING, clients
 * create and reopen JSON and XML resources with each, {@code HashType.fromString} refuses POSTORDER
 * and unknown names with a message naming the input and both kinds, a refusal leaves an existing
 * resource unchanged, and the stable manifest exposes only the two constants.
 *
 * <p>
 * Written from {@code spec/JAPI-java-api.md} alone, before POSTORDER's removal (CONV-103); planned
 * at descendant-count step 1 ({@link CountSteps#HASH_KINDS}). The constant is never named in code.
 */
final class HashKindApiConformanceTest {

  @TempDir
  Path temporary;

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: the public enum values are exactly NONE and ROLLING")
  void enumValuesAreExactlyNoneAndRolling() {
    assertEquals(Set.of("NONE", "ROLLING"),
        Arrays.stream(HashType.values()).map(Enum::name).collect(Collectors.toSet()));
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: a client selects each supported kind through Builder.hashType and reads it after cold reopen")
  void clientsCreateAndReopenWithEachKind(final CountModel model) throws Exception {
    for (final HashType kind : HashType.values()) {
      final Path directory = Files.createDirectories(temporary.resolve(model + "-" + kind));
      final Path database = model.create(directory,
          ResourceConfiguration.newBuilder(CountModel.RESOURCE)
                               .hashType(kind)
                               .storageType(StorageType.FILE_CHANNEL)
                               .build());
      Databases.clearGlobalCaches();
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        assertEquals(kind, session.getResourceConfig().hashType);
      }
    }
  }

  @Test
  @DisplayName("JAPI-113: the resource builder offers the hash choice under one name, hashType")
  void builderNamesTheChoiceOnce() {
    final Set<String> names = Arrays.stream(ResourceConfiguration.Builder.class.getMethods())
                                    .filter(method -> List.of(method.getParameterTypes()).contains(HashType.class))
                                    .map(Method::getName)
                                    .collect(Collectors.toSet());
    assertEquals(Set.of("hashType"), names);
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-113: the builder and the configuration render the choice under hashType")
  void diagnosticsNameTheChoiceUnderHashType(final HashType kind) {
    final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(CountModel.RESOURCE).hashType(kind);
    for (final String rendering : List.of(builder.toString(), builder.build().toString())) {
      assertTrue(rendering.contains("hashType=" + kind.name()), "names the chosen type under hashType: " + rendering);
      assertFalse(rendering.contains("HashKind"), "offers no second name for the choice: " + rendering);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"NONE", "ROLLING", "none", "rolling"})
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: HashType.fromString returns each supported kind")
  void fromStringReturnsSupportedKinds(final String name) {
    assertEquals(HashType.valueOf(name.toUpperCase(Locale.getDefault())), HashType.fromString(name));
  }

  @ParameterizedTest
  @ValueSource(strings = {"POSTORDER", "PostOrder", "unknown"})
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: fromString refuses POSTORDER and unknown names, naming the input and both supported kinds")
  void fromStringRefusesUnsupportedNames(final String name) {
    final IllegalArgumentException refusal =
        assertThrows(IllegalArgumentException.class, () -> HashType.fromString(name));
    final String message = refusal.getMessage();
    assertTrue(message.contains(name), "names the rejected input: " + message);
    assertTrue(message.contains("NONE") && message.contains("ROLLING"), "names NONE and ROLLING: " + message);
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: a parsing refusal leaves an existing resource unchanged and a supported creation then succeeds")
  void refusalChangesNothingAndASupportedRetrySucceeds(final CountModel model) throws Exception {
    final Path database = model.create(temporary,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
    final Path settings = database.resolve("resources").resolve(CountModel.RESOURCE).resolve("ressetting.obj");
    final byte[] before = Files.readAllBytes(settings);
    assertThrows(IllegalArgumentException.class,
        () -> ResourceConfiguration.newBuilder("second").hashType(HashType.fromString("POSTORDER")).build());
    assertArrayEquals(before, Files.readAllBytes(settings), "the existing resource is unchanged");
    try (final Database<?> db = model.open(database)) {
      assertFalse(db.existsResource("second"), "nothing was created by the refusal");
      assertTrue(db.createResource(ResourceConfiguration.newBuilder("second")
                                                        .hashType(HashType.fromString("ROLLING"))
                                                        .storageType(StorageType.FILE_CHANNEL)
                                                        .build()));
    }
  }

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "JAPI-113")
  @DisplayName("JAPI-113: the stable manifest exposes only the NONE and ROLLING constants")
  void manifestExposesOnlySupportedConstants() throws Exception {
    final Path manifest = repositoryRoot().resolve("spec").resolve("JAPI-stable-api-manifest.md");
    final String text = Files.readString(manifest);
    final Matcher section =
        Pattern.compile("### io\\.sirix\\.access\\.trx\\.node\\.HashType\\R(?s)(.*?)```\\R\\R").matcher(text);
    assertTrue(section.find(), "the manifest lists HashType");
    final Matcher constants = Pattern.compile("\\[stable\\] enum (\\w+)").matcher(section.group(1));
    final Set<String> listed = new TreeSet<>();
    while (constants.find()) {
      listed.add(constants.group(1));
    }
    assertEquals(new TreeSet<>(Set.of("NONE", "ROLLING")), listed);
  }

  static Path repositoryRoot() {
    Path directory = Path.of("").toAbsolutePath();
    while (directory != null && !Files.isDirectory(directory.resolve("spec"))) {
      directory = directory.getParent();
    }
    assertTrue(directory != null, "the test runs inside the repository");
    return directory;
  }
}
