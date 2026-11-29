/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSteps;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-111 on the query-store creation surfaces: the {@code hashType} of the
 * {@code BasicJsonDBStore} and {@code BasicXmlDBStore} builders, of the {@code jn:store} and
 * {@code xn:store} options, and of the {@code sirix.hashType} and legacy {@code hashType} process
 * overrides accepts only NONE and ROLLING. POSTORDER and any unknown value MUST be refused with an
 * invalid-argument error naming the choice and the supported kinds, before any database or resource
 * is created, and MUST NOT be replaced by a default. Supported choices keep their existing
 * precedence: an explicit builder or option value over the legacy {@code hashType} property over
 * {@code sirix.hashType} over NONE.
 *
 * <p>
 * Written from {@code spec/CONF-configuration.md} (CONF-111) before the implementation exists
 * (CONV-103); planned until descendant-count step 1 lands ({@link CountSteps}). The builders cannot
 * be handed POSTORDER once the constant is gone, so the builder refusals go through the textual
 * surfaces that still carry it: {@link HashType#fromString}, the query options and the process
 * properties. The process-property cases run in clean subprocesses, because both properties are
 * read once (at class initialization of {@code ResourceConfiguration}, and when a store builder is
 * made).
 */
final class StoreHashKindOptionsConformanceTest {

  private static final String DATABASE = "store-hash-db";

  private static final String RESOURCE = "doc";

  private static final List<String> UNSUPPORTED = List.of("POSTORDER", "postorder", "SHA256");

  @TempDir
  Path directory;

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: HashType exposes exactly NONE and ROLLING, so the store builders accept nothing else")
  void storeBuildersOfferOnlyTheSupportedKinds() {
    assertEquals(List.of("NONE", "ROLLING"), Arrays.stream(HashType.values()).map(Enum::name).sorted().toList());
    for (final HashType kind : HashType.values()) {
      final Path json = directory.resolve("json-" + kind);
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(json).hashType(kind).build()) {
        store.create(DATABASE, RESOURCE, "[1]");
      }
      assertEquals(kind, persistedJson(json, RESOURCE));
      final Path xml = directory.resolve("xml-" + kind);
      try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(xml).hashType(kind).build()) {
        store.create(DATABASE, new DocumentParser("<a/>"));
      }
      assertEquals(kind, persistedXml(xml, "resource1"));
    }
  }

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: the jn:store hashType option refuses POSTORDER and unknown kinds before creating anything")
  void jsonStoreOptionRefusesUnsupportedKinds() {
    for (final String value : UNSUPPORTED) {
      final Path location = directory.resolve("jn-" + value);
      final QueryException refused = assertThrows(QueryException.class, () -> runJson(location,
          "jn:store('" + DATABASE + "','" + RESOURCE + "','[1]',true(),{'hashType':'" + value + "'})"));
      assertNamesChoiceAndDomain(refused.getMessage(), value);
      assertFalse(Files.exists(location.resolve(DATABASE)), "CONF-111: no database is created for " + value);
    }
    final Path supported = directory.resolve("jn-supported");
    runJson(supported, "jn:store('" + DATABASE + "','" + RESOURCE + "','[1]',true(),{'hashType':'ROLLING'})");
    assertEquals(HashType.ROLLING, persistedJson(supported, RESOURCE), "a supported retry succeeds");
  }

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: the xn:store hashType option refuses POSTORDER and unknown kinds before creating anything")
  void xmlStoreOptionRefusesUnsupportedKinds() {
    for (final String value : UNSUPPORTED) {
      final Path location = directory.resolve("xn-" + value);
      final QueryException refused = assertThrows(QueryException.class, () -> runXml(location,
          "xn:store('" + DATABASE + "','" + RESOURCE + "',<a/>,true(),{'hashType':'" + value + "'})"));
      assertNamesChoiceAndDomain(refused.getMessage(), value);
      assertFalse(Files.exists(location.resolve(DATABASE)), "CONF-111: no database is created for " + value);
    }
    final Path supported = directory.resolve("xn-supported");
    runXml(supported, "xn:store('" + DATABASE + "','" + RESOURCE + "',<a/>,true(),{'hashType':'NONE'})");
    assertEquals(HashType.NONE, persistedXml(supported, RESOURCE), "a supported retry succeeds");
  }

  @Test
  @CountPlanned(step = CountSteps.HASH_KINDS, value = "CONF-111")
  @DisplayName("CONF-111: sirix.hashType and the legacy hashType override keep their precedence and refuse unsupported kinds")
  void processPropertiesKeepPrecedenceAndRefuseUnsupportedKinds() throws Exception {
    // Supported values: legacy hashType over sirix.hashType over the NONE default.
    assertEquals("OK NONE NONE", probe("unset", "unset"));
    assertEquals("OK ROLLING ROLLING", probe("ROLLING", "unset"));
    assertEquals("OK NONE NONE", probe("NONE", "unset"));
    assertEquals("OK ROLLING ROLLING", probe("unset", "ROLLING"));
    assertEquals("OK NONE NONE", probe("ROLLING", "NONE"));
    assertEquals("OK ROLLING ROLLING", probe("NONE", "ROLLING"));
    // Unsupported values fail before creation, whichever property carries them; never a default.
    for (final String value : List.of("POSTORDER", "SHA256")) {
      for (final String[] properties : new String[][] {{value, "unset"}, {"unset", value}, {"ROLLING", value},
          {value, "NONE"}}) {
        final String outcome = probe(properties[0], properties[1]);
        assertTrue(outcome.startsWith("REFUSED "), "CONF-111: sirix.hashType=" + properties[0] + ", hashType="
            + properties[1] + " MUST be refused, got " + outcome);
        assertNamesChoiceAndDomain(outcome, value);
        assertTrue(outcome.endsWith(" NOTHING-CREATED"), "CONF-111: refusal before any creation: " + outcome);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Clean subprocess probe
  // ---------------------------------------------------------------------------------------------

  /**
   * Runs {@link #main} in a fresh JVM with the given property values ({@code unset} leaves one out)
   * and returns its single result line.
   */
  private String probe(final String sirixHashType, final String legacyHashType) throws Exception {
    final Path location = Files.createTempDirectory(directory, "probe");
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "--enable-preview",
            "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "-Xmx512m",
            "-Duser.home=" + location, "-Djava.io.tmpdir=" + location));
    if (!sirixHashType.equals("unset")) {
      command.add("-Dsirix.hashType=" + sirixHashType);
    }
    if (!legacyHashType.equals("unset")) {
      command.add("-DhashType=" + legacyHashType);
    }
    final String classpath = System.getProperty("sirix.qry.testClasspath");
    assertTrue(classpath != null, "the sirix-query test task provides sirix.qry.testClasspath");
    command.addAll(List.of("-cp", classpath, StoreHashKindOptionsConformanceTest.class.getName(), location.toString()));
    final Path output = location.resolve("probe.log");
    final ProcessBuilder builder =
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile());
    builder.environment().remove("JAVA_TOOL_OPTIONS");
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.environment().remove("_JAVA_OPTIONS");
    final Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the probe did not terminate");
      final String log = Files.readString(output);
      assertEquals(0, process.exitValue(), log);
      return log.lines()
                .filter(line -> line.startsWith("OK ") || line.startsWith("REFUSED "))
                .reduce((first, second) -> second)
                .orElseThrow(() -> new AssertionError("no probe result in: " + log));
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
        process.waitFor();
      }
    }
  }

  /**
   * Probe body: creates one JSON and one XML resource through default store builders and prints
   * {@code OK <json kind> <xml kind>}, or {@code REFUSED <cause chain> NOTHING-CREATED|CREATED}.
   */
  public static void main(final String[] args) throws IOException {
    final Path location = Path.of(args[0]).resolve("stores");
    try {
      final HashType json;
      final HashType xml;
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location.resolve("json")).build()) {
        store.create(DATABASE, RESOURCE, "[1]");
      }
      json = persistedJson(location.resolve("json"), RESOURCE);
      try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location.resolve("xml")).build()) {
        store.create(DATABASE, new DocumentParser("<a/>"));
      }
      xml = persistedXml(location.resolve("xml"), "resource1");
      System.out.println("OK " + json + " " + xml);
    } catch (final Throwable refusal) {
      final StringWriter chain = new StringWriter();
      try (final PrintWriter writer = new PrintWriter(chain)) {
        for (Throwable cause = refusal; cause != null; cause = cause.getCause()) {
          writer.print(cause.getClass().getSimpleName() + ": " + cause.getMessage() + " | ");
        }
      }
      final boolean created = Files.exists(location.resolve("json").resolve(DATABASE))
          || Files.exists(location.resolve("xml").resolve(DATABASE));
      System.out.println("REFUSED " + chain.toString().replace('\n', ' ') + (created
          ? " CREATED"
          : " NOTHING-CREATED"));
    }
  }

  // ---------------------------------------------------------------------------------------------

  private static void runJson(final Path location, final String query) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private static void runXml(final Path location, final String query) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private static HashType persistedJson(final Path location, final String resource) {
    try (final var database = Databases.openJsonDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(resource)) {
      return session.getResourceConfig().hashType;
    }
  }

  private static HashType persistedXml(final Path location, final String resource) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(resource)) {
      return session.getResourceConfig().hashType;
    }
  }

  private static void assertNamesChoiceAndDomain(final String message, final String value) {
    assertTrue(message.contains(value), "CONF-111: the refusal names the rejected choice " + value + ": " + message);
    assertTrue(message.contains("NONE") && message.contains("ROLLING"),
        "CONF-111: the refusal names the supported kinds NONE and ROLLING: " + message);
  }
}
