/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.trx.node.HashType;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-110 on the query-store creation surfaces: the {@code BasicJsonDBStore} and
 * {@code BasicXmlDBStore} builders and the {@code jn:store} and {@code xn:store} options expose the
 * setting under the name {@code descendantCounts}, default it to true, persist it, refuse a
 * non-boolean option value, and refuse ROLLING combined with {@code false} with an invalid-argument
 * error naming both settings, before any resource is created.
 *
 * <p>
 * Written from {@code spec/CONF-configuration.md} (CONF-110) before the implementation exists
 * (CONV-103); planned until descendant-count step 2 lands ({@link CountSteps}). Every assertion
 * reads the persisted {@code descendantCounts} member of the created resource's
 * {@code ressetting.obj}, not the builder, so it proves what the resource actually got. The builder
 * method {@code descendantCounts(boolean)} does not exist yet and is reached through
 * {@link CountSeam#invoke}.
 */
final class StoreDescendantCountOptionsConformanceTest {

  private static final String DATABASE = "store-counts-db";

  private static final String RESOURCE = "doc";

  @TempDir
  Path directory;

  // ---------------------------------------------------------------------------------------------
  // Store builders
  // ---------------------------------------------------------------------------------------------

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: the JSON store builder defaults descendantCounts to true and persists an explicit false")
  void jsonStoreBuilderDefaultAndExplicitValue() {
    final Path defaulted = directory.resolve("json-default");
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(defaulted).build()) {
      store.create(DATABASE, RESOURCE, "[1]");
    }
    assertEquals(Boolean.TRUE, persisted(defaulted, RESOURCE), "CONF-110: the default is true");

    for (final boolean value : new boolean[] {true, false}) {
      final Path location = directory.resolve("json-" + value);
      try (final BasicJsonDBStore store = jsonBuilder(location, HashType.NONE, value).build()) {
        store.create(DATABASE, RESOURCE, "[1]");
      }
      assertEquals(value, persisted(location, RESOURCE));
    }
    final Path rolling = directory.resolve("json-rolling");
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(rolling).hashType(HashType.ROLLING).build()) {
      store.create(DATABASE, RESOURCE, "[1]");
    }
    assertEquals(Boolean.TRUE, persisted(rolling, RESOURCE), "CONF-110: ROLLING without the option persists true");
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: the XML store builder defaults descendantCounts to true and persists an explicit false")
  void xmlStoreBuilderDefaultAndExplicitValue() {
    final Path defaulted = directory.resolve("xml-default");
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(defaulted).build()) {
      store.create(DATABASE, new DocumentParser("<a/>"));
    }
    assertEquals(Boolean.TRUE, persisted(defaulted, "resource1"), "CONF-110: the default is true");
    for (final boolean value : new boolean[] {true, false}) {
      final Path location = directory.resolve("xml-" + value);
      try (final BasicXmlDBStore store = xmlBuilder(location, HashType.NONE, value).build()) {
        store.create(DATABASE, new DocumentParser("<a/>"));
      }
      assertEquals(value, persisted(location, "resource1"));
    }
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: both store builders refuse ROLLING with descendantCounts false, naming both, creating nothing")
  void storeBuildersRefuseHashesWithoutCounts() {
    final Path json = directory.resolve("json-refused");
    final IllegalArgumentException jsonRefusal = assertThrows(IllegalArgumentException.class, () -> {
      try (final BasicJsonDBStore store = jsonBuilder(json, HashType.ROLLING, false).build()) {
        store.create(DATABASE, RESOURCE, "[1]");
      }
    });
    assertNamesBoth(jsonRefusal.getMessage());
    assertNoResource(json, RESOURCE);

    final Path xml = directory.resolve("xml-refused");
    final IllegalArgumentException xmlRefusal = assertThrows(IllegalArgumentException.class, () -> {
      try (final BasicXmlDBStore store = xmlBuilder(xml, HashType.ROLLING, false).build()) {
        store.create(DATABASE, new DocumentParser("<a/>"));
      }
    });
    assertNamesBoth(xmlRefusal.getMessage());
    assertNoResource(xml, "resource1");
  }

  // ---------------------------------------------------------------------------------------------
  // jn:store / xn:store options
  // ---------------------------------------------------------------------------------------------

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: the jn:store option descendantCounts is a boolean, defaults to true and is persisted")
  void jsonStoreOptionIsPersisted() {
    final Path location = directory.resolve("jn-store");
    runJson(location, "jn:store('" + DATABASE + "','plain','[1]')");
    runJson(location, "jn:store('" + DATABASE + "','on','[1]',false(),{'descendantCounts':true()})");
    runJson(location, "jn:store('" + DATABASE + "','off','[1]',false(),{'descendantCounts':false()})");
    assertEquals(Boolean.TRUE, persisted(location, "plain"), "CONF-110: the option defaults to true");
    assertEquals(Boolean.TRUE, persisted(location, "on"));
    assertEquals(Boolean.FALSE, persisted(location, "off"));
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: the jn:store option refuses non-boolean values and ROLLING with false, creating nothing")
  void jsonStoreOptionRefusals() {
    final Path location = directory.resolve("jn-store-refused");
    runJson(location, "jn:store('" + DATABASE + "','seed','[1]')");
    for (final String value : List.of("'false'", "'true'", "0", "1", "()")) {
      final String name = "r" + Math.abs(value.hashCode());
      final QueryException refused = assertThrows(QueryException.class,
          () -> runJson(location,
              "jn:store('" + DATABASE + "','" + name + "','[1]',false(),{'descendantCounts':" + value + "})"),
          "CONF-110: the option value MUST be the boolean, not " + value);
      assertTrue(refused.getMessage().contains(CountSeam.SETTING), refused.getMessage());
      assertNoResource(location, name);
    }
    final QueryException combined = assertThrows(QueryException.class, () -> runJson(location,
        "jn:store('" + DATABASE + "','combined','[1]',false(),{'hashType':'ROLLING','descendantCounts':false()})"));
    assertNamesBoth(combined.getMessage());
    assertNoResource(location, "combined");
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "CONF-110")
  @DisplayName("CONF-110: the xn:store option descendantCounts is a boolean, is persisted and is refused otherwise")
  void xmlStoreOption() {
    final Path location = directory.resolve("xn-store");
    runXml(location, "xn:store('" + DATABASE + "','plain',<a/>)");
    runXml(location, "xn:store('" + DATABASE + "','off',<a/>,false(),{'descendantCounts':false()})");
    runXml(location, "xn:store('" + DATABASE + "','on',<a/>,false(),{'descendantCounts':true()})");
    assertEquals(Boolean.TRUE, persisted(location, "plain"), "CONF-110: the option defaults to true");
    assertEquals(Boolean.FALSE, persisted(location, "off"));
    assertEquals(Boolean.TRUE, persisted(location, "on"));
    final QueryException nonBoolean = assertThrows(QueryException.class,
        () -> runXml(location, "xn:store('" + DATABASE + "','text',<a/>,false(),{'descendantCounts':'false'})"));
    assertTrue(nonBoolean.getMessage().contains(CountSeam.SETTING), nonBoolean.getMessage());
    assertNoResource(location, "text");
    final QueryException combined = assertThrows(QueryException.class, () -> runXml(location,
        "xn:store('" + DATABASE + "','combined',<a/>,false(),{'hashType':'ROLLING','descendantCounts':false()})"));
    assertNamesBoth(combined.getMessage());
    assertNoResource(location, "combined");
  }

  // ---------------------------------------------------------------------------------------------

  private static BasicJsonDBStore.Builder jsonBuilder(final Path location, final HashType hashType,
      final boolean counts) {
    final BasicJsonDBStore.Builder builder = BasicJsonDBStore.newBuilder().location(location).hashType(hashType);
    CountSeam.invoke(builder, CountSeam.SETTING, "CONF-110", CountSteps.COUNTS, new Class<?>[] {boolean.class}, counts);
    return builder;
  }

  private static BasicXmlDBStore.Builder xmlBuilder(final Path location, final HashType hashType,
      final boolean counts) {
    final BasicXmlDBStore.Builder builder = BasicXmlDBStore.newBuilder().location(location).hashType(hashType);
    CountSeam.invoke(builder, CountSeam.SETTING, "CONF-110", CountSteps.COUNTS, new Class<?>[] {boolean.class}, counts);
    return builder;
  }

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

  /** The persisted {@code descendantCounts} member, or {@code null} when it is absent. */
  static Boolean persisted(final Path location, final String resource) {
    final Path file = location.resolve(DATABASE).resolve("resources").resolve(resource).resolve("ressetting.obj");
    try {
      final JsonObject settings = JsonParser.parseString(Files.readString(file)).getAsJsonObject();
      final JsonElement member = settings.get(CountSeam.SETTING);
      if (member == null) {
        return null;
      }
      assertTrue(member.isJsonPrimitive() && member.getAsJsonPrimitive().isBoolean(),
          "CONF-110: the member is a JSON boolean, was " + member);
      return member.getAsBoolean();
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  private static void assertNamesBoth(final String message) {
    assertTrue(message.contains(CountSeam.SETTING), "CONF-110: the refusal names descendantCounts: " + message);
    assertTrue(message.contains("hashKind") || message.contains("hashType"),
        "CONF-110: the refusal names the hash setting: " + message);
  }

  private static void assertNoResource(final Path location, final String resource) {
    assertFalse(Files.exists(location.resolve(DATABASE).resolve("resources").resolve(resource)),
        "CONF-110: a refused creation leaves no resource directory for " + resource);
  }
}
