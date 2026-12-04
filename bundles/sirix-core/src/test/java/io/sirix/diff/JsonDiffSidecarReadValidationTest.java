/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.access.ResourceConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What {@link JsonDiffSidecar#read} refuses besides a foreign identity: a string that is not
 * well-formed Unicode, integrity metadata that does not match the payload, and an operation that
 * does not satisfy the sidecar schema. Each is stated by {@code read}'s own contract, and each
 * refusal is what sends a reader to the authoritative computed diff instead of applying a cache
 * that lost or gained operations ({@code spec/FMT-disk-format.md}, FMT-218).
 *
 * <p>
 * The documents are built here rather than by a resource: the point is a sidecar that is valid in
 * every respect but one, which a writer never produces.
 */
final class JsonDiffSidecarReadValidationTest {

  private static final String RESOURCE = "shredded";

  private static final long INCARNATION_ID = 0x1234_5678_9abc_def0L;

  @TempDir
  Path directory;

  @Test
  @DisplayName("FMT-218: a sidecar that is valid in every respect is served")
  void aValidSidecarIsServed() throws IOException {
    final JsonObject document = read(valid());

    assertEquals(RESOURCE, document.get("resource").getAsString());
    assertEquals(1, document.getAsJsonArray("diffs").size(), "the operations are the payload the caller asked for");
  }

  @Test
  @DisplayName("FMT-218: a string that is not well-formed Unicode is refused")
  void aStringThatIsNotWellFormedUnicodeIsRefused() throws IOException {
    // A lone high surrogate is not a Unicode scalar value, so it cannot be encoded as UTF-8 at
    // all: only its JSON escape can reach a file, and the parser turns that back into one char.
    final String json = valid().toString().replace("\"json-path1\"", "\"db\\uD800\"");

    final IllegalStateException refused = assertThrows(IllegalStateException.class, () -> readRaw(json));

    assertTrue(refused.getMessage().contains("unpaired UTF-16 surrogate"),
        "the refusal must name what is wrong, but said: " + refused.getMessage());
  }

  @Test
  @DisplayName("FMT-218: an operation count that does not match the payload is refused")
  void anOperationCountThatDoesNotMatchThePayloadIsRefused() throws IOException {
    final JsonObject document = valid();
    document.addProperty(JsonDiffIntegrity.OPERATION_COUNT_FIELD, 2);

    assertRefused(document, "count");
  }

  @Test
  @DisplayName("FMT-218: a digest that does not match the payload is refused")
  void aDigestThatDoesNotMatchThePayloadIsRefused() throws IOException {
    final JsonObject document = valid();
    // One operation replaced by another valid one: the count still matches, only the digest moves.
    document.add("diffs", operations(3));
    document.addProperty(JsonDiffIntegrity.OPERATION_COUNT_FIELD, 1);

    assertRefused(document, "digest");
  }

  @Test
  @DisplayName("FMT-218: an operation that does not satisfy the schema is refused")
  void anOperationThatDoesNotSatisfyTheSchemaIsRefused() throws IOException {
    final JsonObject document = valid();
    final JsonArray diffs = new JsonArray();
    final JsonObject operation = new JsonObject();
    final JsonObject payload = new JsonObject();
    payload.addProperty("nodeKey", 2);
    operation.add("delete", payload);
    // Two kinds in one operation: the reader cannot tell which one the writer meant.
    operation.add("insert", payload.deepCopy());
    diffs.add(operation);
    document.add("diffs", diffs);
    JsonDiffIntegrity.add(document);

    assertRefused(document, "kind");
  }

  @Test
  @DisplayName("FMT-218: an unknown operation kind is refused")
  void anUnknownOperationKindIsRefused() throws IOException {
    final JsonObject document = valid();
    final JsonArray diffs = new JsonArray();
    final JsonObject operation = new JsonObject();
    final JsonObject payload = new JsonObject();
    payload.addProperty("nodeKey", 2);
    operation.add("rename", payload);
    diffs.add(operation);
    document.add("diffs", diffs);
    JsonDiffIntegrity.add(document);

    assertRefused(document, "unknown operation");
  }

  private void assertRefused(final JsonObject document, final String expectedInMessage) throws IOException {
    final IllegalStateException refused = assertThrows(IllegalStateException.class, () -> read(document));

    assertTrue(refused.getMessage().toLowerCase().contains(expectedInMessage.toLowerCase()),
        "the refusal must name what is wrong, but said: " + refused.getMessage());
  }

  private JsonObject read(final JsonObject document) throws IOException {
    return readRaw(document.toString());
  }

  private JsonObject readRaw(final String json) throws IOException {
    final Path path = directory.resolve("diffFromRev1toRev2.json");
    Files.writeString(path, json);
    return JsonDiffSidecar.read(path, RESOURCE, INCARNATION_ID, 1, 2, false);
  }

  /** A sidecar a writer could have produced: correct identity, integrity and operations. */
  private static JsonObject valid() {
    final JsonObject document = new JsonObject();
    document.addProperty("database", "json-path1");
    document.addProperty("resource", RESOURCE);
    document.addProperty("old-revision", 1);
    document.addProperty("new-revision", 2);
    document.add("diffs", operations(2));
    document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
        ResourceConfiguration.formatIncarnationId(INCARNATION_ID));
    JsonDiffIntegrity.add(document);
    return document;
  }

  private static JsonArray operations(final long nodeKey) {
    final JsonArray diffs = new JsonArray();
    final JsonObject operation = new JsonObject();
    final JsonObject payload = new JsonObject();
    payload.addProperty("nodeKey", nodeKey);
    operation.add("delete", payload);
    diffs.add(operation);
    return diffs;
  }
}
