/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.ResourceConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * How a cache file reaches its published name (FMT-218). A truncate restamps retained caches and
 * the REST diff route stamps the enriched cache it persists; both publish through
 * {@link JsonDiffSidecar#writeAtomically}. The contract is that a reader of the published name
 * never sees a half-written document: either the previous one or the new one, and nothing is left
 * behind when the write fails. A partial document that still parsed would be served as a diff.
 */
final class JsonDiffSidecarPublicationTest {

  private static final long INCARNATION_ID = 0x0fed_cba9_8765_4321L;

  private static final String STAMP = '"' + JsonDiffSidecar.INCARNATION_ID_FIELD + "\":\""
      + ResourceConfiguration.formatIncarnationId(INCARNATION_ID) + '"';

  @TempDir
  Path directory;

  @Test
  @DisplayName("FMT-218: an unstamped publication writes exactly its content and leaves no residue")
  void anUnstampedPublicationWritesExactlyItsContent() throws IOException {
    final Path target = directory.resolve("diffFromRev1toRev2.json");
    Files.writeString(target, "{\"previous\":true}");

    JsonDiffSidecar.writeAtomically(target, "{\"diffs\":[],\"kept\":\"value\"}");

    assertEquals("{\"diffs\":[],\"kept\":\"value\"}", Files.readString(target), "the previous document is replaced");
    assertEquals(List.of(target.getFileName().toString()), names(), "no temporary file survives the publication");
  }

  @Test
  @DisplayName("FMT-218: a stamped publication adds the incarnation id and keeps every member")
  void aStampedPublicationAddsTheIncarnationIdAndKeepsEveryMember() throws IOException {
    final Path target = directory.resolve("diffFromRev1toRev2-enriched.json");
    final JsonObject enriched = new JsonObject();
    enriched.addProperty("resource", "shredded");
    enriched.addProperty("new-revision", 2);
    enriched.add("diffs", new JsonObject());

    JsonDiffSidecar.writeAtomically(target, enriched.toString(), INCARNATION_ID);

    // The oracle is the same document stamped through the object model, which is what the splice
    // replaces: the written bytes must mean exactly that.
    final JsonObject expected = enriched.deepCopy();
    expected.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
        ResourceConfiguration.formatIncarnationId(INCARNATION_ID));
    final String written = Files.readString(target);
    assertEquals(expected, JsonParser.parseString(written).getAsJsonObject());
    assertTrue(written.endsWith(STAMP + "}"), "the member is spliced in at the end, not rebuilt: " + written);
    assertEquals(List.of(target.getFileName().toString()), names(), "no temporary file survives the publication");
  }

  @Test
  @DisplayName("FMT-218: an empty object is stamped without a leading separator")
  void anEmptyObjectIsStampedWithoutALeadingSeparator() throws IOException {
    final Path target = directory.resolve("diffFromRev2toRev3-enriched.json");

    JsonDiffSidecar.writeAtomically(target, "{}", INCARNATION_ID);

    assertEquals("{" + STAMP + "}", Files.readString(target), "an empty object has no member to separate from");
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"", "{", "}", "[]", "[{\"a\":1}]", "{\"a\":1}x", "null"})
  @DisplayName("FMT-218: content that is not a JSON object is refused before anything is published")
  void contentThatIsNotAJsonObjectIsRefused(final String content) throws IOException {
    final Path target = directory.resolve("diffFromRev1toRev2-enriched.json");

    assertThrows(IllegalArgumentException.class, () -> JsonDiffSidecar.writeAtomically(target, content, INCARNATION_ID),
        "a stamp can only be spliced into a JSON object");

    assertEquals(List.of(), names(), "a refused publication creates nothing at all");
  }

  @Test
  @DisplayName("FMT-218: a publication whose write fails leaves the published name untouched")
  void aPublicationWhoseWriteFailsLeavesThePublishedNameUntouched() throws IOException {
    final Path target = directory.resolve("diffFromRev1toRev2.json");
    Files.writeString(target, "{\"previous\":true}");
    try (final var files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.newBufferedWriter(any(), eq(StandardCharsets.UTF_8), any()))
           .thenThrow(new IOException("Injected write failure"));

      final IOException failure = assertThrows(IOException.class,
          () -> JsonDiffSidecar.writeAtomically(target, "{\"next\":true}", INCARNATION_ID));

      assertEquals("Injected write failure", failure.getMessage());
    }
    assertEquals("{\"previous\":true}", Files.readString(target), "the reader still sees the previous document");
    assertEquals(List.of(target.getFileName().toString()), names(), "the temporary file is cleaned up");
  }

  @Test
  @DisplayName("FMT-218: a cleanup that also fails never hides the failure that caused it")
  void aCleanupThatAlsoFailsNeverHidesTheFailureThatCausedIt() {
    final Path target = directory.resolve("diffFromRev1toRev2.json");
    try (final var files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.newBufferedWriter(any(), eq(StandardCharsets.UTF_8), any()))
           .thenThrow(new IOException("Injected write failure"));
      files.when(() -> Files.deleteIfExists(any())).thenThrow(new IOException("Injected cleanup failure"));

      final IOException failure =
          assertThrows(IOException.class, () -> JsonDiffSidecar.writeAtomically(target, "{}", INCARNATION_ID));

      assertEquals("Injected write failure", failure.getMessage(), "the original failure is what the caller needs");
      assertEquals(List.of("Injected cleanup failure"),
          Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(),
          "the cleanup failure is reported alongside it, never instead of it");
    }
  }

  @Test
  @DisplayName("FMT-218: a file system without atomic moves still publishes the whole document")
  void aFileSystemWithoutAtomicMovesStillPublishesTheWholeDocument() throws IOException {
    final Path target = directory.resolve("diffFromRev1toRev2.json");
    try (final var files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.move(any(), eq(target), any(), any()))
           .thenThrow(new AtomicMoveNotSupportedException(null, null, "Injected refusal"));

      JsonDiffSidecar.writeAtomically(target, "{}", INCARNATION_ID);
    }
    assertEquals("{" + STAMP + "}", Files.readString(target), "the fallback move publishes the same bytes");
    assertEquals(List.of(target.getFileName().toString()), names(), "no temporary file survives the fallback");
  }

  private List<String> names() throws IOException {
    try (final var entries = Files.list(directory)) {
      return entries.map(entry -> entry.getFileName().toString()).sorted().toList();
    }
  }
}
