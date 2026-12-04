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

import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * FMT-218 and TXN-404 on the removal itself: which entries of {@code update-operations/} a
 * published frontier drops, which it must leave alone, and that it never fails the operation that
 * calls it.
 *
 * <p>
 * The behaviour of a truncate and a restore is covered by {@link JsonDiffSidecarIdentityTest} on a
 * real resource. What a real resource cannot produce is the directory content this removal has to
 * survive: a file whose name is not a sidecar's, a sidecar name with an unparsable revision, a
 * nested directory, and a resource that stores no diffs at all. Those decide whether the removal is
 * safe to call from a durable operation, so they are driven directly.
 */
final class JsonDiffSidecarRemovalTest {

  @TempDir
  Path resource;

  @Test
  @DisplayName("TXN-404: only sidecars whose new revision is above the frontier are dropped")
  void onlySidecarsAboveTheFrontierAreDropped() throws IOException {
    final Path updateOperations = updateOperations();
    for (int revision = 1; revision <= 4; revision++) {
      Files.writeString(updateOperations.resolve("diffFromRev" + revision + "toRev" + (revision + 1) + ".json"), "{}");
      Files.writeString(
          updateOperations.resolve("diffFromRev" + revision + "toRev" + (revision + 1) + "-enriched.json"), "{}");
    }

    JsonDiffSidecar.removeAbove(resource, 2);

    assertEquals(List.of("diffFromRev1toRev2-enriched.json", "diffFromRev1toRev2.json"), names(updateOperations),
        "the frontier's own pair is at the frontier, not above it, and every higher pair is gone");
  }

  @Test
  @DisplayName("TXN-613: a zero frontier drops every sidecar, as a restored resource needs")
  void aZeroFrontierDropsEverySidecar() throws IOException {
    final Path updateOperations = updateOperations();
    Files.writeString(updateOperations.resolve("diffFromRev1toRev2.json"), "{}");
    Files.writeString(updateOperations.resolve("diffFromRev2toRev3.json"), "{}");
    Files.writeString(updateOperations.resolve("diffFromRev1toRev2-enriched.json"), "{}");

    JsonDiffSidecar.removeAbove(resource, 0);

    assertEquals(List.of(), names(updateOperations), "a restored resource keeps none of the copied cache");
  }

  @Test
  @DisplayName("FMT-218: an entry that is not a sidecar of this resource is left alone")
  void anEntryThatIsNotASidecarIsLeftAlone() throws IOException {
    final Path updateOperations = updateOperations();
    final List<String> foreign =
        List.of("README.txt", "diffFromRev1toRev2.json.tmp", "diffFromRev1toRevX.json", "diffFromRev1toRev.json",
            "diffFromRev1toRev9223372036854775808.json", "diffFromRev1.json", "toRev9.json", "diffFromRev1toRev2.jsonx",
            "diffFromRev1toRev2-enriched.json.tmp", "diffFromRev1toRev2-other.json", "diffFromRev1toRevX-enriched.json",
            "diffFromRevXtoRev2.json", "diffFromRevtoRev2-enriched.json", "diffFromRev1toRev+2.json");
    for (final String name : foreign) {
      Files.writeString(updateOperations.resolve(name), "{}");
    }
    final Path nested = updateOperations.resolve("diffFromRev1toRev9");
    Files.createDirectory(nested);
    Files.writeString(nested.resolve("kept.json"), "{}");
    Files.writeString(updateOperations.resolve("diffFromRev1toRev9.json"), "{}");

    // A truncate that also restamps what it retains: a name this removal does not recognise must
    // be left alone by BOTH arms, so neither its bytes nor its existence may depend on the ids.
    JsonDiffSidecar.removeAbove(resource, 0, 1L, 2L);

    final List<String> remaining = names(updateOperations);
    assertFalse(remaining.contains("diffFromRev1toRev9.json"), "the one real sidecar must be gone");
    assertTrue(remaining.containsAll(foreign), "every entry that is not a sidecar name must survive: " + remaining);
    for (final String name : foreign) {
      assertEquals("{}", Files.readString(updateOperations.resolve(name)),
          name + " is not a sidecar of this resource, so it must not be read or rewritten either");
    }
    assertTrue(Files.exists(nested.resolve("kept.json")), "a directory is not a sidecar, and is not descended into");
  }

  @Test
  @DisplayName("FMT-218: a cache entry that cannot be read does not stop the maintenance of the rest")
  void aCacheEntryThatCannotBeReadDoesNotStopTheRest() throws IOException {
    final Path updateOperations = updateOperations();
    final Path unreadable = updateOperations.resolve("diffFromRev0toRev1.json");
    Files.writeString(unreadable, "this is not a JSON document");
    final var document = new JsonObject();
    document.addProperty("incarnation-id", "0000000000000001");
    document.addProperty("payload", "retained operations");
    Files.writeString(updateOperations.resolve("diffFromRev0toRev2.json"), document.toString());
    Files.writeString(updateOperations.resolve("diffFromRev0toRev3.json"), document.toString());

    JsonDiffSidecar.removeAbove(resource, 2, 1L, 2L);

    assertEquals("this is not a JSON document", Files.readString(unreadable),
        "an entry the restamp cannot parse is left exactly as it was");
    final JsonObject restamped =
        JsonParser.parseString(Files.readString(updateOperations.resolve("diffFromRev0toRev2.json"))).getAsJsonObject();
    assertEquals("0000000000000002", restamped.get("incarnation-id").getAsString(),
        "every other retained entry is still restamped");
    assertFalse(Files.exists(updateOperations.resolve("diffFromRev0toRev3.json")),
        "and every entry above the frontier is still dropped");
  }

  @Test
  @DisplayName("FMT-218: a resource that stores no diffs is not an error")
  void aResourceThatStoresNoDiffsIsNotAnError() {
    JsonDiffSidecar.removeAbove(resource, 0);
    assertFalse(Files.exists(resource.resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())),
        "no directory is created for a resource that has none");
  }

  @Test
  @DisplayName("FMT-218: a directory the removal cannot read does not fail the operation")
  void aDirectoryTheRemovalCannotReadDoesNotFailTheOperation() throws IOException {
    final Path updateOperations = updateOperations();
    final Path sidecar = updateOperations.resolve("diffFromRev1toRev2.json");
    Files.writeString(sidecar, "{}");
    assumeTrue(Files.getFileStore(updateOperations).supportsFileAttributeView(PosixFileAttributeView.class),
        "POSIX permissions are needed to make a directory unreadable");
    final Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(updateOperations);
    Files.setPosixFilePermissions(updateOperations, Set.of());
    try {
      // A process that keeps access anyway, such as root, would make the assertion below vacuous.
      assumeTrue(listingFails(updateOperations), "the directory must really be unreadable");

      JsonDiffSidecar.removeAbove(resource, 0);
    } finally {
      Files.setPosixFilePermissions(updateOperations, permissions);
    }
    assertTrue(Files.exists(sidecar), "nothing was removed, and the caller was not failed");
  }

  @Test
  @DisplayName("FMT-218: directory iteration failure never fails the cache maintenance caller")
  void aDirectoryIterationFailureDoesNotFailTheOperation() throws IOException {
    final Path updateOperations = updateOperations();
    final Path sidecar = updateOperations.resolve("diffFromRev1toRev2.json");
    Files.writeString(sidecar, "{}");
    final var iterationFailed = new AtomicBoolean();
    final var closed = new AtomicBoolean();
    final DirectoryStream<Path> entries = new DirectoryStream<>() {
      @Override
      public Iterator<Path> iterator() {
        return new Iterator<>() {
          private boolean delivered;

          @Override
          public boolean hasNext() {
            if (delivered) {
              iterationFailed.set(true);
              throw new DirectoryIteratorException(new IOException("Injected directory read failure"));
            }
            return true;
          }

          @Override
          public Path next() {
            delivered = true;
            return sidecar;
          }
        };
      }

      @Override
      public void close() {
        closed.set(true);
      }
    };
    try (final var files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
      files.when(() -> Files.newDirectoryStream(updateOperations)).thenReturn(entries);
      JsonDiffSidecar.removeAbove(resource, 0);
    }
    assertTrue(iterationFailed.get(), "the stream must fail during iteration, after opening");
    assertTrue(closed.get(), "the opened stream must still be closed");
    assertFalse(Files.exists(sidecar), "the first entry was removed before the iteration failed");
  }

  @Test
  @DisplayName("FMT-218: both retained cache forms migrate only the ending incarnation")
  void retainedCachesAreRestampedOnlyFromTheEndingIncarnation() throws IOException {
    final Path updateOperations = updateOperations();
    for (final String suffix : List.of(".json", "-enriched.json")) {
      for (int revision = 1; revision <= 3; revision++) {
        final var document = new JsonObject();
        document.addProperty("incarnation-id", revision == 1
            ? "0000000000000001"
            : "0000000000000009");
        document.addProperty("payload", "retained operations");
        Files.writeString(updateOperations.resolve("diffFromRev0toRev" + revision + suffix), document.toString());
      }
    }
    final Path malformed = updateOperations.resolve("diffFromRev1toRev2-enriched.json.tmp");
    Files.writeString(malformed, "untouched");

    JsonDiffSidecar.removeAbove(resource, 2, 1L, 2L);

    for (final String suffix : List.of(".json", "-enriched.json")) {
      final JsonObject retained =
          JsonParser.parseString(Files.readString(updateOperations.resolve("diffFromRev0toRev1" + suffix)))
                    .getAsJsonObject();
      assertEquals("0000000000000002", retained.get("incarnation-id").getAsString());
      assertEquals("retained operations", retained.get("payload").getAsString());
      final JsonObject foreign =
          JsonParser.parseString(Files.readString(updateOperations.resolve("diffFromRev0toRev2" + suffix)))
                    .getAsJsonObject();
      assertEquals("0000000000000009", foreign.get("incarnation-id").getAsString(),
          "a stale survivor of an earlier incarnation must never be blessed");
      assertFalse(Files.exists(updateOperations.resolve("diffFromRev0toRev3" + suffix)));
    }
    assertEquals("untouched", Files.readString(malformed));
  }

  @Test
  @DisplayName("FMT-218: the frontier and the directory are checked")
  void theFrontierAndTheDirectoryAreChecked() {
    assertThrows(IllegalArgumentException.class, () -> JsonDiffSidecar.removeAbove(resource, -1),
        "a negative frontier is a caller defect, not a silent whole-cache drop");
    assertThrows(NullPointerException.class, () -> JsonDiffSidecar.removeAbove(null, 0));
  }

  private static boolean listingFails(final Path directory) {
    try (final var entries = Files.newDirectoryStream(directory)) {
      final boolean unused = entries.iterator().hasNext();
      return false;
    } catch (final IOException expected) {
      return true;
    }
  }

  private Path updateOperations() throws IOException {
    return Files.createDirectories(resource.resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath()));
  }

  private static List<String> names(final Path directory) throws IOException {
    final List<String> names = new ArrayList<>();
    try (final var entries = Files.list(directory)) {
      entries.forEach(entry -> names.add(entry.getFileName().toString()));
    }
    names.sort(null);
    return names;
  }
}
