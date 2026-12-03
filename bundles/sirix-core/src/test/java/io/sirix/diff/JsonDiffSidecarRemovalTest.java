/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import io.sirix.access.ResourceConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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
    }

    JsonDiffSidecar.removeAbove(resource, 2);

    assertEquals(List.of("diffFromRev1toRev2.json"), names(updateOperations),
        "the frontier's own pair is at the frontier, not above it, and every higher pair is gone");
  }

  @Test
  @DisplayName("TXN-613: a zero frontier drops every sidecar, as a restored resource needs")
  void aZeroFrontierDropsEverySidecar() throws IOException {
    final Path updateOperations = updateOperations();
    Files.writeString(updateOperations.resolve("diffFromRev1toRev2.json"), "{}");
    Files.writeString(updateOperations.resolve("diffFromRev2toRev3.json"), "{}");

    JsonDiffSidecar.removeAbove(resource, 0);

    assertEquals(List.of(), names(updateOperations), "a restored resource keeps none of the copied cache");
  }

  @Test
  @DisplayName("FMT-218: an entry that is not a sidecar of this resource is left alone")
  void anEntryThatIsNotASidecarIsLeftAlone() throws IOException {
    final Path updateOperations = updateOperations();
    final List<String> foreign = List.of("README.txt", "diffFromRev1toRev2.json.tmp", "diffFromRev1toRevX.json",
        "diffFromRev1toRev.json", "diffFromRev1toRev9223372036854775808.json", "diffFromRev1.json", "toRev9.json",
        "diffFromRev1toRev2.jsonx");
    for (final String name : foreign) {
      Files.writeString(updateOperations.resolve(name), "{}");
    }
    final Path nested = updateOperations.resolve("diffFromRev1toRev9");
    Files.createDirectory(nested);
    Files.writeString(nested.resolve("kept.json"), "{}");
    Files.writeString(updateOperations.resolve("diffFromRev1toRev9.json"), "{}");

    JsonDiffSidecar.removeAbove(resource, 0);

    final List<String> remaining = names(updateOperations);
    assertFalse(remaining.contains("diffFromRev1toRev9.json"), "the one real sidecar must be gone");
    assertTrue(remaining.containsAll(foreign), "every entry that is not a sidecar name must survive: " + remaining);
    assertTrue(Files.exists(nested.resolve("kept.json")), "a directory is not a sidecar, and is not descended into");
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
  @DisplayName("FMT-218: the frontier and the directory are checked")
  void theFrontierAndTheDirectoryAreChecked() {
    assertThrows(IllegalArgumentException.class, () -> JsonDiffSidecar.removeAbove(resource, -1),
        "a negative frontier is a caller defect, not a silent whole-cache drop");
    assertThrows(NullPointerException.class, () -> JsonDiffSidecar.removeAbove(null, 0));
  }

  private static boolean listingFails(final Path directory) {
    try (final var entries = Files.newDirectoryStream(directory)) {
      entries.iterator().hasNext();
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
