package io.sirix.access;

import io.sirix.exception.SirixIOException;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.Objects;

/**
 * The internal resource names an atomic replacement uses, and the durable decision record that
 * makes its publish recoverable (TXN-405).
 *
 * <p>
 * A replacement writes its content under a <em>staged</em> name {@code <target>$replace-<hex>} and
 * moves the resource it replaces aside under a <em>superseded</em> name
 * {@code <target>$replaced-<hex>}. Both carry the {@code $} of the other internal names
 * ({@code $derived}), are hidden from resource listings, cannot be opened as user resources and
 * cannot be created by a caller.
 * </p>
 *
 * <p>
 * The publish writes a marker file inside the staged resource naming its target before it moves
 * anything. The marker is the decision point: a database that finds one on open completes that
 * publish, and one that finds a staged resource without a marker discards it. The renames
 * themselves are ordinary directory renames, which are atomic within a filesystem, and the marker
 * makes the sequence of two of them idempotent to complete.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class ReplacementNames {

  /** Marks a resource that holds the content of a replacement that has not been published. */
  public static final String STAGED_MARKER = "$replace-";

  /** Marks a resource that a published replacement moved aside and is about to remove. */
  public static final String SUPERSEDED_MARKER = "$replaced-";

  /** The decision record inside a staged resource, holding its target's name. */
  public static final String PUBLISH_MARKER_FILE = ".sirix-replace-publish";

  private static final SecureRandom RANDOM = new SecureRandom();

  private ReplacementNames() {
    throw new AssertionError("No instances");
  }

  /**
   * A fresh staged name for {@code targetName}. The suffix is random, so two replacements of one
   * name never share a staging resource even if one was abandoned.
   *
   * @param targetName the resource to be replaced
   * @return the staged resource's name
   */
  public static String stagedName(final String targetName) {
    return Objects.requireNonNull(targetName) + STAGED_MARKER + randomSuffix();
  }

  /**
   * The name a published replacement moves the replaced resource to.
   *
   * @param targetName the resource being replaced
   * @return the superseded resource's name
   */
  public static String supersededName(final String targetName) {
    return Objects.requireNonNull(targetName) + SUPERSEDED_MARKER + randomSuffix();
  }

  /**
   * Whether {@code name} is reserved for a replacement's staged or superseded resource.
   *
   * @param name a resource directory name
   * @return {@code true} if a replacement owns the name
   */
  public static boolean isReplacementName(final String name) {
    Objects.requireNonNull(name);
    return name.contains(STAGED_MARKER) || name.contains(SUPERSEDED_MARKER);
  }

  /**
   * Whether {@code name} is a staged resource's name.
   *
   * @param name a resource directory name
   * @return {@code true} if the name carries the staged marker
   */
  public static boolean isStagedName(final String name) {
    return Objects.requireNonNull(name).contains(STAGED_MARKER);
  }

  /**
   * Whether {@code name} is a superseded resource's name.
   *
   * @param name a resource directory name
   * @return {@code true} if the name carries the superseded marker
   */
  public static boolean isSupersededName(final String name) {
    return Objects.requireNonNull(name).contains(SUPERSEDED_MARKER);
  }

  /**
   * The target a staged or superseded name belongs to: the part before its marker.
   *
   * @param name a staged or superseded resource name
   * @return the target resource's name, or {@code null} if {@code name} carries no marker
   */
  public static String targetOf(final String name) {
    Objects.requireNonNull(name);
    final int staged = name.lastIndexOf(STAGED_MARKER);
    if (staged > 0) {
      return name.substring(0, staged);
    }
    final int superseded = name.lastIndexOf(SUPERSEDED_MARKER);
    return superseded > 0
        ? name.substring(0, superseded)
        : null;
  }

  /**
   * Write the publish decision record into {@code stagedResource} and make it durable.
   *
   * @param stagedResource the staged resource's directory
   * @param targetName the resource the staged content replaces
   * @throws SirixIOException if the record cannot be made durable; nothing was moved then
   */
  public static void writePublishMarker(final Path stagedResource, final String targetName) {
    final Path marker = stagedResource.resolve(PUBLISH_MARKER_FILE);
    try {
      Files.writeString(marker, targetName, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
          StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.SYNC);
    } catch (final IOException e) {
      throw new SirixIOException("Could not record the replacement of " + targetName, e);
    }
    syncDirectory(stagedResource);
  }

  /**
   * The target recorded in {@code resource}'s publish marker.
   *
   * @param resource a resource directory
   * @return the recorded target name, or {@code null} when the resource carries no marker
   */
  public static String readPublishMarker(final Path resource) {
    final Path marker = resource.resolve(PUBLISH_MARKER_FILE);
    if (Files.notExists(marker)) {
      return null;
    }
    try {
      final String recorded = Files.readString(marker, StandardCharsets.UTF_8).strip();
      return recorded.isEmpty()
          ? null
          : recorded;
    } catch (final IOException e) {
      throw new SirixIOException("Could not read the replacement record in " + resource, e);
    }
  }

  /**
   * Remove {@code resource}'s publish marker, so the published resource carries no record of the
   * replacement that created it.
   *
   * @param resource the resource directory holding the marker
   * @throws SirixIOException if the marker cannot be removed
   */
  public static void removePublishMarker(final Path resource) {
    try {
      Files.deleteIfExists(resource.resolve(PUBLISH_MARKER_FILE));
    } catch (final IOException e) {
      throw new SirixIOException("Could not remove the replacement record in " + resource, e);
    }
    syncDirectory(resource);
  }

  /**
   * Make a directory's own entries durable, so a rename survives a crash. Platforms that refuse to
   * open a directory for reading (Windows) cannot be asked for this and are left to their own
   * metadata ordering.
   *
   * @param directory the directory to sync
   */
  public static void syncDirectory(final Path directory) {
    try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
      channel.force(true);
    } catch (final IOException | UnsupportedOperationException | SecurityException unsupported) {
      // A directory sync is a durability hardening, not a correctness step within one process:
      // the recovery decision is taken from what is on disk, whatever order the entries reached it.
    }
  }

  private static String randomSuffix() {
    final byte[] bytes = new byte[8];
    RANDOM.nextBytes(bytes);
    final StringBuilder hex = new StringBuilder(16);
    for (final byte value : bytes) {
      hex.append(Character.forDigit((value >> 4) & 0xF, 16)).append(Character.forDigit(value & 0xF, 16));
    }
    return hex.toString();
  }
}
