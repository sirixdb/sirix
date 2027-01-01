package io.sirix.access;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.exception.SirixIOException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.DurableFiles;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The internal resource names an atomic replacement uses, and the durable decision record that
 * makes its publish recoverable (TXN-405).
 *
 * <p>
 * A replacement uses bounded staged and superseded names as specified in TXN-405. Both carry the
 * {@code $} of the other internal names ({@code $derived}), are hidden from resource listings,
 * cannot be opened as user resources and cannot be created by a caller.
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

  /** Marks a resource that a store has not published yet (TXN-407). */
  public static final String CREATION_MARKER = "$create-";

  private static final Pattern CREATION_NAME = Pattern.compile("\\$create-[0-9a-f]{64}-[0-9a-f]{16}");

  /** The decision record of a store that publishes several directories, inside its first resource. */
  public static final String CREATION_RECORD_FILE = ".sirix-create-publish";

  /** The decision record inside a staged resource, holding its target's name. */
  public static final String PUBLISH_MARKER_FILE = ".sirix-replace-publish";

  private static final SecureRandom RANDOM = new SecureRandom();

  private ReplacementNames() {
    throw new AssertionError("No instances");
  }

  /**
   * A fresh staged name for {@code targetName}. The suffix is random, so two replacements of one name
   * never share a staging resource even if one was abandoned.
   *
   * @param targetName the resource to be replaced
   * @return the staged resource's name
   */
  public static String stagedName(final String targetName) {
    return STAGED_MARKER + digest(Objects.requireNonNull(targetName)) + "-" + randomSuffix();
  }

  /**
   * A fresh internal name for a resource that a store creates as {@code targetName} (TXN-407).
   *
   * @param targetName the name the resource gets when it is published
   * @return the internal name
   */
  public static String creationName(final String targetName) {
    return CREATION_MARKER + digest(Objects.requireNonNull(targetName)) + "-" + randomSuffix();
  }

  /**
   * Whether {@code name} is the internal name of a resource a store has not published. Any other name
   * that begins alike belongs to a caller.
   *
   * @param name a resource directory name
   * @return {@code true} if the name has exactly the form of {@link #creationName}
   */
  public static boolean isCreationName(final String name) {
    return Objects.requireNonNull(name).startsWith(CREATION_MARKER) && CREATION_NAME.matcher(name).matches();
  }

  /**
   * The name a published replacement moves the replaced resource to.
   *
   * @param targetName the resource being replaced
   * @return the superseded resource's name
   */
  public static String supersededName(final String targetName) {
    return SUPERSEDED_MARKER + digest(Objects.requireNonNull(targetName)) + "-" + randomSuffix();
  }

  /**
   * Whether {@code name} is reserved for a replacement's staged or superseded resource, or for one a
   * store has not published.
   *
   * @param name a resource directory name
   * @return {@code true} if a replacement or a store owns the name
   */
  public static boolean isReplacementName(final String name) {
    Objects.requireNonNull(name);
    return isStagedName(name) || isSupersededName(name) || isCreationName(name);
  }

  /**
   * How a report calls the resource in {@code directory}. An internal name says nothing to the caller,
   * who asked for another one.
   *
   * @param directory the directory of a resource
   * @return the subject of a sentence about the resource
   */
  public static String reported(final Path directory) {
    return isReplacementName(directory.getFileName().toString())
        ? "A resource that is not published yet in " + directory.getParent()
        : "Resource " + directory;
  }

  /**
   * Whether {@code name} is a staged resource's name.
   *
   * @param name a resource directory name
   * @return {@code true} if the name carries the staged marker
   */
  public static boolean isStagedName(final String name) {
    return Objects.requireNonNull(name).startsWith(STAGED_MARKER);
  }

  /**
   * Whether {@code name} is a superseded resource's name.
   *
   * @param name a resource directory name
   * @return {@code true} if the name carries the superseded marker
   */
  public static boolean isSupersededName(final String name) {
    return Objects.requireNonNull(name).startsWith(SUPERSEDED_MARKER);
  }

  static String familyIdentity(final String name) {
    if (!isReplacementName(name)) {
      return digest(name);
    }
    // All markers end with the first '-' of the name.
    final int offset = name.indexOf('-') + 1;
    if (name.length() != offset + 64 + 1 + 16 || name.charAt(offset + 64) != '-') {
      throw new SirixIOException("Invalid replacement name " + name);
    }
    return name.substring(offset, offset + 64);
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
    final Path temporary = stagedResource.resolve(PUBLISH_MARKER_FILE + ".tmp");
    try {
      final Path companion =
          stagedResource.resolveSibling(stagedResource.getFileName() + DerivedIndexMaintainer.SUFFIX);
      final JsonObject record = new JsonObject();
      record.addProperty("target", targetName);
      record.addProperty("companion", Files.exists(companion)
          ? ResourceConfiguration.deserialize(companion).resourceUuid.toString()
          : null);
      Files.writeString(temporary, record.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE,
          StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
      DurableFiles.forceFile(temporary);
      DurableFiles.replace(temporary, marker);
    } catch (final IOException e) {
      throw new SirixIOException("Could not record the replacement of " + targetName, e);
    }
  }

  /**
   * The target recorded in {@code resource}'s publish marker.
   *
   * @param resource a resource directory
   * @return the recorded target name, or {@code null} when the resource carries no marker
   */
  public static String readPublishMarker(final Path resource) {
    final PublishRecord record = readPublishRecord(resource);
    return record == null
        ? null
        : record.target();
  }

  record PublishRecord(String target, UUID companion) {
  }

  static PublishRecord readPublishRecord(final Path resource) {
    final Path marker = resource.resolve(PUBLISH_MARKER_FILE);
    if (Files.notExists(marker)) {
      return null;
    }
    try {
      final JsonObject record =
          JsonParser.parseString(Files.readString(marker, StandardCharsets.UTF_8)).getAsJsonObject();
      if (record.size() != 2) {
        throw new SirixIOException("Invalid replacement record in " + marker);
      }
      final String recorded = record.get("target").getAsString();
      final UUID companion = record.get("companion").isJsonNull()
          ? null
          : UUID.fromString(record.get("companion").getAsString());
      final String name = resource.getFileName().toString();
      final Path target = Path.of(recorded);
      if (recorded.isEmpty() || target.isAbsolute() || target.getNameCount() != 1
          || !target.normalize().toString().equals(recorded) || recorded.equals(".") || recorded.equals("..")
          || isReplacementName(recorded) || recorded.endsWith("$derived") || !(isReplacementName(name)
              ? digest(recorded).equals(familyIdentity(name))
              : recorded.equals(name))) {
        throw new SirixIOException("Invalid replacement target in " + marker);
      }
      return new PublishRecord(recorded, companion);
    } catch (final IOException | RuntimeException e) {
      throw new SirixIOException("Could not read the replacement record in " + resource, e);
    }
  }

  /**
   * A resource a store publishes.
   *
   * @param internal the name it is written under
   * @param target the name it gets
   */
  record Creation(String internal, String target) {
  }

  /**
   * Record that all of {@code creations} are published, and make that durable (TXN-407).
   *
   * @param first the directory of the first of them
   * @param creations what is to be renamed
   * @throws SirixIOException if the record cannot be made durable
   */
  static void writeCreationRecord(final Path first, final List<Creation> creations) {
    final JsonArray record = new JsonArray(creations.size());
    for (final Creation creation : creations) {
      final JsonObject entry = new JsonObject();
      entry.addProperty("internal", creation.internal());
      entry.addProperty("target", creation.target());
      record.add(entry);
    }
    final Path temporary = first.resolve(CREATION_RECORD_FILE + ".tmp");
    try {
      Files.writeString(temporary, record.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE,
          StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
      DurableFiles.forceFile(temporary);
      DurableFiles.replace(temporary, first.resolve(CREATION_RECORD_FILE));
    } catch (final IOException e) {
      throw new SirixIOException("Could not record the resources to publish in " + first, e);
    }
  }

  /**
   * What the record in {@code resource} publishes.
   *
   * @param resource a resource directory
   * @return the resources to rename, {@code resource} itself being the first, or an empty list when
   *         it holds no record
   * @throws SirixIOException if there is a record that cannot be read or names anything else
   */
  static List<Creation> readCreationRecord(final Path resource) {
    final Path file = resource.resolve(CREATION_RECORD_FILE);
    if (Files.notExists(file)) {
      return List.of();
    }
    try {
      final List<Creation> creations = new ArrayList<>();
      for (final JsonElement entry : JsonParser.parseString(Files.readString(file, StandardCharsets.UTF_8))
                                               .getAsJsonArray()) {
        final JsonObject creation = entry.getAsJsonObject();
        final String internal = creation.get("internal").getAsString();
        final String target = ResourceConfiguration.canonicalResourceName(creation.get("target").getAsString());
        if (!isCreationName(internal) || isReplacementName(target)
            || !digest(target).equals(familyIdentity(internal))) {
          throw new SirixIOException("Invalid name in " + file);
        }
        creations.add(new Creation(internal, target));
      }
      if (!resource.getFileName().toString().equals(creations.getFirst().internal())) {
        throw new SirixIOException("The record of another resource in " + resource);
      }
      return creations;
    } catch (final IOException | RuntimeException e) {
      throw new SirixIOException("Could not read the resources to publish in " + resource, e);
    }
  }

  /**
   * Remove the record of a store, so that it decides nothing any more.
   *
   * @param resource the resource directory holding the record
   * @throws SirixIOException if it cannot be removed durably
   */
  static void removeCreationRecord(final Path resource) {
    remove(resource, CREATION_RECORD_FILE);
  }

  /**
   * Remove {@code resource}'s publish marker, so the published resource carries no record of the
   * replacement that created it.
   *
   * @param resource the resource directory holding the marker
   * @throws SirixIOException if the marker cannot be removed
   */
  public static void removePublishMarker(final Path resource) {
    remove(resource, PUBLISH_MARKER_FILE);
  }

  private static void remove(final Path resource, final String record) {
    try {
      Files.deleteIfExists(resource.resolve(record));
    } catch (final IOException e) {
      throw new SirixIOException("Could not remove the record " + record + " in " + resource, e);
    }
    DurableFiles.syncDirectory(resource);
  }

  private static String digest(final String target) {
    try {
      return HexFormat.of()
                      .formatHex(MessageDigest.getInstance("SHA-256").digest(target.getBytes(StandardCharsets.UTF_8)));
    } catch (final NoSuchAlgorithmException e) {
      throw new AssertionError(e);
    }
  }

  private static String randomSuffix() {
    final byte[] bytes = new byte[8];
    RANDOM.nextBytes(bytes);
    return HexFormat.of().formatHex(bytes);
  }
}
