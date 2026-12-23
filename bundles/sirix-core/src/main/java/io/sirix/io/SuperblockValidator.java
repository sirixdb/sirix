package io.sirix.io;

import io.sirix.exception.SirixIOException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Superblock validation with cached channel opens and fresh compatibility and tool verification.
 * <p>
 * Storage instances are request-scoped; {@link #validateOnce(Path, byte)} caches successful
 * validation per canonical path to avoid repeated file opens and header reads for further channels.
 * The shared {@link ResourceFormatCompatibility} gate checks persistent storage initialization and
 * destructive recovery independently of this cache. Cached headers alone are not compatibility
 * evidence for a repair. Tool verification uses {@link #validate} to inspect the current bytes even
 * when a previous copy occupied the same path.
 * <p>
 * Invalidation: resource removal drops the resource's paths ({@link #invalidateUnder(Path)}); tests
 * that mutate files out-of-band simulate a cold process via {@code Databases.clearGlobalCaches()},
 * which calls {@link #clear()}.
 *
 * @author Johannes Lichtenberger
 */
public final class SuperblockValidator {

  /** Canonical paths whose superblock has been validated in this JVM. */
  private static final Set<Path> VALIDATED_PATHS = ConcurrentHashMap.newKeySet();

  private SuperblockValidator() {
    throw new AssertionError("May not be instantiated!");
  }

  /**
   * Validates the superblock at offset 0 of {@code path} unless this JVM already validated it.
   * Fresh/empty files are skipped WITHOUT marking the path validated — the first commit writes the
   * superblock, and the next open after that must actually check it.
   *
   * @param path the data or revisions file
   * @param role expected file role ({@link Superblock#ROLE_DATA} or
   *        {@link Superblock#ROLE_REVISIONS})
   * @throws SirixIOException if the superblock is invalid or an I/O error occurs
   */
  public static void validateOnce(final Path path, final byte role) {
    validateOnce(path, role, 0L, 0L);
  }

  /**
   * Validates like {@link #validateOnce(Path, byte)} and additionally cross-checks the superblock's
   * resource UUID against the resource-settings identity. A zero EXPECTED UUID means the caller does
   * not know that identity yet and skips only the cross-check; a zero STORED UUID is refused.
   */
  public static void validateOnce(final Path path, final byte role, final long expectedUuidMsb,
      final long expectedUuidLsb) {
    // Channel factories reuse immutable absolute paths. A direct hit is already canonical because
    // only canonical paths enter this set. Keep the shared invalidation path for every open.
    if (VALIDATED_PATHS.contains(path)) {
      return;
    }
    final Path canonical = canonical(path);
    if (VALIDATED_PATHS.contains(canonical)) {
      return;
    }
    if (validate(canonical, role, expectedUuidMsb, expectedUuidLsb)) {
      VALIDATED_PATHS.add(canonical);
    }
  }

  /**
   * Drops every validated path below {@code directory} — call when a resource's files are deleted so
   * a recreated resource at the same path gets its new superblock validated again.
   */
  public static void invalidateUnder(final Path directory) {
    final Path canonical = canonical(directory);
    VALIDATED_PATHS.removeIf(path -> path.startsWith(canonical));
  }

  /** Drops all validated paths — cold-process simulation for out-of-band file mutation tests. */
  public static void clear() {
    VALIDATED_PATHS.clear();
  }

  private static Path canonical(final Path path) {
    return path.toAbsolutePath().normalize();
  }

  /**
   * Validates the current file directly, bypassing the path cache used by {@link #validateOnce}.
   *
   * @return {@code true} if a superblock was actually validated, {@code false} for a fresh/empty file
   *         (nothing to validate yet)
   */
  public static boolean validate(final Path path, final byte role, final long expectedUuidMsb,
      final long expectedUuidLsb) {
    try {
      if (!Files.exists(path) || Files.size(path) == 0) {
        return false; // fresh file — the first commit writes the superblock
      }
      try (final FileChannel ch = FileChannel.open(path, StandardOpenOption.READ)) {
        final ByteBuffer buf = ByteBuffer.allocate(Superblock.BYTES);
        int position = 0;
        while (buf.hasRemaining()) {
          final int read = ch.read(buf, position);
          if (read < 0) {
            break;
          }
          position += read;
        }
        buf.flip();
        Superblock.validate(buf, role, path.getFileName().toString(), expectedUuidMsb, expectedUuidLsb);
      }
      return true;
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }
}
