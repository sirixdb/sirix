package io.sirix.query.bench.bitemporal;

import java.nio.file.Path;
import java.util.Objects;

/**
 * The directory that holds everything a campaign writes. It is {@code /var/tmp/sirix-bitemporal}
 * unless {@code -Dsirix.bitemporal.root} names another absolute path, as a timing kit does that
 * keeps its stores below its own output directory.
 */
final class BitemporalCampaign {
  private static final String ROOT_PROPERTY = "sirix.bitemporal.root";
  private static final String DEFAULT_ROOT = "/var/tmp/sirix-bitemporal";

  private BitemporalCampaign() {
    throw new AssertionError("no instances");
  }

  static Path root() {
    final Path root = Path.of(System.getProperty(ROOT_PROPERTY, DEFAULT_ROOT));
    if (!root.isAbsolute() || root.normalize().getNameCount() == 0) {
      throw new IllegalArgumentException(ROOT_PROPERTY + " must be an absolute path below /: " + root);
    }
    return root.normalize();
  }

  /** The absolute path, which must lie inside the campaign directory. */
  static Path requireInside(final Path path, final String label) {
    Objects.requireNonNull(label);
    final Path normalized = path.toAbsolutePath().normalize();
    final Path root = root();
    if (!normalized.startsWith(root)) {
      throw new IllegalArgumentException(label + " must be under " + root + ": " + normalized);
    }
    return normalized;
  }
}
