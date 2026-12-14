package io.sirix.service.json.replay;

import io.sirix.access.trx.node.HashType;

import java.nio.file.Path;
import java.util.Objects;
import java.util.UUID;

/** Exact committed epochs and allocation contract for the internal identity replay protocol. */
public record JsonReplayManifest(int version, Path sourceResource, UUID sourceIdentity, int baseRevision,
    int targetRevision, int destinationRevision, long baseFrontier, long targetFrontier, boolean deweyIDs,
    HashType hashType) {
  public static final int VERSION = 1;

  public JsonReplayManifest {
    Objects.requireNonNull(sourceResource);
    Objects.requireNonNull(sourceIdentity);
    Objects.requireNonNull(hashType);
    sourceResource = sourceResource.toAbsolutePath().normalize();
    if (version != VERSION || baseRevision < 0 || targetRevision <= baseRevision || destinationRevision < 1
        || destinationRevision > targetRevision || baseFrontier < 0 || targetFrontier < 0
        || (baseRevision == 0 && (baseFrontier != 0 || destinationRevision != 1))
        || (baseRevision != 0 && (targetRevision != baseRevision + 1 || destinationRevision < 2))) {
      throw new IllegalArgumentException("Invalid identity replay manifest");
    }
  }

  /** The document is the one identity already present in destination revision zero. */
  public int previousRevisionOf(final JsonReplayRecord record) {
    final int previous = mapPreviousRevision(record.previousRevision());
    return record.key() == 0 && record.lastModifiedRevision() > 0
        ? Math.max(0, previous)
        : previous;
  }

  public int lastModifiedRevisionOf(final JsonReplayRecord record) {
    return record.key() == 0 && record.lastModifiedRevision() == 0
        ? 0
        : mapLastModifiedRevision(record.lastModifiedRevision());
  }

  /** A predecessor outside the copied suffix is unavailable, never an empty destination revision. */
  public int mapPreviousRevision(final int sourceRevision) {
    if (sourceRevision < 0) {
      return sourceRevision;
    }
    final int mapped = sourceRevision - (targetRevision - destinationRevision);
    return mapped > 0
        ? mapped
        : -1;
  }

  /** Older live state first becomes available at the initial snapshot boundary of a copied suffix. */
  public int mapLastModifiedRevision(final int sourceRevision) {
    if (sourceRevision < 0) {
      return sourceRevision;
    }
    return Math.max(1, sourceRevision - (targetRevision - destinationRevision));
  }
}
