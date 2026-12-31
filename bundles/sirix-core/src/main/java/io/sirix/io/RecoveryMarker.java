/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.access.ResourceConfiguration.ResourcePaths;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The file that makes the next writer of a resource run recovery before it writes
 * ({@code spec: TXN-604}).
 */
public final class RecoveryMarker {

  private static final Path LOCATION = ResourcePaths.TRANSACTION_INTENT_LOG.getPath().resolve(".commit");

  private RecoveryMarker() {
    throw new AssertionError("static utility");
  }

  /**
   * Where the marker of a resource lies.
   *
   * @param resourceDirectory the directory of the resource
   * @return the path of the marker, whether it exists or not
   */
  public static Path of(final Path resourceDirectory) {
    return resourceDirectory.resolve(LOCATION);
  }

  /**
   * Leaves the marker, or the one that is there.
   *
   * @param resourceDirectory the directory of the resource
   * @throws IOException if the marker cannot be created
   */
  public static void leave(final Path resourceDirectory) throws IOException {
    try {
      Files.createFile(of(resourceDirectory));
    } catch (final FileAlreadyExistsException _) {
      // An unfinished commit left it. Whoever recovers from that does what is needed here, too.
    }
  }
}
