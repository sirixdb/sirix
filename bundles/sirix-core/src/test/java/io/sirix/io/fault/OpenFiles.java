/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The files of a store that this process has open. */
public final class OpenFiles {

  private OpenFiles() {}

  /** The open files below {@code directory}; none where the system does not tell. */
  private static List<String> below(final Path directory) throws IOException {
    final List<String> open = new ArrayList<>();
    final Path descriptors = Path.of("/proc/self/fd");
    if (Files.isDirectory(descriptors)) {
      try (DirectoryStream<Path> entries = Files.newDirectoryStream(descriptors)) {
        for (final Path descriptor : entries) {
          try {
            final Path file = Files.readSymbolicLink(descriptor);
            if (file.startsWith(directory)) {
              open.add(directory.relativize(file).toString());
            }
          } catch (final NoSuchFileException _) {
            // Closed in the meantime.
          }
        }
      }
    }
    return open;
  }

  /**
   * Nobody holds a file of the resources of a store. A storage without readers and writers closes its
   * files two seconds after the last of them has gone.
   *
   * @param database the real path of the database
   */
  public static void assertNoneOfTheResources(final Path database) throws IOException, InterruptedException {
    final Path resources = database.resolve("resources");
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20L);
    while (!below(resources).isEmpty() && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(50L);
    }
    assertEquals(List.of(), below(resources));
  }
}
