/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.SecureRandom;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What reading the settings of a resource allocates (CONF-114, CONV-306). Every open of a resource
 * reads them, some opens several times, so the check of the file must not cost a second parse. Runs
 * without a top compilation tier ({@code :sirix-core:zeroAllocationBudgetTest}), so that the
 * counter reads allocation as the code writes it.
 *
 * <p>
 * A read also asks the JDK for two files and one random number: it reads the settings of the
 * resource, looks at the attributes of the settings of its database, whose parse is cached, and
 * draws an id. What the JDK allocates for that differs between systems (2,307 bytes with the paths
 * and channels of Linux, more with those of Windows) and is no work of the read. The same calls are
 * made beside the read and their bytes are taken off, so the budget holds the check, the parse and
 * the configuration that is built.
 * </p>
 */
@Verifies("CONF-114")
final class ResourceSettingsReadAllocationBudgetTest {

  /**
   * Of one read without the JDK's share: the 12,288 bytes that bounded the whole read on Linux less
   * the 2,307 of that share. Parsing the file a second time for its check costs 6,135 bytes more.
   */
  private static final long BUDGET = 12_288 - 2_307;
  private static final int READS = 200;
  private static final int WINDOWS = 3;
  /** Keeps the results of the JDK's calls alive, so that none of them is compiled away. */
  private static long SINK;

  @BeforeAll
  static void lane() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
  }

  @Test
  @DisplayName("the settings of a resource are parsed once for each read")
  void settingsAreParsedOnce(@TempDir final Path directory) {
    final Path database = directory.resolve("database");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(database)));
    final Path resource;
    try (var opened = Databases.openJsonDatabase(database)) {
      assertTrue(opened.createResource(ResourceConfiguration.newBuilder("resource").build()));
      resource = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve("resource");
    }
    assertTrue(Files.isDirectory(resource));

    final Path databaseSettings = DatabaseConfiguration.DatabasePaths.CONFIG_BINARY.getFile();
    final Path resourceSettings = ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath();
    final SecureRandom random = new SecureRandom();
    final long thread = Thread.currentThread().threadId();
    long leastRead = Long.MAX_VALUE;
    long leastShare = Long.MAX_VALUE;
    for (int window = 0; window <= WINDOWS; window++) {
      long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int read = 0; read < READS; read++) {
        ResourceConfiguration.deserialize(resource);
      }
      leastRead = Math.min(leastRead, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
      before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int read = 0; read < READS; read++) {
        shareOfTheJdk(resource, resourceSettings, databaseSettings, random);
      }
      leastShare = Math.min(leastShare, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    final long read = leastRead / READS;
    final long share = leastShare / READS;
    final long bytes = read - share;
    assertTrue(share > 0 && bytes > 0 && bytes <= BUDGET,
        bytes + " bytes for one read: " + read + " in all, " + share + " of them for the files and the random number");
  }

  /**
   * The calls of one read into the file system and the random generator, and nothing of the read
   * itself.
   */
  private static void shareOfTheJdk(final Path resource, final Path resourceSettings, final Path databaseSettings,
      final SecureRandom random) {
    try {
      SINK += Files.readAllBytes(resource.resolve(resourceSettings)).length;
      final Path settings = resource.getParent().getParent().toAbsolutePath().resolve(databaseSettings);
      SINK += settings.normalize().getNameCount();
      SINK += Files.readAttributes(settings, BasicFileAttributes.class).lastModifiedTime().toMillis();
      SINK += random.nextLong();
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }
}
