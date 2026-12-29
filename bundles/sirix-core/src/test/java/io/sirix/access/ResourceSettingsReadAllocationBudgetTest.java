/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import java.nio.file.Files;
import java.nio.file.Path;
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
 */
@Verifies("CONF-114")
final class ResourceSettingsReadAllocationBudgetTest {

  /** Of one read; without a checksum in the file it was 16,411 bytes. */
  private static final long BUDGET = 12_288;
  private static final int READS = 200;
  private static final int WINDOWS = 3;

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

    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window <= WINDOWS; window++) {
      final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int read = 0; read < READS; read++) {
        ResourceConfiguration.deserialize(resource);
      }
      least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    final long bytes = least / READS;
    assertTrue(bytes > 0 && bytes <= BUDGET, bytes + " bytes for one read");
  }
}
