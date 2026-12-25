/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.counts.CountSubprocess;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-303 item 1 in a process of its own: with a 128 MiB heap, reading a history of 600 revisions
 * keeps the parent pages of the page cache within one eighth of the heap at every restore window,
 * and every read still returns the value its revision committed. Without the bound the window of 32
 * ends with {@code OutOfMemoryError}.
 */
final class ParentPageHeapBoundTest {

  @ParameterizedTest
  @ValueSource(ints = {3, 8, 32})
  @Verifies("MEM-303")
  void aLongHistoryStaysInsideTheBudget(final int window, @TempDir final Path directory)
      throws IOException, InterruptedException {
    final String[] counts = CountSubprocess
                                           .run(directory, ParentPageHistoryProgram.class,
                                               List.of("-Xmx128m", "-XX:+EnableDynamicAgentLoading",
                                                   "-Dsirix.allocator.maxSize=256M"),
                                               directory.resolve("database").toString(), Integer.toString(window))
                                           .lines()
                                           .toList()
                                           .getLast()
                                           .split(" ");
    final long retained = Long.parseLong(counts[0]);
    final long bound = Long.parseLong(counts[1]);
    assertTrue(retained <= bound, () -> "cached parent pages keep " + retained + " B alive, the bound is " + bound);
    assertTrue(retained > bound / 2, () -> "the history must fill the cache, it kept only " + retained + " B");
    assertTrue(Long.parseLong(counts[2]) > 0, "the history must make the cache evict");
    assertEquals(0, Integer.parseInt(counts[3]), "reads that did not return the committed value");
  }
}
